package io.github.atengk.cloud.nacos.lifecycle;

import io.github.atengk.cloud.nacos.properties.AtengNacosProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.availability.AvailabilityChangeEvent;
import org.springframework.boot.availability.ReadinessState;
import org.springframework.cloud.client.serviceregistry.AbstractAutoServiceRegistration;
import org.springframework.context.ApplicationEventPublisher;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Nacos 微服务生命周期状态机
 *
 * <p>以原子状态与显式并发锁驱动双阶段优雅下线排空与上线恢复，联动 Spring Boot 探针、
 * Nacos 注册表及 {@link NacosLifecycleStateChangeEvent} 领域事件：
 * <ul>
 *     <li><b>并发排空等待收敛</b>：当已有线程正在执行 {@code DRAINING} 排空且停机钩子（{@link #markOfflineForShutdown()}）并发到达时，
 *     后者阻塞等待当前在途排空窗口自然结束（{@link CountDownLatch}），既不提前放行容器关闭，也不触发双重睡眠；</li>
 *     <li><b>停机永久锁止防复活</b>：停机流程触发后置位 {@code shuttingDown} 永久锁，阻断并发 {@link #markOnline()} 复活；</li>
 *     <li><b>严格上线语义</b>：向 Nacos 重新注册失败时拒绝切换至 {@code UP}，保持 {@code OUT_OF_SERVICE} 并返回 {@code false}。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-27
 */
public class NacosLifecycleStateMachine {

    private static final Logger log = LoggerFactory.getLogger(NacosLifecycleStateMachine.class);

    private static final String REASON_GRACEFUL_OFFLINE = "GRACEFUL_OFFLINE";
    private static final String REASON_GRACEFUL_SHUTDOWN = "GRACEFUL_SHUTDOWN";
    private static final String REASON_MANUAL_ONLINE = "MANUAL_ONLINE";

    private final AtengNacosProperties properties;
    private final ApplicationEventPublisher eventPublisher;
    @SuppressWarnings("rawtypes")
    private final ObjectProvider<AbstractAutoServiceRegistration> autoRegistrationProvider;

    private final AtomicReference<NacosInstanceLifecycleState> state =
            new AtomicReference<>(NacosInstanceLifecycleState.UP);
    private final AtomicBoolean shuttingDown = new AtomicBoolean(false);
    private final ReentrantLock transitionLock = new ReentrantLock();
    private volatile CountDownLatch activeDrainLatch;

    @SuppressWarnings("rawtypes")
    public NacosLifecycleStateMachine(AtengNacosProperties properties,
                                      ApplicationEventPublisher eventPublisher,
                                      ObjectProvider<AbstractAutoServiceRegistration> autoRegistrationProvider) {
        this.properties = properties;
        this.eventPublisher = eventPublisher;
        this.autoRegistrationProvider = autoRegistrationProvider;
    }

    /**
     * 获取当前生命周期状态
     */
    public NacosInstanceLifecycleState getState() {
        return state.get();
    }

    /**
     * 判断当前是否处于排空状态中
     */
    public boolean isDraining() {
        return state.get() == NacosInstanceLifecycleState.DRAINING;
    }

    /**
     * 判断当前实例是否已进入不可逆停机锁定状态
     */
    public boolean isShuttingDown() {
        return shuttingDown.get();
    }

    /**
     * 触发优雅注销与在途请求排空（双阶段状态机，适用于运维主动摘牌）
     *
     * @return 若成功触发排空返回 true；若已处于排空或下线状态则幂等返回 false（避免重复睡眠）
     */
    public boolean markOffline() {
        return doMarkOffline(false, REASON_GRACEFUL_OFFLINE);
    }

    /**
     * 容器停机专属优雅下线入口：
     * <ol>
     *     <li>永久置位 {@code shuttingDown} 阻断并发 {@link #markOnline()} 复活；</li>
     *     <li>若当前已有在途 {@code DRAINING} 排空（如运维刚通过 Actuator 触发），同步等待该排空窗口自然完成后再返回，
     *     避免 Spring 提前销毁 Tomcat/Netty 与数据源连接池，且绝不重复睡眠。</li>
     * </ol>
     *
     * @return 本次调用是否亲自执行了排空迁移
     */
    public boolean markOfflineForShutdown() {
        shuttingDown.set(true);
        return doMarkOffline(true, REASON_GRACEFUL_SHUTDOWN);
    }

    private boolean doMarkOffline(boolean waitIfAlreadyDraining, String reason) {
        CountDownLatch ownLatch = null;
        CountDownLatch existingLatch = null;

        transitionLock.lock();
        try {
            NacosInstanceLifecycleState current = state.get();
            if (current == NacosInstanceLifecycleState.UP) {
                state.set(NacosInstanceLifecycleState.DRAINING);
                ownLatch = new CountDownLatch(1);
                this.activeDrainLatch = ownLatch;
            } else if (current == NacosInstanceLifecycleState.DRAINING) {
                existingLatch = this.activeDrainLatch;
            } else {
                log.warn("Nacos instance is already in '{}' state, skipping redundant offline draining.", current);
                return false;
            }
        } finally {
            unlockDefensively();
        }

        // 若已有其他线程正在排空：停机路径阻塞等待在途排空完成，普通运维路径幂等快速返回
        if (ownLatch == null) {
            if (waitIfAlreadyDraining && existingLatch != null) {
                log.info("Nacos instance is already DRAINING; waiting for active draining window to finish before shutdown...");
                try {
                    existingLatch.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    log.warn("Interrupted while waiting for in-flight Nacos draining window: {}", e.getMessage());
                }
            } else {
                log.warn("Nacos instance is already in 'DRAINING' state, skipping redundant offline draining.");
            }
            return false;
        }

        publishStateChangeEvent(NacosInstanceLifecycleState.UP, NacosInstanceLifecycleState.DRAINING, reason);
        log.info("Starting Nacos graceful deregistration & in-flight draining sequence (reason={})...", reason);

        try {
            // 阶段一：联动就绪探针拒绝新流量接入 + 尽力向 Nacos 撤销实例注册（即使注销异常也绝不跳过排空保护窗口）
            notifyReadiness(ReadinessState.REFUSING_TRAFFIC);
            deregisterFromNacos();

            // 阶段二：阻塞等待在途请求排空安全窗口
            Duration drainTimeout = properties != null ? properties.getDrainTimeout() : null;
            if (drainTimeout != null && !drainTimeout.isZero() && !drainTimeout.isNegative()) {
                long millis = drainTimeout.toMillis();
                log.info("Suspending current thread for in-flight requests draining window: {} ms...", millis);
                try {
                    Thread.sleep(millis);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    log.warn("Nacos in-flight draining window was interrupted: {}", e.getMessage());
                }
            }
        } finally {
            transitionLock.lock();
            try {
                state.set(NacosInstanceLifecycleState.OUT_OF_SERVICE);
                if (this.activeDrainLatch == ownLatch) {
                    this.activeDrainLatch = null;
                }
            } finally {
                ownLatch.countDown();
                unlockDefensively();
            }
            publishStateChangeEvent(NacosInstanceLifecycleState.DRAINING, NacosInstanceLifecycleState.OUT_OF_SERVICE, reason);
            log.info("Nacos graceful deregistration & draining completed. Instance is now OUT_OF_SERVICE.");
        }
        return true;
    }

    /**
     * 触发重新挂牌上线（停机锁定后拒绝复活；向 Nacos 注册失败时保持 OUT_OF_SERVICE 并返回 false）
     *
     * @return 若成功恢复上线返回 true；若处于停机锁定、非 OUT_OF_SERVICE 或注册失败则返回 false
     */
    public boolean markOnline() {
        transitionLock.lock();
        try {
            if (shuttingDown.get()) {
                log.warn("Nacos instance is shutting down; rejecting markOnline() resurrection request.");
                return false;
            }
            NacosInstanceLifecycleState current = state.get();
            if (current != NacosInstanceLifecycleState.OUT_OF_SERVICE) {
                log.warn("Nacos instance cannot be marked online from current state: {}", current);
                return false;
            }

            log.info("Restoring Nacos instance to online state...");
            if (!registerToNacos()) {
                log.error("Nacos instance re-registration failed; remaining in OUT_OF_SERVICE state.");
                return false;
            }

            state.set(NacosInstanceLifecycleState.UP);
        } finally {
            unlockDefensively();
        }

        notifyReadiness(ReadinessState.ACCEPTING_TRAFFIC);
        publishStateChangeEvent(NacosInstanceLifecycleState.OUT_OF_SERVICE, NacosInstanceLifecycleState.UP, REASON_MANUAL_ONLINE);
        log.info("Nacos instance successfully restored to UP state.");
        return true;
    }

    private void unlockDefensively() {
        if (transitionLock.isHeldByCurrentThread()) {
            transitionLock.unlock();
        }
    }

    private void publishStateChangeEvent(NacosInstanceLifecycleState previous,
                                         NacosInstanceLifecycleState current,
                                         String reason) {
        if (eventPublisher == null) {
            return;
        }
        try {
            eventPublisher.publishEvent(new NacosLifecycleStateChangeEvent(this, previous, current, reason));
        } catch (Throwable ex) {
            log.warn("Failed to publish NacosLifecycleStateChangeEvent ({} -> {}): {}",
                    previous, current, ex.getMessage());
        }
    }

    private void notifyReadiness(ReadinessState readinessState) {
        if (eventPublisher != null) {
            try {
                AvailabilityChangeEvent.publish(eventPublisher, this, readinessState);
                log.info("Spring Boot ReadinessState switched to: {}", readinessState);
            } catch (Exception ex) {
                log.warn("Failed to publish AvailabilityChangeEvent for {}: {}", readinessState, ex.getMessage());
            }
        }
    }

    private void deregisterFromNacos() {
        try {
            AbstractAutoServiceRegistration<?> registration = autoRegistrationProvider != null
                    ? autoRegistrationProvider.getIfAvailable() : null;
            if (registration != null && registration.isRunning()) {
                log.info("Invoking AbstractAutoServiceRegistration.stop() to deregister instance from Nacos...");
                registration.stop();
            } else {
                log.debug("No active AbstractAutoServiceRegistration found for deregistration (possibly offline mode).");
            }
        } catch (Exception ex) {
            log.error("Failed to deregister instance from Nacos during graceful shutdown: {}", ex.getMessage(), ex);
        }
    }

    private boolean registerToNacos() {
        try {
            AbstractAutoServiceRegistration<?> registration = autoRegistrationProvider != null
                    ? autoRegistrationProvider.getIfAvailable() : null;
            if (registration != null && !registration.isRunning()) {
                log.info("Invoking AbstractAutoServiceRegistration.start() to register instance back to Nacos...");
                registration.start();
            }
            return true;
        } catch (Exception ex) {
            log.error("Failed to re-register instance to Nacos: {}", ex.getMessage(), ex);
            return false;
        }
    }
}
