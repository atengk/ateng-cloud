package io.github.atengk.cloud.sentinel.event;

import com.alibaba.csp.sentinel.slots.block.degrade.DegradeRule;
import com.alibaba.csp.sentinel.slots.block.degrade.circuitbreaker.CircuitBreaker;
import com.alibaba.csp.sentinel.slots.block.degrade.circuitbreaker.CircuitBreakerStateChangeObserver;
import com.alibaba.csp.sentinel.slots.block.degrade.circuitbreaker.EventObserverRegistry;
import io.github.atengk.cloud.sentinel.metrics.SentinelMetricsManager;
import io.github.atengk.cloud.sentinel.properties.AtengSentinelProperties;
import io.github.atengk.cloud.sentinel.util.SentinelMaskingUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.context.ApplicationEventPublisher;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Sentinel 熔断器状态跃迁全局监听器（Circuit Breaker State Telemetry）
 *
 * <p>依托 Sentinel 原生 {@link EventObserverRegistry} 监听全部熔断器在 {@code CLOSED}/{@code OPEN}/{@code HALF_OPEN}
 * 之间的状态跃迁：
 * <ul>
 *     <li>通过全局 {@link ReentrantLock} 保护对 {@link EventObserverRegistry}（底层非线程安全 {@code HashMap}）的注册与反注册，
 *     并以每实例唯一 Key 注册，容器销毁时对称清理杜绝多上下文单测与热重启泄漏；</li>
 *     <li>实时维护处于 {@code OPEN} 与 {@code HALF_OPEN} 状态的熔断器只读内存快照，供健康探针、指标管理器与全景端点零阻塞读取；</li>
 *     <li>联动 {@link SentinelMetricsManager} 与 Spring {@link SentinelCircuitBreakerStateChangeEvent}，且所有扩展回调均异常旁路隔离。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class SentinelCircuitBreakerObserver implements CircuitBreakerStateChangeObserver, DisposableBean {

    private static final Logger log = LoggerFactory.getLogger(SentinelCircuitBreakerObserver.class);

    private static final ReentrantLock REGISTRY_LOCK = new ReentrantLock();
    private static final AtomicLong INSTANCE_SEQ = new AtomicLong(1);

    private final String observerKey;
    private final AtengSentinelProperties properties;
    private final ApplicationEventPublisher eventPublisher;
    private final SentinelMetricsManager metricsManager;

    private final Map<String, CircuitBreakerStateSnapshot> activeBreakers = new ConcurrentHashMap<>();
    private final AtomicBoolean registered = new AtomicBoolean(false);

    public SentinelCircuitBreakerObserver(
            AtengSentinelProperties properties,
            ApplicationEventPublisher eventPublisher,
            SentinelMetricsManager metricsManager) {
        this.observerKey = "ateng-sentinel-cb-observer-" + INSTANCE_SEQ.getAndIncrement();
        this.properties = properties != null ? properties : new AtengSentinelProperties();
        this.eventPublisher = eventPublisher;
        this.metricsManager = metricsManager;
        register();
    }

    /**
     * 向 Sentinel {@link EventObserverRegistry} 注册当前监听器（幂等）
     */
    public void register() {
        if (!registered.compareAndSet(false, true)) {
            return;
        }
        REGISTRY_LOCK.lock();
        try {
            EventObserverRegistry.getInstance().addStateChangeObserver(observerKey, this);
        } finally {
            if (REGISTRY_LOCK.isHeldByCurrentThread()) {
                REGISTRY_LOCK.unlock();
            }
        }
    }

    @Override
    public void onStateChange(
            CircuitBreaker.State prevState,
            CircuitBreaker.State newState,
            DegradeRule rule,
            Double snapshotValue) {
        long now = System.currentTimeMillis();
        String resource = rule != null && rule.getResource() != null ? rule.getResource() : "unknown";
        String breakerKey = buildBreakerKey(rule, resource);

        if (newState == CircuitBreaker.State.CLOSED) {
            activeBreakers.remove(breakerKey);
            log.info("[ATENG-SENTINEL-CB] 熔断器恢复关闭: resource='{}', transition={}->{}, grade={}",
                    SentinelMaskingUtil.sanitizeForLog(resource, 256),
                    prevState, newState, rule != null ? rule.getGrade() : -1);
        } else if (newState == CircuitBreaker.State.OPEN || newState == CircuitBreaker.State.HALF_OPEN) {
            activeBreakers.put(breakerKey, new CircuitBreakerStateSnapshot(
                    resource,
                    newState.name(),
                    rule != null ? rule.getGrade() : -1,
                    rule != null ? rule.getCount() : 0.0d,
                    rule != null ? rule.getTimeWindow() : 0,
                    snapshotValue,
                    now
            ));
            log.warn("[ATENG-SENTINEL-CB] 熔断器状态跃迁: resource='{}', transition={}->{}, snapshotValue={}, timeWindow={}s",
                    SentinelMaskingUtil.sanitizeForLog(resource, 256),
                    prevState, newState, snapshotValue, rule != null ? rule.getTimeWindow() : 0);
        }

        if (metricsManager != null) {
            metricsManager.recordCircuitBreakerTransition(prevState, newState);
        }

        if (eventPublisher != null && properties.getEvents().isCircuitBreakerEnabled()) {
            try {
                eventPublisher.publishEvent(new SentinelCircuitBreakerStateChangeEvent(
                        this, prevState, newState, rule, snapshotValue, now));
            } catch (Throwable ex) {
                log.warn("[ATENG-SENTINEL-CB] 发布熔断状态跃迁事件异常（已旁路隔离）: {}",
                        SentinelMaskingUtil.sanitizeForLog(ex.getMessage(), 256));
            }
        }
    }

    /**
     * 获取当前处于 {@code OPEN}（熔断打开）状态的熔断器数量
     */
    public int getOpenCount() {
        int count = 0;
        for (CircuitBreakerStateSnapshot snapshot : activeBreakers.values()) {
            if (CircuitBreaker.State.OPEN.name().equals(snapshot.state())) {
                count++;
            }
        }
        return count;
    }

    /**
     * 获取当前处于 {@code HALF_OPEN}（半开探测）状态的熔断器数量
     */
    public int getHalfOpenCount() {
        int count = 0;
        for (CircuitBreakerStateSnapshot snapshot : activeBreakers.values()) {
            if (CircuitBreaker.State.HALF_OPEN.name().equals(snapshot.state())) {
                count++;
            }
        }
        return count;
    }

    /**
     * 获取所有当前非 {@code CLOSED} 状态的熔断器只读快照列表
     */
    public List<CircuitBreakerStateSnapshot> getActiveCircuitBreakers() {
        if (activeBreakers.isEmpty()) {
            return Collections.emptyList();
        }
        return Collections.unmodifiableList(new ArrayList<>(activeBreakers.values()));
    }

    /**
     * 清空内存跟踪状态（常用于单元测试重置）
     */
    public void reset() {
        activeBreakers.clear();
    }

    public String getObserverKey() {
        return observerKey;
    }

    public boolean isRegistered() {
        return registered.get();
    }

    @Override
    public void destroy() {
        if (!properties.getLifecycle().isCleanupStaticCallbacksOnClose()) {
            return;
        }
        unregister();
    }

    /**
     * 对称从 Sentinel {@link EventObserverRegistry} 移除本监听器
     */
    public void unregister() {
        if (!registered.compareAndSet(true, false)) {
            return;
        }
        REGISTRY_LOCK.lock();
        try {
            EventObserverRegistry.getInstance().removeStateChangeObserver(observerKey);
        } finally {
            if (REGISTRY_LOCK.isHeldByCurrentThread()) {
                REGISTRY_LOCK.unlock();
            }
        }
        activeBreakers.clear();
    }

    private static String buildBreakerKey(DegradeRule rule, String resource) {
        if (rule == null) {
            return resource;
        }
        return resource + "#" + rule.getGrade() + "#" + rule.getCount() + "#" + rule.getTimeWindow();
    }

    /**
     * 单个非关闭态熔断器只读状态快照
     */
    public record CircuitBreakerStateSnapshot(
            String resource,
            String state,
            int grade,
            double threshold,
            int timeWindowSec,
            Double snapshotValue,
            long changedAt
    ) implements Serializable {
    }
}
