package io.github.atengk.cloud.nacos.template;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.lang.Nullable;

import java.util.concurrent.Executor;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;

/**
 * 单订阅串行最新优先（Per-Subscription Serialized Latest-Wins）异步派发调度器
 *
 * <p>核心并发不变式：
 * <ul>
 *     <li><b>单订阅严格串行</b>：同一订阅句柄的回调任意时刻至多一个线程在执行，彻底杜绝并发乱序导致旧推送覆盖新状态；</li>
 *     <li><b>首帧与增量原子保序</b>：通过 {@link #submitInitial} 与 {@link #submit} 在极短 {@link ReentrantLock}
 *     状态临界区内原子协调，一旦任意增量推送到达即永久阻断迟到首帧，杜绝并发竞态下旧首帧反盖新推送；</li>
 *     <li><b>高频抖动折叠（Latest-Wins）</b>：当业务回调尚在执行时若 Nacos 连续推送多帧更新，仅保留最新一帧待消费，
 *     平滑消除队列积压与重复解析开销；</li>
 *     <li><b>关停即刻熔断</b>：调用 {@link #close()} 后原子置位关闭标志并丢弃待执行载荷，阻断关闭后的在途回调交付；</li>
 *     <li><b>双模兼容执行器</b>：生产环境注入受管线程池卸载 Nacos SDK 通知线程；单测或显式传入 {@code Runnable::run}
 *     时同步确定性执行，零时序抖动。</li>
 * </ul>
 * </p>
 *
 * @param <T> 派发载荷类型
 * @author Ateng
 * @since 2026-12-27
 */
final class NacosSubscriptionDispatcher<T> {

    private static final Logger log = LoggerFactory.getLogger(NacosSubscriptionDispatcher.class);

    private final String subscriptionLabel;
    private final Executor executor;
    private final Consumer<Delivery<T>> handler;
    private final ReentrantLock stateLock = new ReentrantLock();
    private volatile boolean closed = false;
    private boolean draining = false;
    private boolean incrementalSeen = false;
    @Nullable
    private Delivery<T> pending;

    NacosSubscriptionDispatcher(String subscriptionLabel,
                                @Nullable Executor executor,
                                Consumer<Delivery<T>> handler) {
        this.subscriptionLabel = subscriptionLabel;
        this.executor = executor != null ? executor : Runnable::run;
        this.handler = handler;
    }

    /**
     * 提交首帧快照载荷：仅当尚未收到任意增量推送且未关闭时原子入队，严防迟到首帧覆盖更新的增量推送
     *
     * @param payload         首帧快照载荷（可为 null）
     * @param isolatedContext true 表示在异步洁净隔离上下文中执行，false 表示保留调用方同步上下文
     */
    void submitInitial(@Nullable T payload, boolean isolatedContext) {
        boolean shouldSchedule = false;
        stateLock.lock();
        try {
            if (closed || incrementalSeen) {
                return;
            }
            pending = new Delivery<>(payload, isolatedContext);
            if (!draining) {
                draining = true;
                shouldSchedule = true;
            }
        } finally {
            stateLock.unlock();
        }
        if (shouldSchedule) {
            dispatchDrain();
        }
    }

    /**
     * 提交新增量载荷至单订阅串行队列（高频突刺自动折叠保留最新一帧；已关闭时静默丢弃）
     *
     * @param payload         最新载荷（可为 null）
     * @param isolatedContext true 表示在异步洁净隔离上下文中执行，false 表示保留调用方同步上下文
     */
    void submit(@Nullable T payload, boolean isolatedContext) {
        boolean shouldSchedule = false;
        stateLock.lock();
        try {
            if (closed) {
                return;
            }
            incrementalSeen = true;
            pending = new Delivery<>(payload, isolatedContext);
            if (!draining) {
                draining = true;
                shouldSchedule = true;
            }
        } finally {
            stateLock.unlock();
        }
        if (shouldSchedule) {
            dispatchDrain();
        }
    }

    /**
     * 关闭调度器并阻断后续排空与在途交付
     */
    void close() {
        stateLock.lock();
        try {
            closed = true;
            pending = null;
        } finally {
            stateLock.unlock();
        }
    }

    boolean isClosed() {
        return closed;
    }

    private void dispatchDrain() {
        try {
            executor.execute(this::drainLoop);
        } catch (Throwable ex) {
            log.error("[ateng-cloud-nacos] 提交订阅 [{}] 回调任务至执行器失败，降级当前线程同步执行: {}",
                    subscriptionLabel, ex.getMessage(), ex);
            // 执行器拒绝或满载时降级在当前线程排空，避免最新配置/实例变更被无声吞没
            drainLoop();
        }
    }

    private void drainLoop() {
        while (true) {
            Delivery<T> next;
            stateLock.lock();
            try {
                if (closed || pending == null) {
                    draining = false;
                    return;
                }
                next = pending;
                pending = null;
            } finally {
                stateLock.unlock();
            }
            try {
                handler.accept(next);
            } catch (Throwable ex) {
                log.error("[ateng-cloud-nacos] 订阅 [{}] 派发处理出现未捕获异常，已隔离保护调度循环: {}",
                        subscriptionLabel, ex.getMessage(), ex);
            }
        }
    }

    /**
     * 载荷封装体（支持显式携带 null 载荷以表达配置被删除/清空事件）
     */
    record Delivery<T>(@Nullable T payload, boolean isolatedContext) {
    }
}
