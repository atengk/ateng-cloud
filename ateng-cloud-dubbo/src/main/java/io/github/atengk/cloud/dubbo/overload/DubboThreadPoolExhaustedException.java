package io.github.atengk.cloud.dubbo.overload;

import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Dubbo 线程池过载耗尽受管拒绝异常
 * <p>
 * 继承自 {@link RejectedExecutionException} 以 100% 兼容 Dubbo 经典协议（{@code AllChannelHandler#sendFeedback}）
 * 与 Triple 协议（{@code DubboOverloadExceptionHandler}）的底层快速失败回传契约，避免消费端陷入 5 秒超时挂起；
 * 同时携带幂等记账标记，确保全链路（Handler / Listener / Filter / Triple Handler）对同一次过载拒绝严格单一记账。
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class DubboThreadPoolExhaustedException extends RejectedExecutionException {

    private static final long serialVersionUID = 1L;

    private final String poolName;
    private final AtomicBoolean counted;

    /**
     * 构造线程池过载拒绝异常
     *
     * @param message        结构化过载诊断信息（建议包含 {@code "Thread pool is EXHAUSTED!"} 标识）
     * @param poolName       触发过载的线程池名称
     * @param alreadyCounted 在抛出前是否已完成过载拒绝计数记账
     */
    public DubboThreadPoolExhaustedException(String message, String poolName, boolean alreadyCounted) {
        super(message);
        this.poolName = poolName != null ? poolName : "DubboServerHandler";
        this.counted = new AtomicBoolean(alreadyCounted);
    }

    /**
     * 获取触发过载保护的线程池标识名
     *
     * @return 线程池名称
     */
    public String getPoolName() {
        return poolName;
    }

    /**
     * 判断本次过载异常是否已完成全局计数记账
     *
     * @return true 表示已记账，下游 Filter / Handler 无需重复累加
     */
    public boolean isCounted() {
        return counted.get();
    }

    /**
     * 原子标记本次过载异常为已记账状态（幂等防重）
     *
     * @return 仅首次成功标记时返回 {@code true}
     */
    public boolean markCountedIfAbsent() {
        return counted.compareAndSet(false, true);
    }
}
