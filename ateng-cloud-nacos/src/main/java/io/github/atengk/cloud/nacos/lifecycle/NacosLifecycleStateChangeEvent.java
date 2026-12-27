package io.github.atengk.cloud.nacos.lifecycle;

import org.springframework.context.ApplicationEvent;
import org.springframework.lang.Nullable;

/**
 * Nacos 实例生命周期状态变更强类型领域事件
 *
 * <p>在实例状态发生真实跃迁（{@code UP -> DRAINING}、{@code DRAINING -> OUT_OF_SERVICE}、
 * {@code OUT_OF_SERVICE -> UP}）时由 {@link NacosLifecycleStateMachine} 广播，
 * 供监控告警、审计日志或上游流量编排组件通过 Spring {@code @EventListener} 解耦订阅。</p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class NacosLifecycleStateChangeEvent extends ApplicationEvent {

    private static final long serialVersionUID = 1L;

    private final NacosInstanceLifecycleState previousState;
    private final NacosInstanceLifecycleState currentState;
    private final String reason;

    public NacosLifecycleStateChangeEvent(Object source,
                                          NacosInstanceLifecycleState previousState,
                                          NacosInstanceLifecycleState currentState,
                                          @Nullable String reason) {
        super(source);
        this.previousState = previousState;
        this.currentState = currentState;
        this.reason = reason != null ? reason : "";
    }

    /**
     * 获取迁移前状态
     */
    public NacosInstanceLifecycleState getPreviousState() {
        return previousState;
    }

    /**
     * 获取迁移后当前状态
     */
    public NacosInstanceLifecycleState getCurrentState() {
        return currentState;
    }

    /**
     * 获取触发本次状态迁移的原因标识（如 GRACEFUL_OFFLINE、GRACEFUL_SHUTDOWN、MANUAL_ONLINE）
     */
    public String getReason() {
        return reason;
    }

    @Override
    public String toString() {
        return "NacosLifecycleStateChangeEvent{" +
                "previousState=" + previousState +
                ", currentState=" + currentState +
                ", reason='" + reason + '\'' +
                ", timestamp=" + getTimestamp() +
                '}';
    }
}
