package io.github.atengk.cloud.sentinel.event;

import com.alibaba.csp.sentinel.slots.block.degrade.DegradeRule;
import com.alibaba.csp.sentinel.slots.block.degrade.circuitbreaker.CircuitBreaker;
import org.springframework.context.ApplicationEvent;

/**
 * Sentinel 熔断器状态跃迁 Spring 领域事件
 *
 * <p>当任意资源关联的 {@link CircuitBreaker} 在 {@code CLOSED} / {@code OPEN} / {@code HALF_OPEN}
 * 之间发生状态切换时发布，供业务端对接告警通知、运维审计或自适应降级联动。</p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class SentinelCircuitBreakerStateChangeEvent extends ApplicationEvent {

    private final CircuitBreaker.State previousState;
    private final CircuitBreaker.State newState;
    private final String resource;
    private final DegradeRule rule;
    private final Double snapshotValue;
    private final long changedAt;

    public SentinelCircuitBreakerStateChangeEvent(
            Object source,
            CircuitBreaker.State previousState,
            CircuitBreaker.State newState,
            DegradeRule rule,
            Double snapshotValue,
            long changedAt) {
        super(source);
        this.previousState = previousState;
        this.newState = newState;
        this.rule = rule;
        this.resource = rule != null ? rule.getResource() : "unknown";
        this.snapshotValue = snapshotValue;
        this.changedAt = changedAt;
    }

    public CircuitBreaker.State getPreviousState() {
        return previousState;
    }

    public CircuitBreaker.State getNewState() {
        return newState;
    }

    public String getResource() {
        return resource;
    }

    public DegradeRule getRule() {
        return rule;
    }

    public Double getSnapshotValue() {
        return snapshotValue;
    }

    public long getChangedAt() {
        return changedAt;
    }
}
