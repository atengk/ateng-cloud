package io.github.atengk.cloud.sentinel.event;

import io.github.atengk.cloud.sentinel.endpoint.SentinelBlockCounter;
import org.springframework.context.ApplicationEvent;

/**
 * Sentinel 流量防卫阻断审计 Spring 事件（默认关闭，通过 {@code ateng.cloud.sentinel.events.block-event-enabled=true} 按需开启）
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class SentinelBlockEvent extends ApplicationEvent {

    private final SentinelBlockCounter.BlockEventSnapshot snapshot;

    public SentinelBlockEvent(Object source, SentinelBlockCounter.BlockEventSnapshot snapshot) {
        super(source);
        this.snapshot = snapshot;
    }

    public SentinelBlockCounter.BlockEventSnapshot getSnapshot() {
        return snapshot;
    }

    public String getResource() {
        return snapshot != null ? snapshot.resource() : null;
    }

    public String getRuleType() {
        return snapshot != null ? snapshot.ruleType() : null;
    }

    public String getOrigin() {
        return snapshot != null ? snapshot.origin() : null;
    }

    public String getClientIp() {
        return snapshot != null ? snapshot.clientIp() : null;
    }

    public String getTraceId() {
        return snapshot != null ? snapshot.traceId() : null;
    }
}
