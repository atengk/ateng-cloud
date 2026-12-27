package io.github.atengk.cloud.seata.failure;

import org.apache.seata.core.model.GlobalStatus;
import org.springframework.context.ApplicationEvent;
import org.springframework.lang.Nullable;

import java.time.Instant;
import java.util.Objects;

/**
 * Seata 全局事务阶段性失败 Spring 领域事件
 * <p>
 * 当全局事务开启失败或二阶段提交/回滚失败（含持续回滚未收敛）时由 {@link AtengSeataFailureHandler} 发布，
 * 便于业务系统订阅并接入实时告警、审计落库或人工核对补偿工单。
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class SeataTransactionFailureEvent extends ApplicationEvent {

    private final SeataFailureStage stage;
    @Nullable
    private final String xid;
    @Nullable
    private final GlobalStatus globalStatus;
    @Nullable
    private final String errorMessage;
    @Nullable
    private final Throwable cause;
    private final long occurredAtMs;

    public SeataTransactionFailureEvent(
            Object source,
            SeataFailureStage stage,
            @Nullable String xid,
            @Nullable GlobalStatus globalStatus,
            @Nullable String errorMessage,
            @Nullable Throwable cause) {
        super(source);
        this.stage = Objects.requireNonNull(stage, "stage 必须非空");
        this.xid = xid;
        this.globalStatus = globalStatus;
        this.errorMessage = errorMessage;
        this.cause = cause;
        this.occurredAtMs = Instant.now().toEpochMilli();
    }

    public SeataFailureStage getStage() {
        return stage;
    }

    @Nullable
    public String getXid() {
        return xid;
    }

    @Nullable
    public GlobalStatus getGlobalStatus() {
        return globalStatus;
    }

    @Nullable
    public String getErrorMessage() {
        return errorMessage;
    }

    @Nullable
    public Throwable getCause() {
        return cause;
    }

    public long getOccurredAtMs() {
        return occurredAtMs;
    }
}
