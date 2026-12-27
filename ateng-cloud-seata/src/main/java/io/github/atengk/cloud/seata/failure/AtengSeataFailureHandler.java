package io.github.atengk.cloud.seata.failure;

import io.github.atengk.cloud.seata.metrics.SeataMetricsManager;
import io.github.atengk.cloud.seata.util.SeataMaskingUtil;
import org.apache.seata.core.model.GlobalStatus;
import org.apache.seata.tm.api.FailureHandler;
import org.apache.seata.tm.api.GlobalTransaction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.lang.Nullable;

import java.util.Collections;
import java.util.List;
import java.util.function.Supplier;

/**
 * Seata 全局事务二阶段故障受管接管处理器（Two-Phase Failure Handler）
 * <p>
 * 以 Seata 标准 Bean 名称 {@code failureHandler} 注册并通过 {@code @ConditionalOnMissingBean(FailureHandler.class)}
 * 无缝替代默认仅打印日志的 {@code DefaultFailureHandlerImpl}；
 * 支持延迟供给 {@link SeataMetricsManager} 与 {@link SeataFailureListener}，避免因 {@code GlobalTransactionScanner}
 * 在 {@code BeanPostProcessor} 注册阶段提前依赖 {@code failureHandler} 导致业务监听器 Bean 过早初始化丢失 AOP 代理。
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class AtengSeataFailureHandler implements FailureHandler<GlobalTransaction> {

    private static final Logger log = LoggerFactory.getLogger(AtengSeataFailureHandler.class);

    private final Supplier<SeataMetricsManager> metricsManagerSupplier;
    @Nullable
    private final ApplicationEventPublisher eventPublisher;
    private final Supplier<List<SeataFailureListener>> listenersSupplier;

    public AtengSeataFailureHandler(
            @Nullable SeataMetricsManager metricsManager,
            @Nullable ApplicationEventPublisher eventPublisher,
            @Nullable List<SeataFailureListener> listeners) {
        this(() -> metricsManager, eventPublisher,
                () -> listeners != null ? List.copyOf(listeners) : Collections.emptyList());
    }

    public AtengSeataFailureHandler(
            Supplier<SeataMetricsManager> metricsManagerSupplier,
            @Nullable ApplicationEventPublisher eventPublisher,
            Supplier<List<SeataFailureListener>> listenersSupplier) {
        this.metricsManagerSupplier = metricsManagerSupplier != null ? metricsManagerSupplier : () -> null;
        this.eventPublisher = eventPublisher;
        this.listenersSupplier = listenersSupplier != null ? listenersSupplier : Collections::emptyList;
    }

    @Override
    public void onBeginFailure(GlobalTransaction tx, Throwable cause) {
        handleFailure(SeataFailureStage.BEGIN, tx, cause);
    }

    @Override
    public void onCommitFailure(GlobalTransaction tx, Throwable cause) {
        handleFailure(SeataFailureStage.COMMIT, tx, cause);
    }

    @Override
    public void onRollbackFailure(GlobalTransaction tx, Throwable originalException) {
        handleFailure(SeataFailureStage.ROLLBACK, tx, originalException);
    }

    @Override
    public void onRollbacking(GlobalTransaction tx, Throwable originalException) {
        handleFailure(SeataFailureStage.ROLLBACKING, tx, originalException);
    }

    private void handleFailure(SeataFailureStage stage, @Nullable GlobalTransaction tx, @Nullable Throwable cause) {
        String xid = tx != null ? tx.getXid() : null;
        GlobalStatus status = tx != null ? tx.getLocalStatus() : null;
        String safeMessage = cause != null
                ? SeataMaskingUtil.maskSensitiveText(cause.getMessage(), 256)
                : "无异常详情";

        if (stage == SeataFailureStage.ROLLBACKING) {
            log.warn("[SEATA-FAILURE-HANDLER] 全局事务处于持续回滚收敛中: stage={}, xid={}, status={}, reason={}",
                    stage.name(), xid != null ? xid : "NONE", status, safeMessage);
        } else {
            log.error("[SEATA-FAILURE-HANDLER] 全局事务阶段执行失败，请及时核查补偿: stage={}, xid={}, status={}, reason={}",
                    stage.name(), xid != null ? xid : "NONE", status, safeMessage, cause);
        }

        SeataMetricsManager metricsManager = resolveMetricsManagerSafely();
        if (metricsManager != null) {
            metricsManager.recordTransactionFailure(stage.getMetricTag(), xid, safeMessage);
        }

        SeataTransactionFailureEvent event = new SeataTransactionFailureEvent(
                this, stage, xid, status, safeMessage, cause);

        if (eventPublisher != null) {
            try {
                eventPublisher.publishEvent(event);
            } catch (Exception ex) {
                log.warn("[SEATA-FAILURE-HANDLER] 发布 SeataTransactionFailureEvent 异常已隔离: {}", ex.getMessage());
            }
        }

        List<SeataFailureListener> listeners = resolveListenersSafely();
        for (SeataFailureListener listener : listeners) {
            if (listener == null) {
                continue;
            }
            try {
                listener.onFailure(event);
            } catch (Exception ex) {
                log.warn("[SEATA-FAILURE-HANDLER] 执行 SeataFailureListener [{}] 异常已隔离: {}",
                        listener.getClass().getSimpleName(), ex.getMessage());
            }
        }
    }

    @Nullable
    private SeataMetricsManager resolveMetricsManagerSafely() {
        try {
            return metricsManagerSupplier.get();
        } catch (Exception ignored) {
            return null;
        }
    }

    private List<SeataFailureListener> resolveListenersSafely() {
        try {
            List<SeataFailureListener> list = listenersSupplier.get();
            return list != null ? list : Collections.emptyList();
        } catch (Exception ignored) {
            return Collections.emptyList();
        }
    }
}
