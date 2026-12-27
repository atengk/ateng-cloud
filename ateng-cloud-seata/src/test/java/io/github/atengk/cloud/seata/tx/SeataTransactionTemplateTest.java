package io.github.atengk.cloud.seata.tx;

import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.cloud.seata.code.SeataResultCode;
import io.github.atengk.cloud.seata.constant.SeataConstants;
import io.github.atengk.cloud.seata.metrics.SeataMetricsManager;
import io.github.atengk.cloud.seata.properties.SeataProperties;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.seata.core.context.RootContext;
import org.apache.seata.core.exception.TransactionException;
import org.apache.seata.core.exception.TransactionExceptionCode;
import org.apache.seata.tm.api.FailureHandler;
import org.apache.seata.tm.api.GlobalTransaction;
import org.apache.seata.tm.api.GlobalTransactionRole;
import org.apache.seata.tm.api.TransactionalExecutor;
import org.apache.seata.tm.api.TransactionalTemplate;
import org.apache.seata.tm.api.transaction.Propagation;
import org.apache.seata.tm.api.transaction.TransactionHook;
import org.apache.seata.tm.api.transaction.TransactionHookManager;
import org.apache.seata.tm.api.transaction.TransactionInfo;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;

import java.io.IOException;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 编程式全局事务模板与生命周期回调门面单元测试
 *
 * @author Ateng
 * @since 2026-12-27
 */
@DisplayName("SeataTransactionTemplate 与 SeataTransactionHookSupport 单测")
class SeataTransactionTemplateTest {

    @BeforeEach
    @AfterEach
    void cleanup() {
        RootContext.unbind();
        TransactionHookManager.clear();
        MDC.remove(SeataConstants.MDC_KEY_XID);
    }

    @Test
    @DisplayName("无活跃全局事务时注册钩子应 Fail-Fast 抛出 IllegalStateException")
    void shouldFailFastWhenRegisteringHookOutsideGlobalTransaction() {
        assertThatThrownBy(() -> SeataTransactionHookSupport.afterCommit(() -> {}))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("afterCommit");
        assertThatThrownBy(() -> SeataTransactionHookSupport.afterRollback(() -> {}))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("afterRollback");
        assertThatThrownBy(() -> SeataTransactionHookSupport.afterCompletion(() -> {}))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("afterCompletion");
    }

    @Test
    @DisplayName("编程式事务默认对受检 Exception 回滚、自动写入并还原 MDC[xid] 且上报 committed 指标")
    void shouldDefaultRollbackOnCheckedExceptionAndSyncMdcAndMetrics() throws Throwable {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        SeataMetricsManager metrics = new SeataMetricsManager(registry, true, 10);
        SeataProperties props = new SeataProperties();
        props.getTx().setDefaultTimeout(Duration.ofSeconds(15));

        AtomicReference<TransactionInfo> capturedInfo = new AtomicReference<>();
        AtomicReference<String> mdcInsideTx = new AtomicReference<>();

        TransactionalTemplate fakeTemplate = new TransactionalTemplate() {
            @Override
            public Object execute(TransactionalExecutor business) throws Throwable {
                capturedInfo.set(business.getTransactionInfo());
                RootContext.bind("127.0.0.1:8091:prog-tx-1");
                try {
                    for (TransactionHook h : TransactionHookManager.getHooks()) {
                        h.afterBegin();
                    }
                    Object rs = business.execute();
                    for (TransactionHook h : TransactionHookManager.getHooks()) {
                        h.afterCommit();
                    }
                    return rs;
                } finally {
                    TransactionHookManager.clear();
                    RootContext.unbind();
                }
            }
        };

        SeataTransactionTemplate template = new SeataTransactionTemplate(fakeTemplate, props, null, metrics);
        MDC.put(SeataConstants.MDC_KEY_XID, "prior-mdc-xid");

        String result = template.execute(
                SeataTransactionOptions.builder()
                        .name("create-order")
                        .noRollbackFor(IllegalStateException.class)
                        .build(),
                () -> {
                    mdcInsideTx.set(MDC.get(SeataConstants.MDC_KEY_XID));
                    return "ORD-001";
                }
        );

        assertThat(result).isEqualTo("ORD-001");
        assertThat(mdcInsideTx.get()).isEqualTo("127.0.0.1:8091:prog-tx-1");
        assertThat(MDC.get(SeataConstants.MDC_KEY_XID)).isEqualTo("prior-mdc-xid");
        assertThat(capturedInfo.get().getTimeOut()).isEqualTo(15_000);
        assertThat(capturedInfo.get().rollbackOn(new IOException("checked"))).isTrue();
        assertThat(capturedInfo.get().rollbackOn(new IllegalStateException("ignored"))).isFalse();
        assertThat(registry.get(SeataMetricsManager.METRIC_TX_TOTAL).tag("outcome", "committed").counter().count())
                .isEqualTo(1.0);
    }

    @Test
    @DisplayName("REQUIRES_NEW 内层独立事务执行完毕后，外层已注册的 TransactionHook 快照必须完整保留")
    void shouldPreserveOuterHooksAcrossRequiresNew() throws Throwable {
        RootContext.bind("127.0.0.1:8091:outer-tx");
        AtomicBoolean outerCommitted = new AtomicBoolean(false);
        AtomicBoolean innerCommitted = new AtomicBoolean(false);
        SeataTransactionHookSupport.afterCommit(() -> outerCommitted.set(true));

        TransactionalTemplate fakeTemplate = new TransactionalTemplate() {
            @Override
            public Object execute(TransactionalExecutor business) throws Throwable {
                assertThat(business.getTransactionInfo().getPropagation()).isEqualTo(Propagation.REQUIRES_NEW);
                String suspended = RootContext.unbind();
                RootContext.bind("127.0.0.1:8091:inner-tx");
                try {
                    Object rs = business.execute();
                    for (TransactionHook h : TransactionHookManager.getHooks()) {
                        h.afterCommit();
                    }
                    return rs;
                } finally {
                    // 模拟 Seata 原生 TransactionalTemplate.cleanUp 无条件清空当前线程所有 Hook
                    TransactionHookManager.clear();
                    RootContext.unbind();
                    if (suspended != null) {
                        RootContext.bind(suspended);
                    }
                }
            }
        };

        SeataTransactionTemplate template = new SeataTransactionTemplate(fakeTemplate, new SeataProperties(), null, null);
        template.executeInNewTransaction("audit-log", () -> {
            SeataTransactionHookSupport.afterCommit(() -> innerCommitted.set(true));
            return "AUDITED";
        });

        // 内层提交钩子已执行，外层钩子未被内层提前触发且完整保留
        assertThat(innerCommitted.get()).isTrue();
        assertThat(outerCommitted.get()).isFalse();
        assertThat(TransactionHookManager.getHooks()).hasSize(1);

        // 模拟外层事务最终提交，验证外层钩子触发
        for (TransactionHook h : TransactionHookManager.getHooks()) {
            h.afterCommit();
        }
        assertThat(outerCommitted.get()).isTrue();
    }

    @Test
    @DisplayName("CommitFailure 应回调 FailureHandler 并转译为受管异常")
    @SuppressWarnings("unchecked")
    void shouldInvokeFailureHandlerOnCommitFailure() throws Throwable {
        FailureHandler<GlobalTransaction> failureHandler = mock(FailureHandler.class);
        GlobalTransaction tx = mock(GlobalTransaction.class);
        when(tx.getGlobalTransactionRole()).thenReturn(GlobalTransactionRole.Launcher);

        TransactionalTemplate fakeTemplate = mock(TransactionalTemplate.class);
        TransactionException commitEx = new TransactionException(TransactionExceptionCode.CommitHeuristic, "commit lost");
        when(fakeTemplate.execute(any())).thenThrow(
                new TransactionalExecutor.ExecutionException(tx, commitEx, TransactionalExecutor.Code.CommitFailure)
        );

        SeataTransactionTemplate template = new SeataTransactionTemplate(
                fakeTemplate, new SeataProperties(), failureHandler, new SeataMetricsManager(null));

        assertThatThrownBy(() -> template.execute(() -> "ok"))
                .isInstanceOf(BusinessException.class)
                .satisfies(ex -> assertThat(((BusinessException) ex).getCode())
                        .isEqualTo(SeataResultCode.SEATA_TWO_PHASE_FAILED.getCode()));
        verify(failureHandler).onCommitFailure(tx, commitEx);
    }
}
