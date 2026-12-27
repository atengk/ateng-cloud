package io.github.atengk.cloud.seata.failure;

import io.github.atengk.cloud.seata.metrics.SeataMetricsManager;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.seata.core.model.GlobalStatus;
import org.apache.seata.tm.api.GlobalTransaction;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * 二阶段故障接管处理器单元测试
 *
 * @author Ateng
 * @since 2026-12-27
 */
@DisplayName("AtengSeataFailureHandler 二阶段故障接管单测")
class AtengSeataFailureHandlerTest {

    @Test
    @DisplayName("四阶段故障应上报指标、发布脱敏事件并隔离坏监听器异常")
    void shouldRecordMetricsPublishMaskedEventsAndIsolateListenerErrors() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        SeataMetricsManager metrics = new SeataMetricsManager(registry, true, 10);

        List<SeataTransactionFailureEvent> published = new ArrayList<>();
        List<SeataTransactionFailureEvent> listened = new ArrayList<>();

        SeataFailureListener badListener = event -> {
            throw new IllegalStateException("告警通道不可用");
        };
        SeataFailureListener goodListener = listened::add;

        AtengSeataFailureHandler handler = new AtengSeataFailureHandler(
                metrics,
                event -> published.add((SeataTransactionFailureEvent) event),
                List.of(badListener, goodListener)
        );

        GlobalTransaction tx = mock(GlobalTransaction.class);
        when(tx.getXid()).thenReturn("127.0.0.1:8091:fail-1001");
        when(tx.getLocalStatus()).thenReturn(GlobalStatus.CommitFailed);

        handler.onBeginFailure(tx, new RuntimeException("connect failed password=secret123"));
        assertThat(metrics.getTwoPhaseFailureCount()).isZero();

        handler.onCommitFailure(tx, new RuntimeException("commit failed token=abc999"));
        handler.onRollbackFailure(tx, new RuntimeException("rollback failed"));
        handler.onRollbacking(tx, new RuntimeException("rollback retrying"));

        assertThat(metrics.getTwoPhaseFailureCount()).isEqualTo(3L);
        assertThat(published).hasSize(4);
        assertThat(listened).hasSize(4);
        assertThat(published.get(0).getErrorMessage()).doesNotContain("secret123").contains("***");
        assertThat(published.get(1).getErrorMessage()).doesNotContain("abc999").contains("***");
        assertThat(registry.get(SeataMetricsManager.METRIC_TX_FAILURE_TOTAL).tag("stage", "commit").counter().count())
                .isEqualTo(1.0);
        assertThat(metrics.getRecentEvents()).hasSize(4);
    }
}
