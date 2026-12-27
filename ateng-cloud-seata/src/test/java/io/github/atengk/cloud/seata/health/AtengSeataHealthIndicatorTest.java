package io.github.atengk.cloud.seata.health;

import io.github.atengk.cloud.seata.metrics.SeataMetricsManager;
import io.github.atengk.cloud.seata.properties.SeataProperties;
import org.apache.seata.spring.annotation.GlobalTransactionScanner;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.Status;
import org.springframework.mock.env.MockEnvironment;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Seata K8s 纯内存无阻塞健康探针单元测试
 *
 * @author Ateng
 * @since 2026-12-27
 */
@DisplayName("AtengSeataHealthIndicator 纯内存健康探针单测")
class AtengSeataHealthIndicatorTest {

    @SuppressWarnings("unchecked")
    private <T> ObjectProvider<T> providerOf(T instance) {
        ObjectProvider<T> provider = mock(ObjectProvider.class);
        when(provider.getIfAvailable()).thenReturn(instance);
        when(provider.getIfAvailable(any())).thenAnswer(inv -> {
            if (instance != null) {
                return instance;
            }
            java.util.function.Supplier<T> supplier = inv.getArgument(0);
            return supplier.get();
        });
        return provider;
    }

    @Test
    @DisplayName("无告警态时上报 UP、nonBlocking=true 且 degraded=false")
    void shouldReportUpWhenHealthy() {
        SeataProperties props = new SeataProperties();
        SeataMetricsManager metrics = new SeataMetricsManager(null);
        MockEnvironment env = new MockEnvironment()
                .withProperty("seata.enabled", "false")
                .withProperty("seata.tx-service-group", "order_tx_group");

        AtengSeataHealthIndicator indicator = new AtengSeataHealthIndicator(
                providerOf(props), providerOf(metrics), providerOf((GlobalTransactionScanner) null), env);

        Health health = indicator.health();
        assertThat(health.getStatus()).isEqualTo(Status.UP);
        assertThat(health.getDetails())
                .containsEntry("seataEnabled", false)
                .containsEntry("txServiceGroup", "order_tx_group")
                .containsEntry("degraded", false)
                .containsEntry("nonBlocking", true);
    }

    @Test
    @DisplayName("触发二阶段失败预警时默认保活 UP + degraded=true，开启 downOnDegraded=true 时切换为 DOWN")
    void shouldRespectDownOnDegradedPolicy() {
        SeataProperties props = new SeataProperties();
        SeataMetricsManager metrics = new SeataMetricsManager(null);
        metrics.recordTransactionFailure("commit", "127.0.0.1:8091:fail-1", "commit failed");
        metrics.recordTccClean(0, 0, false, "db error");
        MockEnvironment env = new MockEnvironment().withProperty("seata.enabled", "false");

        AtengSeataHealthIndicator keepAlive = new AtengSeataHealthIndicator(
                providerOf(props), providerOf(metrics), providerOf((GlobalTransactionScanner) null), env);
        Health degradedUp = keepAlive.health();
        assertThat(degradedUp.getStatus()).isEqualTo(Status.UP);
        assertThat(degradedUp.getDetails()).containsEntry("degraded", true);
        assertThat(degradedUp.getDetails()).containsKey("warnings");

        props.getHealth().setDownOnDegraded(true);
        Health degradedDown = keepAlive.health();
        assertThat(degradedDown.getStatus()).isEqualTo(Status.DOWN);
        assertThat(degradedDown.getDetails()).containsEntry("degraded", true);
    }
}
