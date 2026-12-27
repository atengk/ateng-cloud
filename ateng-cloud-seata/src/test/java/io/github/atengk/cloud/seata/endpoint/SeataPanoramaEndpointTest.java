package io.github.atengk.cloud.seata.endpoint;

import io.github.atengk.cloud.seata.metrics.SeataMetricsManager;
import io.github.atengk.cloud.seata.properties.SeataProperties;
import io.github.atengk.cloud.seata.util.SeataMaskingUtil;
import org.apache.seata.spring.annotation.GlobalTransactionScanner;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.mock.env.MockEnvironment;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Seata 只读全景诊断端点与敏感信息脱敏单元测试
 *
 * @author Ateng
 * @since 2026-12-27
 */
@DisplayName("SeataPanoramaEndpoint 全景诊断端点与脱敏单测")
class SeataPanoramaEndpointTest {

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
    @DisplayName("诊断报告完整输出状态、配置快照、计数器与最近脱敏事件")
    void shouldBuildCompletePanoramaReport() {
        SeataProperties props = new SeataProperties();
        SeataMetricsManager metrics = new SeataMetricsManager(null, false, 20);
        metrics.recordTransaction("committed", 5_000_000L);
        metrics.recordFallbackBlocked("127.0.0.1:8091:fb-1", "扣减库存");

        MockEnvironment env = new MockEnvironment()
                .withProperty("seata.enabled", "true")
                .withProperty("spring.application.name", "order-service")
                .withProperty("seata.tx-service-group", "order_tx_group");

        SeataPanoramaEndpoint endpoint = new SeataPanoramaEndpoint(
                providerOf(props), providerOf(metrics), providerOf((GlobalTransactionScanner) null), env);

        SeataPanoramaReport report = endpoint.panorama();
        assertThat(report.status()).isEqualTo("UP");
        assertThat(report.applicationId()).isEqualTo("order-service");
        assertThat(report.txServiceGroup()).isEqualTo("order_tx_group");
        assertThat(report.config().tccJsonParserType()).isEqualTo("jackson");
        assertThat(report.counters()).containsEntry("tx.committed", 1L)
                .containsEntry("fallback.blocked", 1L);
        assertThat(report.recentEvents()).hasSize(1);
    }

    @Test
    @DisplayName("JDBC URL 与敏感参数脱敏彻底移除 query 参数与内嵌密码")
    void shouldMaskJdbcUrlsAndCredentials() {
        String maskedUrl = SeataMaskingUtil.maskJdbcUrl("jdbc:mysql://root:SuperSecret@10.0.0.5:3306/order_db?useSSL=false&password=123");
        assertThat(maskedUrl)
                .doesNotContain("SuperSecret")
                .doesNotContain("password=123")
                .contains("root:******@10.0.0.5:3306/order_db")
                .contains("password=******");
        assertThat(SeataMaskingUtil.maskSensitiveText("auth error secret=my_key_999 token=xyz", 200))
                .doesNotContain("my_key_999")
                .doesNotContain("xyz")
                .contains("secret=******")
                .contains("token=******");
    }
}
