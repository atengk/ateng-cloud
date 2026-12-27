package io.github.atengk.cloud.seata.datasource;

import com.baomidou.dynamic.datasource.ds.ItemDataSource;
import io.github.atengk.boot.datasource.exception.DataSourceSwitchException;
import io.github.atengk.boot.datasource.properties.DatasourceProperties;
import io.github.atengk.cloud.seata.datasource.guard.SeataAwareDynamicDatasourceGuard;
import io.github.atengk.cloud.seata.env.AtengSeataEnvironmentPostProcessor;
import io.github.atengk.cloud.seata.metrics.SeataMetricsManager;
import io.github.atengk.cloud.seata.properties.SeataProperties;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.seata.core.context.RootContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import javax.sql.DataSource;
import java.sql.SQLException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * 动态数据源桥接防双层代理、SeataAware 守卫与 Fail-Fast 包装单测
 *
 * @author Ateng
 * @since 2026-12-27
 */
@DisplayName("动态数据源双层代理排除、SeataAware守卫与Fail-Fast单测")
class SeataDatasourceBridgeTest {

    @AfterEach
    void cleanup() {
        RootContext.unbind();
        if (TransactionSynchronizationManager.hasResource(SeataAwareDynamicDatasourceGuard.TX_BOUND_DATASOURCE_RESOURCE_KEY)) {
            TransactionSynchronizationManager.unbindResource(SeataAwareDynamicDatasourceGuard.TX_BOUND_DATASOURCE_RESOURCE_KEY);
        }
        TransactionSynchronizationManager.setActualTransactionActive(false);
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.clearSynchronization();
        }
    }

    @Test
    @DisplayName("即使用户自定义 excludes-for-auto-proxying，后置处理器仍强合并两种动态路由数据源类")
    void shouldForceMergeRoutingDataSourceExcludes() {
        SeataAutoProxyExcludePostProcessor processor = new SeataAutoProxyExcludePostProcessor(new SeataProperties());
        org.apache.seata.spring.boot.autoconfigure.properties.SeataProperties nativeProps =
                new org.apache.seata.spring.boot.autoconfigure.properties.SeataProperties();
        nativeProps.setExcludesForAutoProxying(new String[]{"com.example.CustomDs"});

        processor.postProcessAfterInitialization(nativeProps, "seataProperties");

        assertThat(nativeProps.getExcludesForAutoProxying()).containsExactlyInAnyOrder(
                "com.example.CustomDs",
                AtengSeataEnvironmentPostProcessor.DYNAMIC_ROUTING_DS_CLASS,
                AtengSeataEnvironmentPostProcessor.ATENG_DYNAMIC_ROUTING_DS_CLASS
        );
    }

    @Test
    @DisplayName("SeataAwareDynamicDatasourceGuard 在全局事务内放行跨库切源，无全局事务时阻断假切源并上报指标")
    void shouldAllowSwitchInSeataTxAndBlockFalseSwitchOutside() {
        DatasourceProperties dsProps = new DatasourceProperties();
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        SeataMetricsManager metrics = new SeataMetricsManager(registry, true, 10);
        SeataAwareDynamicDatasourceGuard guard = new SeataAwareDynamicDatasourceGuard(
                dsProps, null, null, null, metrics);

        TransactionSynchronizationManager.setActualTransactionActive(true);
        TransactionSynchronizationManager.bindResource(
                SeataAwareDynamicDatasourceGuard.TX_BOUND_DATASOURCE_RESOURCE_KEY, "master");

        // 1. 处于活跃 Seata 全局事务内，放行跨库切源
        RootContext.bind("127.0.0.1:8091:multi-db-tx");
        assertThatCode(() -> guard.validateSwitch("account_db")).doesNotThrowAnyException();

        // 2. 脱离 Seata 全局事务，单连接 Spring 事务内切库被阻断并上报指标
        RootContext.unbind();
        assertThatThrownBy(() -> guard.validateSwitch("account_db"))
                .isInstanceOf(DataSourceSwitchException.class);
        assertThat(registry.get(SeataMetricsManager.METRIC_DATASOURCE_FALSE_SWITCH_TOTAL)
                .tag("action", "blocked").counter().count()).isEqualTo(1.0);
    }

    @Test
    @DisplayName("failOnProxyError=true 时物理连接池代理包装失败应 Fail-Fast，false 时允许降级保留原数据源")
    void shouldFailFastOnProxyWrapErrorByDefault() throws SQLException {
        DataSource brokenDs = mock(DataSource.class);
        when(brokenDs.getConnection()).thenThrow(new SQLException("database down"));
        ItemDataSource wrappedBroken = new ItemDataSource("broken", brokenDs, brokenDs, true, false, null);

        SeataProperties failFastProps = new SeataProperties();
        SeataDynamicDataSourceCoordinator failFastCoordinator = new SeataDynamicDataSourceCoordinator(failFastProps);
        assertThatThrownBy(() -> failFastCoordinator.wrapDataSource("broken", wrappedBroken, false))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("fail-on-proxy-error=true");

        SeataProperties tolerantProps = new SeataProperties();
        tolerantProps.getDynamicDatasource().setFailOnProxyError(false);
        SeataDynamicDataSourceCoordinator tolerantCoordinator = new SeataDynamicDataSourceCoordinator(tolerantProps);
        assertThat(tolerantCoordinator.wrapDataSource("broken", wrappedBroken, false)).isSameAs(wrappedBroken);
    }
}
