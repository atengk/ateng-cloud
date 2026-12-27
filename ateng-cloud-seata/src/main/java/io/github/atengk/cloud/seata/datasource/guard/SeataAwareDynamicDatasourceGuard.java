package io.github.atengk.cloud.seata.datasource.guard;

import com.baomidou.dynamic.datasource.DynamicRoutingDataSource;
import io.github.atengk.boot.datasource.exception.DataSourceSwitchException;
import io.github.atengk.boot.datasource.guard.DynamicDatasourceGuard;
import io.github.atengk.boot.datasource.properties.DatasourceProperties;
import io.github.atengk.boot.datasource.readwrite.ReadAfterWriteManager;
import io.github.atengk.boot.datasource.tenant.TenantDataSourceProvider;
import io.github.atengk.cloud.seata.metrics.SeataMetricsManager;
import org.apache.seata.core.context.RootContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.lang.Nullable;

import java.lang.reflect.Method;
import java.util.function.Supplier;

/**
 * 感知 Seata 全局分布式事务的 {@code ateng-boot-datasource} 切源安全守卫增强子类
 * <p>
 * 作为 {@link DynamicDatasourceGuard} 的无缝替代 Bean 在 {@code AtengDatasourceAutoConfiguration} 之前装配，
 * 完整继承 {@code ateng-boot-datasource} 的读写分离、写后即读、物理多租户路由推导与 SpEL {@code @DS("#...")} 解析能力；
 * 当检测到当前线程处于活跃 Seata 全局分布式事务（{@link RootContext#inGlobalTransaction()}）中时，
 * 合法放行跨库切源操作，消除单连接假切源守卫对分布式事务的误杀，并在真正触发假切源阻断时联动上报低基数指标。
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class SeataAwareDynamicDatasourceGuard extends DynamicDatasourceGuard {

    private static final Logger log = LoggerFactory.getLogger(SeataAwareDynamicDatasourceGuard.class);

    private final Supplier<SeataMetricsManager> metricsManagerSupplier;

    public SeataAwareDynamicDatasourceGuard(
            DatasourceProperties datasourceProperties,
            @Nullable Supplier<TenantDataSourceProvider> tenantDataSourceProviderSupplier,
            @Nullable Supplier<ReadAfterWriteManager> readAfterWriteManagerSupplier,
            @Nullable Supplier<DynamicRoutingDataSource> routingDataSourceSupplier,
            @Nullable SeataMetricsManager metricsManager) {
        this(datasourceProperties, tenantDataSourceProviderSupplier, readAfterWriteManagerSupplier,
                routingDataSourceSupplier, () -> metricsManager);
    }

    public SeataAwareDynamicDatasourceGuard(
            DatasourceProperties datasourceProperties,
            @Nullable Supplier<TenantDataSourceProvider> tenantDataSourceProviderSupplier,
            @Nullable Supplier<ReadAfterWriteManager> readAfterWriteManagerSupplier,
            @Nullable Supplier<DynamicRoutingDataSource> routingDataSourceSupplier,
            @Nullable Supplier<SeataMetricsManager> metricsManagerSupplier) {
        super(datasourceProperties, tenantDataSourceProviderSupplier, readAfterWriteManagerSupplier, routingDataSourceSupplier);
        this.metricsManagerSupplier = metricsManagerSupplier != null ? metricsManagerSupplier : () -> null;
    }

    @Override
    public void validateSwitch(String targetDsKey, Method method, Class<?> targetClass) {
        // 处于活跃 Seata 全局分布式事务中，允许跨物理库安全切换数据源（由各物理库 Seata 代理向 TC 注册分支事务）
        if (RootContext.inGlobalTransaction()) {
            log.debug("当前处于 Seata 全局分布式事务 (XID=[{}])，放行数据源切换至: [{}]",
                    RootContext.getXID(), targetDsKey);
            return;
        }
        try {
            super.validateSwitch(targetDsKey, method, targetClass);
        } catch (DataSourceSwitchException ex) {
            SeataMetricsManager metricsManager = metricsManagerSupplier.get();
            if (metricsManager != null) {
                metricsManager.recordFalseDatasourceSwitch(true, ex.getCurrentDataSourceKey(), ex.getTargetDataSourceKey());
            }
            throw ex;
        }
    }
}
