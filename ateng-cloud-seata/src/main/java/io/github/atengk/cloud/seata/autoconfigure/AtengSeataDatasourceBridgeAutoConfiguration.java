package io.github.atengk.cloud.seata.autoconfigure;

import com.baomidou.dynamic.datasource.DynamicRoutingDataSource;
import io.github.atengk.boot.datasource.guard.DynamicDatasourceGuard;
import io.github.atengk.boot.datasource.properties.DatasourceProperties;
import io.github.atengk.boot.datasource.readwrite.ReadAfterWriteManager;
import io.github.atengk.boot.datasource.tenant.TenantDataSourceProvider;
import io.github.atengk.cloud.seata.constant.SeataConstants;
import io.github.atengk.cloud.seata.datasource.SeataAutoProxyExcludePostProcessor;
import io.github.atengk.cloud.seata.datasource.SeataDynamicDataSourcePropertiesCustomizer;
import io.github.atengk.cloud.seata.datasource.UndoLogPreProxyBeanPostProcessor;
import io.github.atengk.cloud.seata.datasource.guard.SeataAwareDynamicDatasourceGuard;
import io.github.atengk.cloud.seata.metrics.SeataMetricsManager;
import io.github.atengk.cloud.seata.properties.SeataProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.AutoConfigureBefore;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;

/**
 * 动态多数据源与 {@code ateng-boot-datasource} 前置桥接自动装配类
 * <p>
 * 刻意与 {@link AtengSeataAutoConfiguration} 拆分为独立自动装配入口，声明严格位于
 * {@code AtengDatasourceAutoConfiguration}、{@code DynamicDataSourceAutoConfiguration} 与
 * {@code SeataDataSourceAutoConfiguration} 之前执行，消除循环装配时序冲突并实现三大前置协同：
 * <ol>
 *     <li>向原生 {@code SeataAutoDataSourceProxyCreator} 强合并动态路由数据源排除名单，彻底杜绝双层代理冲突；</li>
 *     <li>在 {@code DynamicDataSourceAutoConfiguration} 创建物理池前同步激活 Baomidou 原生 {@code seata=true} 与代理模式；</li>
 *     <li>类路径存在 {@code ateng-boot-datasource} 时前置提供 {@link SeataAwareDynamicDatasourceGuard} 替代原生
 *         {@link DynamicDatasourceGuard}，无缝打通读写分离、物理多租户与 Seata 跨库分布式事务合法放行。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
@AutoConfiguration
@AutoConfigureBefore(name = {
        "io.github.atengk.boot.datasource.config.AtengDatasourceAutoConfiguration",
        "com.baomidou.dynamic.datasource.spring.boot.autoconfigure.DynamicDataSourceAutoConfiguration",
        "org.apache.seata.spring.boot.autoconfigure.SeataDataSourceAutoConfiguration"
})
@EnableConfigurationProperties(SeataProperties.class)
@ConditionalOnProperty(prefix = SeataConstants.PROPERTIES_PREFIX, name = "enabled", havingValue = "true", matchIfMissing = true)
public class AtengSeataDatasourceBridgeAutoConfiguration {

    private static final Logger log = LoggerFactory.getLogger(AtengSeataDatasourceBridgeAutoConfiguration.class);

    /**
     * 当显式开启 {@code ateng.cloud.seata.tx.auto-init-undo-log=true} 时，在 Seata 2.5.0 DataSourceProxy
     * 执行 {@code checkUndoLogTableExist()} 前完成物理数据源的 {@code undo_log} 方言自愈建表
     */
    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnProperty(prefix = SeataConstants.PROPERTIES_PREFIX + ".tx", name = "auto-init-undo-log", havingValue = "true")
    public static UndoLogPreProxyBeanPostProcessor undoLogPreProxyBeanPostProcessor(Environment environment) {
        log.debug("前置装配 UndoLogPreProxyBeanPostProcessor (auto-init-undo-log=true)");
        return new UndoLogPreProxyBeanPostProcessor(environment);
    }

    /**
     * Baomidou dynamic-datasource 前置属性定制与双层代理排除配置
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(name = "com.baomidou.dynamic.datasource.DynamicRoutingDataSource")
    @ConditionalOnProperty(prefix = SeataConstants.PROPERTIES_PREFIX + ".dynamic-datasource", name = "enabled", havingValue = "true", matchIfMissing = true)
    static class DynamicDatasourceBridgeConfiguration {

        @Bean(name = "atengSeataDynamicDataSourcePropertiesCustomizer")
        @ConditionalOnMissingBean(SeataDynamicDataSourcePropertiesCustomizer.class)
        @ConditionalOnClass(name = "com.baomidou.dynamic.datasource.spring.boot.autoconfigure.DynamicDataSourcePropertiesCustomizer")
        public SeataDynamicDataSourcePropertiesCustomizer atengSeataDynamicDataSourcePropertiesCustomizer(
                SeataProperties properties) {
            log.debug("前置装配 SeataDynamicDataSourcePropertiesCustomizer 动态数据源属性定制器");
            return new SeataDynamicDataSourcePropertiesCustomizer(properties);
        }

        @Bean
        @ConditionalOnMissingBean
        @ConditionalOnClass(name = "org.apache.seata.spring.boot.autoconfigure.properties.SeataProperties")
        public static SeataAutoProxyExcludePostProcessor seataAutoProxyExcludePostProcessor(
                Environment environment) {
            log.debug("前置装配 SeataAutoProxyExcludePostProcessor 动态路由数据源自动代理排除后置处理器");
            return new SeataAutoProxyExcludePostProcessor(environment);
        }
    }

    /**
     * 协同 {@code ateng-boot-datasource} 切源安全守卫的 Seata 增强桥接配置
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass({DynamicDatasourceGuard.class, DatasourceProperties.class, DynamicRoutingDataSource.class})
    @EnableConfigurationProperties(DatasourceProperties.class)
    @ConditionalOnProperty(prefix = SeataConstants.PROPERTIES_PREFIX + ".dynamic-datasource", name = "guard-enabled", havingValue = "true", matchIfMissing = true)
    static class AtengBootDatasourceGuardBridgeConfiguration {

        @Bean(name = "seataAwareDynamicDatasourceGuard")
        @ConditionalOnMissingBean(DynamicDatasourceGuard.class)
        public DynamicDatasourceGuard seataAwareDynamicDatasourceGuard(
                DatasourceProperties datasourceProperties,
                ObjectProvider<TenantDataSourceProvider> tenantDataSourceProvider,
                ObjectProvider<ReadAfterWriteManager> readAfterWriteManagerProvider,
                ObjectProvider<DynamicRoutingDataSource> routingDataSourceProvider,
                ObjectProvider<SeataMetricsManager> metricsManagerProvider) {
            log.info("装配 SeataAwareDynamicDatasourceGuard 替代原生 DynamicDatasourceGuard（支持 Seata 全局事务跨库放行）");
            return new SeataAwareDynamicDatasourceGuard(
                    datasourceProperties,
                    tenantDataSourceProvider::getIfAvailable,
                    readAfterWriteManagerProvider::getIfAvailable,
                    routingDataSourceProvider::getIfAvailable,
                    metricsManagerProvider::getIfAvailable
            );
        }
    }
}
