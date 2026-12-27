package io.github.atengk.cloud.sentinel.autoconfigure;

import com.alibaba.csp.sentinel.datasource.nacos.NacosDataSource;
import com.alibaba.csp.sentinel.slots.block.BlockException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.atengk.cloud.sentinel.datasource.DefaultNacosDataSourceFactory;
import io.github.atengk.cloud.sentinel.datasource.NacosDataSourceFactory;
import io.github.atengk.cloud.sentinel.datasource.SentinelNacosRuleSubscriber;
import io.github.atengk.cloud.sentinel.metrics.SentinelMetricsManager;
import io.github.atengk.cloud.sentinel.properties.AtengSentinelNacosRuleProperties;
import org.springframework.beans.factory.BeanFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.AutoConfigureAfter;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;
import org.springframework.util.ClassUtils;

/**
 * Sentinel Nacos 规则全家桶受管动态持久化自动装配
 *
 * @author Ateng
 * @since 2026-10-29
 */
@AutoConfiguration
@AutoConfigureAfter(AtengSentinelAutoConfiguration.class)
@ConditionalOnClass({BlockException.class, NacosDataSource.class})
@ConditionalOnProperty(prefix = "ateng.cloud.sentinel.nacos-rules", name = "enabled", havingValue = "true")
@EnableConfigurationProperties(AtengSentinelNacosRuleProperties.class)
public class AtengSentinelNacosRuleAutoConfiguration {

    private static final String NACOS_CONFIG_MANAGER_CLASS = "com.alibaba.cloud.nacos.NacosConfigManager";

    /**
     * 注册受管 Nacos 数据源构造工厂（支持自动复用 Spring 容器内连接一致的 {@code NacosConfigManager}，并支持 SPI / 测试桩无缝覆盖）
     */
    @Bean
    @ConditionalOnMissingBean(NacosDataSourceFactory.class)
    public NacosDataSourceFactory nacosDataSourceFactory(
            AtengSentinelNacosRuleProperties properties,
            Environment environment,
            BeanFactory beanFactory) {
        ObjectProvider<?> nacosConfigManagerProvider = resolveOptionalBeanProvider(beanFactory, NACOS_CONFIG_MANAGER_CLASS);
        return new DefaultNacosDataSourceFactory(properties, environment, nacosConfigManagerProvider);
    }

    /**
     * 注册 Sentinel Nacos 5 大规则全家桶动态订阅与可选双向回写管理器
     */
    @Bean
    @ConditionalOnMissingBean(SentinelNacosRuleSubscriber.class)
    public SentinelNacosRuleSubscriber sentinelNacosRuleSubscriber(
            AtengSentinelNacosRuleProperties properties,
            NacosDataSourceFactory dataSourceFactory,
            ObjectProvider<ObjectMapper> objectMapperProvider,
            ObjectProvider<SentinelMetricsManager> metricsManagerProvider,
            @Value("${spring.application.name:}") String appName,
            Environment environment) {
        SentinelNacosRuleSubscriber subscriber = new SentinelNacosRuleSubscriber(
                properties, dataSourceFactory, objectMapperProvider, appName, environment);
        SentinelMetricsManager metricsManager = metricsManagerProvider.getIfAvailable();
        if (metricsManager != null) {
            subscriber.setFailSafeObserver((ruleType, detail) -> metricsManager.recordNacosFailSafe(ruleType));
        }
        return subscriber;
    }

    private static ObjectProvider<?> resolveOptionalBeanProvider(BeanFactory beanFactory, String className) {
        if (beanFactory == null || !ClassUtils.isPresent(className, AtengSentinelNacosRuleAutoConfiguration.class.getClassLoader())) {
            return null;
        }
        try {
            Class<?> targetType = ClassUtils.forName(className, AtengSentinelNacosRuleAutoConfiguration.class.getClassLoader());
            return beanFactory.getBeanProvider(targetType);
        } catch (ClassNotFoundException | LinkageError ex) {
            return null;
        }
    }
}
