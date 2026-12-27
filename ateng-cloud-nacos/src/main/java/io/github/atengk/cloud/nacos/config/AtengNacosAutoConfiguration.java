package io.github.atengk.cloud.nacos.config;

import com.alibaba.cloud.nacos.NacosConfigAutoConfiguration;
import com.alibaba.cloud.nacos.NacosConfigManager;
import com.alibaba.cloud.nacos.NacosDiscoveryProperties;
import com.alibaba.cloud.nacos.NacosServiceManager;
import com.alibaba.cloud.nacos.discovery.NacosDiscoveryAutoConfiguration;
import com.alibaba.cloud.nacos.registry.NacosRegistrationCustomizer;
import io.github.atengk.cloud.nacos.actuator.NacosServiceEndpoint;
import io.github.atengk.cloud.nacos.event.NacosConnectionManager;
import io.github.atengk.cloud.nacos.filter.ZoneAffinityInstanceFilter;
import io.github.atengk.cloud.nacos.guard.SingletonImmutabilityGuard;
import io.github.atengk.cloud.nacos.health.NacosHealthChecker;
import io.github.atengk.cloud.nacos.health.NacosHealthIndicator;
import io.github.atengk.cloud.nacos.lifecycle.NacosGracefulShutdownLifecycle;
import io.github.atengk.cloud.nacos.lifecycle.NacosLifecycleStateMachine;
import io.github.atengk.cloud.nacos.mask.ConfigMasker;
import io.github.atengk.cloud.nacos.metadata.DefaultNacosMetadataProvider;
import io.github.atengk.cloud.nacos.metadata.NacosMetadataProvider;
import io.github.atengk.cloud.nacos.metrics.NacosMetricsManager;
import io.github.atengk.cloud.nacos.network.NacosNetworkAddressDetector;
import io.github.atengk.cloud.nacos.properties.AtengNacosProperties;
import io.github.atengk.cloud.nacos.refresh.NacosConfigRefreshEngine;
import io.github.atengk.cloud.nacos.spi.DefaultNacosMetadataCustomizer;
import io.github.atengk.cloud.nacos.spi.NacosConfigChangeListener;
import io.github.atengk.cloud.nacos.spi.NacosMetadataCustomizer;
import io.github.atengk.cloud.nacos.template.NacosTemplate;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.actuate.endpoint.annotation.Endpoint;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.cloud.client.serviceregistry.AbstractAutoServiceRegistration;
import org.springframework.cloud.context.properties.ConfigurationPropertiesRebinder;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import org.springframework.util.unit.DataSize;

import java.util.Collections;
import java.util.List;
import java.util.concurrent.Executor;

/**
 * Nacos 服务注册与配置中心基础设施自动装配入口
 *
 * <p>负责装配智能网卡侦测器、多维实例元数据提供者、注册元数据定制器、
 * 属性后置处理器、双阶段优雅下线生命周期及 Actuator 专属运维端点。</p>
 *
 * @author Ateng
 * @since 2026-10-27
 */
@AutoConfiguration(after = {NacosDiscoveryAutoConfiguration.class, NacosConfigAutoConfiguration.class})
@EnableConfigurationProperties(AtengNacosProperties.class)
@ConditionalOnClass(NacosDiscoveryProperties.class)
@ConditionalOnProperty(prefix = "ateng.cloud.nacos", name = "enabled", havingValue = "true", matchIfMissing = true)
public class AtengNacosAutoConfiguration {

    private static final Logger log = LoggerFactory.getLogger(AtengNacosAutoConfiguration.class);

    public AtengNacosAutoConfiguration(AtengNacosProperties properties) {
        if (properties != null && properties.getConfig() != null) {
            ConfigMasker.setCustomSensitiveKeys(properties.getConfig().getSensitiveKeys());
        }
        log.info("ateng-cloud Nacos infrastructure autoconfiguration activated.");
    }

    /**
     * 网卡智能侦测与精准 IP 选择器
     */
    @Bean
    @ConditionalOnMissingBean
    public NacosNetworkAddressDetector nacosNetworkAddressDetector() {
        return new NacosNetworkAddressDetector();
    }

    /**
     * 默认实例元数据定制器 SPI 保底实现
     */
    @Bean
    @ConditionalOnMissingBean
    public DefaultNacosMetadataCustomizer defaultNacosMetadataCustomizer(AtengNacosProperties properties) {
        return new DefaultNacosMetadataCustomizer(properties);
    }

    /**
     * 多维实例元数据提供者
     */
    @Bean
    @ConditionalOnMissingBean
    public NacosMetadataProvider nacosMetadataProvider(AtengNacosProperties properties,
                                                       Environment environment,
                                                       ObjectProvider<List<NacosMetadataCustomizer>> customizersProvider) {
        List<NacosMetadataCustomizer> customizers = customizersProvider.getIfAvailable();
        return new DefaultNacosMetadataProvider(properties, environment, customizers != null ? customizers : Collections.emptyList());
    }

    /**
     * NacosDiscoveryProperties 属性后置处理器，负责在实例注册前注入 IP 与基础元数据
     */
    @Bean
    @ConditionalOnClass(NacosDiscoveryProperties.class)
    @ConditionalOnMissingBean
    public static NacosDiscoveryPropertiesPostProcessor nacosDiscoveryPropertiesPostProcessor(
            ObjectProvider<AtengNacosProperties> propertiesProvider,
            ObjectProvider<NacosNetworkAddressDetector> networkAddressDetectorProvider,
            ObjectProvider<NacosMetadataProvider> metadataProvider,
            ObjectProvider<Environment> environmentProvider) {
        return new NacosDiscoveryPropertiesPostProcessor(propertiesProvider, networkAddressDetectorProvider, metadataProvider, environmentProvider);
    }

    /**
     * 实例注册定制器，在 NacosRegistration 初始化时填充元数据
     */
    @Bean
    @ConditionalOnClass(NacosRegistrationCustomizer.class)
    @ConditionalOnMissingBean
    public NacosRegistrationCustomizer atengNacosRegistrationCustomizer(NacosMetadataProvider metadataProvider) {
        return registration -> {
            log.debug("Injecting ateng-cloud instance metadata into NacosRegistration for service '{}'", registration.getServiceId());
            metadataProvider.populateMetadata(registration.getMetadata());
        };
    }

    /**
     * Nacos 实例生命周期状态机
     */
    @Bean
    @ConditionalOnMissingBean
    @SuppressWarnings("rawtypes")
    public NacosLifecycleStateMachine nacosLifecycleStateMachine(
            AtengNacosProperties properties,
            ApplicationEventPublisher eventPublisher,
            ObjectProvider<AbstractAutoServiceRegistration> autoRegistrationProvider) {
        return new NacosLifecycleStateMachine(properties, eventPublisher, autoRegistrationProvider);
    }

    /**
     * Nacos 优雅下线最高优先级生命周期钩子
     */
    @Bean
    @ConditionalOnMissingBean
    public NacosGracefulShutdownLifecycle nacosGracefulShutdownLifecycle(NacosLifecycleStateMachine stateMachine) {
        return new NacosGracefulShutdownLifecycle(stateMachine);
    }

    /**
     * Nacos 多格式强类型配置解析、安全护栏与双向序列化引擎
     */
    @Bean
    @ConditionalOnMissingBean
    public NacosConfigParser nacosConfigParser(AtengNacosProperties properties) {
        if (properties != null && properties.getConfig() != null) {
            DataSize maxContentSize = properties.getConfig().getMaxContentSize();
            if (maxContentSize != null && maxContentSize.toBytes() > 0) {
                return new NacosConfigParser(maxContentSize);
            }
        }
        return new NacosConfigParser();
    }

    /**
     * Actuator 专属运维与生命周期端点 (/actuator/nacosService)
     */
    @Bean
    @ConditionalOnClass(Endpoint.class)
    @ConditionalOnProperty(prefix = "ateng.cloud.nacos.endpoint", name = "enabled", havingValue = "true", matchIfMissing = true)
    @ConditionalOnMissingBean
    public NacosServiceEndpoint nacosServiceEndpoint(NacosLifecycleStateMachine stateMachine,
                                                     NacosMetadataProvider metadataProvider,
                                                     AtengNacosProperties properties,
                                                     Environment environment,
                                                     ObjectProvider<NacosConfigRefreshEngine> refreshEngineProvider,
                                                     ObjectProvider<NacosConnectionManager> connectionManagerProvider,
                                                     ObjectProvider<NacosMetricsManager> metricsManagerProvider,
                                                     ObjectProvider<NacosHealthChecker> healthCheckerProvider,
                                                     ObjectProvider<NacosTemplate> nacosTemplateProvider) {
        return new NacosServiceEndpoint(stateMachine, metadataProvider, properties, environment,
                refreshEngineProvider.getIfAvailable(), connectionManagerProvider, metricsManagerProvider,
                healthCheckerProvider, nacosTemplateProvider);
    }

    /**
     * Spring Boot Actuator 健康探针独立条件装配配置（隔离开关与可选 Actuator 依赖，杜绝无 Actuator 场景下 ClassLoader 异常）
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(HealthIndicator.class)
    @ConditionalOnProperty(prefix = "ateng.cloud.nacos.health", name = "indicator-enabled", havingValue = "true", matchIfMissing = true)
    static class NacosHealthIndicatorConfiguration {

        @Bean
        @ConditionalOnMissingBean
        public NacosHealthIndicator nacosHealthIndicator(
                AtengNacosProperties properties,
                Environment environment,
                ObjectProvider<NacosLifecycleStateMachine> stateMachineProvider,
                ObjectProvider<NacosHealthChecker> healthCheckerProvider,
                ObjectProvider<NacosMetricsManager> metricsManagerProvider,
                ObjectProvider<NacosMetadataProvider> metadataProvider,
                ObjectProvider<NacosTemplate> nacosTemplateProvider) {
            return new NacosHealthIndicator(properties, environment, stateMachineProvider,
                    healthCheckerProvider, metricsManagerProvider, metadataProvider, nacosTemplateProvider);
        }
    }

    /**
     * 同机房 (Zone) 就近亲和过滤器
     */
    @Bean
    @ConditionalOnMissingBean
    public ZoneAffinityInstanceFilter zoneAffinityInstanceFilter() {
        return new ZoneAffinityInstanceFilter();
    }

    /**
     * Nacos 编程式订阅回调受管线程池（卸载 Nacos SDK 通知线程，杜绝慢回调阻塞长轮询与 gRPC 心跳）
     */
    @Bean(name = "nacosSubscriptionExecutor")
    @ConditionalOnMissingBean(name = "nacosSubscriptionExecutor")
    public ThreadPoolTaskExecutor nacosSubscriptionExecutor() {
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        executor.setCorePoolSize(2);
        executor.setMaxPoolSize(8);
        executor.setQueueCapacity(256);
        executor.setKeepAliveSeconds(60);
        executor.setAllowCoreThreadTimeOut(true);
        executor.setDaemon(true);
        executor.setThreadNamePrefix("ateng-nacos-sub-");
        executor.setWaitForTasksToCompleteOnShutdown(false);
        // 交由 Spring 容器生命周期回调 afterPropertiesSet() 统一初始化并在停机时自动 shutdown，避免二次初始化泄露首个底层线程池
        return executor;
    }

    /**
     * Nacos 统一运维抽象门面
     */
    @Bean
    @ConditionalOnMissingBean
    public NacosTemplate nacosTemplate(ObjectProvider<NacosServiceManager> serviceManagerProvider,
                                       ObjectProvider<NacosDiscoveryProperties> discoveryPropertiesProvider,
                                       ObjectProvider<NacosConfigManager> configManagerProvider,
                                       ObjectProvider<NacosConfigRefreshEngine> refreshEngineProvider,
                                       AtengNacosProperties properties,
                                       NacosMetadataProvider metadataProvider,
                                       ObjectProvider<NacosLifecycleStateMachine> stateMachineProvider,
                                       ZoneAffinityInstanceFilter zoneAffinityFilter,
                                       NacosConfigParser configParser,
                                       ObjectProvider<NacosConnectionManager> connectionManagerProvider,
                                       ObjectProvider<NacosMetricsManager> metricsManagerProvider,
                                       ApplicationEventPublisher eventPublisher,
                                       Environment environment,
                                       @Qualifier("nacosSubscriptionExecutor") ObjectProvider<Executor> subscriptionExecutorProvider) {
        return new NacosTemplate(serviceManagerProvider, discoveryPropertiesProvider, configManagerProvider,
                refreshEngineProvider, properties, metadataProvider, stateMachineProvider, zoneAffinityFilter,
                configParser, connectionManagerProvider, metricsManagerProvider, eventPublisher, environment,
                subscriptionExecutorProvider.getIfAvailable());
    }

    /**
     * Nacos 全景健康就绪诊断器与深水区安全防线
     */
    @Bean
    @ConditionalOnMissingBean
    public NacosHealthChecker nacosHealthChecker(
            AtengNacosProperties properties,
            Environment environment,
            ObjectProvider<NacosConfigManager> configManagerProvider,
            ObjectProvider<NacosMetadataProvider> metadataProvider,
            ObjectProvider<NacosTemplate> nacosTemplateProvider,
            ObjectProvider<NacosMetricsManager> metricsManagerProvider,
            ObjectProvider<NacosNetworkAddressDetector> networkAddressDetectorProvider,
            ObjectProvider<NacosDiscoveryProperties> discoveryPropertiesProvider) {
        return new NacosHealthChecker(properties, environment, configManagerProvider, metadataProvider,
                nacosTemplateProvider, metricsManagerProvider, networkAddressDetectorProvider, discoveryPropertiesProvider);
    }

    /**
     * Nacos Micrometer 全维监控标尺管理器
     */
    @Bean
    @ConditionalOnClass(MeterRegistry.class)
    @ConditionalOnProperty(prefix = "ateng.cloud.nacos.metrics", name = "enabled", havingValue = "true", matchIfMissing = true)
    @ConditionalOnMissingBean
    public NacosMetricsManager nacosMetricsManager(
            ObjectProvider<MeterRegistry> meterRegistryProvider,
            ObjectProvider<NacosTemplate> nacosTemplateProvider,
            ObjectProvider<NacosLifecycleStateMachine> stateMachineProvider,
            Environment environment,
            ObjectProvider<NacosMetadataProvider> metadataProvider,
            AtengNacosProperties properties) {
        return new NacosMetricsManager(meterRegistryProvider.getIfAvailable(), nacosTemplateProvider,
                stateMachineProvider, environment, metadataProvider, properties);
    }

    /**
     * Nacos 安全配置热更核心引擎
     */
    @Bean
    @ConditionalOnMissingBean
    public NacosConfigRefreshEngine nacosConfigRefreshEngine(
            Environment environment,
            ApplicationEventPublisher eventPublisher,
            ObjectProvider<List<NacosConfigChangeListener>> listenersProvider,
            ObjectProvider<ConfigurationPropertiesRebinder> rebinderProvider,
            AtengNacosProperties properties,
            ObjectProvider<NacosMetricsManager> metricsManagerProvider) {
        return new NacosConfigRefreshEngine(environment, eventPublisher, listenersProvider, rebinderProvider, properties, metricsManagerProvider);
    }

    /**
     * 业务单例不可变性架构守卫 (Bean Immutability Guard)
     */
    @Bean
    @ConditionalOnMissingBean
    public static SingletonImmutabilityGuard singletonImmutabilityGuard(Environment environment) {
        return new SingletonImmutabilityGuard(environment);
    }

    /**
     * Nacos gRPC 长连接通信韧性事件总线与生命周期管理器
     */
    @Bean
    @ConditionalOnMissingBean
    public NacosConnectionManager nacosConnectionManager(
            ApplicationEventPublisher eventPublisher,
            ObjectProvider<NacosMetricsManager> metricsManagerProvider) {
        return new NacosConnectionManager(eventPublisher, metricsManagerProvider);
    }
}
