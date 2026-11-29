package io.github.atengk.cloud.dubbo.autoconfigure;

import io.github.atengk.cloud.dubbo.overload.DubboOverloadMetrics;
import io.github.atengk.cloud.dubbo.properties.AtengDubboApplicationProperties;
import io.github.atengk.cloud.dubbo.properties.AtengDubboProperties;
import io.github.atengk.cloud.dubbo.support.DubboNacosCoexistenceDiagnostics;
import io.github.atengk.cloud.dubbo.support.DubboPropertiesHolder;
import io.github.atengk.cloud.dubbo.support.DubboSlowCallMetrics;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.dubbo.common.utils.SerializeSecurityManager;
import org.apache.dubbo.config.AbstractConfig;
import org.apache.dubbo.config.ApplicationConfig;
import org.apache.dubbo.config.ConsumerConfig;
import org.apache.dubbo.config.ProtocolConfig;
import org.apache.dubbo.config.ProviderConfig;
import org.apache.dubbo.config.RegistryConfig;
import org.apache.dubbo.config.spring.context.config.DubboConfigBeanCustomizer;
import org.apache.dubbo.rpc.model.ApplicationModel;
import org.apache.dubbo.rpc.model.FrameworkModel;
import org.apache.dubbo.spring.boot.autoconfigure.DubboAutoConfiguration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.AutoConfigureBefore;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.Ordered;
import org.springframework.core.env.Environment;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;

/**
 * Dubbo 核心通信与治理自动装配
 *
 * @author Ateng
 * @since 2026-10-28
 */
@AutoConfiguration
@AutoConfigureBefore(DubboAutoConfiguration.class)
@ConditionalOnClass(AbstractConfig.class)
@EnableConfigurationProperties(AtengDubboProperties.class)
@ConditionalOnProperty(prefix = "ateng.cloud.dubbo", name = "enabled", havingValue = "true", matchIfMissing = true)
public class AtengDubboAutoConfiguration {

    private static final Logger log = LoggerFactory.getLogger(AtengDubboAutoConfiguration.class);

    /**
     * 框架基础包前缀，反序列化安全检查强制允许基线
     */
    private static final String FRAMEWORK_ALLOW_PACKAGE = "io.github.atengk.";

    public AtengDubboAutoConfiguration(AtengDubboProperties properties) {
        DubboPropertiesHolder.set(properties);
    }

    /**
     * 注册 Dubbo 配置对象定制器，为 Consumer、Provider、Protocol、Application 与 Registry 注入生产安全基线默认值
     *
     * @param properties          Dubbo 配置属性
     * @param environmentProvider Spring 环境提供者（用于对齐原生 {@code dubbo.*} 显式配置）
     * @return AtengDubboConfigBeanCustomizer 实例
     */
    @Bean
    @ConditionalOnMissingBean(AtengDubboConfigBeanCustomizer.class)
    public AtengDubboConfigBeanCustomizer atengDubboConfigBeanCustomizer(
            AtengDubboProperties properties,
            ObjectProvider<Environment> environmentProvider) {
        return new AtengDubboConfigBeanCustomizer(properties, environmentProvider.getIfAvailable());
    }

    /**
     * 框架定制的 Dubbo 配置对象定制器实现
     */
    public static class AtengDubboConfigBeanCustomizer implements DubboConfigBeanCustomizer, Ordered {

        private final AtengDubboProperties properties;
        private final Environment environment;

        public AtengDubboConfigBeanCustomizer(AtengDubboProperties properties) {
            this(properties, null);
        }

        public AtengDubboConfigBeanCustomizer(AtengDubboProperties properties, @Nullable Environment environment) {
            this.properties = properties;
            this.environment = environment;
        }

        @Override
        public void customize(String beanName, AbstractConfig dubboConfig) {
            if (dubboConfig instanceof ConsumerConfig consumerConfig) {
                if (consumerConfig.getRetries() == null) {
                    consumerConfig.setRetries(properties.getRetries());
                }
                if (consumerConfig.getTimeout() == null) {
                    consumerConfig.setTimeout((int) properties.getTimeout().toMillis());
                }
            } else if (dubboConfig instanceof ProviderConfig providerConfig) {
                if (providerConfig.getRetries() == null) {
                    providerConfig.setRetries(properties.getRetries());
                }
                if (providerConfig.getTimeout() == null) {
                    providerConfig.setTimeout((int) properties.getTimeout().toMillis());
                }
                if (providerConfig.getPayload() == null && properties.getPayload() != null) {
                    providerConfig.setPayload((int) properties.getPayload().toBytes());
                }
                if (providerConfig.getValidation() == null && properties.getValidation() != null && properties.getValidation().isEnabled()) {
                    providerConfig.setValidation("true");
                }
                var overloadProps = properties.getOverload();
                if (overloadProps != null && overloadProps.isEnabled()) {
                    if (providerConfig.getThreadpool() == null) {
                        providerConfig.setThreadpool("overload");
                    }
                    if ("overload".equalsIgnoreCase(providerConfig.getThreadpool())) {
                        if (providerConfig.getThreads() == null && overloadProps.getThreads() != null) {
                            if (overloadProps.getThreads() > 0) {
                                providerConfig.setThreads(overloadProps.getThreads());
                            } else {
                                log.warn("[DUBBO] 忽略非法的过载保护线程池大小配置 threads={}，有效值必须大于 0", overloadProps.getThreads());
                            }
                        }
                        if (providerConfig.getQueues() == null && overloadProps.getQueues() != null) {
                            if (overloadProps.getQueues() >= 0) {
                                providerConfig.setQueues(overloadProps.getQueues());
                            } else {
                                log.warn("[DUBBO] 忽略非法的过载保护线程池队列配置 queues={}，有效值不能小于 0", overloadProps.getQueues());
                            }
                        }
                    }
                }
            } else if (dubboConfig instanceof ProtocolConfig protocolConfig) {
                var protocolProps = properties.getProtocol();
                if (protocolConfig.getName() == null && protocolProps != null) {
                    protocolConfig.setName(protocolProps.getName());
                }
                if (protocolConfig.getPort() == null && protocolProps != null) {
                    protocolConfig.setPort(protocolProps.getPort());
                }
                if (protocolConfig.getSerialization() == null && protocolProps != null) {
                    protocolConfig.setSerialization(protocolProps.getSerialization());
                }
                if (protocolConfig.getPayload() == null && properties.getPayload() != null) {
                    protocolConfig.setPayload((int) properties.getPayload().toBytes());
                }
            } else if (dubboConfig instanceof ApplicationConfig applicationConfig) {
                var appProps = properties != null ? properties.getApplication() : null;
                if (!StringUtils.hasText(applicationConfig.getRegisterMode())) {
                    String resolvedMode = resolveRegisterMode(appProps);
                    if (StringUtils.hasText(resolvedMode)) {
                        applicationConfig.setRegisterMode(resolvedMode);
                    }
                }
                if (!StringUtils.hasText(applicationConfig.getProtocol())) {
                    String resolvedProtocol = resolveProtocolName();
                    if (StringUtils.hasText(resolvedProtocol)) {
                        applicationConfig.setProtocol(resolvedProtocol);
                    }
                }
                if (appProps != null && applicationConfig.getShutwait() == null && appProps.getShutWait() != null) {
                    applicationConfig.setShutwait(String.valueOf(appProps.getShutWait().toMillis()));
                }
            } else if (dubboConfig instanceof RegistryConfig registryConfig) {
                if (!StringUtils.hasText(registryConfig.getRegisterMode())) {
                    var appProps = properties != null ? properties.getApplication() : null;
                    String resolvedMode = resolveRegisterMode(appProps);
                    if (StringUtils.hasText(resolvedMode)) {
                        registryConfig.setRegisterMode(resolvedMode);
                    }
                }
            }
        }

        @Nullable
        private String resolveRegisterMode(@Nullable AtengDubboApplicationProperties appProps) {
            if (environment != null) {
                String nativeMode = environment.getProperty("dubbo.application.register-mode");
                if (StringUtils.hasText(nativeMode)) {
                    return nativeMode.trim();
                }
            }
            if (appProps != null && StringUtils.hasText(appProps.getRegisterMode())) {
                return appProps.getRegisterMode().trim();
            }
            return null;
        }

        @Nullable
        private String resolveProtocolName() {
            if (environment != null) {
                String nativeProtocol = environment.getProperty("dubbo.protocol.name");
                if (StringUtils.hasText(nativeProtocol)) {
                    return nativeProtocol.trim();
                }
            }
            if (properties != null && properties.getProtocol() != null
                    && StringUtils.hasText(properties.getProtocol().getName())) {
                return properties.getProtocol().getName().trim();
            }
            return null;
        }

        @Override
        public int getOrder() {
            // 最低优先级，确保用户在 YAML 或 Bean 中显式声明的参数绝对生效
            return Ordered.LOWEST_PRECEDENCE;
        }
    }

    /**
     * 注册 Dubbo 服务端线程池指标采集器，自动将 Dubbo 线程池状态与过载拒绝指标绑定至 Micrometer
     *
     * @return DubboOverloadMetrics 实例
     */
    @Bean
    @ConditionalOnClass(MeterRegistry.class)
    @ConditionalOnMissingBean
    @ConditionalOnProperty(prefix = "ateng.cloud.dubbo.overload", name = "metrics-enabled", havingValue = "true", matchIfMissing = true)
    public DubboOverloadMetrics dubboOverloadMetrics() {
        return new DubboOverloadMetrics();
    }

    /**
     * Dubbo RPC 慢调用 Micrometer 指标装配（按 {@link MeterRegistry} 类存在性与配置开关条件激活）
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(MeterRegistry.class)
    static class SlowCallMetricsConfiguration {

        @Bean
        @ConditionalOnMissingBean
        @ConditionalOnProperty(prefix = "ateng.cloud.dubbo.slow-call", name = "enabled", havingValue = "true", matchIfMissing = true)
        public DubboSlowCallMetrics dubboSlowCallMetrics() {
            return new DubboSlowCallMetrics();
        }

        @Bean
        @ConditionalOnMissingBean(name = "atengDubboSlowCallMetricsInitializer")
        public SmartInitializingSingleton atengDubboSlowCallMetricsInitializer(
                ObjectProvider<DubboSlowCallMetrics> slowCallMetricsProvider,
                ObjectProvider<MeterRegistry> meterRegistryProvider) {
            return () -> {
                DubboSlowCallMetrics metrics = slowCallMetricsProvider.getIfAvailable();
                MeterRegistry registry = meterRegistryProvider.getIfAvailable();
                if (metrics != null && registry != null) {
                    metrics.bindTo(registry);
                }
            };
        }
    }

    /**
     * 在容器单例装配完成后，确保 Dubbo 核心应用与通信层配置对齐生产级基线
     *
     * @param properties Dubbo 配置属性
     * @return SmartInitializingSingleton 实例
     */
    @Bean
    @ConditionalOnMissingBean(name = "atengDubboApplicationConfigCustomizer")
    public SmartInitializingSingleton atengDubboApplicationConfigCustomizer(AtengDubboProperties properties) {
        return () -> {
            applyBaselineToApplicationModel(properties);
            applySerializeSecurityAllowlist(properties);
        };
    }

    /**
     * 注册 Dubbo 与 Spring Cloud Nacos Discovery 同名共存启动诊断防线
     *
     * @param properties                Dubbo 配置属性
     * @param environmentProvider       Spring 环境提供者
     * @param applicationConfigProvider Dubbo 应用配置提供者
     * @param registryConfigProvider    Dubbo 注册中心配置提供者
     * @return DubboNacosCoexistenceDiagnostics 实例
     */
    @Bean
    @ConditionalOnMissingBean(DubboNacosCoexistenceDiagnostics.class)
    public DubboNacosCoexistenceDiagnostics dubboNacosCoexistenceDiagnostics(
            AtengDubboProperties properties,
            ObjectProvider<Environment> environmentProvider,
            ObjectProvider<ApplicationConfig> applicationConfigProvider,
            ObjectProvider<RegistryConfig> registryConfigProvider) {
        return new DubboNacosCoexistenceDiagnostics(
                properties,
                environmentProvider.getIfAvailable(),
                applicationConfigProvider,
                registryConfigProvider
        );
    }

    /**
     * 向 Dubbo 3 SerializeSecurityManager 注册框架基准与用户自定义反序列化白名单包
     *
     * @param properties Dubbo 配置属性
     */
    public static void applySerializeSecurityAllowlist(AtengDubboProperties properties) {
        try {
            SerializeSecurityManager securityManager = FrameworkModel.defaultModel()
                    .getBeanFactory()
                    .getBean(SerializeSecurityManager.class);
            if (securityManager != null) {
                // 1. 强制注册框架基线白名单包
                securityManager.addToAllowed(FRAMEWORK_ALLOW_PACKAGE);
                log.debug("[DUBBO-SECURITY] 注册框架基准反序列化白名单包: {}", FRAMEWORK_ALLOW_PACKAGE);

                // 2. 合并注册用户配置的业务白名单包
                if (properties != null && properties.getSecurity() != null
                        && properties.getSecurity().getSerialize() != null) {
                    var allowPackages = properties.getSecurity().getSerialize().getAllowPackages();
                    if (allowPackages != null) {
                        for (String pkg : allowPackages) {
                            if (StringUtils.hasText(pkg)) {
                                String trimmed = pkg.trim();
                                securityManager.addToAllowed(trimmed);
                                log.debug("[DUBBO-SECURITY] 动态注册自定义反序列化白名单包: {}", trimmed);
                            }
                        }
                    }
                }
            }
        } catch (Throwable t) {
            log.warn("[DUBBO-SECURITY] 注册反序列化安全白名单包时发生异常: {}", t.getMessage(), t);
        }
    }

    private void applyBaselineToApplicationModel(AtengDubboProperties properties) {
        try {
            var appProps = properties.getApplication();
            if (appProps != null && appProps.getShutWait() != null) {
                ApplicationModel.defaultModel()
                        .getApplicationConfigManager()
                        .getApplication()
                        .ifPresent(appConfig -> {
                            if (appConfig.getShutwait() == null) {
                                appConfig.setShutwait(String.valueOf(appProps.getShutWait().toMillis()));
                            }
                        });
            }
            if (properties.getPayload() != null) {
                int payloadBytes = (int) properties.getPayload().toBytes();
                ApplicationModel.defaultModel()
                        .getApplicationConfigManager()
                        .getDefaultProtocols()
                        .forEach(protocolConfig -> {
                            if (protocolConfig.getPayload() == null) {
                                protocolConfig.setPayload(payloadBytes);
                            }
                        });
                ApplicationModel.defaultModel()
                        .getDefaultModule()
                        .getConfigManager()
                        .getProviders()
                        .forEach(providerConfig -> {
                            if (providerConfig.getPayload() == null) {
                                providerConfig.setPayload(payloadBytes);
                            }
                        });
            }
        } catch (Exception ex) {
            log.debug("[DUBBO] 检查 Dubbo 运行时基线配置时捕获非关键异常，已安全跳过: {}", ex.getMessage());
        }
    }
}
