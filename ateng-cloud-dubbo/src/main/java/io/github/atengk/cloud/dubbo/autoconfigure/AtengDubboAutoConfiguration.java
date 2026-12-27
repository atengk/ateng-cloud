package io.github.atengk.cloud.dubbo.autoconfigure;

import io.github.atengk.cloud.dubbo.metrics.DubboMetricsManager;
import io.github.atengk.cloud.dubbo.overload.DubboOverloadMetrics;
import io.github.atengk.cloud.dubbo.overload.DubboVirtualOverloadThreadPool;
import io.github.atengk.cloud.dubbo.properties.AtengDubboApplicationProperties;
import io.github.atengk.cloud.dubbo.properties.AtengDubboProperties;
import io.github.atengk.cloud.dubbo.properties.AtengDubboSerializeProperties;
import io.github.atengk.cloud.dubbo.spi.DubboSameTokenProvider;
import io.github.atengk.cloud.dubbo.spi.SaTokenDubboSameTokenProvider;
import io.github.atengk.cloud.dubbo.support.DubboNacosCoexistenceDiagnostics;
import io.github.atengk.cloud.dubbo.support.DubboPropertiesHolder;
import io.github.atengk.cloud.dubbo.support.DubboSlowCallMetrics;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.dubbo.common.utils.SerializeCheckStatus;
import org.apache.dubbo.common.utils.SerializeSecurityManager;
import org.apache.dubbo.config.AbstractConfig;
import org.apache.dubbo.config.ApplicationConfig;
import org.apache.dubbo.config.ConsumerConfig;
import org.apache.dubbo.config.ProtocolConfig;
import org.apache.dubbo.config.ProviderConfig;
import org.apache.dubbo.config.ReferenceConfigBase;
import org.apache.dubbo.config.RegistryConfig;
import org.apache.dubbo.config.spring.context.config.DubboConfigBeanCustomizer;
import org.apache.dubbo.rpc.model.ApplicationModel;
import org.apache.dubbo.rpc.model.FrameworkModel;
import org.apache.dubbo.rpc.model.ModuleModel;
import org.apache.dubbo.spring.boot.autoconfigure.DubboAutoConfiguration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.AutoConfigureBefore;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.ApplicationListener;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.Ordered;
import org.springframework.core.env.Environment;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;

import java.time.Duration;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Dubbo 核心通信与治理自动装配
 * <p>
 * 负责：
 * 1. 启动期强类型配置 Fail-Fast 边界防卫与全局重试风险警示；
 * 2. 通过最低优先级 {@link AtengDubboConfigBeanCustomizer} 为 Consumer/Provider/Protocol/Application/Registry
 *    注入生产安全基线（多协议端口隔离、单引擎 Jakarta 校验不注入原生 validation=true、过载/虚拟线程池、Provider 标签、QoS 关停与序列化安全开关）；
 * 3. 装配 {@link DubboSameTokenProvider} 零信任 SPI 默认实现、{@link DubboMetricsManager} 全维度指标中心及
 *    {@link ApplicationReadyEvent} 线程池延迟补绑与 {@code @DubboReference(retries > 0)} 审计；
 * 4. 向 Dubbo 3 {@link SerializeSecurityManager} 注册规范化尾随点的白名单、黑名单与检查级别。
 * </p>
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

    private static final Set<String> VALID_REGISTER_MODES = Set.of("instance", "interface", "all");
    private static final Set<String> VALID_SERIALIZE_CHECK_STATUSES = Set.of("STRICT", "WARN", "DISABLE");

    /**
     * 向后兼容单参构造器（供离线单测直接实例化）
     *
     * @param properties Dubbo 配置属性
     */
    public AtengDubboAutoConfiguration(AtengDubboProperties properties) {
        this(properties, null);
    }

    @Autowired
    public AtengDubboAutoConfiguration(AtengDubboProperties properties,
                                       @Nullable ObjectProvider<Environment> environmentProvider) {
        validateProperties(properties);
        DubboPropertiesHolder.set(properties);
        if (environmentProvider != null) {
            Environment env = environmentProvider.getIfAvailable();
            if (env != null) {
                DubboPropertiesHolder.setEnvironment(env);
            }
        }
    }

    /**
     * 启动期强类型配置边界 Fail-Fast 校验，杜绝 int 溢出或非法通信参数潜伏至运行期
     *
     * @param properties Dubbo 配置属性
     */
    public static void validateProperties(@Nullable AtengDubboProperties properties) {
        if (properties == null) {
            return;
        }
        Duration timeout = properties.getTimeout();
        if (timeout != null) {
            long timeoutMs = timeout.toMillis();
            if (timeoutMs <= 0 || timeoutMs > Integer.MAX_VALUE) {
                throw new IllegalArgumentException(
                        "非法配置 ateng.cloud.dubbo.timeout=" + timeout + "：超时时间必须在 (0ms, " + Integer.MAX_VALUE + "ms] 范围内");
            }
        }
        Integer retries = properties.getRetries();
        if (retries != null) {
            if (retries < 0) {
                throw new IllegalArgumentException("非法配置 ateng.cloud.dubbo.retries=" + retries + "：重试次数不能小于 0");
            }
            if (retries > 0) {
                log.warn("[DUBBO-GOVERNANCE] 检测到全局重试次数 ateng.cloud.dubbo.retries={} > 0。"
                        + "依据 ADR-0005 写接口防雪崩铁律，非幂等写 RPC 严禁开启自动重试，建议保持全局 retries=0 并仅在幂等读方法按需显式声明。", retries);
            }
        }
        if (properties.getPayload() != null) {
            long payloadBytes = properties.getPayload().toBytes();
            if (payloadBytes <= 0 || payloadBytes > Integer.MAX_VALUE) {
                throw new IllegalArgumentException(
                        "非法配置 ateng.cloud.dubbo.payload=" + properties.getPayload() + "：报文载荷上限必须在 (0B, " + Integer.MAX_VALUE + "B] 范围内");
            }
        }
        if (properties.getProtocol() != null && properties.getProtocol().getPort() != null) {
            int port = properties.getProtocol().getPort();
            if (port != -1 && (port < 0 || port > 65535)) {
                throw new IllegalArgumentException(
                        "非法配置 ateng.cloud.dubbo.protocol.port=" + port + "：有效范围必须为 -1（随机分配）或 0~65535");
            }
        }
        if (properties.getApplication() != null) {
            String registerMode = properties.getApplication().getRegisterMode();
            if (StringUtils.hasText(registerMode)
                    && !VALID_REGISTER_MODES.contains(registerMode.trim().toLowerCase(Locale.ROOT))) {
                throw new IllegalArgumentException(
                        "非法配置 ateng.cloud.dubbo.application.register-mode=" + registerMode + "：仅允许 instance / interface / all");
            }
            Duration shutWait = properties.getApplication().getShutWait();
            if (shutWait != null && shutWait.toMillis() < 0) {
                throw new IllegalArgumentException(
                        "非法配置 ateng.cloud.dubbo.application.shut-wait=" + shutWait + "：优雅停机等待时长不能小于 0");
            }
        }
        if (properties.getValidation() != null && properties.getValidation().getMaxContainerElements() < 0) {
            throw new IllegalArgumentException(
                    "非法配置 ateng.cloud.dubbo.validation.max-container-elements="
                            + properties.getValidation().getMaxContainerElements() + "：有效值不能小于 0");
        }
        if (properties.getOverload() != null && properties.getOverload().getVirtualMaxConcurrency() != null
                && properties.getOverload().getVirtualMaxConcurrency() <= 0) {
            throw new IllegalArgumentException(
                    "非法配置 ateng.cloud.dubbo.overload.virtual-max-concurrency="
                            + properties.getOverload().getVirtualMaxConcurrency() + "：有效值必须大于 0");
        }
        if (properties.getSecurity() != null && properties.getSecurity().getSerialize() != null) {
            AtengDubboSerializeProperties serialize = properties.getSecurity().getSerialize();
            if (StringUtils.hasText(serialize.getCheckStatus())
                    && !VALID_SERIALIZE_CHECK_STATUSES.contains(serialize.getCheckStatus().trim().toUpperCase(Locale.ROOT))) {
                throw new IllegalArgumentException(
                        "非法配置 ateng.cloud.dubbo.security.serialize.check-status=" + serialize.getCheckStatus()
                                + "：仅允许 STRICT / WARN / DISABLE");
            }
            if (serialize.getTrustSerializeClassLevel() != null && serialize.getTrustSerializeClassLevel() < 0) {
                throw new IllegalArgumentException(
                        "非法配置 ateng.cloud.dubbo.security.serialize.trust-serialize-class-level="
                                + serialize.getTrustSerializeClassLevel() + "：有效值不能小于 0");
            }
        }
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
        @Nullable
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
                if (consumerConfig.getTimeout() == null && properties.getTimeout() != null) {
                    consumerConfig.setTimeout((int) properties.getTimeout().toMillis());
                }
            } else if (dubboConfig instanceof ProviderConfig providerConfig) {
                if (providerConfig.getRetries() == null) {
                    providerConfig.setRetries(properties.getRetries());
                }
                if (providerConfig.getTimeout() == null && properties.getTimeout() != null) {
                    providerConfig.setTimeout((int) properties.getTimeout().toMillis());
                }
                if (providerConfig.getPayload() == null && properties.getPayload() != null) {
                    providerConfig.setPayload((int) properties.getPayload().toBytes());
                }
                // 单引擎 Jakarta Validation 3.0 校验由 DubboValidationFilter 全权承接，不再注入原生 validation="true" 杜绝双重校验与 Javassist 开销
                var trafficProps = properties.getTraffic();
                if (!StringUtils.hasText(providerConfig.getTag())
                        && !hasNativeProperty("dubbo.provider.tag")) {
                    String resolvedProviderTag = resolveProviderTag(trafficProps);
                    if (StringUtils.hasText(resolvedProviderTag)) {
                        providerConfig.setTag(resolvedProviderTag);
                    }
                }
                var overloadProps = properties.getOverload();
                if (overloadProps != null && overloadProps.isEnabled()) {
                    if (providerConfig.getThreadpool() == null) {
                        providerConfig.setThreadpool(overloadProps.isVirtualThreads() ? "virtual-overload" : "overload");
                    }
                    if ("virtual-overload".equalsIgnoreCase(providerConfig.getThreadpool())) {
                        Integer maxConcurrency = overloadProps.getVirtualMaxConcurrency();
                        if (maxConcurrency != null && maxConcurrency > 0) {
                            Map<String, String> params = providerConfig.getParameters() != null
                                    ? new LinkedHashMap<>(providerConfig.getParameters())
                                    : new LinkedHashMap<>();
                            params.putIfAbsent(DubboVirtualOverloadThreadPool.URL_PARAM_VIRTUAL_MAX_CONCURRENCY,
                                    String.valueOf(maxConcurrency));
                            providerConfig.setParameters(params);
                        }
                    } else if ("overload".equalsIgnoreCase(providerConfig.getThreadpool())) {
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
                String originalName = protocolConfig.getName();
                if (originalName == null && protocolProps != null) {
                    protocolConfig.setName(protocolProps.getName());
                }
                // 仅当协议名未指定或与配置主协议名一致时才注入默认端口，杜绝 tri + dubbo 多协议共存时端口冲突导致 BindException
                boolean matchesPrimaryProtocol = protocolProps != null
                        && (originalName == null || originalName.equalsIgnoreCase(protocolProps.getName()));
                if (protocolConfig.getPort() == null && matchesPrimaryProtocol) {
                    protocolConfig.setPort(protocolProps.getPort());
                }
                if (protocolConfig.getSerialization() == null && protocolProps != null) {
                    protocolConfig.setSerialization(protocolProps.getSerialization());
                }
                if (protocolConfig.getPayload() == null && properties.getPayload() != null) {
                    protocolConfig.setPayload((int) properties.getPayload().toBytes());
                }
                // 同步向 ProtocolConfig 注入过载线程池基线，确保 Triple 协议下 MetadataService 先行打开端口时
                // 所创建的共享线程池同样受 overload/virtual-overload 与 threads/queues 参数约束
                var overloadProps = properties.getOverload();
                if (overloadProps != null && overloadProps.isEnabled()) {
                    if (protocolConfig.getThreadpool() == null) {
                        protocolConfig.setThreadpool(overloadProps.isVirtualThreads() ? "virtual-overload" : "overload");
                    }
                    if ("overload".equalsIgnoreCase(protocolConfig.getThreadpool())) {
                        if (protocolConfig.getThreads() == null && overloadProps.getThreads() != null && overloadProps.getThreads() > 0) {
                            protocolConfig.setThreads(overloadProps.getThreads());
                        }
                        if (protocolConfig.getQueues() == null && overloadProps.getQueues() != null && overloadProps.getQueues() >= 0) {
                            protocolConfig.setQueues(overloadProps.getQueues());
                        }
                    } else if ("virtual-overload".equalsIgnoreCase(protocolConfig.getThreadpool())) {
                        Integer maxConcurrency = overloadProps.getVirtualMaxConcurrency();
                        if (maxConcurrency != null && maxConcurrency > 0) {
                            Map<String, String> params = protocolConfig.getParameters() != null
                                    ? new LinkedHashMap<>(protocolConfig.getParameters())
                                    : new LinkedHashMap<>();
                            params.putIfAbsent(DubboVirtualOverloadThreadPool.URL_PARAM_VIRTUAL_MAX_CONCURRENCY,
                                    String.valueOf(maxConcurrency));
                            protocolConfig.setParameters(params);
                        }
                    }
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
                if (appProps != null && applicationConfig.getQosEnable() == null
                        && appProps.getQosEnable() != null && !hasNativeProperty("dubbo.application.qos-enable")) {
                    applicationConfig.setQosEnable(appProps.getQosEnable());
                }
                applySerializeConfigToApplication(applicationConfig);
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

        private void applySerializeConfigToApplication(ApplicationConfig applicationConfig) {
            if (properties == null || properties.getSecurity() == null || properties.getSecurity().getSerialize() == null) {
                return;
            }
            AtengDubboSerializeProperties serialize = properties.getSecurity().getSerialize();
            if (!StringUtils.hasText(applicationConfig.getSerializeCheckStatus())
                    && StringUtils.hasText(serialize.getCheckStatus())
                    && !hasNativeProperty("dubbo.application.serialize-check-status")) {
                applicationConfig.setSerializeCheckStatus(serialize.getCheckStatus().trim().toUpperCase(Locale.ROOT));
            }
            if (applicationConfig.getAutoTrustSerializeClass() == null
                    && serialize.getAutoTrustSerializeClass() != null
                    && !hasNativeProperty("dubbo.application.auto-trust-serialize-class")) {
                applicationConfig.setAutoTrustSerializeClass(serialize.getAutoTrustSerializeClass());
            }
            if (applicationConfig.getTrustSerializeClassLevel() == null
                    && serialize.getTrustSerializeClassLevel() != null
                    && !hasNativeProperty("dubbo.application.trust-serialize-class-level")) {
                applicationConfig.setTrustSerializeClassLevel(serialize.getTrustSerializeClassLevel());
            }
        }

        private boolean hasNativeProperty(String key) {
            if (environment == null) {
                return false;
            }
            // 仅把非框架默认源中显式声明的值视为用户原生配置
            if (environment instanceof org.springframework.core.env.ConfigurableEnvironment configurableEnv) {
                for (org.springframework.core.env.PropertySource<?> ps : configurableEnv.getPropertySources()) {
                    if (AtengDubboEnvironmentPostProcessor.PROPERTY_SOURCE_NAME.equals(ps.getName())) {
                        continue;
                    }
                    if (ps.containsProperty(key)) {
                        Object val = ps.getProperty(key);
                        if (val != null && StringUtils.hasText(String.valueOf(val))) {
                            return true;
                        }
                    }
                }
                return false;
            }
            return StringUtils.hasText(environment.getProperty(key));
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

        @Nullable
        private String resolveProviderTag(@Nullable io.github.atengk.cloud.dubbo.properties.AtengDubboTrafficProperties trafficProps) {
            // 统一跨模块实例标签回退链：dubbo.provider.tag (外层已判) -> ateng.cloud.dubbo.traffic.provider-tag
            // -> ateng.cloud.traffic.tag -> X_TRAFFIC_TAG -> ateng.cloud.nacos.metadata.traffic-tag
            if (trafficProps != null && StringUtils.hasText(trafficProps.getProviderTag())) {
                return normalizeNonBaselineTag(trafficProps.getProviderTag());
            }
            if (environment != null) {
                String[] fallbackKeys = {
                        "ateng.cloud.traffic.tag",
                        "X_TRAFFIC_TAG",
                        "ateng.cloud.nacos.metadata.traffic-tag"
                };
                for (String key : fallbackKeys) {
                    String val = environment.getProperty(key);
                    if (StringUtils.hasText(val)) {
                        return normalizeNonBaselineTag(val);
                    }
                }
            }
            return null;
        }

        @Nullable
        private static String normalizeNonBaselineTag(@Nullable String raw) {
            if (!StringUtils.hasText(raw)) {
                return null;
            }
            String trimmed = raw.trim();
            if ("default".equalsIgnoreCase(trimmed)
                    || "baseline".equalsIgnoreCase(trimmed)
                    || "none".equalsIgnoreCase(trimmed)
                    || "null".equalsIgnoreCase(trimmed)) {
                return null;
            }
            return trimmed;
        }

        @Override
        public int getOrder() {
            // 最低优先级，确保用户在 YAML 或 Bean 中显式声明的参数绝对生效
            return Ordered.LOWEST_PRECEDENCE;
        }
    }

    /**
     * 装配默认基于 Sa-Token 的零信任 Same-Token 凭据提供器 SPI（仅当类路径存在 Sa-Token 时激活，支持自定义 Bean 覆盖）
     *
     * @return 默认 Sa-Token 凭据提供器
     */
    @Bean
    @ConditionalOnClass(name = "cn.dev33.satoken.same.SaSameUtil")
    @ConditionalOnMissingBean(DubboSameTokenProvider.class)
    public DubboSameTokenProvider saTokenDubboSameTokenProvider() {
        return new SaTokenDubboSameTokenProvider();
    }

    /**
     * 注册全维度 Dubbo 指标与真实线程池水位统一管理器（类隔离，无 Micrometer 依赖时仍提供内存只读快照）
     *
     * @param properties Dubbo 配置属性
     * @return DubboMetricsManager 实例
     */
    @Bean
    @ConditionalOnMissingBean(DubboMetricsManager.class)
    public DubboMetricsManager dubboMetricsManager(AtengDubboProperties properties) {
        DubboMetricsManager manager = new DubboMetricsManager(properties);
        DubboPropertiesHolder.setMetricsManager(manager);
        return manager;
    }

    /**
     * Micrometer 指标绑定子配置（按 {@link MeterRegistry} 类存在性条件激活，保持绝对类隔离）
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(MeterRegistry.class)
    static class MicrometerMetricsConfiguration {

        @Bean
        @ConditionalOnMissingBean
        @ConditionalOnProperty(prefix = "ateng.cloud.dubbo.overload", name = "metrics-enabled", havingValue = "true", matchIfMissing = true)
        public DubboOverloadMetrics dubboOverloadMetrics(ObjectProvider<DubboMetricsManager> metricsManagerProvider) {
            return new DubboOverloadMetrics(metricsManagerProvider.getIfAvailable());
        }

        @Bean
        @ConditionalOnMissingBean
        @ConditionalOnProperty(prefix = "ateng.cloud.dubbo.slow-call", name = "enabled", havingValue = "true", matchIfMissing = true)
        public DubboSlowCallMetrics dubboSlowCallMetrics() {
            return new DubboSlowCallMetrics();
        }

        @Bean
        @ConditionalOnMissingBean(name = "atengDubboSlowCallMetricsInitializer")
        public SmartInitializingSingleton atengDubboSlowCallMetricsInitializer(
                ObjectProvider<DubboMetricsManager> metricsManagerProvider,
                ObjectProvider<DubboSlowCallMetrics> slowCallMetricsProvider,
                ObjectProvider<MeterRegistry> meterRegistryProvider) {
            return () -> {
                MeterRegistry registry = meterRegistryProvider.getIfAvailable();
                DubboMetricsManager manager = metricsManagerProvider.getIfAvailable();
                if (manager != null && registry != null) {
                    manager.bindRegistry(registry);
                }
                DubboSlowCallMetrics slowMetrics = slowCallMetricsProvider.getIfAvailable();
                if (slowMetrics != null && registry != null) {
                    slowMetrics.bindTo(registry);
                }
            };
        }
    }

    /**
     * 容器单例装配完成后：同步 SPI 凭据提供器、校验缺失提供器风险、对齐运行期基线与反序列化安全策略
     *
     * @param properties Dubbo 配置属性
     * @return SmartInitializingSingleton 实例
     */
    public SmartInitializingSingleton atengDubboApplicationConfigCustomizer(AtengDubboProperties properties) {
        return atengDubboApplicationConfigCustomizer(properties, null, null);
    }

    @Bean
    @ConditionalOnMissingBean(name = "atengDubboApplicationConfigCustomizer")
    public SmartInitializingSingleton atengDubboApplicationConfigCustomizer(
            AtengDubboProperties properties,
            @Nullable ObjectProvider<DubboSameTokenProvider> sameTokenProvider,
            @Nullable ObjectProvider<DubboMetricsManager> metricsManagerProvider) {
        return () -> {
            DubboSameTokenProvider resolvedProvider = sameTokenProvider != null
                    ? sameTokenProvider.getIfAvailable()
                    : null;
            if (resolvedProvider == null && SaTokenDubboSameTokenProvider.isSaTokenPresent()) {
                resolvedProvider = new SaTokenDubboSameTokenProvider();
            }
            DubboPropertiesHolder.setSameTokenProvider(resolvedProvider);

            if (properties != null && properties.getSameToken() != null
                    && properties.getSameToken().isEnabled()
                    && properties.getSameToken().isCheck()
                    && resolvedProvider == null) {
                if (properties.getSameToken().isFailClosedOnMissingProvider()) {
                    log.warn("[DUBBO-ZERO-TRUST] 已开启 Same-Token 强校验与 fail-closed-on-missing-provider=true，但未检测到 Sa-Token 或自定义 DubboSameTokenProvider，所有非白名单入站 RPC 将返回 401！");
                } else {
                    log.warn("[DUBBO-ZERO-TRUST] 已开启 Same-Token 入站校验 (check=true)，但类路径未检测到 Sa-Token 且未注册自定义 DubboSameTokenProvider，"
                            + "当前已平滑降级放行（如需强阻断请配置 ateng.cloud.dubbo.same-token.fail-closed-on-missing-provider=true）。");
                }
            }

            DubboMetricsManager manager = metricsManagerProvider != null ? metricsManagerProvider.getIfAvailable() : null;
            if (manager != null) {
                DubboPropertiesHolder.setMetricsManager(manager);
            }

            applyBaselineToApplicationModel(properties);
            applySerializeSecurityAllowlist(properties);
        };
    }

    /**
     * 应用启动就绪监听器：补绑服务导出后延迟创建的真实 Dubbo Provider/Consumer 线程池，并审计显式开启重试的消费引用
     *
     * @param metricsManagerProvider 指标管理器提供者
     * @return ApplicationReadyEvent 监听器
     */
    @Bean
    @ConditionalOnMissingBean(name = "atengDubboApplicationReadyListener")
    public ApplicationListener<ApplicationReadyEvent> atengDubboApplicationReadyListener(
            ObjectProvider<DubboMetricsManager> metricsManagerProvider) {
        return event -> {
            DubboMetricsManager manager = metricsManagerProvider.getIfAvailable();
            if (manager != null) {
                manager.refreshAndBindDubboExecutors();
            }
            auditReferenceRetries();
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
     * 向 Dubbo 3 {@link SerializeSecurityManager} 注册框架基准、规范化尾随点的用户白名单/黑名单与检查状态
     *
     * @param properties Dubbo 配置属性
     */
    public static void applySerializeSecurityAllowlist(AtengDubboProperties properties) {
        try {
            SerializeSecurityManager securityManager = FrameworkModel.defaultModel()
                    .getBeanFactory()
                    .getBean(SerializeSecurityManager.class);
            if (securityManager == null) {
                return;
            }
            // 1. 强制注册框架基线白名单包
            securityManager.addToAllowed(FRAMEWORK_ALLOW_PACKAGE);
            log.debug("[DUBBO-SECURITY] 注册框架基准反序列化白名单包: {}", FRAMEWORK_ALLOW_PACKAGE);

            if (properties == null || properties.getSecurity() == null || properties.getSecurity().getSerialize() == null) {
                return;
            }
            AtengDubboSerializeProperties serializeProps = properties.getSecurity().getSerialize();

            // 2. 合并注册规范化后的用户业务白名单包/精确类名
            List<String> allowPackages = serializeProps.getAllowPackages();
            if (allowPackages != null) {
                for (String pkg : allowPackages) {
                    String normalized = normalizeSerializePackageOrClass(pkg);
                    if (normalized != null) {
                        securityManager.addToAllowed(normalized);
                        log.debug("[DUBBO-SECURITY] 动态注册自定义反序列化白名单: {}", normalized);
                    }
                }
            }

            // 3. 注册显式黑名单包/精确类名
            List<String> disallowPackages = serializeProps.getDisallowPackages();
            if (disallowPackages != null) {
                for (String pkg : disallowPackages) {
                    String normalized = normalizeSerializePackageOrClass(pkg);
                    if (normalized != null) {
                        securityManager.addToDisAllowed(normalized);
                        log.debug("[DUBBO-SECURITY] 动态注册自定义反序列化黑名单: {}", normalized);
                    }
                }
            }

            // 4. 显式配置反序列化安全检查级别时同步生效
            if (StringUtils.hasText(serializeProps.getCheckStatus())) {
                String statusName = serializeProps.getCheckStatus().trim().toUpperCase(Locale.ROOT);
                SerializeCheckStatus status = SerializeCheckStatus.valueOf(statusName);
                securityManager.setCheckStatus(status);
                log.info("[DUBBO-SECURITY] 已同步 Dubbo 反序列化安全检查级别: checkStatus={}", status);
            }
        } catch (Throwable t) {
            log.warn("[DUBBO-SECURITY] 注册反序列化安全策略时发生异常: {}", t.getMessage(), t);
        }
    }

    /**
     * 规范化反序列化白/黑名单条目：
     * - 若已以 {@code '.'} 结尾，保留包前缀；
     * - 若末段首字符为大写字母（标准 Java 类名，如 {@code com.foo.BarDTO}），保留精确类名；
     * - 若末段首字符为小写字母（典型包名，如 {@code com.foo.dto}），自动补全尾随 {@code '.'} 防止前缀误放行同前缀兄弟包（如 {@code com.foo.dto2}）。
     *
     * @param rawEntry 原始包名或类名
     * @return 规范化后的条目，空值返回 {@code null}
     */
    @Nullable
    public static String normalizeSerializePackageOrClass(@Nullable String rawEntry) {
        if (!StringUtils.hasText(rawEntry)) {
            return null;
        }
        String trimmed = rawEntry.trim();
        if (trimmed.endsWith(".")) {
            return trimmed;
        }
        int lastDot = trimmed.lastIndexOf('.');
        String lastSegment = lastDot >= 0 ? trimmed.substring(lastDot + 1) : trimmed;
        if (!lastSegment.isEmpty() && Character.isUpperCase(lastSegment.charAt(0))) {
            return trimmed;
        }
        return trimmed + ".";
    }

    private static void auditReferenceRetries() {
        try {
            ApplicationModel appModel = ApplicationModel.defaultModel();
            if (appModel == null || appModel.isDestroyed()) {
                return;
            }
            for (ModuleModel moduleModel : appModel.getModuleModels()) {
                if (moduleModel == null || moduleModel.isDestroyed() || moduleModel.getConfigManager() == null) {
                    continue;
                }
                Collection<ReferenceConfigBase<?>> references = moduleModel.getConfigManager().getReferences();
                if (references == null || references.isEmpty()) {
                    continue;
                }
                for (ReferenceConfigBase<?> ref : references) {
                    if (ref != null && ref.getRetries() != null && ref.getRetries() > 0) {
                        log.warn("[DUBBO-GOVERNANCE] 审计发现 @DubboReference 配置了 retries={} > 0: interface={}。"
                                + "请确认目标接口为严格幂等读操作，防止非幂等写调用超时重试触发重复写入或雪崩。",
                                ref.getRetries(), ref.getInterface());
                    }
                }
            }
        } catch (Throwable t) {
            log.debug("[DUBBO-GOVERNANCE] 审计 @DubboReference 重试配置时跳过非关键异常: {}", t.getMessage());
        }
    }

    private void applyBaselineToApplicationModel(AtengDubboProperties properties) {
        try {
            var appProps = properties.getApplication();
            if (appProps != null) {
                ApplicationModel.defaultModel()
                        .getApplicationConfigManager()
                        .getApplication()
                        .ifPresent(appConfig -> {
                            if (appConfig.getShutwait() == null && appProps.getShutWait() != null) {
                                appConfig.setShutwait(String.valueOf(appProps.getShutWait().toMillis()));
                            }
                            if (appConfig.getQosEnable() == null && appProps.getQosEnable() != null) {
                                appConfig.setQosEnable(appProps.getQosEnable());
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
