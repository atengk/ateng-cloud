package io.github.atengk.cloud.dubbo.support;

import io.github.atengk.cloud.dubbo.properties.AtengDubboProperties;
import org.apache.dubbo.config.ApplicationConfig;
import org.apache.dubbo.config.RegistryConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.BeanClassLoaderAware;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.core.env.Environment;
import org.springframework.lang.Nullable;
import org.springframework.util.ClassUtils;
import org.springframework.util.StringUtils;

import java.util.List;
import java.util.Objects;
import java.util.function.BooleanSupplier;

/**
 * Dubbo 与 Spring Cloud Nacos Discovery 同名共存启动诊断防线
 *
 * <p>在 Spring 单例容器初始化完成后执行只读诊断：当同一应用同时启用 Spring Cloud Nacos Discovery 与 Dubbo，
 * 且 {@code spring.application.name} 与 Dubbo 应用名一致、注册模式为 {@code instance} 或 {@code all}，
 * 但非 HTTP Dubbo 实例过滤防线未生效时，输出明确 {@code WARN} 告警提示潜在 HTTP 误投风险。</p>
 *
 * @author Ateng
 * @since 2026-11-29
 */
public class DubboNacosCoexistenceDiagnostics implements SmartInitializingSingleton, BeanClassLoaderAware {

    private static final Logger log = LoggerFactory.getLogger(DubboNacosCoexistenceDiagnostics.class);

    static final String SPRING_CLOUD_NACOS_DISCOVERY_CLASS = "com.alibaba.cloud.nacos.NacosDiscoveryProperties";
    static final String ATENG_NACOS_GUARD_CLASS = "io.github.atengk.cloud.nacos.loadbalancer.NonHttpDubboInstanceGuard";
    private static final String DEFAULT_DUBBO_APP_NAME = "DEFAULT_DUBBO_APP";
    private static final String REGISTRY_NA = "N/A";
    private static final String REGISTRY_NA_SHORT = "NA";

    private final AtengDubboProperties properties;
    private final Environment environment;
    private final ObjectProvider<ApplicationConfig> applicationConfigProvider;
    private final ObjectProvider<RegistryConfig> registryConfigProvider;
    private final BooleanSupplier springCloudNacosDiscoveryPresentSupplier;
    private final BooleanSupplier atengNacosGuardPresentSupplier;
    private volatile ClassLoader beanClassLoader;

    public DubboNacosCoexistenceDiagnostics(
            AtengDubboProperties properties,
            @Nullable Environment environment,
            @Nullable ObjectProvider<ApplicationConfig> applicationConfigProvider,
            @Nullable ObjectProvider<RegistryConfig> registryConfigProvider) {
        this.properties = properties;
        this.environment = environment;
        this.applicationConfigProvider = applicationConfigProvider;
        this.registryConfigProvider = registryConfigProvider;
        this.springCloudNacosDiscoveryPresentSupplier = () ->
                ClassUtils.isPresent(SPRING_CLOUD_NACOS_DISCOVERY_CLASS, resolveClassLoader());
        this.atengNacosGuardPresentSupplier = () ->
                ClassUtils.isPresent(ATENG_NACOS_GUARD_CLASS, resolveClassLoader());
    }

    DubboNacosCoexistenceDiagnostics(
            AtengDubboProperties properties,
            @Nullable Environment environment,
            @Nullable ObjectProvider<ApplicationConfig> applicationConfigProvider,
            @Nullable ObjectProvider<RegistryConfig> registryConfigProvider,
            BooleanSupplier springCloudNacosDiscoveryPresentSupplier,
            BooleanSupplier atengNacosGuardPresentSupplier) {
        this.properties = properties;
        this.environment = environment;
        this.applicationConfigProvider = applicationConfigProvider;
        this.registryConfigProvider = registryConfigProvider;
        this.springCloudNacosDiscoveryPresentSupplier = springCloudNacosDiscoveryPresentSupplier != null
                ? springCloudNacosDiscoveryPresentSupplier
                : () -> false;
        this.atengNacosGuardPresentSupplier = atengNacosGuardPresentSupplier != null
                ? atengNacosGuardPresentSupplier
                : () -> false;
    }

    @Override
    public void setBeanClassLoader(ClassLoader classLoader) {
        this.beanClassLoader = classLoader;
    }

    @Override
    public void afterSingletonsInstantiated() {
        try {
            diagnose();
        } catch (Throwable ex) {
            log.debug("[DUBBO-NACOS-DIAG] 执行同名共存启动诊断时捕获非关键异常，已安全跳过: {}", ex.getMessage());
        }
    }

    /**
     * 执行同名应用共存风险诊断校验并按需输出 {@code WARN} 告警
     *
     * @return 若检测到高风险且打印了 {@code WARN} 告警返回 true，否则返回 false
     */
    public boolean diagnose() {
        CoexistenceReport report = evaluate();
        if (!report.riskDetected()) {
            return false;
        }
        log.warn("[DUBBO-NACOS-DIAG] [同名服务混淆风险告警] 检测到当前应用 '{}' 同时启用了 Spring Cloud Nacos Discovery 与 Dubbo，且生效注册模式为 '{}'（{}）。"
                        + "若网关或 Feign/RestClient 同名调用 'lb://{}'，可能因路由池混入纯 Dubbo RPC 实例而引发 404 或协议异常。"
                        + "建议：① 开启 ateng.cloud.nacos.loadbalancer.exclude-non-http-dubbo-instances=true（并确保引入 ateng-cloud-nacos）；"
                        + "② 或将 dubbo.application.register-mode 切换为 interface；"
                        + "③ 或拆分独立应用名避免同名注册。",
                report.applicationName(), report.effectiveRegisterMode(), report.reason(), report.applicationName());
        return true;
    }

    /**
     * 评估同名应用共存风险并返回只读结构化报告（供 {@code /actuator/dubboServices} 与启动期自检复用）
     *
     * @return 结构化共存诊断报告
     */
    public CoexistenceReport evaluate() {
        String springAppName = getEnvProperty("spring.application.name");
        ApplicationConfig appConfig = applicationConfigProvider != null
                ? applicationConfigProvider.getIfAvailable()
                : null;
        String dubboAppName = resolveDubboApplicationName(appConfig);
        List<RegistryConfig> activeNacosRegistries = resolveActiveNacosRegistries();
        List<String> sanitizedRegistries = collectSanitizedRegistryAddresses(activeNacosRegistries);
        String effectiveRegisterMode = resolveEffectiveRegisterMode(activeNacosRegistries, appConfig);
        String guardDisabledReason = resolveGuardDisabledReason();
        boolean guardActive = guardDisabledReason == null;

        if (properties != null && !properties.isEnabled()) {
            return new CoexistenceReport(false, springAppName, dubboAppName, effectiveRegisterMode,
                    guardActive, "ateng.cloud.dubbo.enabled=false", sanitizedRegistries);
        }

        if (!isSpringCloudNacosDiscoveryActive()) {
            return new CoexistenceReport(false, springAppName, dubboAppName, effectiveRegisterMode,
                    guardActive, "Spring Cloud Nacos Discovery 未启用", sanitizedRegistries);
        }

        boolean hasRegistryBeans = registryConfigProvider != null
                && registryConfigProvider.orderedStream().anyMatch(Objects::nonNull);
        if (hasRegistryBeans) {
            if (activeNacosRegistries.isEmpty()) {
                return new CoexistenceReport(false, springAppName, dubboAppName, effectiveRegisterMode,
                        guardActive, "无活跃 Nacos Dubbo 注册中心", sanitizedRegistries);
            }
        } else if (!isEnvironmentRegistryNacosCompatible()) {
            return new CoexistenceReport(false, springAppName, dubboAppName, effectiveRegisterMode,
                    guardActive, "Dubbo 注册中心为离线 N/A 或非 Nacos 协议", sanitizedRegistries);
        }

        if (!StringUtils.hasText(springAppName)
                || !StringUtils.hasText(dubboAppName)
                || DEFAULT_DUBBO_APP_NAME.equalsIgnoreCase(dubboAppName)
                || !springAppName.trim().equals(dubboAppName)) {
            return new CoexistenceReport(false, springAppName, dubboAppName, effectiveRegisterMode,
                    guardActive, "Spring 与 Dubbo 应用名不同或未启用同名注册", sanitizedRegistries);
        }

        if (!isInstanceLevelMode(effectiveRegisterMode)) {
            return new CoexistenceReport(false, springAppName.trim(), dubboAppName, effectiveRegisterMode,
                    guardActive, "当前为接口级注册模式，无同名 HTTP 实例混淆风险", sanitizedRegistries);
        }

        if (guardDisabledReason == null) {
            return new CoexistenceReport(false, springAppName.trim(), dubboAppName, effectiveRegisterMode,
                    true, "NonHttpDubboInstanceGuard 过滤防线已激活", sanitizedRegistries);
        }

        return new CoexistenceReport(true, springAppName.trim(), dubboAppName, effectiveRegisterMode,
                false, guardDisabledReason, sanitizedRegistries);
    }

    private List<String> collectSanitizedRegistryAddresses(List<RegistryConfig> activeNacosRegistries) {
        if (!activeNacosRegistries.isEmpty()) {
            return activeNacosRegistries.stream()
                    .map(reg -> StringUtils.hasText(reg.getAddress())
                            ? DubboMaskingSupport.sanitizeUrl(reg.getAddress())
                            : DubboMaskingSupport.sanitizeUrl(getEnvProperty("dubbo.registry.address")))
                    .filter(StringUtils::hasText)
                    .distinct()
                    .toList();
        }
        String envAddr = getEnvProperty("dubbo.registry.address");
        return StringUtils.hasText(envAddr) ? List.of(DubboMaskingSupport.sanitizeUrl(envAddr)) : List.of();
    }

    /**
     * Dubbo 与 Spring Cloud Nacos 同名共存只读结构化诊断报告
     *
     * @param riskDetected          是否存在同名 HTTP 误投风险
     * @param applicationName       Spring 应用名称
     * @param dubboApplicationName  Dubbo 应用名称
     * @param effectiveRegisterMode 生效的 Dubbo 注册模式
     * @param guardActive           非 HTTP 纯 Dubbo 实例过滤防线是否生效
     * @param reason                诊断结论与原因说明
     * @param activeRegistries      脱敏后的活跃注册中心地址列表
     */
    public record CoexistenceReport(
            boolean riskDetected,
            @Nullable String applicationName,
            @Nullable String dubboApplicationName,
            @Nullable String effectiveRegisterMode,
            boolean guardActive,
            String reason,
            List<String> activeRegistries
    ) {
    }

    private boolean isSpringCloudNacosDiscoveryActive() {
        boolean nacosClassPresent = springCloudNacosDiscoveryPresentSupplier.getAsBoolean();
        boolean serverAddrConfigured = StringUtils.hasText(getEnvProperty("spring.cloud.nacos.discovery.server-addr"));
        if (!nacosClassPresent && !serverAddrConfigured) {
            return false;
        }
        if (environment != null) {
            boolean nacosDiscoveryEnabled = environment.getProperty(
                    "spring.cloud.nacos.discovery.enabled", Boolean.class, true);
            boolean springDiscoveryEnabled = environment.getProperty(
                    "spring.cloud.discovery.enabled", Boolean.class, true);
            return nacosDiscoveryEnabled && springDiscoveryEnabled;
        }
        return true;
    }

    private List<RegistryConfig> resolveActiveNacosRegistries() {
        if (registryConfigProvider == null) {
            return List.of();
        }
        String fallbackAddress = getEnvProperty("dubbo.registry.address");
        String fallbackProtocol = getEnvProperty("dubbo.registry.protocol");
        return registryConfigProvider.orderedStream()
                .filter(Objects::nonNull)
                .filter(reg -> !Boolean.FALSE.equals(reg.isRegister()))
                .filter(reg -> {
                    String addr = StringUtils.hasText(reg.getAddress()) ? reg.getAddress().trim() : fallbackAddress;
                    String proto = StringUtils.hasText(reg.getProtocol()) ? reg.getProtocol().trim() : fallbackProtocol;
                    return isNacosCompatibleRegistry(addr, proto);
                })
                .toList();
    }

    private boolean isEnvironmentRegistryNacosCompatible() {
        if (environment != null) {
            Boolean registerEnabled = environment.getProperty("dubbo.registry.register", Boolean.class);
            if (Boolean.FALSE.equals(registerEnabled)) {
                return false;
            }
        }
        return isNacosCompatibleRegistry(
                getEnvProperty("dubbo.registry.address"),
                getEnvProperty("dubbo.registry.protocol")
        );
    }

    private static boolean isNacosCompatibleRegistry(@Nullable String address, @Nullable String protocol) {
        if (StringUtils.hasText(address)) {
            String trimmed = address.trim();
            if (REGISTRY_NA.equalsIgnoreCase(trimmed) || REGISTRY_NA_SHORT.equalsIgnoreCase(trimmed)) {
                return false;
            }
            int schemeIndex = trimmed.indexOf("://");
            if (schemeIndex > 0) {
                String scheme = trimmed.substring(0, schemeIndex).trim();
                if (StringUtils.hasText(scheme) && !"nacos".equalsIgnoreCase(scheme)) {
                    return false;
                }
            }
        }
        if (StringUtils.hasText(protocol) && !"nacos".equalsIgnoreCase(protocol.trim())) {
            return false;
        }
        return true;
    }

    @Nullable
    private String resolveDubboApplicationName(@Nullable ApplicationConfig appConfig) {
        if (appConfig != null && StringUtils.hasText(appConfig.getName())) {
            return appConfig.getName().trim();
        }
        return getEnvProperty("dubbo.application.name");
    }

    @Nullable
    private String resolveEffectiveRegisterMode(List<RegistryConfig> activeNacosRegistries,
                                                @Nullable ApplicationConfig appConfig) {
        if (!activeNacosRegistries.isEmpty()) {
            for (RegistryConfig reg : activeNacosRegistries) {
                String mode = resolveRegistryRegisterMode(reg, appConfig);
                if (isInstanceLevelMode(mode)) {
                    return mode;
                }
            }
            return resolveRegistryRegisterMode(activeNacosRegistries.get(0), appConfig);
        }
        String envRegMode = getEnvProperty("dubbo.registry.register-mode");
        if (StringUtils.hasText(envRegMode)) {
            return envRegMode;
        }
        return resolveApplicationRegisterMode(appConfig);
    }

    @Nullable
    private String resolveRegistryRegisterMode(RegistryConfig reg, @Nullable ApplicationConfig appConfig) {
        if (StringUtils.hasText(reg.getRegisterMode())) {
            return reg.getRegisterMode().trim();
        }
        String envRegMode = getEnvProperty("dubbo.registry.register-mode");
        if (StringUtils.hasText(envRegMode)) {
            return envRegMode;
        }
        return resolveApplicationRegisterMode(appConfig);
    }

    @Nullable
    private String resolveApplicationRegisterMode(@Nullable ApplicationConfig appConfig) {
        if (appConfig != null && StringUtils.hasText(appConfig.getRegisterMode())) {
            return appConfig.getRegisterMode().trim();
        }
        String envAppMode = getEnvProperty("dubbo.application.register-mode");
        if (StringUtils.hasText(envAppMode)) {
            return envAppMode;
        }
        if (properties != null && properties.getApplication() != null
                && StringUtils.hasText(properties.getApplication().getRegisterMode())) {
            return properties.getApplication().getRegisterMode().trim();
        }
        return null;
    }

    private static boolean isInstanceLevelMode(@Nullable String mode) {
        return StringUtils.hasText(mode)
                && ("instance".equalsIgnoreCase(mode.trim()) || "all".equalsIgnoreCase(mode.trim()));
    }

    @Nullable
    private String resolveGuardDisabledReason() {
        if (!atengNacosGuardPresentSupplier.getAsBoolean()) {
            return "类路径未引入 ateng-cloud-nacos 负载均衡过滤防线";
        }
        if (environment != null) {
            boolean lbEnabled = environment.getProperty(
                    "ateng.cloud.nacos.loadbalancer.enabled", Boolean.class, true);
            if (!lbEnabled) {
                return "ateng.cloud.nacos.loadbalancer.enabled=false";
            }
            boolean excludeEnabled = environment.getProperty(
                    "ateng.cloud.nacos.loadbalancer.exclude-non-http-dubbo-instances", Boolean.class, true);
            if (!excludeEnabled) {
                return "ateng.cloud.nacos.loadbalancer.exclude-non-http-dubbo-instances=false";
            }
        }
        return null;
    }

    @Nullable
    private String getEnvProperty(String key) {
        if (environment == null) {
            return null;
        }
        String value = environment.getProperty(key);
        return StringUtils.hasText(value) ? value.trim() : null;
    }

    private ClassLoader resolveClassLoader() {
        if (beanClassLoader != null) {
            return beanClassLoader;
        }
        ClassLoader defaultLoader = ClassUtils.getDefaultClassLoader();
        return defaultLoader != null ? defaultLoader : DubboNacosCoexistenceDiagnostics.class.getClassLoader();
    }
}
