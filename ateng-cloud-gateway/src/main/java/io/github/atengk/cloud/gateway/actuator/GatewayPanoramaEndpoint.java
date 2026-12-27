package io.github.atengk.cloud.gateway.actuator;

import cn.dev33.satoken.SaManager;
import cn.dev33.satoken.dao.SaTokenDao;
import io.github.atengk.cloud.gateway.metrics.GatewayMetricsManager;
import io.github.atengk.cloud.gateway.properties.AtengGatewayCorsProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewayCorsProperties.CorsRuleProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewayCryptoProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewayDynamicRouteProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewayOpenApiProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewayProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewaySecurityProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewaySignProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewayTrafficProperties;
import io.github.atengk.cloud.gateway.provider.InMemoryReactiveGatewayNonceValidator;
import io.github.atengk.cloud.gateway.provider.LegacyGatewayNonceValidatorAdapter;
import io.github.atengk.cloud.gateway.provider.PropertiesReactiveCorsOriginProvider;
import io.github.atengk.cloud.gateway.route.GatewayRouteRefreshListener;
import io.github.atengk.cloud.gateway.route.NacosRouteDefinitionRepository;
import io.github.atengk.cloud.gateway.spi.ReactiveCorsOriginProvider;
import io.github.atengk.cloud.gateway.spi.ReactiveGatewayNonceValidator;
import io.github.atengk.cloud.gateway.util.GatewayPathNormalizer;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.actuate.endpoint.annotation.Endpoint;
import org.springframework.boot.actuate.endpoint.annotation.ReadOperation;
import org.springframework.cloud.gateway.route.RouteDefinition;
import org.springframework.core.env.Environment;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * 网关全景健康与动态路由只读运维诊断端点
 *
 * <p>默认端点路径为 {@code /actuator/atengGateway}；可通过 {@code ateng.cloud.gateway.endpoint.hyphenated-path=true}
 * 或 {@code management.endpoints.web.path-mapping.atengGateway} 经由 Actuator 原生映射至 {@code /actuator/ateng-gateway}，
 * 严格遵循 {@code management.server.port} 与 {@code management.endpoints.web.exposure.include} 治理约束。
 * 遵循非阻塞无锁架构，所有指标读取自内存原子快照，微秒级极速响应，零外部网络 IO。</p>
 *
 * @author Ateng
 * @since 2026-10-31
 */
@Endpoint(id = "atengGateway")
public class GatewayPanoramaEndpoint {

    private static final int MAX_ERROR_MESSAGE_LENGTH = 256;

    private final ObjectProvider<AtengGatewayProperties> propertiesProvider;
    private final ObjectProvider<NacosRouteDefinitionRepository> nacosRepoProvider;
    private final ObjectProvider<GatewayRouteRefreshListener> routeRefreshListenerProvider;
    private final Environment environment;
    private final ObjectProvider<ReactiveGatewayNonceValidator> nonceValidatorProvider;
    private final ObjectProvider<ReactiveCorsOriginProvider> corsProvidersProvider;
    @Nullable
    private final ObjectProvider<GatewayMetricsManager> metricsManagerProvider;

    public GatewayPanoramaEndpoint(
            ObjectProvider<AtengGatewayProperties> propertiesProvider,
            ObjectProvider<NacosRouteDefinitionRepository> nacosRepoProvider,
            ObjectProvider<GatewayRouteRefreshListener> routeRefreshListenerProvider,
            Environment environment) {
        this(propertiesProvider, nacosRepoProvider, routeRefreshListenerProvider, environment, null, null, null);
    }

    public GatewayPanoramaEndpoint(
            ObjectProvider<AtengGatewayProperties> propertiesProvider,
            ObjectProvider<NacosRouteDefinitionRepository> nacosRepoProvider,
            ObjectProvider<GatewayRouteRefreshListener> routeRefreshListenerProvider,
            Environment environment,
            ObjectProvider<ReactiveGatewayNonceValidator> nonceValidatorProvider) {
        this(propertiesProvider, nacosRepoProvider, routeRefreshListenerProvider, environment, nonceValidatorProvider, null, null);
    }

    public GatewayPanoramaEndpoint(
            ObjectProvider<AtengGatewayProperties> propertiesProvider,
            ObjectProvider<NacosRouteDefinitionRepository> nacosRepoProvider,
            ObjectProvider<GatewayRouteRefreshListener> routeRefreshListenerProvider,
            Environment environment,
            ObjectProvider<ReactiveGatewayNonceValidator> nonceValidatorProvider,
            ObjectProvider<ReactiveCorsOriginProvider> corsProvidersProvider) {
        this(propertiesProvider, nacosRepoProvider, routeRefreshListenerProvider, environment,
                nonceValidatorProvider, corsProvidersProvider, null);
    }

    public GatewayPanoramaEndpoint(
            ObjectProvider<AtengGatewayProperties> propertiesProvider,
            ObjectProvider<NacosRouteDefinitionRepository> nacosRepoProvider,
            ObjectProvider<GatewayRouteRefreshListener> routeRefreshListenerProvider,
            Environment environment,
            ObjectProvider<ReactiveGatewayNonceValidator> nonceValidatorProvider,
            ObjectProvider<ReactiveCorsOriginProvider> corsProvidersProvider,
            @Nullable ObjectProvider<GatewayMetricsManager> metricsManagerProvider) {
        this.propertiesProvider = propertiesProvider;
        this.nacosRepoProvider = nacosRepoProvider;
        this.routeRefreshListenerProvider = routeRefreshListenerProvider;
        this.environment = environment;
        this.nonceValidatorProvider = nonceValidatorProvider;
        this.corsProvidersProvider = corsProvidersProvider;
        this.metricsManagerProvider = metricsManagerProvider;
    }

    @ReadOperation
    public GatewayPanoramaReport report() {
        AtengGatewayProperties props = propertiesProvider != null ? propertiesProvider.getIfAvailable() : null;
        if (props == null) {
            props = new AtengGatewayProperties();
        }

        NacosRouteDefinitionRepository nacosRepo = nacosRepoProvider != null ? nacosRepoProvider.getIfAvailable() : null;
        GatewayRouteRefreshListener refreshListener = routeRefreshListenerProvider != null ? routeRefreshListenerProvider.getIfAvailable() : null;
        GatewayMetricsManager metricsManager = metricsManagerProvider != null
                ? metricsManagerProvider.getIfAvailable() : GatewayMetricsManager.getActiveInstance();

        String gatewayId = environment != null
                ? environment.getProperty("spring.application.name", "ateng-gateway")
                : "ateng-gateway";

        // 1. 动态双轨路由诊断（刷新异常信息自动清洗截断）
        AtengGatewayDynamicRouteProperties routeProps = props.getDynamicRoute() != null
                ? props.getDynamicRoute() : new AtengGatewayDynamicRouteProperties();

        int nacosRouteCount = nacosRepo != null ? nacosRepo.getRouteCount() : 0;
        boolean nacosHealthy = nacosRepo == null || nacosRepo.isSnapshotHealthy();
        Long nacosRefreshTime = nacosRepo != null ? nacosRepo.getLastRefreshTime() : null;
        Boolean nacosRefreshSuccess = nacosRepo != null ? nacosRepo.getLastRefreshSuccess() : null;
        String nacosRefreshError = sanitizeErrorMessage(nacosRepo != null ? nacosRepo.getLastRefreshError() : null);

        GatewayPanoramaReport.NacosRouteReport nacosReport = new GatewayPanoramaReport.NacosRouteReport(
                routeProps.isEnabled(),
                routeProps.getDataId(),
                routeProps.getGroup(),
                nacosRouteCount,
                nacosHealthy,
                nacosRefreshTime,
                nacosRefreshSuccess,
                nacosRefreshError
        );

        int mainRouteCount = refreshListener != null ? refreshListener.getRouteCount() : 0;
        int mainFilterCount = refreshListener != null ? refreshListener.getDefaultFilterCount() : 0;
        boolean mainHealthy = refreshListener == null || refreshListener.isSnapshotHealthy();
        Long mainRefreshTime = refreshListener != null ? refreshListener.getLastRefreshTime() : null;
        Boolean mainRefreshSuccess = refreshListener != null ? refreshListener.getLastRefreshSuccess() : null;
        String mainRefreshError = sanitizeErrorMessage(refreshListener != null ? refreshListener.getLastRefreshError() : null);

        GatewayPanoramaReport.MainConfigRouteReport mainReport = new GatewayPanoramaReport.MainConfigRouteReport(
                mainRouteCount,
                mainFilterCount,
                mainHealthy,
                mainRefreshTime,
                mainRefreshSuccess,
                mainRefreshError
        );

        Set<String> uniqueRouteIds = new HashSet<>();
        if (nacosRepo != null) {
            uniqueRouteIds.addAll(nacosRepo.getRoutesSnapshot().keySet());
        }
        if (refreshListener != null) {
            for (RouteDefinition route : refreshListener.getLastKnownGoodRoutes()) {
                if (route != null && StringUtils.hasText(route.getId())) {
                    uniqueRouteIds.add(route.getId());
                }
            }
        }
        int totalRouteCount = uniqueRouteIds.size();
        boolean dualTrackEnabled = routeProps.isEnabled() && nacosRepo != null && refreshListener != null;

        GatewayPanoramaReport.DynamicRouteReport dynamicRouteReport = new GatewayPanoramaReport.DynamicRouteReport(
                routeProps.isEnabled(),
                dualTrackEnabled,
                totalRouteCount,
                nacosReport,
                mainReport
        );

        // 2. 金丝雀灰度负载均衡诊断
        AtengGatewayTrafficProperties trafficProps = props.getTraffic() != null
                ? props.getTraffic() : new AtengGatewayTrafficProperties();
        String cacheTtlStr = formatDuration(trafficProps.getCacheTtl(), "3s");
        GatewayPanoramaReport.GrayLoadBalancerReport grayReport = new GatewayPanoramaReport.GrayLoadBalancerReport(
                trafficProps.isEnabled(),
                trafficProps.isFallbackToDefault(),
                cacheTtlStr,
                trafficProps.getZone()
        );

        // 3. 零信任边缘安全、开放协议与动态 CORS 诊断
        AtengGatewaySecurityProperties secProps = props.getSecurity() != null
                ? props.getSecurity() : new AtengGatewaySecurityProperties();
        AtengGatewaySignProperties signProps = props.getSign() != null
                ? props.getSign() : new AtengGatewaySignProperties();
        AtengGatewayCryptoProperties cryptoProps = props.getCrypto() != null
                ? props.getCrypto() : new AtengGatewayCryptoProperties();
        AtengGatewayCorsProperties corsProps = props.getCors() != null
                ? props.getCors() : new AtengGatewayCorsProperties();

        String defaultLoginType = StringUtils.hasText(secProps.getDefaultLoginType())
                ? secProps.getDefaultLoginType().trim() : "login";
        int loginTypeMappingCount = 0;
        if (secProps.getLoginTypeMappings() != null) {
            for (List<String> patterns : secProps.getLoginTypeMappings().values()) {
                if (patterns != null) {
                    loginTypeMappingCount += patterns.size();
                }
            }
        }
        boolean wsTicketEnabled = secProps.getWsTicket() != null && secProps.getWsTicket().isEnabled();
        long wsMaxFrameBytes = (props.getWebsocket() != null && props.getWebsocket().getMaxFramePayloadLength() != null)
                ? props.getWebsocket().getMaxFramePayloadLength().toBytes()
                : 512L * 1024L;

        int excludePathsCount = countNonBlank(secProps.getExcludePaths());
        int anonymousOnlyPathsCount = countNonBlank(secProps.getAnonymousOnlyPaths());
        int overlappingCount = (excludePathsCount > 0 && anonymousOnlyPathsCount > 0)
                ? countOverlappingPatterns(secProps.getExcludePaths(), secProps.getAnonymousOnlyPaths())
                : 0;

        int customCorsProvidersCount = 0;
        boolean hasBeanPropertiesProvider = false;
        if (corsProvidersProvider != null) {
            for (ReactiveCorsOriginProvider provider : corsProvidersProvider) {
                if (provider != null) {
                    customCorsProvidersCount++;
                    if (provider instanceof PropertiesReactiveCorsOriginProvider) {
                        hasBeanPropertiesProvider = true;
                    }
                }
            }
        }
        int validYamlCorsRulesCount = 0;
        int emptyOriginCorsRulesCount = 0;
        if (corsProps.getRules() != null && !corsProps.getRules().isEmpty()) {
            for (CorsRuleProperties rule : corsProps.getRules()) {
                if (rule == null || countNonBlank(rule.getPathPatterns()) == 0) {
                    continue;
                }
                validYamlCorsRulesCount++;
                if (!rule.isPublicReadOnly() && countNonBlank(rule.getAllowedOrigins()) == 0) {
                    emptyOriginCorsRulesCount++;
                }
            }
        }
        int dynamicCorsProviderCount = customCorsProvidersCount
                + (!hasBeanPropertiesProvider && validYamlCorsRulesCount > 0 ? 1 : 0);
        boolean dynamicCorsEnabled = corsProps.isEnabled() && dynamicCorsProviderCount > 0;

        List<String> protocolBoundaryWarnings = buildProtocolBoundaryWarnings(
                overlappingCount, anonymousOnlyPathsCount, dynamicCorsEnabled,
                signProps, cryptoProps, emptyOriginCorsRulesCount);

        int effectiveSanitizeCount = secProps.resolveEffectiveSanitizeHeaders().size();
        GatewayPanoramaReport.EdgeSecurityReport secReport = new GatewayPanoramaReport.EdgeSecurityReport(
                secProps.isEnabled(),
                secProps.isSaTokenEnabled(),
                secProps.isPathValidationEnabled(),
                secProps.isHeaderSanitizeEnabled(),
                secProps.isClientIpEnabled(),
                secProps.isIpFilterEnabled(),
                secProps.getIpBlacklist() != null ? secProps.getIpBlacklist().size() : 0,
                secProps.getIpWhitelist() != null ? secProps.getIpWhitelist().size() : 0,
                effectiveSanitizeCount,
                defaultLoginType,
                loginTypeMappingCount,
                wsTicketEnabled,
                secProps.isStripSubprotocolBearer(),
                wsMaxFrameBytes,
                excludePathsCount,
                anonymousOnlyPathsCount,
                overlappingCount,
                dynamicCorsEnabled,
                dynamicCorsProviderCount,
                protocolBoundaryWarnings
        );

        // 4. 开放接口 API 签名防篡改诊断
        String timestampThresholdStr = formatDuration(signProps.getTimestampThreshold(), "5m");
        String canonicalModeStr = signProps.getCanonicalMode() != null
                ? signProps.getCanonicalMode().name() : "LEGACY";
        String signAlgStr = signProps.getAlgorithm() != null
                ? signProps.getAlgorithm().name() : "HMAC_SHA256";
        String reactiveNonceMode = resolveReactiveNonceMode(signProps);
        GatewayPanoramaReport.SignGuardReport signReport = new GatewayPanoramaReport.SignGuardReport(
                signProps.isEnabled(),
                signProps.isBodyEnabled(),
                timestampThresholdStr,
                signProps.getIncludePaths() != null ? signProps.getIncludePaths().size() : 0,
                signProps.getExcludePaths() != null ? signProps.getExcludePaths().size() : 0,
                canonicalModeStr,
                signAlgStr,
                signProps.isSignResponse(),
                reactiveNonceMode
        );

        // 5. 边缘 API 混合加解密防窃听诊断
        String cryptoAlgStr = cryptoProps.getAlgorithm() != null
                ? cryptoProps.getAlgorithm().name() : "RSA_AES_GCM";
        String cryptoRespModeStr = cryptoProps.getResponseKeyMode() != null
                ? cryptoProps.getResponseKeyMode().name() : "CLIENT_PUBLIC_KEY";
        String activeKeyId = StringUtils.hasText(cryptoProps.getActiveKeyId())
                ? cryptoProps.getActiveKeyId().trim() : "v1";
        GatewayPanoramaReport.CryptoGuardReport cryptoReport = new GatewayPanoramaReport.CryptoGuardReport(
                cryptoProps.isEnabled(),
                cryptoAlgStr,
                cryptoRespModeStr,
                activeKeyId,
                cryptoProps.getKeys() != null ? cryptoProps.getKeys().size() : 0,
                cryptoProps.resolveEffectiveAadMode() != io.github.atengk.cloud.gateway.crypto.enums.GatewayCryptoAadMode.NONE,
                cryptoProps.isRequired(),
                cryptoProps.getIncludePaths() != null ? cryptoProps.getIncludePaths().size() : 0,
                cryptoProps.getExcludePaths() != null ? cryptoProps.getExcludePaths().size() : 0
        );

        // 6. 可观测性与运行时模式诊断
        AtengGatewayOpenApiProperties openApiProps = props.getOpenapi();
        String openApiGuardMode = (openApiProps != null && openApiProps.isEnabled() && openApiProps.getGuardMode() != null)
                ? openApiProps.getGuardMode().name()
                : "DISABLED";
        boolean registryBound = metricsManager != null && metricsManager.isRegistryBound();
        Map<String, Long> counters = metricsManager != null
                ? metricsManager.snapshotCounters() : Collections.emptyMap();
        GatewayPanoramaReport.ObservabilityReport observabilityReport = new GatewayPanoramaReport.ObservabilityReport(
                registryBound,
                openApiGuardMode,
                resolveSaTokenDaoMode(),
                effectiveSanitizeCount,
                counters
        );

        boolean overallHealthy = nacosHealthy && mainHealthy;
        String status = overallHealthy ? "UP" : "DEGRADED";

        return new GatewayPanoramaReport(
                status,
                gatewayId,
                System.currentTimeMillis(),
                dynamicRouteReport,
                grayReport,
                secReport,
                signReport,
                cryptoReport,
                observabilityReport
        );
    }

    private String resolveSaTokenDaoMode() {
        try {
            SaTokenDao dao = SaManager.getSaTokenDao();
            if (dao == null) {
                return "NONE";
            }
            String name = dao.getClass().getSimpleName();
            if (name.contains("ReactiveGatewaySaTokenRedisDao")) {
                return "REDIS_REACTIVE";
            }
            if (name.contains("GatewaySaTokenRedisDao")) {
                return "REDIS_SYNC";
            }
            if (name.contains("DefaultImpl")) {
                return "IN_MEMORY";
            }
            return "CUSTOM";
        } catch (Throwable ignored) {
            return "UNAVAILABLE";
        }
    }

    private String resolveReactiveNonceMode(AtengGatewaySignProperties signProps) {
        ReactiveGatewayNonceValidator validator = nonceValidatorProvider != null
                ? nonceValidatorProvider.getIfAvailable()
                : null;
        if (validator == null) {
            return signProps.isEnabled() ? "IN_MEMORY" : "DISABLED";
        }
        if ("io.github.atengk.cloud.gateway.provider.RedisReactiveGatewayNonceValidator"
                .equals(validator.getClass().getName())) {
            return "REDIS";
        }
        if (validator instanceof LegacyGatewayNonceValidatorAdapter) {
            return "LEGACY_ADAPTER";
        }
        if (validator instanceof InMemoryReactiveGatewayNonceValidator) {
            return "IN_MEMORY";
        }
        return "CUSTOM";
    }

    /**
     * 格式化时长字符串（精确保留亚秒毫秒粒度，避免 {@code 500ms} 被截断为 {@code 0s}）
     */
    static String formatDuration(@Nullable Duration duration, String defaultVal) {
        if (duration == null) {
            return defaultVal;
        }
        long millis = duration.toMillis();
        if (millis == 0L) {
            return "0s";
        }
        if (millis % 60_000L == 0L && millis >= 60_000L) {
            return (millis / 60_000L) + "m";
        }
        if (millis % 1000L == 0L) {
            return (millis / 1000L) + "s";
        }
        return millis + "ms";
    }

    @Nullable
    private static String sanitizeErrorMessage(@Nullable String rawError) {
        if (!StringUtils.hasText(rawError)) {
            return null;
        }
        return GatewayPathNormalizer.sanitizeForLog(rawError, MAX_ERROR_MESSAGE_LENGTH);
    }

    private static int countNonBlank(@Nullable List<String> items) {
        if (items == null || items.isEmpty()) {
            return 0;
        }
        int count = 0;
        for (String item : items) {
            if (StringUtils.hasText(item)) {
                count++;
            }
        }
        return count;
    }

    private static int countOverlappingPatterns(List<String> excludes, List<String> anonymousOnly) {
        Set<String> excludeSet = new HashSet<>();
        for (String exclude : excludes) {
            if (StringUtils.hasText(exclude)) {
                excludeSet.add(exclude.trim());
            }
        }
        if (excludeSet.isEmpty()) {
            return 0;
        }
        Set<String> overlapped = new HashSet<>();
        for (String anon : anonymousOnly) {
            if (StringUtils.hasText(anon)) {
                String trimmed = anon.trim();
                if (excludeSet.contains(trimmed)) {
                    overlapped.add(trimmed);
                }
            }
        }
        return overlapped.size();
    }

    private static List<String> buildProtocolBoundaryWarnings(int overlappingCount,
                                                              int anonymousOnlyPathsCount,
                                                              boolean dynamicCorsEnabled,
                                                              AtengGatewaySignProperties signProps,
                                                              AtengGatewayCryptoProperties cryptoProps,
                                                              int emptyOriginCorsRulesCount) {
        boolean globalSignWithoutExclude = signProps.isEnabled()
                && countNonBlank(signProps.getIncludePaths()) == 0
                && countNonBlank(signProps.getExcludePaths()) == 0;
        boolean globalCryptoWithoutExclude = cryptoProps.isEnabled()
                && countNonBlank(cryptoProps.getIncludePaths()) == 0
                && countNonBlank(cryptoProps.getExcludePaths()) == 0;
        boolean needsGlobalExcludeReminder = (globalSignWithoutExclude || globalCryptoWithoutExclude)
                && (anonymousOnlyPathsCount > 0 || dynamicCorsEnabled);

        if (overlappingCount == 0 && !needsGlobalExcludeReminder && emptyOriginCorsRulesCount == 0) {
            return List.of();
        }
        List<String> warnings = new ArrayList<>(3);
        if (overlappingCount > 0) {
            warnings.add("存在 " + overlappingCount
                    + " 条路径同时配置在 exclude-paths 与 anonymous-only-paths 中，建议开放协议入口仅保留 anonymous-only-paths 以免语义混淆");
        }
        if (needsGlobalExcludeReminder) {
            warnings.add("已开启全局签名或报文加解密（include-paths 与 exclude-paths 均为空），建议将开放标准协议与只读发现端点纳入对应 exclude-paths 防止表单或发现报文被拦截转换");
        }
        if (emptyOriginCorsRulesCount > 0) {
            warnings.add("存在 " + emptyOriginCorsRulesCount
                    + " 条未开启 public-read-only 且未声明 allowed-origins 的动态 CORS 规则，运行时将按 Fail-Closed 拒绝跨站请求");
        }
        return List.copyOf(warnings);
    }
}
