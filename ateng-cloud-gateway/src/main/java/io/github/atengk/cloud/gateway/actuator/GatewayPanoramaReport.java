package io.github.atengk.cloud.gateway.actuator;

import java.io.Serializable;
import java.util.Collections;
import java.util.List;
import java.util.Map;

/**
 * 响应式 API 网关全景健康与运维诊断结构化报告对象
 *
 * <p>核心契约：
 * <ul>
 *     <li><b>六维只读聚合</b>：聚合动态双轨路由、金丝雀灰度负载均衡、零信任边缘安全、开放接口签名防卫、
 *     边缘报文混合加解密与运行时可观测计数快照；</li>
 *     <li><b>零泄漏机密脱敏</b>：IP 黑白名单、敏感标头与密钥版本仅输出规则/版本计数，异常详情统一清洗截断；</li>
 *     <li><b>非阻塞无锁快照</b>：指标 100% 提取自内存原子快照，微秒级极速响应，零外部网络 IO 阻塞。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-31
 */
public record GatewayPanoramaReport(
        String status,
        String gatewayId,
        long timestamp,
        DynamicRouteReport dynamicRoute,
        GrayLoadBalancerReport grayLoadBalancer,
        EdgeSecurityReport edgeSecurity,
        SignGuardReport signGuard,
        CryptoGuardReport cryptoGuard,
        ObservabilityReport observability
) implements Serializable {

    public GatewayPanoramaReport(
            String status,
            String gatewayId,
            long timestamp,
            DynamicRouteReport dynamicRoute,
            GrayLoadBalancerReport grayLoadBalancer,
            EdgeSecurityReport edgeSecurity,
            SignGuardReport signGuard
    ) {
        this(status, gatewayId, timestamp, dynamicRoute, grayLoadBalancer, edgeSecurity, signGuard,
                new CryptoGuardReport(false, "RSA_AES_GCM", "CLIENT_PUBLIC_KEY", "v1", 0, false, true, 0, 0),
                ObservabilityReport.EMPTY);
    }

    public GatewayPanoramaReport(
            String status,
            String gatewayId,
            long timestamp,
            DynamicRouteReport dynamicRoute,
            GrayLoadBalancerReport grayLoadBalancer,
            EdgeSecurityReport edgeSecurity,
            SignGuardReport signGuard,
            CryptoGuardReport cryptoGuard
    ) {
        this(status, gatewayId, timestamp, dynamicRoute, grayLoadBalancer, edgeSecurity, signGuard,
                cryptoGuard, ObservabilityReport.EMPTY);
    }

    /**
     * 动态双轨路由诊断数据
     */
    public record DynamicRouteReport(
            boolean enabled,
            boolean dualTrackEnabled,
            int totalRouteCount,
            NacosRouteReport nacosRoute,
            MainConfigRouteReport mainConfigRoute
    ) implements Serializable {}

    /**
     * Nacos 独立动态路由快照数据
     */
    public record NacosRouteReport(
            boolean enabled,
            String dataId,
            String group,
            int routeCount,
            boolean snapshotHealthy,
            Long lastRefreshTime,
            Boolean lastRefreshSuccess,
            String lastRefreshError
    ) implements Serializable {}

    /**
     * 主配置文件动态路由快照数据
     */
    public record MainConfigRouteReport(
            int routeCount,
            int defaultFilterCount,
            boolean snapshotHealthy,
            Long lastRefreshTime,
            Boolean lastRefreshSuccess,
            String lastRefreshError
    ) implements Serializable {}

    /**
     * 全链路流量染色与金丝雀灰度负载均衡诊断数据
     */
    public record GrayLoadBalancerReport(
            boolean enabled,
            boolean fallbackToDefault,
            String cacheTtl,
            String zone
    ) implements Serializable {}

    /**
     * 零信任边缘防卫与安全清洗诊断数据
     */
    public record EdgeSecurityReport(
            boolean enabled,
            boolean saTokenEnabled,
            boolean pathValidationEnabled,
            boolean headerSanitizeEnabled,
            boolean clientIpEnabled,
            boolean ipFilterEnabled,
            int ipBlacklistCount,
            int ipWhitelistCount,
            int sanitizeHeadersCount,
            String defaultLoginType,
            int loginTypeMappingCount,
            boolean wsTicketEnabled,
            boolean stripSubprotocolBearer,
            long wsMaxFramePayloadBytes,
            int excludePathsCount,
            int anonymousOnlyPathsCount,
            int overlappingExcludeAndAnonymousCount,
            boolean dynamicCorsEnabled,
            int dynamicCorsProviderCount,
            List<String> protocolBoundaryWarnings
    ) implements Serializable {

        public EdgeSecurityReport {
            protocolBoundaryWarnings = (protocolBoundaryWarnings == null || protocolBoundaryWarnings.isEmpty())
                    ? List.of()
                    : List.copyOf(protocolBoundaryWarnings);
        }

        public EdgeSecurityReport(
                boolean enabled,
                boolean saTokenEnabled,
                boolean pathValidationEnabled,
                boolean headerSanitizeEnabled,
                boolean clientIpEnabled,
                boolean ipFilterEnabled,
                int ipBlacklistCount,
                int ipWhitelistCount,
                int sanitizeHeadersCount
        ) {
            this(enabled, saTokenEnabled, pathValidationEnabled, headerSanitizeEnabled,
                    clientIpEnabled, ipFilterEnabled, ipBlacklistCount, ipWhitelistCount,
                    sanitizeHeadersCount, "login", 0, false, false, 512L * 1024L,
                    0, 0, 0, false, 0, List.of());
        }

        public EdgeSecurityReport(
                boolean enabled,
                boolean saTokenEnabled,
                boolean pathValidationEnabled,
                boolean headerSanitizeEnabled,
                boolean clientIpEnabled,
                boolean ipFilterEnabled,
                int ipBlacklistCount,
                int ipWhitelistCount,
                int sanitizeHeadersCount,
                String defaultLoginType,
                int loginTypeMappingCount
        ) {
            this(enabled, saTokenEnabled, pathValidationEnabled, headerSanitizeEnabled,
                    clientIpEnabled, ipFilterEnabled, ipBlacklistCount, ipWhitelistCount,
                    sanitizeHeadersCount, defaultLoginType, loginTypeMappingCount, false, false, 512L * 1024L,
                    0, 0, 0, false, 0, List.of());
        }

        public EdgeSecurityReport(
                boolean enabled,
                boolean saTokenEnabled,
                boolean pathValidationEnabled,
                boolean headerSanitizeEnabled,
                boolean clientIpEnabled,
                boolean ipFilterEnabled,
                int ipBlacklistCount,
                int ipWhitelistCount,
                int sanitizeHeadersCount,
                String defaultLoginType,
                int loginTypeMappingCount,
                boolean wsTicketEnabled,
                boolean stripSubprotocolBearer,
                long wsMaxFramePayloadBytes
        ) {
            this(enabled, saTokenEnabled, pathValidationEnabled, headerSanitizeEnabled,
                    clientIpEnabled, ipFilterEnabled, ipBlacklistCount, ipWhitelistCount,
                    sanitizeHeadersCount, defaultLoginType, loginTypeMappingCount,
                    wsTicketEnabled, stripSubprotocolBearer, wsMaxFramePayloadBytes,
                    0, 0, 0, false, 0, List.of());
        }
    }

    /**
     * 开放接口 API 签名防篡改与 Nonce 防重放诊断数据
     */
    public record SignGuardReport(
            boolean enabled,
            boolean bodyEnabled,
            String timestampThreshold,
            int includePathsCount,
            int excludePathsCount,
            String canonicalMode,
            String algorithm,
            boolean signResponse,
            String reactiveNonceMode
    ) implements Serializable {

        public SignGuardReport(
                boolean enabled,
                boolean bodyEnabled,
                String timestampThreshold,
                int includePathsCount,
                int excludePathsCount
        ) {
            this(enabled, bodyEnabled, timestampThreshold, includePathsCount, excludePathsCount,
                    "LEGACY", "HMAC_SHA256", false, "IN_MEMORY");
        }
    }

    /**
     * 边缘 API 报文混合加解密防窃听诊断数据（零密钥泄密）
     */
    public record CryptoGuardReport(
            boolean enabled,
            String algorithm,
            String responseKeyMode,
            String activeKeyId,
            int keyVersionCount,
            boolean bindAad,
            boolean required,
            int includePathsCount,
            int excludePathsCount
    ) implements Serializable {}

    /**
     * 网关运行时可观测性与治理事件计数诊断数据
     */
    public record ObservabilityReport(
            boolean meterRegistryBound,
            String openApiGuardMode,
            String saTokenDaoMode,
            int effectiveSanitizeHeadersCount,
            Map<String, Long> governanceCounters
    ) implements Serializable {

        public static final ObservabilityReport EMPTY = new ObservabilityReport(
                false, "DISABLED", "DEFAULT", 0, Collections.emptyMap());

        public ObservabilityReport {
            governanceCounters = (governanceCounters == null || governanceCounters.isEmpty())
                    ? Collections.emptyMap()
                    : Collections.unmodifiableMap(governanceCounters);
        }
    }
}
