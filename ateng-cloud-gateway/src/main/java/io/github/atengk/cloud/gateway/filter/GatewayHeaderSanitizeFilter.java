package io.github.atengk.cloud.gateway.filter;

import io.github.atengk.boot.core.code.CommonResultCode;
import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import io.github.atengk.cloud.gateway.properties.AtengGatewaySecurityProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewaySignProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewayTenantProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewayTrafficProperties;
import io.github.atengk.cloud.gateway.util.GatewayPathNormalizer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.Ordered;
import org.springframework.http.HttpHeaders;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * 入站敏感标头物理剥离清洗边缘 WebFilter
 *
 * <p>升阶至 {@link WebFilter}（{@link GatewayConstants#ORDER_HEADER_SANITIZE}，位于路径防卫、真实 IP 与 IP 黑名单之后、
 * 动态 CORS/OpenAPI/路由与鉴权之前）：
 * <ol>
 *     <li>强制合并不可被 YAML 覆写清空的核心零信任必洗头（含 {@code X-User-Id}、{@code X-Tenant-Id}、{@code X-Ignore-Tenant}、
 *     {@code Same-Token} 全变体、{@code TX_XID}/{@code TX_BRANCH_TYPE}、{@code X-Origin-Service}、{@code X-Gateway-Caller}、
 *     {@code X-Traffic-Lane}/{@code X-Traffic-Rule}、自定义 {@code tenant.header-name} 及全部签名 {@code apps.*.trusted-headers}）；</li>
 *     <li>当流量染色关闭或 {@code allow-inbound-tag=false} 时同步物理剥离外部 {@code X-Traffic-Tag}；</li>
 *     <li>严格以 {@code tenant.enabled} 守卫 {@code allow-header} 与 {@code allow-header-paths}，防止关闭租户过滤器后未校验标头裸透下游；</li>
 *     <li>超管切租户暂存 {@code ATTR_REQUESTED_TENANT_ID} 时同步执行多值冲突与控制字符 Fail-Fast 校验；</li>
 *     <li>清洗完成后按开关向下游注入权威 {@code X-Gateway-Caller}（供下游 Sentinel {@code AtengRequestOriginParser} 溯源）。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class GatewayHeaderSanitizeFilter implements WebFilter, Ordered {

    private static final Logger log = LoggerFactory.getLogger(GatewayHeaderSanitizeFilter.class);

    @Nullable
    private final AtengGatewaySecurityProperties securityProperties;
    @Nullable
    private final AtengGatewayTenantProperties tenantProperties;
    @Nullable
    private final AtengGatewaySignProperties signProperties;
    @Nullable
    private final AtengGatewayTrafficProperties trafficProperties;
    @Nullable
    private final String gatewayCallerName;
    private volatile CachedSanitizeHeaders cachedHeaders;

    public GatewayHeaderSanitizeFilter(@Nullable AtengGatewaySecurityProperties securityProperties) {
        this(securityProperties, null, null, null, null);
    }

    public GatewayHeaderSanitizeFilter(@Nullable AtengGatewaySecurityProperties securityProperties,
                                       @Nullable AtengGatewayTenantProperties tenantProperties) {
        this(securityProperties, tenantProperties, null, null, null);
    }

    public GatewayHeaderSanitizeFilter(@Nullable AtengGatewaySecurityProperties securityProperties,
                                       @Nullable AtengGatewayTenantProperties tenantProperties,
                                       @Nullable AtengGatewaySignProperties signProperties) {
        this(securityProperties, tenantProperties, signProperties, null, null);
    }

    public GatewayHeaderSanitizeFilter(@Nullable AtengGatewaySecurityProperties securityProperties,
                                       @Nullable AtengGatewayTenantProperties tenantProperties,
                                       @Nullable AtengGatewaySignProperties signProperties,
                                       @Nullable AtengGatewayTrafficProperties trafficProperties,
                                       @Nullable String gatewayCallerName) {
        this.securityProperties = securityProperties;
        this.tenantProperties = tenantProperties;
        this.signProperties = signProperties;
        this.trafficProperties = trafficProperties;
        this.gatewayCallerName = StringUtils.hasText(gatewayCallerName) ? gatewayCallerName.trim() : null;
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        List<String> headersToSanitize = resolveSanitizeHeaders();

        String tenantHeaderName = (tenantProperties != null && StringUtils.hasText(tenantProperties.getHeaderName()))
                ? tenantProperties.getHeaderName().trim()
                : GatewayConstants.X_TENANT_ID;

        // allowHeader 与 allowHeaderPaths 均必须受 tenant.enabled 守卫，防止关闭租户过滤器后未校验标头裸透下游
        boolean allowTenantHeader = tenantProperties != null
                && tenantProperties.isEnabled()
                && (tenantProperties.isAllowHeader()
                || GatewayTenantFilter.matchesAllowHeaderPath(exchange, tenantProperties.getAllowHeaderPaths()));
        boolean captureRequestedTenant = tenantProperties != null
                && tenantProperties.isEnabled()
                && tenantProperties.isAllowSuperAdminSwitch();

        HttpHeaders currentHeaders = exchange.getRequest().getHeaders();
        if (captureRequestedTenant) {
            List<String> rawTenants = currentHeaders.get(tenantHeaderName);
            if (rawTenants != null && !rawTenants.isEmpty()) {
                String captured = extractSingleCleanTenantHeader(rawTenants, tenantHeaderName, exchange);
                if (captured != null) {
                    if (INVALID_MARKER.equals(captured)) {
                        return Mono.error(new BusinessException(CommonResultCode.BAD_REQUEST, "非法租户标识格式"));
                    }
                    exchange.getAttributes().put(GatewayConstants.ATTR_REQUESTED_TENANT_ID, captured);
                }
            }
        }

        boolean injectCaller = (securityProperties == null || securityProperties.isInjectGatewayCaller())
                && StringUtils.hasText(gatewayCallerName);

        boolean containsSensitiveHeader = false;
        for (String headerName : headersToSanitize) {
            if (allowTenantHeader && headerName.equalsIgnoreCase(tenantHeaderName)) {
                continue;
            }
            if (currentHeaders.containsKey(headerName)) {
                containsSensitiveHeader = true;
                break;
            }
        }

        if (!containsSensitiveHeader && !injectCaller) {
            return chain.filter(exchange);
        }

        ServerHttpRequest mutatedRequest = exchange.getRequest().mutate()
                .headers(httpHeaders -> {
                    for (String headerName : headersToSanitize) {
                        if (allowTenantHeader && headerName.equalsIgnoreCase(tenantHeaderName)) {
                            continue;
                        }
                        if (httpHeaders.containsKey(headerName)) {
                            log.debug("网关边缘清洗：物理剥离入站敏感标头 [{}]", headerName);
                            httpHeaders.remove(headerName);
                        }
                    }
                    // 先洗后注：若开启调用源注入则写入网关权威身份供下游 Sentinel 溯源
                    if (injectCaller) {
                        httpHeaders.set(GatewayConstants.X_GATEWAY_CALLER, gatewayCallerName);
                    }
                })
                .build();

        return chain.filter(exchange.mutate().request(mutatedRequest).build());
    }

    private static final String INVALID_MARKER = "\0INVALID";

    /**
     * 校验暂存的超管切换目标租户请求头（拒控制字符与多值冲突）
     */
    @Nullable
    private static String extractSingleCleanTenantHeader(List<String> rawValues,
                                                         String headerName,
                                                         ServerWebExchange exchange) {
        String resolved = null;
        for (String raw : rawValues) {
            if (raw == null) {
                continue;
            }
            if (GatewayPathNormalizer.containsControlChars(raw)) {
                log.warn("网关边缘清洗：拦截含控制字符的入站租户头: header=[{}], path=[{}]",
                        headerName, GatewayPathNormalizer.sanitizeForLog(exchange.getRequest().getPath().value(), 128));
                return INVALID_MARKER;
            }
            String trimmed = raw.trim();
            if (trimmed.isEmpty()) {
                continue;
            }
            if (resolved == null) {
                resolved = trimmed;
            } else if (!resolved.equals(trimmed)) {
                log.warn("网关边缘清洗：拦截多值冲突的入站租户头: header=[{}], path=[{}]",
                        headerName, GatewayPathNormalizer.sanitizeForLog(exchange.getRequest().getPath().value(), 128));
                return INVALID_MARKER;
            }
        }
        return resolved;
    }

    List<String> resolveSanitizeHeaders() {
        int sig = computeSignature();
        CachedSanitizeHeaders cached = cachedHeaders;
        if (cached != null && cached.signature() == sig) {
            return cached.headers();
        }

        Map<String, String> merged = new LinkedHashMap<>();
        // 1. 不可被 YAML 清空的核心必洗标头 + 用户配置的 sanitizeHeaders / extraSanitizeHeaders
        List<String> baseHeaders = securityProperties != null
                ? securityProperties.resolveEffectiveSanitizeHeaders()
                : AtengGatewaySecurityProperties.CORE_SANITIZE_HEADERS;
        for (String header : baseHeaders) {
            addHeaderIfValid(merged, header, null);
        }

        // 2. 自动纳入自定义多租户标头名称（防止自定义 header-name 绕过边缘清洗）
        if (tenantProperties != null && StringUtils.hasText(tenantProperties.getHeaderName())) {
            addHeaderIfValid(merged, tenantProperties.getHeaderName(), null);
        }

        // 3. 若流量染色已关闭或禁止外部直接染色（allowInboundTag=false），物理剥离外部 X-Traffic-Tag
        if (trafficProperties != null && (!trafficProperties.isEnabled() || !trafficProperties.isAllowInboundTag())) {
            addHeaderIfValid(merged, GatewayConstants.X_TRAFFIC_TAG, null);
        }

        // 4. 聚合签名模块所有顶层与单应用级（apps.*.trustedHeaders）受信透传标头（自动避让入站签名凭据四头）
        if (signProperties != null) {
            Set<String> inboundCredentialHeaders = signProperties.isEnabled()
                    ? resolveInboundSignCredentialHeaders(signProperties)
                    : Set.of();
            addHeaderIfValid(merged, signProperties.getTrustedAppIdHeader(), inboundCredentialHeaders);
            addHeaderIfValid(merged, signProperties.getTrustedTenantIdHeader(), inboundCredentialHeaders);
            if (signProperties.getTrustedHeaders() != null) {
                for (String trustedHeader : signProperties.getTrustedHeaders()) {
                    addHeaderIfValid(merged, trustedHeader, inboundCredentialHeaders);
                }
            }
            if (signProperties.getApps() != null) {
                for (AtengGatewaySignProperties.SignAppProperties appProps : signProperties.getApps().values()) {
                    if (appProps != null && appProps.getTrustedHeaders() != null) {
                        for (String appTrustedHeader : appProps.getTrustedHeaders().keySet()) {
                            addHeaderIfValid(merged, appTrustedHeader, inboundCredentialHeaders);
                        }
                    }
                }
            }
        }

        List<String> result = merged.isEmpty() ? List.of() : List.copyOf(merged.values());
        cachedHeaders = new CachedSanitizeHeaders(sig, result);
        return result;
    }

    private int computeSignature() {
        int hash = 1;
        if (securityProperties != null) {
            hash = 31 * hash + Objects.hashCode(securityProperties.getSanitizeHeaders());
            hash = 31 * hash + Objects.hashCode(securityProperties.getExtraSanitizeHeaders());
        }
        if (tenantProperties != null) {
            hash = 31 * hash + Objects.hashCode(tenantProperties.getHeaderName());
        }
        if (trafficProperties != null) {
            hash = 31 * hash + Boolean.hashCode(trafficProperties.isEnabled());
            hash = 31 * hash + Boolean.hashCode(trafficProperties.isAllowInboundTag());
        }
        if (signProperties != null) {
            hash = 31 * hash + Boolean.hashCode(signProperties.isEnabled());
            hash = 31 * hash + Objects.hashCode(signProperties.getTrustedAppIdHeader());
            hash = 31 * hash + Objects.hashCode(signProperties.getTrustedTenantIdHeader());
            hash = 31 * hash + Objects.hashCode(signProperties.getTrustedHeaders());
            if (signProperties.getApps() != null) {
                for (var entry : signProperties.getApps().entrySet()) {
                    hash = 31 * hash + Objects.hashCode(entry.getKey());
                    if (entry.getValue() != null && entry.getValue().getTrustedHeaders() != null) {
                        hash = 31 * hash + entry.getValue().getTrustedHeaders().keySet().hashCode();
                    }
                }
            }
        }
        return hash;
    }

    private static Set<String> resolveInboundSignCredentialHeaders(AtengGatewaySignProperties signProps) {
        Set<String> credentials = new LinkedHashSet<>();
        addLower(credentials, StringUtils.hasText(signProps.getHeaderAppId())
                ? signProps.getHeaderAppId() : GatewayConstants.X_APP_ID);
        addLower(credentials, StringUtils.hasText(signProps.getHeaderTimestamp())
                ? signProps.getHeaderTimestamp() : GatewayConstants.X_TIMESTAMP);
        addLower(credentials, StringUtils.hasText(signProps.getHeaderNonce())
                ? signProps.getHeaderNonce() : GatewayConstants.X_NONCE);
        addLower(credentials, StringUtils.hasText(signProps.getHeaderSignature())
                ? signProps.getHeaderSignature() : GatewayConstants.X_SIGNATURE);
        return credentials;
    }

    private static void addLower(Set<String> target, String header) {
        if (StringUtils.hasText(header)) {
            target.add(header.trim().toLowerCase(Locale.ROOT));
        }
    }

    private static void addHeaderIfValid(Map<String, String> target,
                                         @Nullable String header,
                                         @Nullable Set<String> excludedLowercase) {
        if (!StringUtils.hasText(header)) {
            return;
        }
        String trimmed = header.trim();
        String lower = trimmed.toLowerCase(Locale.ROOT);
        if (excludedLowercase != null && excludedLowercase.contains(lower)) {
            return;
        }
        target.putIfAbsent(lower, trimmed);
    }

    private record CachedSanitizeHeaders(int signature, List<String> headers) {
    }

    @Override
    public int getOrder() {
        return GatewayConstants.ORDER_HEADER_SANITIZE;
    }
}
