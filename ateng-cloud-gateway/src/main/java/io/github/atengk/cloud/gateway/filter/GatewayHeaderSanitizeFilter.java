package io.github.atengk.cloud.gateway.filter;

import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import io.github.atengk.cloud.gateway.properties.AtengGatewaySecurityProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewaySignProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewayTenantProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.core.Ordered;
import org.springframework.http.HttpHeaders;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.util.StringUtils;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * 入站敏感标头物理剥离清洗全局过滤器
 *
 * <p>置于网关最外层边缘防御管道（{@link GatewayConstants#ORDER_HEADER_SANITIZE}），
 * 默认物理剥离入站请求中的 {@code X-User-Id}、{@code X-Tenant-Id}、{@code X-Ignore-Tenant}、
 * {@code Same-Token} 以及开放接口签名验签透传的受信标头，彻底杜绝外部恶意客户端冒充内部受信任身份实施的越权穿透攻击。
 * 若业务显式配置全局允许入站租户标头（{@code ateng.cloud.gateway.tenant.allow-header: true}），
 * 或启用租户过滤器且请求路径命中 {@code ateng.cloud.gateway.tenant.allow-header-paths}，
 * 则放行租户标头供下游 {@link GatewayTenantFilter} 受控消费与校验。</p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class GatewayHeaderSanitizeFilter implements GlobalFilter, Ordered {

    private static final Logger log = LoggerFactory.getLogger(GatewayHeaderSanitizeFilter.class);

    private final AtengGatewaySecurityProperties securityProperties;
    private final AtengGatewayTenantProperties tenantProperties;
    private final AtengGatewaySignProperties signProperties;

    public GatewayHeaderSanitizeFilter(AtengGatewaySecurityProperties securityProperties) {
        this(securityProperties, null, null);
    }

    public GatewayHeaderSanitizeFilter(AtengGatewaySecurityProperties securityProperties,
                                      AtengGatewayTenantProperties tenantProperties) {
        this(securityProperties, tenantProperties, null);
    }

    public GatewayHeaderSanitizeFilter(AtengGatewaySecurityProperties securityProperties,
                                      AtengGatewayTenantProperties tenantProperties,
                                      AtengGatewaySignProperties signProperties) {
        this.securityProperties = securityProperties;
        this.tenantProperties = tenantProperties;
        this.signProperties = signProperties;
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, GatewayFilterChain chain) {
        List<String> headersToSanitize = resolveSanitizeHeaders();
        if (headersToSanitize.isEmpty()) {
            return chain.filter(exchange);
        }

        // allowHeaderPaths 联动免剥离须受 tenant.enabled 守卫，防止关闭租户过滤器后未校验标头裸透下游
        boolean allowTenantHeader = tenantProperties != null
                && (tenantProperties.isAllowHeader()
                || (tenantProperties.isEnabled()
                && GatewayTenantFilter.matchesAllowHeaderPath(exchange, tenantProperties.getAllowHeaderPaths())));
        boolean captureRequestedTenant = tenantProperties != null
                && tenantProperties.isEnabled()
                && tenantProperties.isAllowSuperAdminSwitch();
        String tenantHeaderName = (tenantProperties != null && StringUtils.hasText(tenantProperties.getHeaderName()))
                ? tenantProperties.getHeaderName().trim()
                : GatewayConstants.X_TENANT_ID;

        HttpHeaders currentHeaders = exchange.getRequest().getHeaders();
        if (captureRequestedTenant) {
            String requestedTenant = currentHeaders.getFirst(tenantHeaderName);
            if (StringUtils.hasText(requestedTenant)) {
                exchange.getAttributes().put(GatewayConstants.ATTR_REQUESTED_TENANT_ID, requestedTenant.trim());
            }
        }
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

        // 若无敏感标头直接放行，免去昂贵的 Request Mutate
        if (!containsSensitiveHeader) {
            return chain.filter(exchange);
        }

        // 物理剥离敏感标头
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
                })
                .build();

        return chain.filter(exchange.mutate().request(mutatedRequest).build());
    }

    private List<String> resolveSanitizeHeaders() {
        Map<String, String> merged = new LinkedHashMap<>();
        if (securityProperties != null && securityProperties.getSanitizeHeaders() != null) {
            for (String header : securityProperties.getSanitizeHeaders()) {
                addHeaderIfValid(merged, header, null);
            }
        }
        if (signProperties != null && signProperties.isEnabled()) {
            // 入站签名凭据头绝不能被前置剥离，否则 GatewaySignGuardFilter 将无法验签
            Set<String> inboundCredentialHeaders = resolveInboundSignCredentialHeaders(signProperties);
            addHeaderIfValid(merged, signProperties.getTrustedAppIdHeader(), inboundCredentialHeaders);
            addHeaderIfValid(merged, signProperties.getTrustedTenantIdHeader(), inboundCredentialHeaders);
            if (signProperties.getTrustedHeaders() != null) {
                for (String trustedHeader : signProperties.getTrustedHeaders()) {
                    addHeaderIfValid(merged, trustedHeader, inboundCredentialHeaders);
                }
            }
        }
        return merged.isEmpty() ? List.of() : new ArrayList<>(merged.values());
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
                                         String header,
                                         Set<String> excludedLowercase) {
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

    @Override
    public int getOrder() {
        return GatewayConstants.ORDER_HEADER_SANITIZE;
    }
}
