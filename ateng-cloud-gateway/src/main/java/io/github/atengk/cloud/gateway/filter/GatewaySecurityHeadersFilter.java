package io.github.atengk.cloud.gateway.filter;

import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import io.github.atengk.cloud.gateway.properties.AtengGatewayCryptoProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewaySecurityHeadersProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewaySecurityProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewaySignProperties;
import io.github.atengk.cloud.gateway.util.ClientIpResolver;
import org.springframework.core.Ordered;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

import java.net.URI;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * OWASP 现代基线安全响应头强化、服务端指纹擦除与跨域标头去重响应式 WebFilter
 *
 * <p>核心治理语义（对齐 {@code ateng-boot-web:1.3.0} 与 RFC 6797）：
 * <ol>
 *     <li>自动注入 {@code X-Content-Type-Options: nosniff}、{@code X-Frame-Options: SAMEORIGIN}、
 *     {@code X-XSS-Protection: 0}、{@code Referrer-Policy}，以及按需注入 {@code Content-Security-Policy}、
 *     {@code Permissions-Policy}、{@code COOP}/{@code CORP}/{@code COEP}；</li>
 *     <li>严格按 RFC 6797 §7.2 仅在 HTTPS 安全连接（或可信反代透传 {@code X-Forwarded-Proto: https}）下注入 HSTS；</li>
 *     <li>主动擦除 {@code Server} 与 {@code X-Powered-By} 技术栈指纹头；</li>
 *     <li>对 {@code Access-Control-Allow-Origin}（含逗号拼接多值）与 {@code Access-Control-Allow-Credentials} 执行去重，
 *     并在携带凭证时阻断非法 {@code ACAO: *} 与 {@code Expose-Headers: *} 短路陷阱，确保密码信封头可被前端读取；</li>
 *     <li>对 {@code text/event-stream} SSE 流式响应自动补全 {@code X-Accel-Buffering: no} 与 {@code Cache-Control: no-cache, no-transform}。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class GatewaySecurityHeadersFilter implements WebFilter, Ordered {

    private static final String HEADER_X_ACCEL_BUFFERING = "X-Accel-Buffering";
    private static final String HEADER_X_POWERED_BY = "X-Powered-By";
    private static final String HEADER_X_FORWARDED_PROTO = "X-Forwarded-Proto";
    private static final String SSE_CACHE_CONTROL = "no-cache, no-transform";

    private final AtengGatewaySecurityHeadersProperties properties;
    @Nullable
    private final AtengGatewaySignProperties signProperties;
    @Nullable
    private final AtengGatewayCryptoProperties cryptoProperties;
    @Nullable
    private final AtengGatewaySecurityProperties securityProperties;

    public GatewaySecurityHeadersFilter(AtengGatewaySecurityHeadersProperties properties) {
        this(properties, null, null, null);
    }

    public GatewaySecurityHeadersFilter(AtengGatewaySecurityHeadersProperties properties,
                                        @Nullable AtengGatewaySignProperties signProperties,
                                        @Nullable AtengGatewayCryptoProperties cryptoProperties) {
        this(properties, signProperties, cryptoProperties, null);
    }

    public GatewaySecurityHeadersFilter(AtengGatewaySecurityHeadersProperties properties,
                                        @Nullable AtengGatewaySignProperties signProperties,
                                        @Nullable AtengGatewayCryptoProperties cryptoProperties,
                                        @Nullable AtengGatewaySecurityProperties securityProperties) {
        this.properties = properties;
        this.signProperties = signProperties;
        this.cryptoProperties = cryptoProperties;
        this.securityProperties = securityProperties;
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        if (properties == null || !properties.isEnabled()) {
            return chain.filter(exchange);
        }

        boolean isSecureRequest = isSecureTransport(exchange.getRequest());

        exchange.getResponse().beforeCommit(() -> {
            HttpHeaders headers = exchange.getResponse().getHeaders();

            // 1. 基础 OWASP 安全响应头（不覆盖下游显式设置）
            setIfAbsent(headers, "X-Content-Type-Options", properties.getContentTypeOptions());
            setIfAbsent(headers, "X-Frame-Options", properties.getFrameOptions());
            setIfAbsent(headers, "X-XSS-Protection", properties.getXssProtection());
            setIfAbsent(headers, "Referrer-Policy", properties.getReferrerPolicy());

            // 2. HSTS：默认严格仅在 HTTPS 安全传输下发（RFC 6797 §7.2）
            if (!properties.isHstsHttpsOnly() || isSecureRequest) {
                setIfAbsent(headers, "Strict-Transport-Security", properties.getHsts());
            }

            // 3. 可选现代 CSP / Permissions-Policy / 跨源隔离头
            setIfAbsent(headers, "Content-Security-Policy", properties.getContentSecurityPolicy());
            setIfAbsent(headers, "Permissions-Policy", properties.getPermissionsPolicy());
            setIfAbsent(headers, "Cross-Origin-Opener-Policy", properties.getCrossOriginOpenerPolicy());
            setIfAbsent(headers, "Cross-Origin-Resource-Policy", properties.getCrossOriginResourcePolicy());
            setIfAbsent(headers, "Cross-Origin-Embedder-Policy", properties.getCrossOriginEmbedderPolicy());

            // 4. 擦除 Server / X-Powered-By 服务端指纹头
            if (properties.isRemoveServerHeader()) {
                headers.remove(HttpHeaders.SERVER);
            }
            if (properties.isRemovePoweredByHeader()) {
                headers.remove(HEADER_X_POWERED_BY);
            }

            // 5. 出站 CORS 标头去重（含单行逗号拼接多 Origin）并拦截非法 ACAO=* + ACAC=true 组合
            dedupeCorsHeaders(headers);

            // 6. 跨域生效时自动向 Access-Control-Expose-Headers 增量暴露签名与加解密响应头（修复凭证模式 * 短路 Bug）
            appendSecurityExposeHeadersIfCorsActive(headers);

            // 7. SSE 流式响应自动补全反向代理防缓冲标头（不覆盖下游显式设置）
            if (properties.isSseAntiBufferingEnabled()
                    && MediaType.TEXT_EVENT_STREAM.isCompatibleWith(headers.getContentType())) {
                if (!headers.containsKey(HEADER_X_ACCEL_BUFFERING)) {
                    headers.set(HEADER_X_ACCEL_BUFFERING, "no");
                }
                if (!headers.containsKey(HttpHeaders.CACHE_CONTROL)) {
                    headers.set(HttpHeaders.CACHE_CONTROL, SSE_CACHE_CONTROL);
                }
            }

            return Mono.empty();
        });

        return chain.filter(exchange);
    }

    private boolean isSecureTransport(@Nullable ServerHttpRequest request) {
        if (request == null) {
            return false;
        }
        URI uri = request.getURI();
        if (uri != null && "https".equalsIgnoreCase(uri.getScheme())) {
            return true;
        }
        int proxyCount = securityProperties != null ? securityProperties.getTrustedProxyCount() : 1;
        List<String> proxyCidrs = securityProperties != null ? securityProperties.getTrustedProxyCidrs() : null;
        if (!ClientIpResolver.isFromTrustedProxy(request, proxyCount, proxyCidrs)) {
            return false;
        }
        String forwardedProto = request.getHeaders().getFirst(HEADER_X_FORWARDED_PROTO);
        if (!StringUtils.hasText(forwardedProto)) {
            return false;
        }
        String firstProto = forwardedProto.split(",")[0].trim();
        return "https".equalsIgnoreCase(firstProto);
    }

    private static void setIfAbsent(HttpHeaders headers, String name, @Nullable String value) {
        if (StringUtils.hasText(value) && !headers.containsKey(name)) {
            headers.set(name, value.trim());
        }
    }

    private static void dedupeCorsHeaders(HttpHeaders headers) {
        List<String> origins = headers.get(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN);
        if (origins != null && !origins.isEmpty()) {
            String firstOrigin = extractFirstCommaToken(origins);
            if (StringUtils.hasText(firstOrigin)
                    && (origins.size() > 1 || origins.get(0).indexOf(',') >= 0)) {
                headers.set(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN, firstOrigin);
            }
        }
        List<String> credentials = headers.get(HttpHeaders.ACCESS_CONTROL_ALLOW_CREDENTIALS);
        if (credentials != null && credentials.size() > 1) {
            headers.set(HttpHeaders.ACCESS_CONTROL_ALLOW_CREDENTIALS, credentials.get(0).trim());
        }
        // 兜底防线：严禁 ACAO: * 与 ACAC: true 并存（违反 Fetch 规范）
        String effectiveOrigin = headers.getFirst(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN);
        String effectiveCreds = headers.getFirst(HttpHeaders.ACCESS_CONTROL_ALLOW_CREDENTIALS);
        if ("*".equals(effectiveOrigin != null ? effectiveOrigin.trim() : null)
                && "true".equalsIgnoreCase(effectiveCreds != null ? effectiveCreds.trim() : null)) {
            headers.remove(HttpHeaders.ACCESS_CONTROL_ALLOW_CREDENTIALS);
        }
    }

    @Nullable
    private static String extractFirstCommaToken(List<String> values) {
        for (String line : values) {
            if (!StringUtils.hasText(line)) {
                continue;
            }
            for (String token : line.split(",")) {
                String trimmed = token.trim();
                if (!trimmed.isEmpty()) {
                    return trimmed;
                }
            }
        }
        return null;
    }

    private void appendSecurityExposeHeadersIfCorsActive(HttpHeaders headers) {
        String allowOrigin = headers.getFirst(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN);
        if (!StringUtils.hasText(allowOrigin)) {
            return;
        }
        boolean allowCredentials = "true".equalsIgnoreCase(
                headers.getFirst(HttpHeaders.ACCESS_CONTROL_ALLOW_CREDENTIALS));

        Map<String, String> merged = new LinkedHashMap<>();
        List<String> existingExpose = headers.get(HttpHeaders.ACCESS_CONTROL_EXPOSE_HEADERS);
        if (existingExpose != null) {
            for (String headerLine : existingExpose) {
                if (!StringUtils.hasText(headerLine)) {
                    continue;
                }
                for (String token : headerLine.split(",")) {
                    String trimmed = token.trim();
                    if (!trimmed.isEmpty()) {
                        merged.putIfAbsent(trimmed.toLowerCase(Locale.ROOT), trimmed);
                    }
                }
            }
        }
        // Fetch 规范：非凭证模式下 * 覆盖所有头可短路；但 allowCredentials=true 时 * 不生效，必须显式追加密码信封头！
        if (merged.containsKey("*") && !allowCredentials) {
            return;
        }
        if (allowCredentials) {
            merged.remove("*");
        }

        int initialSize = merged.size();
        for (String candidate : resolveSecurityExposeHeaderCandidates()) {
            if (StringUtils.hasText(candidate) && headers.containsKey(candidate)) {
                merged.putIfAbsent(candidate.toLowerCase(Locale.ROOT), candidate);
            }
        }
        if (merged.size() > initialSize || (allowCredentials && existingExpose != null && !merged.isEmpty())) {
            headers.set(HttpHeaders.ACCESS_CONTROL_EXPOSE_HEADERS, String.join(", ", merged.values()));
        }
    }

    private List<String> resolveSecurityExposeHeaderCandidates() {
        String signTs = signProperties != null && StringUtils.hasText(signProperties.getHeaderTimestamp())
                ? signProperties.getHeaderTimestamp().trim() : GatewayConstants.X_TIMESTAMP;
        String signNonce = signProperties != null && StringUtils.hasText(signProperties.getHeaderNonce())
                ? signProperties.getHeaderNonce().trim() : GatewayConstants.X_NONCE;
        String signSig = signProperties != null && StringUtils.hasText(signProperties.getHeaderSignature())
                ? signProperties.getHeaderSignature().trim() : GatewayConstants.X_SIGNATURE;

        String encKey = cryptoProperties != null && StringUtils.hasText(cryptoProperties.getHeaderEncryptKey())
                ? cryptoProperties.getHeaderEncryptKey().trim() : GatewayConstants.X_ENCRYPT_KEY;
        String encIv = cryptoProperties != null && StringUtils.hasText(cryptoProperties.getHeaderEncryptIv())
                ? cryptoProperties.getHeaderEncryptIv().trim() : GatewayConstants.X_ENCRYPT_IV;
        String encKeyId = cryptoProperties != null && StringUtils.hasText(cryptoProperties.getHeaderKeyId())
                ? cryptoProperties.getHeaderKeyId().trim() : GatewayConstants.X_KEY_ID;
        String encAlg = cryptoProperties != null && StringUtils.hasText(cryptoProperties.getHeaderEncryptAlg())
                ? cryptoProperties.getHeaderEncryptAlg().trim() : GatewayConstants.X_ENCRYPT_ALG;

        return List.of(signTs, signNonce, signSig, encKey, encIv, encKeyId, encAlg);
    }

    @Override
    public int getOrder() {
        return GatewayConstants.ORDER_SECURITY_HEADERS;
    }
}
