package io.github.atengk.cloud.gateway.filter;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.atengk.boot.core.code.CommonResultCode;
import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import io.github.atengk.cloud.gateway.metrics.GatewayMetricsManager;
import io.github.atengk.cloud.gateway.model.GatewayCorsPolicy;
import io.github.atengk.cloud.gateway.properties.AtengGatewayCorsProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewaySecurityProperties;
import io.github.atengk.cloud.gateway.provider.PropertiesReactiveCorsOriginProvider;
import io.github.atengk.cloud.gateway.spi.ReactiveCorsOriginProvider;
import io.github.atengk.cloud.gateway.util.ClientIpResolver;
import io.github.atengk.cloud.gateway.util.GatewayPathNormalizer;
import io.github.atengk.cloud.gateway.util.GatewayResponseUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.Ordered;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.http.server.reactive.ServerHttpResponse;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;
import org.springframework.web.cors.reactive.CorsUtils;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * 响应式动态路径级 CORS 来源校验边缘 {@link WebFilter}
 *
 * <p>挂载于 {@link GatewayConstants#ORDER_DYNAMIC_CORS}（位于路径/IP/头清洗防线之后、{@link OpenApiGuardFilter} 与路由匹配之前）：
 * <ul>
 *     <li>动态感知 {@code ateng.cloud.gateway.cors.rules} 热更新与自定义 {@link ReactiveCorsOriginProvider} Bean，
 *     全部返回 {@code Mono.empty()} 时 100% 退让保持现网 {@code globalcors}；</li>
 *     <li>遵循 WHATWG Fetch 规范：非凭证模式下允许 {@code *} 且预检请求含 {@code Authorization} 时自动输出 {@code *, Authorization} 兼容 OAuth2/OIDC；
 *     {@code allowedMethods} 含 {@code *} 且 {@code allowCredentials=true} 时回显规范方法；无 {@code Origin} 请求命中策略时补写 {@code Vary: Origin} 防 CDN 缓存投毒；</li>
 *     <li>拒绝多 {@code Origin} 头与非法 RFC 7230 {@code tchar} 预检头名，防超长头反射放大；</li>
 *     <li>结合可信反代 {@code X-Forwarded-Proto}/{@code X-Forwarded-Host} 正确识别 TLS 终结后的同源 {@code POST} 避免误杀。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-12-14
 */
public class GatewayDynamicCorsWebFilter implements WebFilter, Ordered {

    private static final Logger log = LoggerFactory.getLogger(GatewayDynamicCorsWebFilter.class);

    private static final String HEADER_X_FORWARDED_PROTO = "X-Forwarded-Proto";
    private static final String HEADER_X_FORWARDED_HOST = "X-Forwarded-Host";
    private static final int MAX_PREFLIGHT_HEADERS_COUNT = 64;
    private static final int MAX_PREFLIGHT_HEADERS_TOTAL_LENGTH = 4096;

    private static final List<String> PREFLIGHT_VARY_HEADERS = List.of(
            HttpHeaders.ORIGIN,
            HttpHeaders.ACCESS_CONTROL_REQUEST_METHOD,
            HttpHeaders.ACCESS_CONTROL_REQUEST_HEADERS
    );
    private static final List<String> SIMPLE_VARY_HEADERS = List.of(HttpHeaders.ORIGIN);

    private final AtengGatewayCorsProperties properties;
    @Nullable
    private final AtengGatewaySecurityProperties securityProperties;
    private final List<ReactiveCorsOriginProvider> customProviders;
    @Nullable
    private final PropertiesReactiveCorsOriginProvider propertiesFallbackProvider;
    private final ObjectMapper objectMapper;
    @Nullable
    private final GatewayMetricsManager metricsManager;

    public GatewayDynamicCorsWebFilter(AtengGatewayCorsProperties properties,
                                       List<ReactiveCorsOriginProvider> customProviders,
                                       ObjectMapper objectMapper) {
        this(properties, null, customProviders, objectMapper, null);
    }

    public GatewayDynamicCorsWebFilter(AtengGatewayCorsProperties properties,
                                       @Nullable AtengGatewaySecurityProperties securityProperties,
                                       List<ReactiveCorsOriginProvider> customProviders,
                                       @Nullable ObjectMapper objectMapper,
                                       @Nullable GatewayMetricsManager metricsManager) {
        this.properties = properties;
        this.securityProperties = securityProperties;
        List<ReactiveCorsOriginProvider> filtered = new ArrayList<>();
        boolean hasBeanPropertiesProvider = false;
        if (customProviders != null) {
            for (ReactiveCorsOriginProvider provider : customProviders) {
                if (provider != null) {
                    filtered.add(provider);
                    if (provider instanceof PropertiesReactiveCorsOriginProvider) {
                        hasBeanPropertiesProvider = true;
                    }
                }
            }
        }
        this.customProviders = filtered.isEmpty() ? List.of() : List.copyOf(filtered);
        // 始终懒保留属性兜底解析器以支持 Nacos 热更新 rules 从空变为非空
        this.propertiesFallbackProvider = (!hasBeanPropertiesProvider && properties != null)
                ? new PropertiesReactiveCorsOriginProvider(properties)
                : null;
        this.objectMapper = objectMapper != null ? objectMapper : new ObjectMapper();
        this.metricsManager = metricsManager;
    }

    private List<ReactiveCorsOriginProvider> activeProviders() {
        // 轻量判定是否存在声明式规则，把实际规则编译延迟至 resolveSingle 受控容错域，防止 Nacos 热更非法配置导致过滤链直抛 500
        boolean hasFallbackRules = propertiesFallbackProvider != null && propertiesFallbackProvider.hasRawConfiguredRules();
        if (customProviders.isEmpty() && !hasFallbackRules) {
            return List.of();
        }
        if (!hasFallbackRules) {
            return customProviders;
        }
        if (customProviders.isEmpty()) {
            return List.of(propertiesFallbackProvider);
        }
        List<ReactiveCorsOriginProvider> merged = new ArrayList<>(customProviders.size() + 1);
        merged.addAll(customProviders);
        merged.add(propertiesFallbackProvider);
        return merged;
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        if (properties != null && !properties.isEnabled()) {
            return chain.filter(exchange);
        }
        List<ReactiveCorsOriginProvider> providers = activeProviders();
        if (providers.isEmpty()) {
            return chain.filter(exchange);
        }

        ServerHttpRequest request = exchange.getRequest();
        HttpHeaders requestHeaders = request.getHeaders();
        List<String> rawOrigins = requestHeaders.get(HttpHeaders.ORIGIN);

        // 1. 无 Origin 请求：若命中动态 CORS 策略则补写 Vary: Origin 防 CDN 缓存投毒，随后正常放行
        if (rawOrigins == null || rawOrigins.isEmpty()) {
            return resolvePolicy(exchange, providers)
                    .map(Optional::of)
                    .defaultIfEmpty(Optional.empty())
                    .onErrorResume(ex -> Mono.just(Optional.empty()))
                    .flatMap(opt -> {
                        if (opt.isPresent()) {
                            exchange.getResponse().beforeCommit(() -> {
                                mergeVaryHeaders(exchange.getResponse().getHeaders(), SIMPLE_VARY_HEADERS);
                                return Mono.empty();
                            });
                        }
                        return chain.filter(exchange);
                    });
        }

        // 2. 拒绝多个不同 Origin 请求头防畸形走私
        String rawOrigin = rawOrigins.get(0);
        if (rawOrigins.size() > 1) {
            for (int i = 1; i < rawOrigins.size(); i++) {
                if (!rawOrigin.equals(rawOrigins.get(i))) {
                    return rejectCors(exchange, false, "检测到多个冲突的 Origin 请求头");
                }
            }
        }

        HttpMethod method = request.getMethod();
        boolean isOptionsMethod = HttpMethod.OPTIONS.equals(method);
        String requestMethodHeader = requestHeaders.getFirst(HttpHeaders.ACCESS_CONTROL_REQUEST_METHOD);
        boolean isPreflight = isOptionsMethod && StringUtils.hasText(requestMethodHeader);
        if (isOptionsMethod && !isPreflight) {
            // 无 Access-Control-Request-Method 的普通 OPTIONS 非 CORS 预检，按 Fetch 规范豁免放行且不注入 CORS 允许头
            return chain.filter(exchange);
        }

        List<String> allowedCustomSchemes = properties != null ? properties.getAllowedCustomSchemes() : null;
        String normalizedOrigin = GatewayCorsPolicy.normalizeOrigin(rawOrigin, allowedCustomSchemes);
        if (!isCrossOriginSafely(request, normalizedOrigin)) {
            return chain.filter(exchange);
        }

        return resolvePolicy(exchange, providers)
                .map(Optional::of)
                .defaultIfEmpty(Optional.empty())
                .flatMap(optionalPolicy -> {
                    if (optionalPolicy.isEmpty()) {
                        return chain.filter(exchange);
                    }
                    GatewayCorsPolicy policy = optionalPolicy.get();
                    return applyPolicy(exchange, chain, policy, normalizedOrigin, isPreflight,
                            requestMethodHeader, requestHeaders);
                })
                .onErrorResume(DynamicCorsResolutionException.class, ex -> {
                    log.error("[GatewayCors] 动态 CORS 策略解析异常，执行 Fail-Closed 503 拒止: {}", ex.getMessage(), ex.getCause());
                    recordBlocked(503);
                    return writeCorsJsonError(exchange, HttpStatus.SERVICE_UNAVAILABLE,
                            CommonResultCode.SERVICE_UNAVAILABLE.getCode(),
                            "动态跨域来源策略解析失败，请稍后重试", isPreflight);
                });
    }

    private Mono<GatewayCorsPolicy> resolvePolicy(ServerWebExchange exchange,
                                                  List<ReactiveCorsOriginProvider> providers) {
        Duration timeout = properties != null ? properties.getResolveTimeout() : null;
        boolean failClosed = properties == null || properties.isFailClosedOnError();
        return Flux.fromIterable(providers)
                .concatMap(provider -> resolveSingle(provider, exchange, timeout, failClosed))
                .next();
    }

    private static Mono<GatewayCorsPolicy> resolveSingle(ReactiveCorsOriginProvider provider,
                                                         ServerWebExchange exchange,
                                                         @Nullable Duration timeout,
                                                         boolean failClosed) {
        Mono<GatewayCorsPolicy> mono;
        try {
            mono = provider.resolve(exchange);
        } catch (Throwable ex) {
            return handleProviderError(ex, failClosed);
        }
        if (mono == null) {
            return Mono.empty();
        }
        Duration effectiveTimeout = (timeout != null && !timeout.isNegative() && !timeout.isZero())
                ? timeout
                : Duration.ofSeconds(3);
        mono = mono.timeout(effectiveTimeout);
        return mono.onErrorResume(ex -> handleProviderError(ex, failClosed));
    }

    private static Mono<GatewayCorsPolicy> handleProviderError(Throwable ex, boolean failClosed) {
        if (failClosed) {
            return Mono.error(new DynamicCorsResolutionException(ex));
        }
        log.warn("[GatewayCors] 动态 CORS 解析器异常，因 fail-closed-on-error=false 退让后续链路: {}", ex.getMessage());
        return Mono.empty();
    }

    private Mono<Void> applyPolicy(ServerWebExchange exchange,
                                   WebFilterChain chain,
                                   GatewayCorsPolicy policy,
                                   @Nullable String normalizedOrigin,
                                   boolean isPreflight,
                                   @Nullable String requestMethodHeader,
                                   HttpHeaders requestHeaders) {
        if (policy.isDenied()) {
            return rejectCors(exchange, isPreflight, "当前路径已受动态 CORS 策略拒绝");
        }
        if (policy.isAllowAnyOrigin() && policy.isAllowCredentials()) {
            return rejectCors(exchange, isPreflight, "非法 CORS 策略：禁止通配来源与凭证模式并存");
        }
        if (normalizedOrigin == null || !policy.isOriginAllowed(normalizedOrigin)) {
            return rejectCors(exchange, isPreflight, "未授权的跨域请求来源 Origin");
        }

        String allowOriginHeader = policy.isAllowAnyOrigin() ? "*" : normalizedOrigin;
        if (isPreflight) {
            return handlePreflight(exchange, policy, allowOriginHeader, requestMethodHeader, requestHeaders);
        }
        return handleActualRequest(exchange, chain, policy, allowOriginHeader);
    }

    private Mono<Void> handlePreflight(ServerWebExchange exchange,
                                       GatewayCorsPolicy policy,
                                       String allowOriginHeader,
                                       @Nullable String requestMethodHeader,
                                       HttpHeaders requestHeaders) {
        if (!policy.isMethodAllowed(requestMethodHeader)) {
            return rejectCors(exchange, true, "未授权的预检请求方法: " + sanitizeLogMethod(requestMethodHeader));
        }

        List<String> requestedHeaders = parseRequestedHeadersSafely(
                requestHeaders.get(HttpHeaders.ACCESS_CONTROL_REQUEST_HEADERS));
        if (requestedHeaders == null) {
            return rejectCors(exchange, true, "包含非法预检请求头字符或超限");
        }

        String allowHeadersValue;
        if (policy.isAllowAnyHeader()) {
            if (policy.isAllowCredentials()) {
                allowHeadersValue = requestedHeaders.isEmpty() ? null : String.join(", ", requestedHeaders);
            } else {
                // Fetch 规范：Access-Control-Allow-Headers: * 永不匹配 Authorization，若预检含 Authorization 需显式追加
                boolean asksAuthorization = requestedHeaders.stream()
                        .anyMatch(h -> HttpHeaders.AUTHORIZATION.equalsIgnoreCase(h));
                allowHeadersValue = asksAuthorization ? "*, Authorization" : "*";
            }
        } else {
            for (String reqHeader : requestedHeaders) {
                if (!policy.isHeaderAllowed(reqHeader)) {
                    return rejectCors(exchange, true, "未授权的预检请求头");
                }
            }
            allowHeadersValue = policy.getAllowedHeaders().isEmpty()
                    ? null
                    : String.join(", ", policy.getAllowedHeaders());
        }

        ServerHttpResponse response = exchange.getResponse();
        HttpHeaders headers = response.getHeaders();
        mergeVaryHeaders(headers, PREFLIGHT_VARY_HEADERS);
        headers.set(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN, allowOriginHeader);
        if (policy.isAllowCredentials()) {
            headers.set(HttpHeaders.ACCESS_CONTROL_ALLOW_CREDENTIALS, "true");
        } else {
            headers.remove(HttpHeaders.ACCESS_CONTROL_ALLOW_CREDENTIALS);
        }

        // Fetch 规范：allowedMethods 含 * 且 allowCredentials=true 时不可输出 *，须回显规范化预检方法
        if (!policy.getAllowedMethods().isEmpty()) {
            if (policy.isAllowCredentials() && policy.getAllowedMethods().contains("*") && StringUtils.hasText(requestMethodHeader)) {
                headers.set(HttpHeaders.ACCESS_CONTROL_ALLOW_METHODS, requestMethodHeader.trim().toUpperCase(Locale.ROOT));
            } else {
                headers.set(HttpHeaders.ACCESS_CONTROL_ALLOW_METHODS, String.join(", ", policy.getAllowedMethods()));
            }
        }

        if (StringUtils.hasText(allowHeadersValue)) {
            headers.set(HttpHeaders.ACCESS_CONTROL_ALLOW_HEADERS, allowHeadersValue);
        } else {
            headers.remove(HttpHeaders.ACCESS_CONTROL_ALLOW_HEADERS);
        }

        Duration maxAge = policy.getMaxAge() != null
                ? policy.getMaxAge()
                : (properties != null ? properties.getDefaultMaxAge() : null);
        if (maxAge != null && !maxAge.isNegative()) {
            headers.set(HttpHeaders.ACCESS_CONTROL_MAX_AGE, String.valueOf(maxAge.toSeconds()));
        }

        headers.setContentLength(0);
        response.setStatusCode(HttpStatus.OK);
        return response.setComplete();
    }

    private Mono<Void> handleActualRequest(ServerWebExchange exchange,
                                           WebFilterChain chain,
                                           GatewayCorsPolicy policy,
                                           String allowOriginHeader) {
        HttpMethod method = exchange.getRequest().getMethod();
        String methodName = method != null ? method.name() : null;
        if (!policy.isMethodAllowed(methodName)) {
            return rejectCors(exchange, false, "未授权的跨域请求方法");
        }

        ServerHttpResponse response = exchange.getResponse();
        lockActualCorsHeaders(response.getHeaders(), policy, allowOriginHeader);

        response.beforeCommit(() -> {
            lockActualCorsHeaders(response.getHeaders(), policy, allowOriginHeader);
            return Mono.empty();
        });

        return chain.filter(exchange);
    }

    private static void lockActualCorsHeaders(HttpHeaders headers,
                                              GatewayCorsPolicy policy,
                                              String allowOriginHeader) {
        headers.set(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN, allowOriginHeader);
        if (policy.isAllowCredentials()) {
            headers.set(HttpHeaders.ACCESS_CONTROL_ALLOW_CREDENTIALS, "true");
        } else {
            headers.remove(HttpHeaders.ACCESS_CONTROL_ALLOW_CREDENTIALS);
        }
        mergeExposeHeaders(headers, policy.getExposedHeaders(), policy.isAllowCredentials());
        mergeVaryHeaders(headers, SIMPLE_VARY_HEADERS);
    }

    private Mono<Void> rejectCors(ServerWebExchange exchange, boolean isPreflight, String reason) {
        log.warn("[GatewayCors] 拦截非法跨域请求: path={}, reason={}",
                GatewayPathNormalizer.sanitizeForLog(exchange.getRequest().getPath().value(), 128), reason);
        recordBlocked(403);
        return writeCorsJsonError(exchange, HttpStatus.FORBIDDEN, CommonResultCode.FORBIDDEN.getCode(),
                "跨域来源或请求方法未授权", isPreflight);
    }

    private Mono<Void> writeCorsJsonError(ServerWebExchange exchange,
                                          HttpStatus status,
                                          int code,
                                          String msg,
                                          boolean isPreflight) {
        ServerHttpResponse response = exchange.getResponse();
        if (response.isCommitted()) {
            return Mono.empty();
        }
        ensureValidTraceId(exchange);
        HttpHeaders headers = response.getHeaders();
        clearAllCorsAllowHeaders(headers);
        mergeVaryHeaders(headers, isPreflight ? PREFLIGHT_VARY_HEADERS : SIMPLE_VARY_HEADERS);
        return GatewayResponseUtils.writeJsonError(exchange, objectMapper, status, code, msg);
    }

    private static void clearAllCorsAllowHeaders(HttpHeaders headers) {
        headers.remove(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN);
        headers.remove(HttpHeaders.ACCESS_CONTROL_ALLOW_CREDENTIALS);
        headers.remove(HttpHeaders.ACCESS_CONTROL_ALLOW_METHODS);
        headers.remove(HttpHeaders.ACCESS_CONTROL_ALLOW_HEADERS);
        headers.remove(HttpHeaders.ACCESS_CONTROL_EXPOSE_HEADERS);
        headers.remove(HttpHeaders.ACCESS_CONTROL_MAX_AGE);
    }

    private static void ensureValidTraceId(ServerWebExchange exchange) {
        String existing = GatewayResponseUtils.resolveSafeTraceId(exchange);
        if (StringUtils.hasText(existing)) {
            exchange.getAttributes().put(GatewayConstants.ATTR_TRACE_ID, existing);
            return;
        }
        String generated = UUID.randomUUID().toString().replace("-", "");
        exchange.getAttributes().put(GatewayConstants.ATTR_TRACE_ID, generated);
    }

    /**
     * 严格按 RFC 7230 {@code tchar} 校验预检请求头名称，并限制头数量（64）与总长度（4096）防反射放大
     */
    @Nullable
    private static List<String> parseRequestedHeadersSafely(@Nullable List<String> rawLines) {
        if (rawLines == null || rawLines.isEmpty()) {
            return List.of();
        }
        Map<String, String> dedup = new LinkedHashMap<>();
        int totalLength = 0;
        for (String line : rawLines) {
            if (line == null) {
                continue;
            }
            totalLength += line.length();
            if (totalLength > MAX_PREFLIGHT_HEADERS_TOTAL_LENGTH) {
                return null;
            }
            for (String token : line.split(",")) {
                String trimmed = token.trim();
                if (trimmed.isEmpty()) {
                    continue;
                }
                if (!isValidRfc7230Token(trimmed)) {
                    return null;
                }
                dedup.putIfAbsent(trimmed.toLowerCase(Locale.ROOT), trimmed);
                if (dedup.size() > MAX_PREFLIGHT_HEADERS_COUNT) {
                    return null;
                }
            }
        }
        return dedup.isEmpty() ? List.of() : List.copyOf(dedup.values());
    }

    private static boolean isValidRfc7230Token(String token) {
        if (token.isEmpty() || token.length() > 128) {
            return false;
        }
        for (int i = 0; i < token.length(); i++) {
            char c = token.charAt(i);
            boolean valid = (c >= 'a' && c <= 'z')
                    || (c >= 'A' && c <= 'Z')
                    || (c >= '0' && c <= '9')
                    || c == '!' || c == '#' || c == '$' || c == '%' || c == '&'
                    || c == '\'' || c == '*' || c == '+' || c == '-' || c == '.'
                    || c == '^' || c == '_' || c == '`' || c == '|' || c == '~';
            if (!valid) {
                return false;
            }
        }
        return true;
    }

    private static void mergeVaryHeaders(HttpHeaders headers, List<String> additions) {
        mergeCommaSeparatedHeader(headers, HttpHeaders.VARY, additions, false);
    }

    private static void mergeExposeHeaders(HttpHeaders headers, List<String> additions, boolean allowCredentials) {
        if (additions == null || additions.isEmpty()) {
            return;
        }
        mergeCommaSeparatedHeader(headers, HttpHeaders.ACCESS_CONTROL_EXPOSE_HEADERS, additions, allowCredentials);
    }

    private static void mergeCommaSeparatedHeader(HttpHeaders headers,
                                                  String headerName,
                                                  List<String> additions,
                                                  boolean disallowWildcardShortcut) {
        if (additions == null || additions.isEmpty()) {
            return;
        }
        Map<String, String> merged = new LinkedHashMap<>();
        List<String> existingLines = headers.get(headerName);
        if (existingLines != null) {
            for (String line : existingLines) {
                if (!StringUtils.hasText(line)) {
                    continue;
                }
                for (String token : line.split(",")) {
                    String trimmed = token.trim();
                    if (!trimmed.isEmpty()) {
                        merged.putIfAbsent(trimmed.toLowerCase(Locale.ROOT), trimmed);
                    }
                }
            }
        }
        if (merged.containsKey("*") && !disallowWildcardShortcut) {
            return;
        }
        if (disallowWildcardShortcut) {
            merged.remove("*");
        }
        int initialSize = merged.size();
        for (String addition : additions) {
            if (StringUtils.hasText(addition)) {
                String trimmed = addition.trim();
                merged.putIfAbsent(trimmed.toLowerCase(Locale.ROOT), trimmed);
            }
        }
        if (merged.size() > initialSize || (disallowWildcardShortcut && existingLines != null && !merged.isEmpty())) {
            headers.set(headerName, String.join(", ", merged.values()));
        }
    }

    /**
     * 安全判断当前请求是否跨站（支持可信反代 SSL 终结后基于 X-Forwarded-Proto / X-Forwarded-Host 识别同源 POST）
     */
    private boolean isCrossOriginSafely(ServerHttpRequest request, @Nullable String normalizedOrigin) {
        if (normalizedOrigin == null) {
            return true;
        }
        // 1. 若物理对端属于可信代理且携带 X-Forwarded-Proto / X-Forwarded-Host，优先按对外源判断是否同源
        int proxyCount = securityProperties != null ? securityProperties.getTrustedProxyCount() : 1;
        List<String> proxyCidrs = securityProperties != null ? securityProperties.getTrustedProxyCidrs() : null;
        if (ClientIpResolver.isFromTrustedProxy(request, proxyCount, proxyCidrs)) {
            String forwardedOrigin = resolveForwardedPublicOrigin(request);
            if (forwardedOrigin != null && forwardedOrigin.equals(normalizedOrigin)) {
                return false;
            }
        }

        URI requestUri = request.getURI();
        if (requestUri == null || !StringUtils.hasText(requestUri.getScheme()) || !StringUtils.hasText(requestUri.getHost())) {
            return true;
        }
        try {
            return CorsUtils.isCorsRequest(request);
        } catch (IllegalArgumentException ex) {
            return true;
        }
    }

    @Nullable
    private static String resolveForwardedPublicOrigin(ServerHttpRequest request) {
        HttpHeaders headers = request.getHeaders();
        String rawProto = headers.getFirst(HEADER_X_FORWARDED_PROTO);
        String rawHost = headers.getFirst(HEADER_X_FORWARDED_HOST);
        if (!StringUtils.hasText(rawProto) && !StringUtils.hasText(rawHost)) {
            return null;
        }
        String scheme = StringUtils.hasText(rawProto)
                ? rawProto.split(",")[0].trim().toLowerCase(Locale.ROOT)
                : (request.getURI() != null && StringUtils.hasText(request.getURI().getScheme())
                ? request.getURI().getScheme().toLowerCase(Locale.ROOT) : null);
        String host = StringUtils.hasText(rawHost)
                ? rawHost.split(",")[0].trim()
                : headers.getFirst(HttpHeaders.HOST);
        if (!StringUtils.hasText(scheme) || !StringUtils.hasText(host)) {
            return null;
        }
        // 反代同源判定强制仅限 http/https，绝不采纳 allowedCustomSchemes 防伪造 X-Forwarded-Proto 绕过跨域校验
        return GatewayCorsPolicy.normalizeOrigin(scheme + "://" + host);
    }

    private static String sanitizeLogMethod(@Nullable String rawMethod) {
        if (!StringUtils.hasText(rawMethod)) {
            return "-";
        }
        return GatewayPathNormalizer.sanitizeForLog(rawMethod.trim(), 16);
    }

    private void recordBlocked(int statusCode) {
        GatewayMetricsManager manager = metricsManager != null ? metricsManager : GatewayMetricsManager.getActiveInstance();
        if (manager != null) {
            manager.recordSecurityBlocked("cors", statusCode);
        }
    }

    @Override
    public int getOrder() {
        return GatewayConstants.ORDER_DYNAMIC_CORS;
    }

    private static final class DynamicCorsResolutionException extends RuntimeException {
        private DynamicCorsResolutionException(Throwable cause) {
            super(cause != null ? cause.getMessage() : "dynamic cors resolve error", cause);
        }
    }
}
