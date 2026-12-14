package io.github.atengk.cloud.gateway.filter;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.atengk.boot.core.code.CommonResultCode;
import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import io.github.atengk.cloud.gateway.model.GatewayCorsPolicy;
import io.github.atengk.cloud.gateway.properties.AtengGatewayCorsProperties;
import io.github.atengk.cloud.gateway.provider.PropertiesReactiveCorsOriginProvider;
import io.github.atengk.cloud.gateway.spi.ReactiveCorsOriginProvider;
import io.github.atengk.cloud.gateway.util.GatewayResponseUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.Ordered;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.http.server.reactive.ServerHttpResponse;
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
 * 响应式动态路径级 CORS 来源校验全局 {@link WebFilter}
 *
 * <p>挂载于 {@link GatewayConstants#ORDER_DYNAMIC_CORS}（紧随 {@link GatewaySecurityHeadersFilter} 之后、
 * 路由匹配 {@code RoutePredicateHandlerMapping} 与全部 {@code GlobalFilter} 之前）：
 * <ul>
 *     <li>仅当存在自定义 {@link ReactiveCorsOriginProvider} Bean 或声明式 {@code ateng.cloud.gateway.cors.rules} 时激活，
 *     全部返回 {@code Mono.empty()} 时 100% 退让保持现网 {@code globalcors}；</li>
 *     <li>对合法预检 {@code OPTIONS} 请求直接短路返回 {@code HTTP 200 OK} 与 {@code Content-Length: 0}，零侵入鉴权/验签/加解密链路；</li>
 *     <li>对未授权 {@code Origin}、非法预检方法/请求头与畸形来源一律 Fail-Closed 返回标准 JSON {@code 403}，
 *     SPI 异常或超时按 {@code fail-closed-on-error} 开关默认返回标准 JSON {@code 503}；</li>
 *     <li>正式请求在前置写头规避 {@code globalcors} 冲突的同时，于 {@code beforeCommit} 锁定权威 CORS 响应头、剥离非法凭证头并增量合并 {@code Vary} 与 {@code Expose-Headers}。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-12-14
 */
public class GatewayDynamicCorsWebFilter implements WebFilter, Ordered {

    private static final Logger log = LoggerFactory.getLogger(GatewayDynamicCorsWebFilter.class);

    private static final List<String> PREFLIGHT_VARY_HEADERS = List.of(
            HttpHeaders.ORIGIN,
            HttpHeaders.ACCESS_CONTROL_REQUEST_METHOD,
            HttpHeaders.ACCESS_CONTROL_REQUEST_HEADERS
    );
    private static final List<String> SIMPLE_VARY_HEADERS = List.of(HttpHeaders.ORIGIN);

    private final AtengGatewayCorsProperties properties;
    private final List<ReactiveCorsOriginProvider> effectiveProviders;
    private final ObjectMapper objectMapper;

    public GatewayDynamicCorsWebFilter(AtengGatewayCorsProperties properties,
                                       List<ReactiveCorsOriginProvider> customProviders,
                                       ObjectMapper objectMapper) {
        this.properties = properties;
        this.effectiveProviders = assembleProviders(properties, customProviders);
        this.objectMapper = objectMapper != null ? objectMapper : new ObjectMapper();
    }

    private static List<ReactiveCorsOriginProvider> assembleProviders(
            AtengGatewayCorsProperties properties,
            List<ReactiveCorsOriginProvider> customProviders) {
        List<ReactiveCorsOriginProvider> assembled = new ArrayList<>();
        boolean hasPropertiesProvider = false;
        if (customProviders != null) {
            for (ReactiveCorsOriginProvider provider : customProviders) {
                if (provider != null) {
                    assembled.add(provider);
                    if (provider instanceof PropertiesReactiveCorsOriginProvider) {
                        hasPropertiesProvider = true;
                    }
                }
            }
        }
        if (!hasPropertiesProvider && properties != null && properties.getRules() != null && !properties.getRules().isEmpty()) {
            PropertiesReactiveCorsOriginProvider fallbackProvider = new PropertiesReactiveCorsOriginProvider(properties);
            if (fallbackProvider.hasConfiguredRules()) {
                assembled.add(fallbackProvider);
            }
        }
        return assembled.isEmpty() ? List.of() : List.copyOf(assembled);
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        if ((properties != null && !properties.isEnabled()) || effectiveProviders.isEmpty()) {
            return chain.filter(exchange);
        }

        ServerHttpRequest request = exchange.getRequest();
        HttpHeaders requestHeaders = request.getHeaders();
        String rawOrigin = requestHeaders.getFirst(HttpHeaders.ORIGIN);
        if (rawOrigin == null) {
            return chain.filter(exchange);
        }

        HttpMethod method = request.getMethod();
        boolean isOptionsMethod = HttpMethod.OPTIONS.equals(method);
        String requestMethodHeader = requestHeaders.getFirst(HttpHeaders.ACCESS_CONTROL_REQUEST_METHOD);
        boolean isPreflight = isOptionsMethod && StringUtils.hasText(requestMethodHeader);
        if (isOptionsMethod && !isPreflight) {
            // 普通无 Access-Control-Request-Method 的 OPTIONS 探测请求直接放行
            return chain.filter(exchange);
        }

        String normalizedOrigin = GatewayCorsPolicy.normalizeOrigin(rawOrigin);
        if (!isCrossOriginSafely(request, normalizedOrigin)) {
            return chain.filter(exchange);
        }

        return resolvePolicy(exchange)
                .map(Optional::of)
                .defaultIfEmpty(Optional.empty())
                .flatMap(optionalPolicy -> {
                    if (optionalPolicy.isEmpty()) {
                        return chain.filter(exchange);
                    }
                    return applyPolicy(exchange, chain, optionalPolicy.get(), normalizedOrigin, isPreflight,
                            requestMethodHeader, requestHeaders);
                })
                .onErrorResume(DynamicCorsResolutionException.class, ex -> {
                    log.error("[GatewayCors] 动态 CORS 策略解析异常，执行 Fail-Closed 503 拒止: {}", ex.getMessage(), ex.getCause());
                    return writeCorsJsonError(exchange, HttpStatus.SERVICE_UNAVAILABLE,
                            CommonResultCode.SERVICE_UNAVAILABLE.getCode(),
                            "动态跨域来源策略解析失败，请稍后重试", isPreflight);
                });
    }

    private Mono<GatewayCorsPolicy> resolvePolicy(ServerWebExchange exchange) {
        Duration timeout = properties != null ? properties.getResolveTimeout() : null;
        boolean failClosed = properties == null || properties.isFailClosedOnError();
        return Flux.fromIterable(effectiveProviders)
                .concatMap(provider -> resolveSingle(provider, exchange, timeout, failClosed))
                .next();
    }

    private static Mono<GatewayCorsPolicy> resolveSingle(ReactiveCorsOriginProvider provider,
                                                         ServerWebExchange exchange,
                                                         Duration timeout,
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
        if (timeout != null && !timeout.isNegative() && !timeout.isZero()) {
            mono = mono.timeout(timeout);
        }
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
                                 String normalizedOrigin,
                                 boolean isPreflight,
                                 String requestMethodHeader,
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
                                     String requestMethodHeader,
                                     HttpHeaders requestHeaders) {
        if (!policy.isMethodAllowed(requestMethodHeader)) {
            return rejectCors(exchange, true, "未授权的预检请求方法: " + sanitizeLogMethod(requestMethodHeader));
        }

        List<String> requestedHeaders = parseRequestedHeadersSafely(
                requestHeaders.get(HttpHeaders.ACCESS_CONTROL_REQUEST_HEADERS));
        if (requestedHeaders == null) {
            return rejectCors(exchange, true, "包含非法预检请求头字符");
        }

        String allowHeadersValue;
        if (policy.isAllowAnyHeader()) {
            if (policy.isAllowCredentials()) {
                allowHeadersValue = requestedHeaders.isEmpty() ? null : String.join(", ", requestedHeaders);
            } else {
                allowHeadersValue = "*";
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
        if (!policy.getAllowedMethods().isEmpty()) {
            headers.set(HttpHeaders.ACCESS_CONTROL_ALLOW_METHODS, String.join(", ", policy.getAllowedMethods()));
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
        // 前置写入权威 CORS 头，防止 Spring Cloud Gateway DefaultCorsProcessor/globalcors 重复或冲突写头
        lockActualCorsHeaders(response.getHeaders(), policy, allowOriginHeader);

        // 在响应提交前再次锁定最终标头（剥离下游非法追加的 Allow-Credentials，保留并增量合并 Expose-Headers 与 Vary）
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
        mergeExposeHeaders(headers, policy.getExposedHeaders());
        mergeVaryHeaders(headers, SIMPLE_VARY_HEADERS);
    }

    private Mono<Void> rejectCors(ServerWebExchange exchange, boolean isPreflight, String reason) {
        log.warn("[GatewayCors] 拦截非法跨域请求: path={}, reason={}", exchange.getRequest().getPath().value(), reason);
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
        String existing = exchange.getAttribute(GatewayConstants.ATTR_TRACE_ID);
        if (GatewayTraceFilter.isValidTraceId(existing)) {
            return;
        }
        String inbound = exchange.getRequest().getHeaders().getFirst(GatewayConstants.X_TRACE_ID);
        String resolved = GatewayTraceFilter.isValidTraceId(inbound)
                ? inbound
                : UUID.randomUUID().toString().replace("-", "");
        exchange.getAttributes().put(GatewayConstants.ATTR_TRACE_ID, resolved);
    }

    private static List<String> parseRequestedHeadersSafely(List<String> rawLines) {
        if (rawLines == null || rawLines.isEmpty()) {
            return List.of();
        }
        Map<String, String> dedup = new LinkedHashMap<>();
        for (String line : rawLines) {
            if (line == null) {
                continue;
            }
            for (int i = 0; i < line.length(); i++) {
                char ch = line.charAt(i);
                if ((ch < 0x20 && ch != '\t') || ch == 0x7F) {
                    return null;
                }
            }
            for (String token : line.split(",")) {
                String trimmed = token.trim();
                if (!trimmed.isEmpty()) {
                    dedup.putIfAbsent(trimmed.toLowerCase(Locale.ROOT), trimmed);
                }
            }
        }
        return dedup.isEmpty() ? List.of() : List.copyOf(dedup.values());
    }

    private static void mergeVaryHeaders(HttpHeaders headers, List<String> additions) {
        mergeCommaSeparatedHeader(headers, HttpHeaders.VARY, additions);
    }

    private static void mergeExposeHeaders(HttpHeaders headers, List<String> additions) {
        if (additions == null || additions.isEmpty()) {
            return;
        }
        mergeCommaSeparatedHeader(headers, HttpHeaders.ACCESS_CONTROL_EXPOSE_HEADERS, additions);
    }

    private static void mergeCommaSeparatedHeader(HttpHeaders headers, String headerName, List<String> additions) {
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
        if (merged.containsKey("*")) {
            return;
        }
        int initialSize = merged.size();
        for (String addition : additions) {
            if (StringUtils.hasText(addition)) {
                String trimmed = addition.trim();
                merged.putIfAbsent(trimmed.toLowerCase(Locale.ROOT), trimmed);
            }
        }
        if (merged.size() > initialSize) {
            headers.set(headerName, String.join(", ", merged.values()));
        }
    }

    private static boolean isCrossOriginSafely(ServerHttpRequest request, String normalizedOrigin) {
        if (normalizedOrigin == null) {
            return true;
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

    private static String sanitizeLogMethod(String rawMethod) {
        if (!StringUtils.hasText(rawMethod)) {
            return "-";
        }
        String cleaned = rawMethod.replace('\r', '_').replace('\n', '_').trim();
        return cleaned.length() > 16 ? cleaned.substring(0, 16) : cleaned;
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
