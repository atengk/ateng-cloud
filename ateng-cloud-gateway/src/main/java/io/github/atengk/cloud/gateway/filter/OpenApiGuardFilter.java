package io.github.atengk.cloud.gateway.filter;

import cn.dev33.satoken.reactor.context.SaReactorSyncHolder;
import cn.dev33.satoken.stp.StpLogic;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.atengk.boot.core.util.CryptoUtil;
import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import io.github.atengk.cloud.gateway.metrics.GatewayMetricsManager;
import io.github.atengk.cloud.gateway.properties.AtengGatewayOpenApiProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewayOpenApiProperties.GuardMode;
import io.github.atengk.cloud.gateway.properties.AtengGatewaySecurityProperties;
import io.github.atengk.cloud.gateway.util.GatewayPathNormalizer;
import io.github.atengk.cloud.gateway.util.GatewayResponseUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.Ordered;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.http.server.reactive.ServerHttpResponse;
import org.springframework.lang.Nullable;
import org.springframework.util.AntPathMatcher;
import org.springframework.util.StringUtils;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.Locale;

/**
 * 微服务 OpenAPI / Swagger 统一接口文档访问安全守卫边缘 WebFilter
 *
 * <p>核心治理语义：
 * <ol>
 *     <li>基于 {@link GatewayPathNormalizer} 解码规范路径执行大小写不敏感匹配，覆盖根路径及服务前缀转发文档端点
 *     （{@code /**&#47;v3/api-docs*}、{@code /**&#47;v2/api-docs*}、{@code /**&#47;swagger-ui/**}、{@code /**&#47;doc.html} 等），
 *     彻底封堵百分号编码、大小写与 StripPrefix 绕过；</li>
 *     <li>默认 {@link GuardMode#DISABLED} 安全优先（生产忘配不裸奔），支持四模守卫：
 *     {@code DISABLED}（404 熔断）、{@code BASIC}（SHA-256 恒定时间比对 + 认证通过后物理剥离 {@code Authorization} 头防凭据泄露下游）、
 *     {@code SA_TOKEN}（卸载至 {@link Schedulers#boundedElastic()} + 有界超时 + 多账号体系路由，精准区分 401 未登录 / 403 缺权限 / 503 存储异常）、
 *     {@code PUBLIC}（开发直访）；</li>
 *     <li>位于 {@link GatewayDynamicCorsWebFilter} 与 {@link GatewayTraceFilter} 之后，拦截响应完整携带 {@code X-Trace-Id} 与 CORS 头。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class OpenApiGuardFilter implements WebFilter, Ordered {

    private static final Logger log = LoggerFactory.getLogger(OpenApiGuardFilter.class);
    private static final Duration DEFAULT_SA_TOKEN_TIMEOUT = Duration.ofSeconds(3);

    private final AtengGatewayOpenApiProperties properties;
    @Nullable
    private final AtengGatewaySecurityProperties securityProperties;
    @Nullable
    private final ObjectMapper objectMapper;
    @Nullable
    private final GatewayMetricsManager metricsManager;
    private final AntPathMatcher caseInsensitiveMatcher;

    private static final List<String> DEFAULT_OPENAPI_PATTERNS = List.of(
            "/docs",
            "/docs/**",
            "/v3/api-docs",
            "/v3/api-docs/**",
            "/v3/api-docs.yaml",
            "/v3/api-docs.json",
            "/**/v3/api-docs",
            "/**/v3/api-docs/**",
            "/**/v3/api-docs.yaml",
            "/**/v3/api-docs.json",
            "/v2/api-docs",
            "/v2/api-docs/**",
            "/**/v2/api-docs",
            "/**/v2/api-docs/**",
            "/swagger-ui/**",
            "/**/swagger-ui/**",
            "/swagger-ui.html",
            "/**/swagger-ui.html",
            "/swagger-resources/**",
            "/**/swagger-resources/**",
            "/doc.html",
            "/**/doc.html",
            "/webjars/swagger-ui/**"
    );

    public OpenApiGuardFilter(AtengGatewayOpenApiProperties properties, @Nullable ObjectMapper objectMapper) {
        this(properties, null, objectMapper, null);
    }

    public OpenApiGuardFilter(AtengGatewayOpenApiProperties properties,
                              @Nullable AtengGatewaySecurityProperties securityProperties,
                              @Nullable ObjectMapper objectMapper,
                              @Nullable GatewayMetricsManager metricsManager) {
        this.properties = properties;
        this.securityProperties = securityProperties;
        this.objectMapper = objectMapper;
        this.metricsManager = metricsManager;
        AntPathMatcher matcher = new AntPathMatcher();
        matcher.setCaseSensitive(false);
        this.caseInsensitiveMatcher = matcher;
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        if (properties == null || !properties.isEnabled()) {
            return chain.filter(exchange);
        }

        String normalizedPath = GatewayPathNormalizer.resolveNormalizedPath(exchange);
        if (!isOpenApiPath(normalizedPath)) {
            return chain.filter(exchange);
        }

        GuardMode mode = properties.getGuardMode() != null ? properties.getGuardMode() : GuardMode.DISABLED;

        return switch (mode) {
            case DISABLED -> handleDisabled(exchange, normalizedPath);
            case BASIC -> handleBasicAuth(exchange, chain, normalizedPath);
            case SA_TOKEN -> handleSaToken(exchange, chain, normalizedPath);
            case PUBLIC -> forwardOrRedirect(exchange, chain, normalizedPath);
        };
    }

    /**
     * 判断规范路径是否为 OpenAPI / Swagger 文档相关路径（大小写不敏感）
     */
    public boolean isOpenApiPath(String path) {
        if (!StringUtils.hasText(path)) {
            return false;
        }
        String normalized = GatewayPathNormalizer.collapseSlashes(path.trim());
        if (properties != null && StringUtils.hasText(properties.getPath())) {
            String configuredPath = stripTrailingSlash(properties.getPath().trim());
            if (normalized.equalsIgnoreCase(configuredPath)
                    || caseInsensitiveMatcher.match(configuredPath + "/**", normalized)) {
                return true;
            }
        }
        for (String pattern : DEFAULT_OPENAPI_PATTERNS) {
            if (caseInsensitiveMatcher.match(pattern, normalized)) {
                return true;
            }
        }
        return false;
    }

    /**
     * 统一文档入口 302 跳转或直接透传过滤器链
     */
    private Mono<Void> forwardOrRedirect(ServerWebExchange exchange, WebFilterChain chain, String normalizedPath) {
        String configuredPath = (properties != null && StringUtils.hasText(properties.getPath()))
                ? stripTrailingSlash(properties.getPath().trim())
                : "/docs";
        if (normalizedPath.equalsIgnoreCase(configuredPath)
                || normalizedPath.equalsIgnoreCase(configuredPath + "/")) {
            ServerHttpResponse response = exchange.getResponse();
            response.setStatusCode(HttpStatus.FOUND);
            String target = (properties != null && StringUtils.hasText(properties.getTargetPath()))
                    ? properties.getTargetPath().trim()
                    : "/swagger-ui.html";
            response.getHeaders().setLocation(URI.create(target));
            return response.setComplete();
        }
        return chain.filter(exchange);
    }

    /**
     * DISABLED 模式：生产硬阻断直接返回 HTTP 404
     */
    private Mono<Void> handleDisabled(ServerWebExchange exchange, String normalizedPath) {
        log.warn("[GatewayOpenApi] 生产环境已禁用接口文档访问: path={}",
                GatewayPathNormalizer.sanitizeForLog(normalizedPath, 128));
        recordBlocked(404);
        return GatewayResponseUtils.writeJsonError(exchange, objectMapper, HttpStatus.NOT_FOUND, 404, "接口文档服务已在生产环境熔断关闭");
    }

    /**
     * BASIC 模式：HTTP Basic Auth 恒定时间挑战认证，通过后默认剥离 Authorization 头防凭据泄露下游
     */
    private Mono<Void> handleBasicAuth(ServerWebExchange exchange, WebFilterChain chain, String normalizedPath) {
        AtengGatewayOpenApiProperties.BasicAuthProperties basicAuth = properties.getBasicAuth();
        String expectedUser = basicAuth != null ? basicAuth.getUsername() : null;
        String expectedPass = basicAuth != null ? basicAuth.getPassword() : null;

        // 严禁空用户名或空密码放行
        if (!StringUtils.hasText(expectedUser) || !StringUtils.hasText(expectedPass)) {
            log.error("[GatewayOpenApi] BASIC 守卫模式未配置有效用户名或密码，执行 Fail-Closed 拒绝访问");
            recordBlocked(401);
            ServerHttpResponse response = exchange.getResponse();
            response.getHeaders().set(HttpHeaders.WWW_AUTHENTICATE, "Basic realm=\"OpenAPI Protected\"");
            return GatewayResponseUtils.writeJsonError(exchange, objectMapper, HttpStatus.UNAUTHORIZED, 401, "接口文档 Basic 认证凭据未正确配置");
        }

        String authHeader = exchange.getRequest().getHeaders().getFirst(HttpHeaders.AUTHORIZATION);
        if (StringUtils.hasText(authHeader)
                && authHeader.length() > 6
                && authHeader.substring(0, 6).equalsIgnoreCase("Basic ")) {
            try {
                String base64Credentials = authHeader.substring(6).trim();
                byte[] decodedBytes = Base64.getDecoder().decode(base64Credentials);
                String credentials = new String(decodedBytes, StandardCharsets.UTF_8);
                int colonIdx = credentials.indexOf(':');
                if (colonIdx > 0) {
                    String username = credentials.substring(0, colonIdx);
                    String password = credentials.substring(colonIdx + 1);
                    // 双向恒定时间比较（SHA-256 归一长度后按位运算合并，绝不因用户名不匹配短路暴露时序侧信道）
                    boolean userMatched = constantTimeDigestEquals(expectedUser, username);
                    boolean passMatched = constantTimeDigestEquals(expectedPass, password);
                    if (userMatched & passMatched) {
                        ServerWebExchange forwardExchange = exchange;
                        if (properties.isStripBasicAuthorizationHeader()) {
                            ServerHttpRequest stripped = exchange.getRequest().mutate()
                                    .headers(headers -> headers.remove(HttpHeaders.AUTHORIZATION))
                                    .build();
                            forwardExchange = exchange.mutate().request(stripped).build();
                        }
                        return forwardOrRedirect(forwardExchange, chain, normalizedPath);
                    }
                }
            } catch (IllegalArgumentException e) {
                log.warn("[GatewayOpenApi] Basic 认证头 Base64 解析失败: {}", e.getMessage());
            }
        }

        recordBlocked(401);
        ServerHttpResponse response = exchange.getResponse();
        response.getHeaders().set(HttpHeaders.WWW_AUTHENTICATE, "Basic realm=\"OpenAPI Protected\"");
        return GatewayResponseUtils.writeJsonError(exchange, objectMapper, HttpStatus.UNAUTHORIZED, 401, "接口文档访问需通过 HTTP Basic 身份认证");
    }

    /**
     * SA_TOKEN 模式：卸载至有界弹性调度器执行登录态与角色/权限校验，精准区分 401 / 403 / 503
     */
    private Mono<Void> handleSaToken(ServerWebExchange exchange, WebFilterChain chain, String normalizedPath) {
        Duration timeout = resolveSaTokenTimeout();
        String targetLoginType = resolveTargetLoginType(normalizedPath);

        return Mono.fromCallable(() -> evaluateSaTokenOnWorker(exchange, targetLoginType))
                .subscribeOn(Schedulers.boundedElastic())
                .timeout(timeout)
                .flatMap(outcome -> switch (outcome) {
                    case ALLOWED -> forwardOrRedirect(exchange, chain, normalizedPath);
                    case UNAUTHORIZED -> {
                        recordBlocked(401);
                        yield GatewayResponseUtils.writeJsonError(
                                exchange, objectMapper, HttpStatus.UNAUTHORIZED, 401, "接口文档访问需要登录管理员账号");
                    }
                    case FORBIDDEN -> {
                        recordBlocked(403);
                        yield GatewayResponseUtils.writeJsonError(
                                exchange, objectMapper, HttpStatus.FORBIDDEN, 403, "当前账号缺少访问接口文档所需的管理员角色或权限");
                    }
                })
                .onErrorResume(ex -> {
                    log.error("[GatewayOpenApi] SA_TOKEN 文档鉴权底层异常，执行 Fail-Closed 503: path={}, err={}",
                            GatewayPathNormalizer.sanitizeForLog(normalizedPath, 128), ex.getMessage());
                    recordBlocked(503);
                    return GatewayResponseUtils.writeJsonError(
                            exchange, objectMapper, HttpStatus.SERVICE_UNAVAILABLE, 503, "接口文档鉴权服务暂不可用，请稍后重试");
                });
    }

    private SaTokenOutcome evaluateSaTokenOnWorker(ServerWebExchange exchange, String loginType) {
        SaReactorSyncHolder.setContext(exchange);
        try {
            StpLogic logic = SaTokenGatewayFilter.getOrCreateStpLogic(loginType);
            if (!logic.isLogin()) {
                return SaTokenOutcome.UNAUTHORIZED;
            }
            if (StringUtils.hasText(properties.getRequiredRole())
                    && !logic.hasRole(properties.getRequiredRole().trim())) {
                return SaTokenOutcome.FORBIDDEN;
            }
            if (StringUtils.hasText(properties.getRequiredPermission())
                    && !logic.hasPermission(properties.getRequiredPermission().trim())) {
                return SaTokenOutcome.FORBIDDEN;
            }
            return SaTokenOutcome.ALLOWED;
        } finally {
            SaReactorSyncHolder.clearContext();
        }
    }

    private String resolveTargetLoginType(String normalizedPath) {
        if (StringUtils.hasText(properties.getLoginType())) {
            return properties.getLoginType().trim();
        }
        if (securityProperties != null) {
            return SaTokenGatewayFilter.resolveLoginTypeForPath(securityProperties, normalizedPath);
        }
        return "login";
    }

    private Duration resolveSaTokenTimeout() {
        if (securityProperties != null
                && securityProperties.getSaTokenRedisTimeout() != null
                && !securityProperties.getSaTokenRedisTimeout().isZero()
                && !securityProperties.getSaTokenRedisTimeout().isNegative()) {
            return securityProperties.getSaTokenRedisTimeout();
        }
        return DEFAULT_SA_TOKEN_TIMEOUT;
    }

    private static boolean constantTimeDigestEquals(String expected, String actual) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] expectedDigest = md.digest(expected.getBytes(StandardCharsets.UTF_8));
            byte[] actualDigest = md.digest(actual.getBytes(StandardCharsets.UTF_8));
            return CryptoUtil.constantTimeEquals(expectedDigest, actualDigest);
        } catch (NoSuchAlgorithmException ex) {
            return CryptoUtil.constantTimeEquals(expected, actual);
        }
    }

    private static String stripTrailingSlash(String path) {
        String result = GatewayPathNormalizer.collapseSlashes(path);
        while (result.length() > 1 && result.endsWith("/")) {
            result = result.substring(0, result.length() - 1);
        }
        return result;
    }

    private void recordBlocked(int statusCode) {
        GatewayMetricsManager manager = metricsManager != null ? metricsManager : GatewayMetricsManager.getActiveInstance();
        if (manager != null) {
            manager.recordSecurityBlocked("openapi", statusCode);
        }
    }

    private enum SaTokenOutcome {
        ALLOWED, UNAUTHORIZED, FORBIDDEN
    }

    @Override
    public int getOrder() {
        return GatewayConstants.ORDER_OPENAPI_GUARD;
    }
}
