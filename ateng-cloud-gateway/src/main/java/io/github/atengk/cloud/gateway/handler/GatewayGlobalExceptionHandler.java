package io.github.atengk.cloud.gateway.handler;

import cn.dev33.satoken.exception.NotLoginException;
import cn.dev33.satoken.exception.NotPermissionException;
import cn.dev33.satoken.exception.NotRoleException;
import cn.dev33.satoken.exception.SameTokenInvalidException;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.atengk.boot.core.code.CommonResultCode;
import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.boot.core.model.Result;
import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import io.github.atengk.cloud.gateway.filter.GatewayTraceFilter;
import io.github.atengk.cloud.gateway.metrics.GatewayMetricsManager;
import io.github.atengk.cloud.gateway.properties.AtengGatewayProperties;
import io.github.atengk.cloud.gateway.util.GatewayPathNormalizer;
import io.github.atengk.cloud.gateway.util.GatewayResponseUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.web.reactive.error.ErrorWebExceptionHandler;
import org.springframework.cloud.gateway.config.GlobalCorsProperties;
import org.springframework.cloud.gateway.support.NotFoundException;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.core.codec.DecodingException;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferFactory;
import org.springframework.core.io.buffer.DataBufferLimitException;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.MediaType;
import org.springframework.lang.Nullable;
import org.springframework.util.AntPathMatcher;
import org.springframework.util.ClassUtils;
import org.springframework.util.StringUtils;
import org.springframework.web.cors.CorsConfiguration;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.net.ConnectException;
import java.net.NoRouteToHostException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.nio.channels.ClosedChannelException;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeoutException;
import java.util.function.Predicate;

/**
 * 网关全局统一响应式异常处理器
 *
 * <p>核心加固契约：
 * <ol>
 *     <li><b>精准异常仲裁与内部拓扑脱敏</b>：{@link NotFoundException}、429 与 504 严格置于通用
 *     {@link ResponseStatusException} 之前，彻底杜绝将内部微服务名（如 {@code Unable to find instance for xxx}）
 *     或 5xx 堆栈文案泄露给公网；完整覆盖 Sa-Token 扩展异常、Sentinel、Resilience4j、DNS/超时与客户端解码异常；</li>
 *     <li><b>环状异常链防死循环</b>：{@link #findCauseByPredicate} 内置 {@link IdentityHashMap} 环检测与 64 层深度硬上限；</li>
 *     <li><b>响应头卫生与原生 {@code globalcors} 补全</b>：写出 JSON 前清空残余编码/加密/ETag/旧 {@code Content-Length}，
 *     透传 {@code ResponseStatusException} 规范头（如 405 {@code Allow}），并在需要时依据 {@code globalcors} 补全错误响应 CORS 头；</li>
 *     <li><b>指标上报与日志防注入</b>：所有日志路径清洗 CRLF，转译结果实时上报 {@link GatewayMetricsManager}。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
@Order(-2)
public class GatewayGlobalExceptionHandler implements ErrorWebExceptionHandler, Ordered {

    private static final Logger log = LoggerFactory.getLogger(GatewayGlobalExceptionHandler.class);
    private static final int MAX_CAUSE_DEPTH = 64;

    private static final boolean SENTINEL_PRESENT = ClassUtils.isPresent(
            "com.alibaba.csp.sentinel.slots.block.BlockException",
            GatewayGlobalExceptionHandler.class.getClassLoader()
    );

    private final ObjectMapper objectMapper;
    @Nullable
    private final AtengGatewayProperties gatewayProperties;
    @Nullable
    private final GatewayMetricsManager metricsManager;
    @Nullable
    private final ObjectProvider<GlobalCorsProperties> globalCorsPropertiesProvider;
    private final AntPathMatcher antPathMatcher = new AntPathMatcher();

    public GatewayGlobalExceptionHandler(ObjectMapper objectMapper) {
        this(objectMapper, null, null, null);
    }

    public GatewayGlobalExceptionHandler(ObjectMapper objectMapper,
                                         @Nullable AtengGatewayProperties gatewayProperties,
                                         @Nullable GatewayMetricsManager metricsManager,
                                         @Nullable ObjectProvider<GlobalCorsProperties> globalCorsPropertiesProvider) {
        this.objectMapper = objectMapper != null ? objectMapper : new ObjectMapper();
        this.gatewayProperties = gatewayProperties;
        this.metricsManager = metricsManager;
        this.globalCorsPropertiesProvider = globalCorsPropertiesProvider;
    }

    @Override
    public int getOrder() {
        return -2;
    }

    @Override
    public Mono<Void> handle(ServerWebExchange exchange, Throwable ex) {
        if (exchange.getResponse().isCommitted()) {
            return Mono.error(ex);
        }

        String traceId = resolveTraceId(exchange);
        ErrorContext errorContext = resolveErrorContext(ex);
        logException(exchange, ex, errorContext, traceId);
        recordMetric(errorContext.category, errorContext.httpStatus.value());

        Result<Void> result = Result.fail(errorContext.code, errorContext.message);
        result.setTraceId(traceId);

        HttpHeaders headers = exchange.getResponse().getHeaders();
        // 清理可能残留的压缩、分块、旧长度、ETag 与加密标头，确保纯 JSON 错误契约完整可解析
        headers.remove(HttpHeaders.CONTENT_ENCODING);
        headers.remove(HttpHeaders.TRANSFER_ENCODING);
        headers.remove(HttpHeaders.CONTENT_LENGTH);
        headers.remove(HttpHeaders.ETAG);
        headers.remove(GatewayConstants.X_ENCRYPT_KEY);
        headers.remove(GatewayConstants.X_ENCRYPT_IV);
        headers.remove(GatewayConstants.X_KEY_ID);
        headers.remove(GatewayConstants.X_ENCRYPT_ALG);

        // 保留 ResponseStatusException 携带的标准协议头（如 405 Allow、401 WWW-Authenticate）
        if (ex instanceof ResponseStatusException rse && rse.getHeaders() != null && !rse.getHeaders().isEmpty()) {
            rse.getHeaders().forEach((name, values) -> {
                if (StringUtils.hasText(name) && values != null && !values.isEmpty() && !headers.containsKey(name)) {
                    headers.put(name, values);
                }
            });
        }

        // 若未命中动态 CORS 但应用配置了 Spring 原生 globalcors，为错误响应补齐跨域头避免浏览器屏蔽错误体
        applyGlobalCorsFallbackHeaders(exchange, headers);

        exchange.getResponse().setStatusCode(errorContext.httpStatus);
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set(GatewayConstants.X_TRACE_ID, traceId);
        if (errorContext.httpStatus.value() == HttpStatus.TOO_MANY_REQUESTS.value()
                && !headers.containsKey(HttpHeaders.RETRY_AFTER)) {
            long retryAfter = (gatewayProperties != null
                    && gatewayProperties.getRateLimiter() != null
                    && gatewayProperties.getRateLimiter().getRetryAfter() != null
                    && gatewayProperties.getRateLimiter().getRetryAfter().toSeconds() > 0L)
                    ? gatewayProperties.getRateLimiter().getRetryAfter().toSeconds()
                    : 1L;
            headers.set(HttpHeaders.RETRY_AFTER, String.valueOf(retryAfter));
        }

        DataBufferFactory bufferFactory = exchange.getResponse().bufferFactory();
        byte[] bytes;
        try {
            bytes = objectMapper.writeValueAsBytes(result);
        } catch (JsonProcessingException e) {
            log.error("[Gateway] 异常响应 JSON 序列化失败, traceId={}", traceId, e);
            bytes = ("{\"code\":" + errorContext.code
                    + ",\"msg\":\"" + GatewayResponseUtils.escapeJsonString(errorContext.message)
                    + "\",\"traceId\":\"" + GatewayResponseUtils.escapeJsonString(traceId) + "\"}")
                    .getBytes(StandardCharsets.UTF_8);
        }

        headers.setContentLength(bytes.length);
        DataBuffer buffer = bufferFactory.wrap(bytes);
        return exchange.getResponse().writeWith(Mono.just(buffer))
                .doOnDiscard(DataBuffer.class, DataBufferUtils::release);
    }

    private void applyGlobalCorsFallbackHeaders(ServerWebExchange exchange, HttpHeaders responseHeaders) {
        if (responseHeaders.containsKey(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN)) {
            return;
        }
        String origin = exchange.getRequest().getHeaders().getFirst(HttpHeaders.ORIGIN);
        if (!StringUtils.hasText(origin) || globalCorsPropertiesProvider == null) {
            return;
        }
        GlobalCorsProperties globalCors = globalCorsPropertiesProvider.getIfAvailable();
        if (globalCors == null || globalCors.getCorsConfigurations() == null
                || globalCors.getCorsConfigurations().isEmpty()) {
            return;
        }
        String path = GatewayPathNormalizer.resolveNormalizedPath(exchange);
        for (Map.Entry<String, CorsConfiguration> entry : globalCors.getCorsConfigurations().entrySet()) {
            String pattern = entry.getKey();
            CorsConfiguration config = entry.getValue();
            if (!StringUtils.hasText(pattern) || config == null) {
                continue;
            }
            if (antPathMatcher.match(pattern.trim(), path)) {
                String allowedOrigin = config.checkOrigin(origin);
                if (StringUtils.hasText(allowedOrigin)) {
                    responseHeaders.set(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN, allowedOrigin);
                    if (Boolean.TRUE.equals(config.getAllowCredentials())) {
                        responseHeaders.set(HttpHeaders.ACCESS_CONTROL_ALLOW_CREDENTIALS, "true");
                    }
                    responseHeaders.addIfAbsent(HttpHeaders.VARY, HttpHeaders.ORIGIN);
                }
                return;
            }
        }
    }

    private String resolveTraceId(ServerWebExchange exchange) {
        String traceId = exchange.getAttribute(GatewayConstants.ATTR_TRACE_ID);
        if (GatewayTraceFilter.isValidTraceId(traceId)) {
            return traceId.trim();
        }
        traceId = exchange.getRequest().getHeaders().getFirst(GatewayConstants.X_TRACE_ID);
        if (GatewayTraceFilter.isValidTraceId(traceId)) {
            return traceId.trim();
        }
        traceId = UUID.randomUUID().toString().replace("-", "");
        exchange.getAttributes().put(GatewayConstants.ATTR_TRACE_ID, traceId);
        return traceId;
    }

    private ErrorContext resolveErrorContext(Throwable ex) {
        // 1. 受管 BusinessException 业务异常
        BusinessException be = findCause(ex, BusinessException.class);
        if (be != null) {
            int code = be.getCode() != null ? be.getCode() : CommonResultCode.INTERNAL_SERVER_ERROR.getCode();
            String msg = StringUtils.hasText(be.getMessage()) ? be.getMessage() : "业务请求处理失败";
            HttpStatusCode status = resolveHttpStatusFromCode(code);
            return new ErrorContext(status, code, msg, status.is5xxServerError(), "business");
        }

        // 2. Sa-Token 认证与授权异常（含扩展二级认证/封禁/Basic 异常）
        if (isCausedBy(ex, NotLoginException.class)) {
            return new ErrorContext(HttpStatus.UNAUTHORIZED, CommonResultCode.UNAUTHORIZED.getCode(),
                    "未登录或登录状态已过期，请重新登录", false, "sa_token_not_login");
        }
        if (isCausedBy(ex, NotPermissionException.class) || isCausedBy(ex, NotRoleException.class)) {
            return new ErrorContext(HttpStatus.FORBIDDEN, CommonResultCode.FORBIDDEN.getCode(),
                    "无权限访问当前资源", false, "sa_token_forbidden");
        }
        if (isCausedBy(ex, SameTokenInvalidException.class)) {
            return new ErrorContext(HttpStatus.UNAUTHORIZED, CommonResultCode.UNAUTHORIZED.getCode(),
                    "内部受信同源凭据无效或已过期", false, "sa_token_same_invalid");
        }
        if (findCauseByName(ex, "cn.dev33.satoken.exception.DisableServiceException") != null) {
            return new ErrorContext(HttpStatus.FORBIDDEN, CommonResultCode.FORBIDDEN.getCode(),
                    "当前账号或服务已被封禁限制访问", false, "sa_token_disabled");
        }
        if (findCauseByName(ex, "cn.dev33.satoken.exception.NotSafeException") != null) {
            return new ErrorContext(HttpStatus.UNAUTHORIZED, CommonResultCode.UNAUTHORIZED.getCode(),
                    "当前操作需要完成二级安全认证", false, "sa_token_not_safe");
        }
        if (findCauseByName(ex, "cn.dev33.satoken.exception.NotBasicAuthException") != null) {
            return new ErrorContext(HttpStatus.UNAUTHORIZED, CommonResultCode.UNAUTHORIZED.getCode(),
                    "HTTP Basic 认证失败", false, "sa_token_basic_auth");
        }

        // 3. Sentinel 响应式流控与降级异常
        ErrorContext sentinelContext = resolveSentinelErrorContext(ex);
        if (sentinelContext != null) {
            return sentinelContext;
        }

        // 4. Resilience4j 熔断/隔离舱/限流异常（零硬依赖按类名识别）
        ErrorContext r4jContext = resolveResilience4jErrorContext(ex);
        if (r4jContext != null) {
            return r4jContext;
        }

        // 5. 报文超限异常（动态读取 max-in-memory-size）
        if (ex.getClass().getSimpleName().contains("PayloadTooLarge")
                || isCausedBy(ex, DataBufferLimitException.class)
                || isCausedByClassName(ex, "DataBufferLimitException")) {
            return new ErrorContext(HttpStatus.PAYLOAD_TOO_LARGE, CommonResultCode.PAYLOAD_TOO_LARGE.getCode(),
                    "请求报文超出最大允许限制 (" + resolveMaxInMemoryLabel() + ")", false, "payload_too_large");
        }

        // 6. Spring Cloud Gateway NotFoundException（必须在通用 ResponseStatusException 之前，屏蔽内部服务名泄露）
        NotFoundException gwNotFound = findCause(ex, NotFoundException.class);
        if (gwNotFound != null) {
            if (gwNotFound.getStatusCode().value() == HttpStatus.SERVICE_UNAVAILABLE.value()) {
                return new ErrorContext(HttpStatus.SERVICE_UNAVAILABLE, CommonResultCode.SERVICE_UNAVAILABLE.getCode(),
                        "目标下游服务暂不可用，请稍后重试", true, "service_unavailable");
            }
            return new ErrorContext(HttpStatus.NOT_FOUND, CommonResultCode.NOT_FOUND.getCode(),
                    "请求的资源未找到或服务路由未匹配", false, "not_found");
        }
        if (ex.getClass().getSimpleName().contains("NotFoundException")) {
            return new ErrorContext(HttpStatus.NOT_FOUND, CommonResultCode.NOT_FOUND.getCode(),
                    "请求的资源未找到或服务路由未匹配", false, "not_found");
        }

        // 7. 限流 429 异常（置于通用 ResponseStatusException 之前）
        if (ex.getClass().getSimpleName().contains("RateLimit")
                || (ex instanceof ResponseStatusException rse && rse.getStatusCode().value() == 429)) {
            return new ErrorContext(HttpStatus.TOO_MANY_REQUESTS, HttpStatus.TOO_MANY_REQUESTS.value(),
                    "当前访问过于频繁，请稍后重试", false, "rate_limited");
        }

        // 8. 下游调用响应超时（504 Gateway Timeout，置于通用 ResponseStatusException 之前以精准捕获 SCG TimeoutException）
        if (isCausedBy(ex, TimeoutException.class)
                || isCausedBy(ex, io.netty.handler.timeout.TimeoutException.class)
                || isCausedBy(ex, SocketTimeoutException.class)
                || isCausedByClassName(ex, "org.springframework.cloud.gateway.support.TimeoutException")) {
            return new ErrorContext(HttpStatus.GATEWAY_TIMEOUT, CommonResultCode.GATEWAY_TIMEOUT.getCode(),
                    "网关调用下游微服务响应超时", true, "gateway_timeout");
        }

        // 9. 下游建连失败 / 路由不可达 / DNS 解析失败（503 Service Unavailable）
        if (isCausedBy(ex, ConnectException.class)
                || isCausedBy(ex, NoRouteToHostException.class)
                || isCausedBy(ex, UnknownHostException.class)) {
            return new ErrorContext(HttpStatus.SERVICE_UNAVAILABLE, CommonResultCode.SERVICE_UNAVAILABLE.getCode(),
                    "下游微服务连接失败或服务暂不可用", true, "connect_failed");
        }

        // 10. 下游连接突发中断或过早关闭（502 Bad Gateway）
        if (isCausedBy(ex, ClosedChannelException.class)
                || isCausedBy(ex, reactor.netty.http.client.PrematureCloseException.class)
                || isCausedByClassName(ex, "PrematureCloseException")) {
            return new ErrorContext(HttpStatus.BAD_GATEWAY, CommonResultCode.BAD_GATEWAY.getCode(),
                    "下游微服务连接异常中断或已过早关闭 (Bad Gateway)", true, "bad_gateway");
        }

        // 11. 通用 Spring WebFlux ResponseStatusException（400/401/403/404/405/415 等，5xx 强制脱敏）
        if (ex instanceof ResponseStatusException rse) {
            HttpStatusCode status = rse.getStatusCode();
            int code = status.value();
            if (status.is5xxServerError()) {
                return new ErrorContext(status, code, "系统服务繁忙，请稍后重试", true, "response_status_5xx");
            }
            if (code == HttpStatus.NOT_FOUND.value()) {
                return new ErrorContext(status, code, "请求的资源未找到或服务路由未匹配", false, "not_found");
            }
            String reason = rse.getReason();
            String msg = StringUtils.hasText(reason) ? reason : status.toString();
            return new ErrorContext(status, code, msg, false, "response_status_4xx");
        }

        // 12. 客户端报文反序列化或 JSON 格式错误（400 Bad Request）
        if (isCausedBy(ex, DecodingException.class) || isCausedBy(ex, JsonProcessingException.class)) {
            return new ErrorContext(HttpStatus.BAD_REQUEST, CommonResultCode.BAD_REQUEST.getCode(),
                    "请求参数或报文格式非法", false, "bad_request_decoding");
        }

        // 13. 未知系统内部异常（强制生产脱敏）
        return new ErrorContext(HttpStatus.INTERNAL_SERVER_ERROR, CommonResultCode.INTERNAL_SERVER_ERROR.getCode(),
                "系统服务繁忙，请稍后重试", true, "internal_error");
    }

    @Nullable
    private ErrorContext resolveSentinelErrorContext(Throwable ex) {
        if (!SENTINEL_PRESENT) {
            return null;
        }
        Throwable blockEx = findCauseByName(ex, "com.alibaba.csp.sentinel.slots.block.BlockException");
        if (blockEx == null) {
            return null;
        }
        String className = blockEx.getClass().getName();
        if (className.contains("DegradeException")) {
            return new ErrorContext(HttpStatus.SERVICE_UNAVAILABLE, HttpStatus.SERVICE_UNAVAILABLE.value(),
                    "下游微服务触发熔断降级，暂不可用", false, "sentinel_degrade");
        }
        if (className.contains("AuthorityException")) {
            return new ErrorContext(HttpStatus.FORBIDDEN, HttpStatus.FORBIDDEN.value(),
                    "网关访问权限受限，触发授权拦截", false, "sentinel_authority");
        }
        return new ErrorContext(HttpStatus.TOO_MANY_REQUESTS, HttpStatus.TOO_MANY_REQUESTS.value(),
                "当前访问过于频繁，触发流量控制", false, "sentinel_flow");
    }

    @Nullable
    private ErrorContext resolveResilience4jErrorContext(Throwable ex) {
        if (findCauseByName(ex, "io.github.resilience4j.circuitbreaker.CallNotPermittedException") != null) {
            return new ErrorContext(HttpStatus.SERVICE_UNAVAILABLE, HttpStatus.SERVICE_UNAVAILABLE.value(),
                    "下游微服务熔断器已开启，暂不可用", false, "resilience4j_circuit_open");
        }
        if (findCauseByName(ex, "io.github.resilience4j.bulkhead.BulkheadFullException") != null) {
            return new ErrorContext(HttpStatus.TOO_MANY_REQUESTS, HttpStatus.TOO_MANY_REQUESTS.value(),
                    "下游微服务并发隔离舱已满，请稍后重试", false, "resilience4j_bulkhead_full");
        }
        if (findCauseByName(ex, "io.github.resilience4j.ratelimiter.RequestNotPermitted") != null) {
            return new ErrorContext(HttpStatus.TOO_MANY_REQUESTS, HttpStatus.TOO_MANY_REQUESTS.value(),
                    "当前访问过于频繁，触发限流保护", false, "resilience4j_rate_limit");
        }
        return null;
    }

    private String resolveMaxInMemoryLabel() {
        long bytes = (gatewayProperties != null && gatewayProperties.getMaxInMemorySize() != null
                && gatewayProperties.getMaxInMemorySize().toBytes() > 0)
                ? gatewayProperties.getMaxInMemorySize().toBytes()
                : 2L * 1024L * 1024L;
        if (bytes >= 1024L * 1024L && bytes % (1024L * 1024L) == 0) {
            return (bytes / (1024L * 1024L)) + "MB";
        }
        if (bytes >= 1024L && bytes % 1024L == 0) {
            return (bytes / 1024L) + "KB";
        }
        return bytes + "B";
    }

    @Nullable
    private Throwable findCauseByPredicate(Throwable ex, Predicate<Throwable> predicate) {
        Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
        Throwable current = ex;
        int depth = 0;
        while (current != null && depth < MAX_CAUSE_DEPTH && visited.add(current)) {
            if (predicate.test(current)) {
                return current;
            }
            current = current.getCause();
            depth++;
        }
        return null;
    }

    @SuppressWarnings("unchecked")
    @Nullable
    private <T extends Throwable> T findCause(Throwable ex, Class<T> targetClass) {
        return (T) findCauseByPredicate(ex, targetClass::isInstance);
    }

    private boolean isCausedBy(Throwable ex, Class<? extends Throwable> targetClass) {
        return findCause(ex, targetClass) != null;
    }

    @Nullable
    private Throwable findCauseByName(Throwable ex, String targetClassName) {
        return findCauseByPredicate(ex, current -> {
            Class<?> clazz = current.getClass();
            while (clazz != null && clazz != Object.class) {
                if (targetClassName.equals(clazz.getName())) {
                    return true;
                }
                clazz = clazz.getSuperclass();
            }
            return false;
        });
    }

    private boolean isCausedByClassName(Throwable ex, String simpleOrFullPattern) {
        return findCauseByPredicate(ex, current -> current.getClass().getName().contains(simpleOrFullPattern)) != null;
    }

    private HttpStatusCode resolveHttpStatusFromCode(int code) {
        if (code >= 200 && code < 600) {
            HttpStatus resolved = HttpStatus.resolve(code);
            if (resolved != null) {
                return resolved;
            }
        }
        return HttpStatus.OK;
    }

    private void recordMetric(String category, int statusCode) {
        GatewayMetricsManager manager = metricsManager != null
                ? metricsManager : GatewayMetricsManager.getActiveInstance();
        if (manager != null) {
            manager.recordExceptionTranslated(category, statusCode);
        }
    }

    private void logException(ServerWebExchange exchange, Throwable ex, ErrorContext ctx, String traceId) {
        String method = exchange.getRequest().getMethod() != null ? exchange.getRequest().getMethod().name() : "-";
        String safePath = GatewayPathNormalizer.sanitizeForLog(exchange.getRequest().getURI().getRawPath(), 256);
        if (ctx.isServerError) {
            log.error("[Gateway] 服务端异常: method={}, path={}, status={}, code={}, traceId={}",
                    method, safePath, ctx.httpStatus.value(), ctx.code, traceId, ex);
        } else {
            log.warn("[Gateway] 客户端/路由异常: method={}, path={}, status={}, code={}, msg={}, traceId={}",
                    method, safePath, ctx.httpStatus.value(), ctx.code,
                    GatewayPathNormalizer.sanitizeForLog(ctx.message, 256), traceId);
        }
    }

    private static final class ErrorContext {
        private final HttpStatusCode httpStatus;
        private final int code;
        private final String message;
        private final boolean isServerError;
        private final String category;

        private ErrorContext(HttpStatusCode httpStatus, int code, String message, boolean isServerError, String category) {
            this.httpStatus = httpStatus;
            this.code = code;
            this.message = message;
            this.isServerError = isServerError;
            this.category = category;
        }
    }
}
