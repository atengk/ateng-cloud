package io.github.atengk.cloud.gateway.filter;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.atengk.boot.core.model.Result;
import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import io.github.atengk.cloud.gateway.metrics.GatewayMetricsManager;
import io.github.atengk.cloud.gateway.properties.AtengGatewayRateLimiterProperties;
import io.github.atengk.cloud.gateway.util.GatewayResponseUtils;
import org.reactivestreams.Publisher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.cloud.gateway.support.ServerWebExchangeUtils;
import org.springframework.core.Ordered;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferFactory;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.MediaType;
import org.springframework.http.server.reactive.ServerHttpResponse;
import org.springframework.http.server.reactive.ServerHttpResponseDecorator;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;

/**
 * 网关分布式限流 HTTP 429 / 空键 403 统一转译全局过滤器
 *
 * <p>核心加固语义：
 * <ol>
 *     <li><b>精确区分网关限流与下游/本地业务 429</b>：已路由至下游微服务的 429 或本地 {@code forward:} 已写出业务 JSON
 *     体且无 {@code X-RateLimit-*} 标头的 429 保持原样透传；网关自身限流触发的 429 与空键拒绝（空体 403）统一转译为标准 Result JSON；</li>
 *     <li><b>已提交守卫与残余头彻底清理</b>：写出 JSON 前校验 {@code isCommitted()}，清除残留加密/编码/分块/ETag 响应头，
 *     校验 {@code X-Trace-Id} 合法性并写入可配置的 {@code Retry-After} 秒数；</li>
 *     <li><b>指标上报与安全降级</b>：上报 {@link GatewayMetricsManager#recordRateLimited(int)}，JSON 序列化异常兜底自动转义防注入。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class GatewayRateLimitResponseFilter implements GlobalFilter, Ordered {

    private static final Logger log = LoggerFactory.getLogger(GatewayRateLimitResponseFilter.class);
    private static final String HEADER_RATE_LIMIT_REMAINING = "X-RateLimit-Remaining";

    private final ObjectMapper objectMapper;
    @Nullable
    private final AtengGatewayRateLimiterProperties properties;
    @Nullable
    private final GatewayMetricsManager metricsManager;

    public GatewayRateLimitResponseFilter(ObjectMapper objectMapper) {
        this(objectMapper, null, null);
    }

    public GatewayRateLimitResponseFilter(ObjectMapper objectMapper,
                                          @Nullable AtengGatewayRateLimiterProperties properties,
                                          @Nullable GatewayMetricsManager metricsManager) {
        this.objectMapper = objectMapper != null ? objectMapper : new ObjectMapper();
        this.properties = properties;
        this.metricsManager = metricsManager;
    }

    @Override
    public int getOrder() {
        return GatewayConstants.ORDER_RATE_LIMIT_RESPONSE;
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, GatewayFilterChain chain) {
        ServerHttpResponse originalResponse = exchange.getResponse();
        ServerHttpResponseDecorator decoratedResponse = new ServerHttpResponseDecorator(originalResponse) {

            @Override
            public Mono<Void> setComplete() {
                if (isCommitted()) {
                    return super.setComplete();
                }
                HttpStatusCode status = getStatusCode();
                if (shouldFormatGateway429(status, getHeaders(), exchange, false)) {
                    return writeRateLimitPayload(this, exchange, HttpStatus.TOO_MANY_REQUESTS,
                            "当前访问过于频繁，请稍后重试", true);
                }
                if (shouldFormatEmptyKey403(status, getHeaders(), exchange)) {
                    return writeRateLimitPayload(this, exchange, HttpStatus.FORBIDDEN,
                            "请求缺少有效限流标识，拒绝访问", false);
                }
                return super.setComplete();
            }

            @Override
            public Mono<Void> writeWith(Publisher<? extends DataBuffer> body) {
                if (isCommitted()) {
                    return super.writeWith(body);
                }
                if (shouldFormatGateway429(getStatusCode(), getHeaders(), exchange, true)) {
                    Flux<? extends DataBuffer> buffers = body != null ? Flux.from(body) : Flux.empty();
                    return releaseAndWriteRateLimit(this, exchange, buffers);
                }
                return super.writeWith(body);
            }

            @Override
            public Mono<Void> writeAndFlushWith(Publisher<? extends Publisher<? extends DataBuffer>> body) {
                if (isCommitted()) {
                    return super.writeAndFlushWith(body);
                }
                if (shouldFormatGateway429(getStatusCode(), getHeaders(), exchange, true)) {
                    Flux<? extends DataBuffer> buffers = body != null
                            ? Flux.from(body).flatMap(Flux::from)
                            : Flux.empty();
                    return releaseAndWriteRateLimit(this, exchange, buffers);
                }
                return super.writeAndFlushWith(body);
            }
        };

        return chain.filter(exchange.mutate().response(decoratedResponse).build());
    }

    private Mono<Void> releaseAndWriteRateLimit(ServerHttpResponseDecorator response,
                                                ServerWebExchange exchange,
                                                Flux<? extends DataBuffer> buffers) {
        return buffers
                .doOnNext(DataBufferUtils::release)
                .doOnDiscard(DataBuffer.class, DataBufferUtils::release)
                .then(Mono.defer(() -> writeRateLimitPayload(
                        response, exchange, HttpStatus.TOO_MANY_REQUESTS, "当前访问过于频繁，请稍后重试", true)));
    }

    private boolean shouldFormatGateway429(@Nullable HttpStatusCode statusCode,
                                           @Nullable HttpHeaders headers,
                                           ServerWebExchange exchange,
                                           boolean hasBodyWrite) {
        if (!isStatus(statusCode, HttpStatus.TOO_MANY_REQUESTS) || isDownstreamRouted(exchange)) {
            return false;
        }
        // 若本地 forward:/fallback 已主动写出 application/json 响应体且未带网关限流剩余量头，尊重业务 JSON 响应不覆写
        if (hasBodyWrite && headers != null
                && !headers.containsKey(HEADER_RATE_LIMIT_REMAINING)
                && headers.getContentType() != null
                && MediaType.APPLICATION_JSON.isCompatibleWith(headers.getContentType())) {
            return false;
        }
        return true;
    }

    private boolean shouldFormatEmptyKey403(@Nullable HttpStatusCode statusCode,
                                            @Nullable HttpHeaders headers,
                                            ServerWebExchange exchange) {
        if (!isStatus(statusCode, HttpStatus.FORBIDDEN) || isDownstreamRouted(exchange)) {
            return false;
        }
        // 仅转译 RequestRateLimiter 空键拒止产生的无体无 Content-Type 空 403，绝不误伤其他业务 403
        return headers == null || headers.getContentType() == null;
    }

    private boolean isDownstreamRouted(ServerWebExchange exchange) {
        return ServerWebExchangeUtils.isAlreadyRouted(exchange)
                || exchange.getAttribute(ServerWebExchangeUtils.CLIENT_RESPONSE_ATTR) != null
                || exchange.getAttribute(ServerWebExchangeUtils.CLIENT_RESPONSE_CONN_ATTR) != null;
    }

    private static boolean isStatus(@Nullable HttpStatusCode statusCode, HttpStatus expected) {
        return statusCode != null && statusCode.value() == expected.value();
    }

    private Mono<Void> writeRateLimitPayload(ServerHttpResponseDecorator response,
                                             ServerWebExchange exchange,
                                             HttpStatus status,
                                             String message,
                                             boolean includeRetryAfter) {
        if (response.isCommitted()) {
            return Mono.empty();
        }
        recordRateLimited(status.value());

        String traceId = resolveSafeTraceId(exchange, response);

        HttpHeaders headers = response.getHeaders();
        // 清理可能残留的压缩、分块、ETag 与加密响应头，防止写出 JSON 后引发客户端解析异常
        headers.remove(HttpHeaders.CONTENT_ENCODING);
        headers.remove(HttpHeaders.TRANSFER_ENCODING);
        headers.remove(HttpHeaders.ETAG);
        headers.remove(GatewayConstants.X_ENCRYPT_KEY);
        headers.remove(GatewayConstants.X_ENCRYPT_IV);
        headers.remove(GatewayConstants.X_KEY_ID);
        headers.remove(GatewayConstants.X_ENCRYPT_ALG);

        headers.setContentType(MediaType.APPLICATION_JSON);
        if (StringUtils.hasText(traceId)) {
            headers.set(GatewayConstants.X_TRACE_ID, traceId);
        }
        if (includeRetryAfter && !headers.containsKey(HttpHeaders.RETRY_AFTER)) {
            long retryAfter = (properties != null
                    && properties.getRetryAfter() != null
                    && properties.getRetryAfter().toSeconds() > 0L)
                    ? properties.getRetryAfter().toSeconds()
                    : 1L;
            headers.set(HttpHeaders.RETRY_AFTER, String.valueOf(retryAfter));
        }

        Result<Void> result = Result.fail(status.value(), message);
        result.setTraceId(traceId);

        byte[] bytes;
        try {
            bytes = objectMapper.writeValueAsBytes(result);
        } catch (Exception ex) {
            log.error("[Gateway] 限流 {} 响应序列化异常: {}", status.value(), ex.getMessage());
            String safeTrace = StringUtils.hasText(traceId)
                    ? "\"" + GatewayResponseUtils.escapeJsonString(traceId) + "\""
                    : "null";
            bytes = ("{\"code\":" + status.value()
                    + ",\"msg\":\"" + GatewayResponseUtils.escapeJsonString(message)
                    + "\",\"traceId\":" + safeTrace + "}")
                    .getBytes(StandardCharsets.UTF_8);
        }

        headers.setContentLength(bytes.length);
        DataBufferFactory bufferFactory = response.bufferFactory();
        DataBuffer buffer = bufferFactory.wrap(bytes);
        return response.getDelegate().writeWith(Mono.just(buffer))
                .doOnDiscard(DataBuffer.class, DataBufferUtils::release);
    }

    @Nullable
    private static String resolveSafeTraceId(ServerWebExchange exchange, ServerHttpResponse response) {
        String traceId = exchange.getAttribute(GatewayConstants.ATTR_TRACE_ID);
        if (GatewayTraceFilter.isValidTraceId(traceId)) {
            return traceId.trim();
        }
        String respHeader = response.getHeaders().getFirst(GatewayConstants.X_TRACE_ID);
        if (GatewayTraceFilter.isValidTraceId(respHeader)) {
            return respHeader.trim();
        }
        String reqHeader = exchange.getRequest().getHeaders().getFirst(GatewayConstants.X_TRACE_ID);
        if (GatewayTraceFilter.isValidTraceId(reqHeader)) {
            return reqHeader.trim();
        }
        return null;
    }

    private void recordRateLimited(int statusCode) {
        GatewayMetricsManager manager = metricsManager != null
                ? metricsManager : GatewayMetricsManager.getActiveInstance();
        if (manager != null) {
            manager.recordRateLimited(statusCode);
        }
    }
}
