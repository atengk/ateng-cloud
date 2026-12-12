package io.github.atengk.cloud.gateway.filter;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.atengk.boot.core.model.Result;
import io.github.atengk.cloud.gateway.constant.GatewayConstants;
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
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;

/**
 * 网关分布式限流 HTTP 429 统一转译全局过滤器
 *
 * <p>微服务专属架构铁律落地：
 * <ul>
 *     <li><b>契约一致性与下游边界</b>：仅对网关自身限流触发的 HTTP 429 执行标准 Result JSON 转译；已路由至下游微服务返回的业务 429 保持原样透传；</li>
 *     <li><b>双重语义对齐</b>：保持物理状态码 HTTP 429 与 Result code 429 对齐；</li>
 *     <li><b>合规标头与卫生防御</b>：自动附加 {@code Retry-After} 与 {@code X-Trace-Id}，写出未压缩 JSON 前清除残留 {@code Content-Encoding}/{@code Transfer-Encoding} 并设置精确 {@code Content-Length}。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class GatewayRateLimitResponseFilter implements GlobalFilter, Ordered {

    private static final Logger log = LoggerFactory.getLogger(GatewayRateLimitResponseFilter.class);

    private final ObjectMapper objectMapper;

    public GatewayRateLimitResponseFilter(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper != null ? objectMapper : new ObjectMapper();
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
                if (shouldFormatRateLimitResponse(getStatusCode(), exchange)) {
                    return writeRateLimitPayload(this, exchange);
                }
                return super.setComplete();
            }

            @Override
            public Mono<Void> writeWith(Publisher<? extends DataBuffer> body) {
                if (shouldFormatRateLimitResponse(getStatusCode(), exchange)) {
                    Flux<? extends DataBuffer> buffers = body != null ? Flux.from(body) : Flux.empty();
                    return releaseAndWriteRateLimit(this, exchange, buffers);
                }
                return super.writeWith(body);
            }

            @Override
            public Mono<Void> writeAndFlushWith(Publisher<? extends Publisher<? extends DataBuffer>> body) {
                if (shouldFormatRateLimitResponse(getStatusCode(), exchange)) {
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
        // 先排空并释放原始响应流的 Netty DataBuffer，杜绝 429 改写时的堆外内存泄漏
        return buffers
                .doOnNext(DataBufferUtils::release)
                .doOnDiscard(DataBuffer.class, DataBufferUtils::release)
                .then(Mono.defer(() -> writeRateLimitPayload(response, exchange)));
    }

    private boolean shouldFormatRateLimitResponse(HttpStatusCode statusCode, ServerWebExchange exchange) {
        return isTooManyRequests(statusCode) && !isDownstreamRouted(exchange);
    }

    private boolean isDownstreamRouted(ServerWebExchange exchange) {
        return ServerWebExchangeUtils.isAlreadyRouted(exchange)
                || exchange.getAttribute(ServerWebExchangeUtils.CLIENT_RESPONSE_ATTR) != null
                || exchange.getAttribute(ServerWebExchangeUtils.CLIENT_RESPONSE_CONN_ATTR) != null;
    }

    private boolean isTooManyRequests(HttpStatusCode statusCode) {
        return statusCode != null && statusCode.value() == HttpStatus.TOO_MANY_REQUESTS.value();
    }

    private Mono<Void> writeRateLimitPayload(ServerHttpResponseDecorator response, ServerWebExchange exchange) {
        String traceId = exchange.getAttribute(GatewayConstants.ATTR_TRACE_ID);
        if (traceId == null || traceId.isBlank()) {
            traceId = response.getHeaders().getFirst(GatewayConstants.X_TRACE_ID);
        }
        if (traceId == null || traceId.isBlank()) {
            traceId = exchange.getRequest().getHeaders().getFirst(GatewayConstants.X_TRACE_ID);
        }

        HttpHeaders headers = response.getHeaders();
        // 清理可能残留的压缩或分块响应头，避免写出未压缩 JSON 字节后引发客户端解压/分块解析失败
        headers.remove(HttpHeaders.CONTENT_ENCODING);
        headers.remove(HttpHeaders.TRANSFER_ENCODING);
        headers.setContentType(MediaType.APPLICATION_JSON);
        if (traceId != null && !traceId.isBlank()) {
            headers.set(GatewayConstants.X_TRACE_ID, traceId);
        }
        if (!headers.containsKey(HttpHeaders.RETRY_AFTER)) {
            headers.set(HttpHeaders.RETRY_AFTER, "1");
        }

        Result<Void> result = Result.fail(HttpStatus.TOO_MANY_REQUESTS.value(), "当前访问过于频繁，请稍后重试");
        result.setTraceId(traceId);

        byte[] bytes;
        try {
            bytes = objectMapper.writeValueAsBytes(result);
        } catch (Exception ex) {
            log.error("[Gateway] 限流 429 响应序列化异常: {}", ex.getMessage());
            bytes = ("{\"code\":429,\"msg\":\"当前访问过于频繁，请稍后重试\",\"traceId\":\"" + traceId + "\"}")
                    .getBytes(StandardCharsets.UTF_8);
        }

        headers.setContentLength(bytes.length);
        DataBufferFactory bufferFactory = response.bufferFactory();
        DataBuffer buffer = bufferFactory.wrap(bytes);
        return response.getDelegate().writeWith(Mono.just(buffer));
    }
}
