package io.github.atengk.cloud.gateway.filter;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.PooledByteBufAllocator;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.cloud.gateway.support.ServerWebExchangeUtils;
import org.springframework.core.io.buffer.NettyDataBuffer;
import org.springframework.core.io.buffer.NettyDataBufferFactory;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.http.server.reactive.MockServerHttpResponse;
import org.springframework.mock.web.server.MockServerWebExchange;
import reactor.core.publisher.Mono;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * 限流 429 统一转译过滤器单元测试
 *
 * @author Ateng
 * @since 2026-10-28
 */
@DisplayName("限流 429 统一转译过滤器单元测试")
class GatewayRateLimitResponseFilterTest {

    private final ObjectMapper objectMapper = new ObjectMapper();
    private final GatewayRateLimitResponseFilter filter = new GatewayRateLimitResponseFilter(objectMapper);

    @Test
    @DisplayName("当底层限流触发 429 状态并 setComplete 时自动转译为统一 Result JSON")
    void testRateLimitResponseFormattingOnSetComplete() throws Exception {
        MockServerHttpRequest request = MockServerHttpRequest.get("/api/test")
                .header(GatewayConstants.X_TRACE_ID, "trace-429-test")
                .build();
        MockServerWebExchange exchange = MockServerWebExchange.from(request);
        exchange.getAttributes().put(GatewayConstants.ATTR_TRACE_ID, "trace-429-test");

        // 模拟下游 RequestRateLimiter 设置 429 并完成响应
        GatewayFilterChain chain = ex -> {
            ex.getResponse().setStatusCode(HttpStatus.TOO_MANY_REQUESTS);
            return ex.getResponse().setComplete();
        };

        filter.filter(exchange, chain).block();

        MockServerHttpResponse response = exchange.getResponse();
        assertEquals(HttpStatus.TOO_MANY_REQUESTS, response.getStatusCode());
        assertEquals("application/json", response.getHeaders().getContentType().toString());
        assertEquals("1", response.getHeaders().getFirst(HttpHeaders.RETRY_AFTER));
        assertEquals("trace-429-test", response.getHeaders().getFirst(GatewayConstants.X_TRACE_ID));

        String body = response.getBodyAsString().block();
        assertNotNull(body);
        JsonNode jsonNode = objectMapper.readTree(body);
        assertEquals(429, jsonNode.get("code").asInt());
        assertEquals("当前访问过于频繁，请稍后重试", jsonNode.get("msg").asText());
        assertEquals("trace-429-test", jsonNode.get("traceId").asText());
    }

    @Test
    @DisplayName("正常 200 请求不受影响直接放行")
    void testNormalResponseNotAffected() {
        MockServerHttpRequest request = MockServerHttpRequest.get("/api/test").build();
        MockServerWebExchange exchange = MockServerWebExchange.from(request);

        GatewayFilterChain chain = ex -> {
            ex.getResponse().setStatusCode(HttpStatus.OK);
            byte[] bytes = "normal-data".getBytes(StandardCharsets.UTF_8);
            return ex.getResponse().writeWith(Mono.just(ex.getResponse().bufferFactory().wrap(bytes)));
        };

        filter.filter(exchange, chain).block();

        MockServerHttpResponse response = exchange.getResponse();
        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertEquals("normal-data", response.getBodyAsString().block());
    }

    @Test
    @DisplayName("当下游写出携带池化 DataBuffer 的 429 响应并被转译时，原缓冲区引用计数确定性归零释放")
    void testRateLimitWriteWithReleasesOriginalPooledDataBuffer() throws Exception {
        MockServerHttpRequest request = MockServerHttpRequest.get("/api/seckill")
                .header(GatewayConstants.X_TRACE_ID, "trace-429-buffer")
                .build();
        MockServerWebExchange exchange = MockServerWebExchange.from(request);
        exchange.getAttributes().put(GatewayConstants.ATTR_TRACE_ID, "trace-429-buffer");

        NettyDataBufferFactory pooledFactory = new NettyDataBufferFactory(PooledByteBufAllocator.DEFAULT);
        ByteBuf nativeBuf = PooledByteBufAllocator.DEFAULT.buffer();
        nativeBuf.writeBytes("raw-rate-limit-body".getBytes(StandardCharsets.UTF_8));
        NettyDataBuffer pooledBuffer = pooledFactory.wrap(nativeBuf);
        assertEquals(1, pooledBuffer.getNativeBuffer().refCnt());

        GatewayFilterChain chain = ex -> {
            ex.getResponse().setStatusCode(HttpStatus.TOO_MANY_REQUESTS);
            return ex.getResponse().writeWith(Mono.just(pooledBuffer));
        };

        try {
            filter.filter(exchange, chain).block();

            assertEquals(0, pooledBuffer.getNativeBuffer().refCnt(),
                    "改写 429 响应前必须确定性排空并释放原始池化 DataBuffer");
            MockServerHttpResponse response = exchange.getResponse();
            assertEquals(HttpStatus.TOO_MANY_REQUESTS, response.getStatusCode());
            assertEquals("1", response.getHeaders().getFirst(HttpHeaders.RETRY_AFTER));
            String body = response.getBodyAsString().block();
            assertNotNull(body);
            JsonNode jsonNode = objectMapper.readTree(body);
            assertEquals(429, jsonNode.get("code").asInt());
            assertEquals("trace-429-buffer", jsonNode.get("traceId").asText());
        } finally {
            if (pooledBuffer.getNativeBuffer().refCnt() > 0) {
                pooledBuffer.getNativeBuffer().release(pooledBuffer.getNativeBuffer().refCnt());
            }
        }
    }

    @Test
    @DisplayName("已路由至下游并携 gzip 压缩体返回的业务 429 应原样透传而不被网关改写")
    void testDownstreamRoutedGzip429PassesThroughUnmodified() throws Exception {
        MockServerHttpRequest request = MockServerHttpRequest.get("/open/v1/ping").build();
        MockServerWebExchange exchange = MockServerWebExchange.from(request);

        String downstreamJson = "{\"code\":42901,\"msg\":\"下游业务限流\"}";
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (GZIPOutputStream gzipOut = new GZIPOutputStream(baos)) {
            gzipOut.write(downstreamJson.getBytes(StandardCharsets.UTF_8));
        }
        byte[] compressedBytes = baos.toByteArray();

        GatewayFilterChain chain = ex -> {
            ServerWebExchangeUtils.setAlreadyRouted(ex);
            ex.getResponse().setStatusCode(HttpStatus.TOO_MANY_REQUESTS);
            ex.getResponse().getHeaders().setContentType(MediaType.APPLICATION_JSON);
            ex.getResponse().getHeaders().set(HttpHeaders.CONTENT_ENCODING, "gzip");
            ex.getResponse().getHeaders().set(HttpHeaders.VARY, "accept-encoding");
            return ex.getResponse().writeWith(Mono.just(ex.getResponse().bufferFactory().wrap(compressedBytes)));
        };

        filter.filter(exchange, chain).block();

        MockServerHttpResponse response = exchange.getResponse();
        assertEquals(HttpStatus.TOO_MANY_REQUESTS, response.getStatusCode());
        assertEquals("gzip", response.getHeaders().getFirst(HttpHeaders.CONTENT_ENCODING));
        byte[] actualBody = response.getBody()
                .map(buf -> {
                    byte[] bytes = new byte[buf.readableByteCount()];
                    buf.read(bytes);
                    return bytes;
                })
                .blockFirst();
        assertNotNull(actualBody);
        String decompressed;
        try (GZIPInputStream gzipIn = new GZIPInputStream(new ByteArrayInputStream(actualBody))) {
            decompressed = new String(gzipIn.readAllBytes(), StandardCharsets.UTF_8);
        }
        JsonNode jsonNode = objectMapper.readTree(decompressed);
        assertEquals(42901, jsonNode.get("code").asInt());
        assertEquals("下游业务限流", jsonNode.get("msg").asText());
    }

    @Test
    @DisplayName("网关自身 429 改写路径写出未压缩 JSON 前必须清除残留 Content-Encoding 与 Transfer-Encoding 并回填长度")
    void testGateway429RewriteClearsStaleContentEncodingAndTransferEncoding() throws Exception {
        MockServerHttpRequest request = MockServerHttpRequest.get("/api/gateway-limited")
                .header(GatewayConstants.X_TRACE_ID, "trace-429-clean")
                .build();
        MockServerWebExchange exchange = MockServerWebExchange.from(request);
        exchange.getAttributes().put(GatewayConstants.ATTR_TRACE_ID, "trace-429-clean");

        GatewayFilterChain chain = ex -> {
            ex.getResponse().setStatusCode(HttpStatus.TOO_MANY_REQUESTS);
            ex.getResponse().getHeaders().set(HttpHeaders.CONTENT_ENCODING, "gzip");
            ex.getResponse().getHeaders().set(HttpHeaders.TRANSFER_ENCODING, "chunked");
            ex.getResponse().getHeaders().setContentLength(999L);
            return ex.getResponse().setComplete();
        };

        filter.filter(exchange, chain).block();

        MockServerHttpResponse response = exchange.getResponse();
        assertEquals(HttpStatus.TOO_MANY_REQUESTS, response.getStatusCode());
        assertNull(response.getHeaders().getFirst(HttpHeaders.CONTENT_ENCODING));
        assertNull(response.getHeaders().getFirst(HttpHeaders.TRANSFER_ENCODING));
        String body = response.getBodyAsString().block();
        assertNotNull(body);
        assertEquals(body.getBytes(StandardCharsets.UTF_8).length, response.getHeaders().getContentLength());
        JsonNode jsonNode = objectMapper.readTree(body);
        assertEquals(429, jsonNode.get("code").asInt());
        assertEquals("trace-429-clean", jsonNode.get("traceId").asText());
    }
}
