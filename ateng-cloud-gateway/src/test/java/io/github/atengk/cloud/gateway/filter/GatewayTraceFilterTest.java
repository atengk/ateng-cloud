package io.github.atengk.cloud.gateway.filter;

import cn.dev33.satoken.exception.NotLoginException;
import cn.dev33.satoken.exception.NotPermissionException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import io.github.atengk.cloud.gateway.handler.GatewayGlobalExceptionHandler;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.http.HttpStatus;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 响应式全链路追踪过滤器单元测试
 *
 * @author Ateng
 * @since 2026-10-28
 */
@DisplayName("响应式 Trace 过滤器单元测试")
class GatewayTraceFilterTest {

    private final GatewayTraceFilter traceFilter = new GatewayTraceFilter();

    @Test
    @DisplayName("请求未携带 traceId 时自动生成并透传与回写单值响应头")
    void testGenerateTraceIdWhenMissing() {
        MockServerHttpRequest request = MockServerHttpRequest.get("/api/test").build();
        MockServerWebExchange exchange = MockServerWebExchange.from(request);

        AtomicBoolean chainCalled = new AtomicBoolean(false);
        AtomicReference<String> ctxAttrTraceId = new AtomicReference<>();
        AtomicReference<String> ctxHeaderTraceId = new AtomicReference<>();
        GatewayFilterChain chain = ex -> Mono.deferContextual(ctx -> {
            chainCalled.set(true);
            assertFalse(ex.getResponse().getHeaders().containsKey(GatewayConstants.X_TRACE_ID));
            String traceIdAttr = ex.getAttribute(GatewayConstants.ATTR_TRACE_ID);
            assertNotNull(traceIdAttr);
            assertEquals(32, traceIdAttr.length());
            assertEquals(traceIdAttr, ex.getRequest().getHeaders().getFirst(GatewayConstants.X_TRACE_ID));
            ctxAttrTraceId.set(ctx.get(GatewayConstants.ATTR_TRACE_ID));
            ctxHeaderTraceId.set(ctx.get(GatewayConstants.X_TRACE_ID));
            return Mono.empty();
        });

        traceFilter.filter(exchange, chain).block();
        exchange.getResponse().setComplete().block();

        assertTrue(chainCalled.get());
        String responseTraceId = exchange.getResponse().getHeaders().getFirst(GatewayConstants.X_TRACE_ID);
        assertNotNull(responseTraceId);
        assertEquals(32, responseTraceId.length());
        assertEquals(responseTraceId, ctxAttrTraceId.get());
        assertEquals(responseTraceId, ctxHeaderTraceId.get());
        assertSingleResponseTraceId(exchange, responseTraceId);
    }

    @Test
    @DisplayName("请求携带 X-Trace-Id 时原样继承透传并回写单值响应头")
    void testInheritExistingTraceId() {
        String existingTraceId = "test-trace-id-123456";
        MockServerHttpRequest request = MockServerHttpRequest.get("/api/test")
                .header(GatewayConstants.X_TRACE_ID, existingTraceId)
                .build();
        MockServerWebExchange exchange = MockServerWebExchange.from(request);

        GatewayFilterChain chain = ex -> {
            assertEquals(existingTraceId, ex.getAttribute(GatewayConstants.ATTR_TRACE_ID));
            assertEquals(existingTraceId, ex.getRequest().getHeaders().getFirst(GatewayConstants.X_TRACE_ID));
            return Mono.empty();
        };

        traceFilter.filter(exchange, chain).block();
        exchange.getResponse().setComplete().block();

        assertSingleResponseTraceId(exchange, existingTraceId);
    }

    @Test
    @DisplayName("请求携带 W3C traceparent 时正确解析 traceId 并回写单值响应头")
    void testInheritW3cTraceparent() {
        String traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
        MockServerHttpRequest request = MockServerHttpRequest.get("/api/test")
                .header("traceparent", traceparent)
                .build();
        MockServerWebExchange exchange = MockServerWebExchange.from(request);

        GatewayFilterChain chain = ex -> {
            assertEquals("4bf92f3577b34da6a3ce929d0e0e4736", ex.getAttribute(GatewayConstants.ATTR_TRACE_ID));
            return Mono.empty();
        };

        traceFilter.filter(exchange, chain).block();
        exchange.getResponse().setComplete().block();

        assertSingleResponseTraceId(exchange, "4bf92f3577b34da6a3ce929d0e0e4736");
    }

    @Test
    @DisplayName("下游响应头已追加同名 X-Trace-Id 时出站归一为单值")
    void testDeduplicateDownstreamSameTraceIdHeader() {
        String existingTraceId = "downstream-trace-id-001";
        MockServerHttpRequest request = MockServerHttpRequest.get("/api/test")
                .header(GatewayConstants.X_TRACE_ID, existingTraceId)
                .build();
        MockServerWebExchange exchange = MockServerWebExchange.from(request);

        GatewayFilterChain chain = ex -> {
            ex.getResponse().getHeaders().add(GatewayConstants.X_TRACE_ID, existingTraceId);
            return Mono.empty();
        };

        traceFilter.filter(exchange, chain).block();
        exchange.getResponse().setComplete().block();

        assertSingleResponseTraceId(exchange, existingTraceId);
    }

    @Test
    @DisplayName("下游返回异值多值与大小写变体 X-Trace-Id 时以网关为权威源单值覆盖")
    void testOverrideConflictingAndMultiValueDownstreamTraceIdHeaders() {
        String gatewayTraceId = "gateway-authoritative-trace-id";
        MockServerHttpRequest request = MockServerHttpRequest.get("/api/test")
                .header(GatewayConstants.X_TRACE_ID, gatewayTraceId)
                .build();
        MockServerWebExchange exchange = MockServerWebExchange.from(request);

        GatewayFilterChain chain = ex -> {
            ex.getResponse().getHeaders().add("x-trace-id", "downstream-a");
            ex.getResponse().getHeaders().addAll(GatewayConstants.X_TRACE_ID, List.of("downstream-b", "downstream-c"));
            return Mono.empty();
        };

        traceFilter.filter(exchange, chain).block();
        exchange.getResponse().setComplete().block();

        assertSingleResponseTraceId(exchange, gatewayTraceId);
    }

    @Test
    @DisplayName("网关 401/403 异常与 429 限流短路路径均输出唯一单值 X-Trace-Id")
    void testShortCircuitErrorAndRateLimitSingleTraceIdHeader() {
        ObjectMapper objectMapper = new ObjectMapper();
        GatewayGlobalExceptionHandler exceptionHandler = new GatewayGlobalExceptionHandler(objectMapper);
        GatewayRateLimitResponseFilter rateLimitFilter = new GatewayRateLimitResponseFilter(objectMapper);

        // 1. 401 与 403 异常短路路径
        assertAuthErrorShortCircuit(exceptionHandler, "/api/secure", "trace-short-circuit-401",
                new NotLoginException("token invalid", "login", NotLoginException.NOT_TOKEN), HttpStatus.UNAUTHORIZED);
        assertAuthErrorShortCircuit(exceptionHandler, "/api/admin", "trace-short-circuit-403",
                new NotPermissionException("user:delete"), HttpStatus.FORBIDDEN);

        // 2. 429 限流短路路径
        String trace429 = "trace-short-circuit-429";
        MockServerWebExchange exchange429 = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/seckill").header(GatewayConstants.X_TRACE_ID, trace429).build());
        traceFilter.filter(exchange429, ex -> rateLimitFilter.filter(ex, inner -> {
            inner.getResponse().setStatusCode(HttpStatus.TOO_MANY_REQUESTS);
            return inner.getResponse().setComplete();
        })).block();
        assertEquals(HttpStatus.TOO_MANY_REQUESTS, exchange429.getResponse().getStatusCode());
        assertEquals(trace429, exchange429.getAttribute(GatewayConstants.ATTR_TRACE_ID));
        assertSingleResponseTraceId(exchange429, trace429);
    }

    private void assertAuthErrorShortCircuit(GatewayGlobalExceptionHandler exceptionHandler,
                                             String path,
                                             String traceId,
                                             Throwable error,
                                             HttpStatus expectedStatus) {
        MockServerWebExchange exchange = MockServerWebExchange.from(
                MockServerHttpRequest.get(path).header(GatewayConstants.X_TRACE_ID, traceId).build());
        traceFilter.filter(exchange, ex -> Mono.error(error))
                .onErrorResume(err -> exceptionHandler.handle(exchange, err))
                .block();
        assertEquals(expectedStatus, exchange.getResponse().getStatusCode());
        assertEquals(traceId, exchange.getAttribute(GatewayConstants.ATTR_TRACE_ID));
        assertSingleResponseTraceId(exchange, traceId);
    }

    private static void assertSingleResponseTraceId(MockServerWebExchange exchange, String expectedTraceId) {
        assertEquals(List.of(expectedTraceId), exchange.getResponse().getHeaders().get(GatewayConstants.X_TRACE_ID));
        assertEquals(List.of(expectedTraceId), exchange.getResponse().getHeaders().getValuesAsList(GatewayConstants.X_TRACE_ID));
    }
}
