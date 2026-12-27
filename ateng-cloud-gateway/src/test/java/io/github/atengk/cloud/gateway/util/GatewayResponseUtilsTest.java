package io.github.atengk.cloud.gateway.util;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

/**
 * {@link GatewayResponseUtils} 响应头清理、JSON 防注入转义与已提交短路单元测试
 *
 * @author Ateng
 * @since 2026-12-27
 */
@DisplayName("网关统一错误响应写出工具类单元测试")
class GatewayResponseUtilsTest {

    private final ObjectMapper objectMapper = new ObjectMapper();

    @Test
    @DisplayName("写出标准 JSON 错误响应并清理残余加密/签名/压缩/ETag 响应头与自定义扩展头")
    void testWriteJsonErrorScrubsResidualHeadersAndWritesValidTrace() throws Exception {
        MockServerWebExchange exchange = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/test")
                        .header(GatewayConstants.X_TRACE_ID, "trace-clean-001")
                        .build());

        HttpHeaders respHeaders = exchange.getResponse().getHeaders();
        respHeaders.set(HttpHeaders.CONTENT_ENCODING, "gzip");
        respHeaders.set(HttpHeaders.TRANSFER_ENCODING, "chunked");
        respHeaders.set(HttpHeaders.CONTENT_DISPOSITION, "attachment; filename=a.bin");
        respHeaders.set(HttpHeaders.ETAG, "\"etag-old\"");
        respHeaders.set(GatewayConstants.X_ENCRYPT_KEY, "stale-key");
        respHeaders.set(GatewayConstants.X_ENCRYPT_IV, "stale-iv");
        respHeaders.set(GatewayConstants.X_SIGNATURE, "stale-sig");
        respHeaders.set("X-Custom-Enc", "stale-custom");

        GatewayResponseUtils.writeJsonError(
                exchange, objectMapper, HttpStatus.FORBIDDEN, 403, "访问被拒绝", List.of("X-Custom-Enc")).block();

        assertEquals(HttpStatus.FORBIDDEN, exchange.getResponse().getStatusCode());
        assertEquals(MediaType.APPLICATION_JSON, respHeaders.getContentType());
        assertEquals("trace-clean-001", respHeaders.getFirst(GatewayConstants.X_TRACE_ID));
        assertFalse(respHeaders.containsKey(HttpHeaders.CONTENT_ENCODING));
        assertFalse(respHeaders.containsKey(HttpHeaders.TRANSFER_ENCODING));
        assertFalse(respHeaders.containsKey(HttpHeaders.CONTENT_DISPOSITION));
        assertFalse(respHeaders.containsKey(HttpHeaders.ETAG));
        assertFalse(respHeaders.containsKey(GatewayConstants.X_ENCRYPT_KEY));
        assertFalse(respHeaders.containsKey(GatewayConstants.X_ENCRYPT_IV));
        assertFalse(respHeaders.containsKey(GatewayConstants.X_SIGNATURE));
        assertFalse(respHeaders.containsKey("X-Custom-Enc"));

        JsonNode json = objectMapper.readTree(exchange.getResponse().getBodyAsString().block());
        assertEquals(403, json.get("code").asInt());
        assertEquals("访问被拒绝", json.get("msg").asText());
        assertEquals("trace-clean-001", json.get("traceId").asText());
    }

    @Test
    @DisplayName("Jackson 序列化失败时走 RFC 8259 转义兜底，彻底免疫引号/换行/控制字符 JSON 注入")
    void testFallbackJsonEscapesInjectionPayload() throws Exception {
        ObjectMapper brokenMapper = Mockito.mock(ObjectMapper.class);
        when(brokenMapper.writeValueAsBytes(any())).thenThrow(new JsonProcessingException("boom") {});

        MockServerWebExchange exchange = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/test")
                        .header(GatewayConstants.X_TRACE_ID, "bad\r\ntrace")
                        .build());
        exchange.getAttributes().put(GatewayConstants.ATTR_TRACE_ID, "safe-trace-99");

        String maliciousMsg = "bad \"msg\" \\\n\r\t\u0007 {\"injected\":true}";
        GatewayResponseUtils.writeJsonError(exchange, brokenMapper, HttpStatus.BAD_REQUEST, 400, maliciousMsg).block();

        String rawBody = exchange.getResponse().getBodyAsString().block();
        JsonNode parsed = objectMapper.readTree(rawBody);
        assertEquals(400, parsed.get("code").asInt());
        assertEquals(maliciousMsg, parsed.get("msg").asText());
        assertEquals("safe-trace-99", parsed.get("traceId").asText());
        assertNull(parsed.get("injected"));
    }

    @Test
    @DisplayName("响应已提交时安全短路不抛异常，且支持合法 W3C traceparent 降级提取")
    void testAlreadyCommittedShortCircuitAndTraceparentExtraction() {
        MockServerWebExchange committed = MockServerWebExchange.from(MockServerHttpRequest.get("/api/test").build());
        committed.getResponse().setStatusCode(HttpStatus.OK);
        committed.getResponse().setComplete().block();
        assertTrue(committed.getResponse().isCommitted());

        // 已提交状态直接返回 Mono.empty()，不覆盖原有状态码也不抛 ReadOnlyHttpHeaders 异常
        GatewayResponseUtils.writeJsonError(committed, objectMapper, HttpStatus.INTERNAL_SERVER_ERROR, 500, "err").block();
        assertEquals(HttpStatus.OK, committed.getResponse().getStatusCode());

        MockServerWebExchange traceparentEx = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/test")
                        .header(GatewayConstants.W3C_TRACEPARENT, "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
                        .build());
        assertEquals("4bf92f3577b34da6a3ce929d0e0e4736", GatewayResponseUtils.resolveSafeTraceId(traceparentEx));
    }
}
