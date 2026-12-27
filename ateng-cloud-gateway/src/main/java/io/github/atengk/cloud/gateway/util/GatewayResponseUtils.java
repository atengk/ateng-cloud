package io.github.atengk.cloud.gateway.util;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.atengk.boot.core.model.Result;
import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import io.github.atengk.cloud.gateway.filter.GatewayTraceFilter;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.MediaType;
import org.springframework.http.server.reactive.ServerHttpResponse;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;
import java.util.Collection;

/**
 * 响应式网关统一 JSON 异常写出与响应工具类
 *
 * <p>核心防卫契约：
 * <ol>
 *     <li>响应已提交（{@link ServerHttpResponse#isCommitted()}）时安全短路，严禁触发 {@code ReadOnlyHttpHeaders} 异常；</li>
 *     <li>彻底清理上游或内层过滤器可能预写的编码、附件及加密/签名信封响应头，防止客户端按密文或 gzip 错误解析明文 JSON；</li>
 *     <li>异常降级手拼 JSON 执行严格字符串转义（阻断 JSON 注入）并携带已校验 {@code traceId}；</li>
 *     <li>绑定 {@code doOnDiscard(DataBuffer.class, DataBufferUtils::release)} 防止取消订阅造成堆外缓冲泄漏。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-29
 */
public final class GatewayResponseUtils {

    private GatewayResponseUtils() {
    }

    /**
     * 写出强类型 JSON 错误响应
     */
    public static Mono<Void> writeJsonError(ServerWebExchange exchange,
                                            @Nullable ObjectMapper objectMapper,
                                            HttpStatus httpStatus,
                                            int code,
                                            String msg) {
        return writeJsonError(exchange, objectMapper, (HttpStatusCode) httpStatus, code, msg, null);
    }

    /**
     * 写出强类型 JSON 错误响应（支持任意 {@link HttpStatusCode} 与额外需清理的自定义响应头集合）
     *
     * @param exchange              响应式交换机
     * @param objectMapper          Jackson 对象映射器（允许为 null，自动走转义安全兜底）
     * @param httpStatus            HTTP 状态码（null 兜底 500）
     * @param code                  业务错误码
     * @param msg                   错误消息
     * @param extraHeadersToRemove  可选额外需剥离的自定义加密/签名头名称列表
     * @return {@code Mono<Void>}
     */
    public static Mono<Void> writeJsonError(ServerWebExchange exchange,
                                            @Nullable ObjectMapper objectMapper,
                                            @Nullable HttpStatusCode httpStatus,
                                            int code,
                                            @Nullable String msg,
                                            @Nullable Collection<String> extraHeadersToRemove) {
        if (exchange == null) {
            return Mono.empty();
        }
        ServerHttpResponse response = exchange.getResponse();
        if (response.isCommitted()) {
            return Mono.empty();
        }

        HttpStatusCode effectiveStatus = httpStatus != null ? httpStatus : HttpStatus.INTERNAL_SERVER_ERROR;
        String safeMsg = msg != null ? msg : "";

        response.setStatusCode(effectiveStatus);
        HttpHeaders headers = response.getHeaders();
        headers.remove(HttpHeaders.TRANSFER_ENCODING);
        headers.remove(HttpHeaders.CONTENT_ENCODING);
        headers.remove(HttpHeaders.CONTENT_DISPOSITION);
        headers.remove(HttpHeaders.ETAG);
        // 清理默认加密与签名信封响应头，防止外层写回明文错误 JSON 时误导客户端解密或验签
        headers.remove(GatewayConstants.X_ENCRYPT_KEY);
        headers.remove(GatewayConstants.X_ENCRYPT_IV);
        headers.remove(GatewayConstants.X_KEY_ID);
        headers.remove(GatewayConstants.X_ENCRYPT_ALG);
        headers.remove(GatewayConstants.X_SIGNATURE);
        headers.remove(GatewayConstants.X_TIMESTAMP);
        headers.remove(GatewayConstants.X_NONCE);
        if (extraHeadersToRemove != null) {
            for (String headerName : extraHeadersToRemove) {
                if (StringUtils.hasText(headerName)) {
                    headers.remove(headerName.trim());
                }
            }
        }
        headers.setContentType(MediaType.APPLICATION_JSON);

        String traceId = resolveSafeTraceId(exchange);
        if (StringUtils.hasText(traceId)) {
            headers.set(GatewayConstants.X_TRACE_ID, traceId);
        }

        byte[] bytes = serializeErrorBytes(objectMapper, code, safeMsg, traceId);
        headers.setContentLength(bytes.length);
        DataBuffer buffer = response.bufferFactory().wrap(bytes);
        return response.writeWith(Mono.just(buffer))
                .doOnDiscard(DataBuffer.class, DataBufferUtils::release);
    }

    /**
     * 从 Exchange 属性或合法入站头中解析安全 {@code traceId}（严格防非法字符注入）
     */
    @Nullable
    public static String resolveSafeTraceId(ServerWebExchange exchange) {
        if (exchange == null) {
            return null;
        }
        Object attr = exchange.getAttributes().get(GatewayConstants.ATTR_TRACE_ID);
        if (attr instanceof String attrTrace && GatewayTraceFilter.isValidTraceId(attrTrace)) {
            return attrTrace;
        }
        String inbound = exchange.getRequest().getHeaders().getFirst(GatewayConstants.X_TRACE_ID);
        if (GatewayTraceFilter.isValidTraceId(inbound)) {
            return inbound;
        }
        String traceparent = exchange.getRequest().getHeaders().getFirst(GatewayConstants.W3C_TRACEPARENT);
        String parsed = GatewayTraceFilter.parseValidTraceparent(traceparent);
        if (parsed != null) {
            return parsed;
        }
        return null;
    }

    /**
     * 将错误响应安全序列化为 UTF-8 JSON 字节数组（兜底分支执行严格 JSON 转义，杜绝 JSON 注入）
     */
    public static byte[] serializeErrorBytes(@Nullable ObjectMapper objectMapper,
                                             int code,
                                             @Nullable String msg,
                                             @Nullable String traceId) {
        String safeMsg = msg != null ? msg : "";
        if (objectMapper != null) {
            try {
                Result<Void> result = Result.fail(code, safeMsg);
                result.setTraceId(traceId);
                return objectMapper.writeValueAsBytes(result);
            } catch (JsonProcessingException ignored) {
                // 降级安全手拼转义 JSON
            }
        }
        return buildFallbackJson(code, safeMsg, traceId).getBytes(StandardCharsets.UTF_8);
    }

    /**
     * 转义安全兜底 JSON 构造器（无外部依赖，100% 免疫引号/反斜杠/控制字符注入）
     */
    public static String buildFallbackJson(int code, @Nullable String msg, @Nullable String traceId) {
        StringBuilder sb = new StringBuilder(128);
        sb.append("{\"code\":").append(code)
                .append(",\"msg\":\"").append(escapeJsonString(msg)).append('"');
        if (StringUtils.hasText(traceId)) {
            sb.append(",\"traceId\":\"").append(escapeJsonString(traceId)).append('"');
        }
        sb.append('}');
        return sb.toString();
    }

    /**
     * RFC 8259 字符串转义辅助方法
     */
    public static String escapeJsonString(@Nullable String raw) {
        if (raw == null || raw.isEmpty()) {
            return "";
        }
        StringBuilder sb = new StringBuilder(raw.length() + 16);
        for (int i = 0; i < raw.length(); i++) {
            char c = raw.charAt(i);
            switch (c) {
                case '"' -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                case '\b' -> sb.append("\\b");
                case '\f' -> sb.append("\\f");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                default -> {
                    if (c < 0x20 || c == 0x7F) {
                        sb.append(String.format("\\u%04x", (int) c));
                    } else {
                        sb.append(c);
                    }
                }
            }
        }
        return sb.toString();
    }
}
