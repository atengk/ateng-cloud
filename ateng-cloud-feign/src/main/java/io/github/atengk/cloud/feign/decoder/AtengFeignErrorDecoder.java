package io.github.atengk.cloud.feign.decoder;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import feign.FeignException;
import feign.Response;
import feign.codec.ErrorDecoder;
import io.github.atengk.boot.core.code.IResultCode;
import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.cloud.feign.metrics.FeignMetricsManager;
import io.github.atengk.cloud.feign.properties.AtengFeignProperties;
import io.github.atengk.cloud.feign.support.FeignErrorSupport;
import io.github.atengk.cloud.feign.support.FeignStreamCompressionSupport;
import io.github.atengk.cloud.feign.support.FeignTargetSupport;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpHeaders;
import org.springframework.lang.Nullable;

import java.io.IOException;
import java.io.InputStream;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Feign 因果异常解码器（具备错误响应体有界防爆与 GZIP/Deflate 透明解压）
 * <p>
 * 拦截 HTTP 非 2xx 状态码：
 * 1. 对错误响应体执行 {@code min(maxErrorBodySize, maxResponseSize)} 有界截断读取与确定性流关闭，防范下游返回巨型 HTML/堆栈或 GZIP 炸弹击穿 JVM 堆内存，同时绝不以 413 掩盖真实故障状态码；
 * 2. 优先按标准 {@code Result} 信封提取远端业务码、消息与 {@code traceId}；
 * 3. 非标准错误体精确映射至 {@code CommonResultCode}（含 408/412/422/423/501/502/504 及 3xx 重定向禁用提示），100% 保留原始 {@link FeignException} 因果链。
 * </p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class AtengFeignErrorDecoder implements ErrorDecoder {

    private static final Logger log = LoggerFactory.getLogger(AtengFeignErrorDecoder.class);

    private final ObjectMapper objectMapper;
    @Nullable
    private final AtengFeignProperties properties;
    @Nullable
    private final FeignMetricsManager metricsManager;

    public AtengFeignErrorDecoder(ObjectMapper objectMapper) {
        this(objectMapper, null, null);
    }

    public AtengFeignErrorDecoder(ObjectMapper objectMapper,
                                  @Nullable AtengFeignProperties properties,
                                  @Nullable FeignMetricsManager metricsManager) {
        this.objectMapper = objectMapper;
        this.properties = properties;
        this.metricsManager = metricsManager;
    }

    @Override
    public Exception decode(String methodKey, Response response) {
        List<String> candidateNames = FeignTargetSupport.resolveCandidateNames(response);
        String clientName = FeignTargetSupport.resolvePrimaryClientName(candidateNames);
        long maxErrorBytes = FeignTargetSupport.resolveMaxErrorBodySizeBytes(properties, candidateNames);

        // 1. 有界截断读取并透明解压错误响应体，避免 FeignException.errorStatus 无界读流导致 OOM
        byte[] bytes = new byte[0];
        boolean truncated = false;
        boolean decompressed = false;
        if (response.body() != null) {
            try (InputStream rawStream = response.body().asInputStream()) {
                FeignStreamCompressionSupport.DecompressedStream effective =
                        FeignStreamCompressionSupport.openDecompressingStream(response, rawStream);
                decompressed = effective.decompressed();
                try (InputStream effectiveStream = effective.stream()) {
                    FeignStreamCompressionSupport.BoundedReadResult readResult =
                            FeignStreamCompressionSupport.readBoundedTruncated(effectiveStream, maxErrorBytes);
                    bytes = readResult.bytes();
                    truncated = readResult.truncated();
                }
            } catch (IOException e) {
                log.debug("Failed to read bounded Feign error response body for [{}]: {}", methodKey, e.getMessage());
            }
        }

        if (truncated && metricsManager != null) {
            metricsManager.recordPayloadGuardRejected(clientName, "error_truncated");
        }

        // 2. 基于有界缓冲体构造 FeignException，确保因果链保留且不再触发二次无界读流
        Response boundedResponse = buildBoundedErrorResponse(response, bytes, decompressed);
        FeignException feignException = FeignException.errorStatus(methodKey, boundedResponse);

        // 3. 若错误响应体未被截断且非空，优先按标准 Result 信封解析业务错误码与 traceId
        if (!truncated && bytes.length > 0) {
            try {
                JsonNode jsonNode = objectMapper.readTree(bytes);
                if (FeignResultSupport.isResultObject(jsonNode, properties)) {
                    int code = FeignResultSupport.extractCode(jsonNode);
                    String msg = FeignResultSupport.extractMessage(jsonNode);
                    String remoteTraceId = FeignResultSupport.resolveResponseTraceId(jsonNode, response);
                    if (metricsManager != null) {
                        metricsManager.recordUnwrapError(clientName, code);
                    }
                    return new BusinessException(code, msg, feignException).withTraceId(remoteTraceId);
                }
            } catch (Exception e) {
                log.debug("Failed to parse Feign error response body as JSON Result: {}", e.getMessage());
            }
        }

        // 4. 依据 HTTP 状态码精确映射标准错误码，保留原始 FeignException 作为直接 cause
        int status = response.status();
        IResultCode resultCode = FeignErrorSupport.mapHttpStatusToResultCode(status);
        if (metricsManager != null) {
            metricsManager.recordUnwrapError(clientName, status);
        }
        String errorMsg = buildErrorMessage(methodKey, status, truncated);
        String headerTraceId = FeignResultSupport.resolveResponseTraceId(null, response);
        return new BusinessException(resultCode, errorMsg, feignException).withTraceId(headerTraceId);
    }

    private static String buildErrorMessage(String methodKey, int status, boolean truncated) {
        String baseMsg = FeignErrorSupport.isRedirectStatus(status)
                ? String.format("Feign 调用下游服务遭遇 HTTP %d 重定向（已禁用自动跟随重定向以防敏感凭据泄露）: [%s]", status, methodKey)
                : String.format("Feign 调用下游服务异常: [%s], HTTP 状态码: %d", methodKey, status);
        return truncated ? baseMsg + "（错误响应体超出上限已安全截断）" : baseMsg;
    }

    private static Response buildBoundedErrorResponse(Response response, byte[] bodyBytes, boolean decompressed) {
        if (!decompressed || response.headers() == null || response.headers().isEmpty()) {
            return response.toBuilder().body(bodyBytes).build();
        }
        Map<String, Collection<String>> cleanedHeaders = new LinkedHashMap<>();
        for (Map.Entry<String, Collection<String>> entry : response.headers().entrySet()) {
            if (HttpHeaders.CONTENT_ENCODING.equalsIgnoreCase(entry.getKey())
                    || HttpHeaders.CONTENT_LENGTH.equalsIgnoreCase(entry.getKey())) {
                continue;
            }
            cleanedHeaders.put(entry.getKey(), entry.getValue());
        }
        cleanedHeaders.put(HttpHeaders.CONTENT_LENGTH, List.of(String.valueOf(bodyBytes.length)));
        return response.toBuilder()
                .headers(cleanedHeaders)
                .body(bodyBytes)
                .build();
    }
}
