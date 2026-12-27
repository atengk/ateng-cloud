package io.github.atengk.cloud.feign.decoder;

import com.fasterxml.jackson.databind.JavaType;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import feign.Response;
import feign.Util;
import feign.codec.Decoder;
import io.github.atengk.boot.core.code.CommonResultCode;
import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.boot.core.model.Result;
import io.github.atengk.cloud.feign.annotation.AdaptiveUnwrap;
import io.github.atengk.cloud.feign.metrics.FeignMetricsManager;
import io.github.atengk.cloud.feign.properties.AtengFeignProperties;
import io.github.atengk.cloud.feign.support.FeignStreamCompressionSupport;
import io.github.atengk.cloud.feign.support.FeignTargetSupport;
import org.springframework.core.io.Resource;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.ResponseEntity;
import org.springframework.lang.Nullable;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Method;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Feign 双模自适应契约解码引擎
 * <p>
 * 针对下游微服务统一返回的 {@code Result<T>} 物理契约提供全类型安全解码：
 * 1. 若方法声明返回具体业务对象 {@code T}，严格校验 {@code Result} 信封结构与 {@code code == 200} 后自动剥壳；
 * 2. 原生支持 {@link Optional}（空载荷/204/dismiss404 返回 {@link Optional#empty()}，业务失败仍抛 {@link BusinessException}）
 * 与 {@link ResponseEntity} / {@link HttpEntity}（保留原始 HTTP 状态码与响应头，按需对内层载荷剥壳或透传）；
 * 3. 原生支持 {@code @FeignClient(dismiss404 = true)}，避免 HTTP 404 错误体破坏空语义；
 * 4. 针对流式与二进制类型无条件放行；对非流式响应统一执行 {@code Content-Length} 预检与 GZIP/Deflate 有界防爆读取。
 * </p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class AtengFeignDecoder implements Decoder {

    private final Decoder delegate;
    private final AtengFeignProperties properties;
    private final ObjectMapper objectMapper;
    @Nullable
    private final FeignMetricsManager metricsManager;

    public AtengFeignDecoder(Decoder delegate, AtengFeignProperties properties, ObjectMapper objectMapper) {
        this(delegate, properties, objectMapper, null);
    }

    public AtengFeignDecoder(Decoder delegate,
                             AtengFeignProperties properties,
                             ObjectMapper objectMapper,
                             @Nullable FeignMetricsManager metricsManager) {
        this.delegate = delegate;
        this.properties = properties;
        this.objectMapper = objectMapper;
        this.metricsManager = metricsManager;
    }

    @Override
    public Object decode(Response response, Type type) throws IOException {
        // 1. 处理 @FeignClient(dismiss404 = true) 路由进解码器的 HTTP 404 响应（确定性关闭流并返回空契约）
        if (response.status() == 404) {
            Util.ensureClosed(response.body());
            return resolveEmptyContractValue(response, type);
        }

        // 2. 处理 HTTP 204 无内容或空 body 响应（确定性关闭可能非空的底层响应体，确保连接及时归还连接池）
        if (response.status() == 204 || response.body() == null) {
            Util.ensureClosed(response.body());
            if (isOptionalType(type)) {
                return Optional.empty();
            }
            if (isResponseEntityType(type)) {
                return ResponseEntity.status(response.status()).headers(toSpringHeaders(response)).build();
            }
            if (isHttpEntityType(type)) {
                return new HttpEntity<>(null, toSpringHeaders(response));
            }
            return checkPrimitiveNull(type, delegate.decode(response, type));
        }

        // 3. 流式 / 二进制 / Response 返回类型无条件豁免并原样透传（绝不缓冲流、绝不解析 JSON）
        if (isStreamOrBinaryType(type)) {
            return delegate.decode(response, type);
        }

        // 4. 硬防爆安全前置防御：按 contextId 优先、name 回退解析当前客户端有效阈值，校验 Content-Length 并有界读取/解压流
        List<String> candidateNames = FeignTargetSupport.resolveCandidateNames(response);
        String clientName = FeignTargetSupport.resolvePrimaryClientName(candidateNames);
        long maxBytes = FeignTargetSupport.resolveMaxResponseSizeBytes(properties, candidateNames);
        validateContentLengthHeader(response, maxBytes, clientName);

        byte[] bodyBytes;
        boolean decompressed;
        try (InputStream rawStream = response.body().asInputStream()) {
            FeignStreamCompressionSupport.DecompressedStream effective =
                    FeignStreamCompressionSupport.openDecompressingStream(response, rawStream);
            decompressed = effective.decompressed();
            try (InputStream effectiveStream = effective.stream()) {
                bodyBytes = FeignStreamCompressionSupport.readBoundedStrict(effectiveStream, maxBytes);
            } catch (BusinessException ex) {
                if (CommonResultCode.PAYLOAD_TOO_LARGE.getCode().equals(ex.getCode()) && metricsManager != null) {
                    metricsManager.recordPayloadGuardRejected(clientName, "stream_body");
                }
                throw ex;
            }
        }
        Response bufferedResponse = buildBufferedResponse(response, bodyBytes, decompressed);

        // 5. 处理 ResponseEntity<T> / HttpEntity<T>（保留状态码与响应头，按内层类型与解包开关决定是否剥壳）
        if (isResponseEntityType(type) || isHttpEntityType(type)) {
            return decodeHttpEntity(bufferedResponse, bodyBytes, type, candidateNames, clientName);
        }

        // 6. 处理 Optional<T>（空响应体或 data==null 返回 Optional.empty()；code!=200 必须抛 BusinessException）
        if (isOptionalType(type)) {
            return decodeOptional(bufferedResponse, bodyBytes, type, candidateNames, clientName);
        }

        // 7. 若方法声明返回类型本身就是 Result，原样交由底层解码器透传不剥壳
        if (isResultType(type)) {
            return delegate.decode(bufferedResponse, type);
        }

        // 8. 检查自适应解包是否被全局、客户端或注解显式禁用
        if (!isUnwrapEnabled(response, candidateNames)) {
            return checkPrimitiveNull(type, delegate.decode(bufferedResponse, type));
        }

        // 9. 标准业务类型 T 自适应剥壳解包
        return decodeUnwrappedPayload(bufferedResponse, bodyBytes, type, clientName);
    }

    private Object decodeHttpEntity(Response bufferedResponse,
                                    byte[] bodyBytes,
                                    Type outerType,
                                    List<String> candidateNames,
                                    String clientName) throws IOException {
        Type innerType = extractSingleTypeArgument(outerType);
        boolean isResponseEntity = isResponseEntityType(outerType);

        // 内层直接声明 Result<T> 或显式禁用解包时，直接透传给底层 Spring ResponseEntityDecoder
        if (isResultType(innerType) || !isUnwrapEnabled(bufferedResponse, candidateNames)) {
            return delegate.decode(bufferedResponse, outerType);
        }

        Object body = bodyBytes.length == 0
                ? null
                : decodeUnwrappedPayload(bufferedResponse, bodyBytes, innerType, clientName);
        HttpHeaders headers = toSpringHeaders(bufferedResponse);
        if (isResponseEntity) {
            return ResponseEntity.status(bufferedResponse.status()).headers(headers).body(body);
        }
        return new HttpEntity<>(body, headers);
    }

    private Object decodeOptional(Response bufferedResponse,
                                  byte[] bodyBytes,
                                  Type outerType,
                                  List<String> candidateNames,
                                  String clientName) throws IOException {
        if (bodyBytes.length == 0) {
            return Optional.empty();
        }
        Type innerType = extractSingleTypeArgument(outerType);
        if (isResultType(innerType) || !isUnwrapEnabled(bufferedResponse, candidateNames)) {
            Object rawDecoded = delegate.decode(bufferedResponse, innerType);
            return Optional.ofNullable(rawDecoded);
        }
        Object unwrapped = decodeUnwrappedPayload(bufferedResponse, bodyBytes, innerType, clientName);
        return Optional.ofNullable(unwrapped);
    }

    private Object decodeUnwrappedPayload(Response bufferedResponse,
                                          byte[] bodyBytes,
                                          Type targetType,
                                          String clientName) throws IOException {
        if (bodyBytes.length == 0) {
            return checkPrimitiveNull(targetType, null);
        }

        // 1. 尝试将 body 解析为 JsonNode，非 JSON 文本平滑回退底层 delegate
        JsonNode jsonNode;
        try {
            jsonNode = objectMapper.readTree(bodyBytes);
        } catch (Exception e) {
            return checkPrimitiveNull(targetType, delegate.decode(bufferedResponse, targetType));
        }

        // 2. 按严格信封策略判断是否属于标准 Result 结构
        if (FeignResultSupport.isResultObject(jsonNode, properties)) {
            int code = FeignResultSupport.extractCode(jsonNode);
            String msg = FeignResultSupport.extractMessage(jsonNode);

            // 2.1 业务失败 (code != 200)，立即记录指标并抛出携带远端 traceId 的受管 BusinessException
            if (code != 200) {
                if (metricsManager != null) {
                    metricsManager.recordUnwrapError(clientName, code);
                }
                String remoteTraceId = FeignResultSupport.resolveResponseTraceId(jsonNode, bufferedResponse);
                throw new BusinessException(code, msg).withTraceId(remoteTraceId);
            }

            // 2.2 业务成功，处理 void 返回
            if (targetType == void.class || targetType == Void.class) {
                return null;
            }

            // 2.3 业务成功，处理 data 缺失或为 null
            if (!jsonNode.has("data") || jsonNode.get("data").isNull()) {
                return checkPrimitiveNull(targetType, null);
            }

            JsonNode dataNode = jsonNode.get("data");
            if (targetType == String.class && !dataNode.isValueNode()) {
                return dataNode.toString();
            }

            JavaType javaType = objectMapper.getTypeFactory().constructType(targetType);
            return checkPrimitiveNull(targetType, objectMapper.readValue(dataNode.traverse(objectMapper), javaType));
        }

        // 3. 若 JSON 不符合 Result 外壳特征（如第三方裸 DTO），平滑降级反序列化为声明的 targetType
        if (targetType == void.class || targetType == Void.class) {
            return null;
        }
        if (targetType == String.class && !jsonNode.isTextual()) {
            return new String(bodyBytes, Util.UTF_8);
        }
        JavaType javaType = objectMapper.getTypeFactory().constructType(targetType);
        return checkPrimitiveNull(targetType, objectMapper.readValue(bodyBytes, javaType));
    }

    private Object resolveEmptyContractValue(Response response, Type type) {
        if (isOptionalType(type)) {
            return Optional.empty();
        }
        if (isResponseEntityType(type)) {
            return ResponseEntity.status(response.status()).headers(toSpringHeaders(response)).build();
        }
        if (isHttpEntityType(type)) {
            return new HttpEntity<>(null, toSpringHeaders(response));
        }
        if (isPrimitiveNonVoid(type)) {
            return checkPrimitiveNull(type, null);
        }
        return Util.emptyValueOf(type);
    }

    private void validateContentLengthHeader(Response response, long maxBytes, String clientName) {
        if (response.headers() == null || response.headers().isEmpty()) {
            return;
        }
        for (Map.Entry<String, Collection<String>> entry : response.headers().entrySet()) {
            if (!HttpHeaders.CONTENT_LENGTH.equalsIgnoreCase(entry.getKey()) || entry.getValue() == null) {
                continue;
            }
            for (String lenStr : entry.getValue()) {
                try {
                    long len = Long.parseLong(lenStr.trim());
                    if (len > maxBytes) {
                        Util.ensureClosed(response.body());
                        if (metricsManager != null) {
                            metricsManager.recordPayloadGuardRejected(clientName, "content_length");
                        }
                        throw new BusinessException(CommonResultCode.PAYLOAD_TOO_LARGE,
                                String.format("Feign 响应标头 Content-Length [%d 字节] 超出硬防爆限制 [%d 字节]", len, maxBytes));
                    }
                } catch (NumberFormatException ignored) {
                }
            }
        }
    }

    private boolean isPrimitiveNonVoid(Type type) {
        return type instanceof Class<?> clazz && clazz.isPrimitive() && clazz != void.class;
    }

    private Object checkPrimitiveNull(Type type, Object result) {
        if (result == null && isPrimitiveNonVoid(type)) {
            Class<?> clazz = (Class<?>) type;
            throw new BusinessException(CommonResultCode.INTERNAL_SERVER_ERROR,
                    String.format("Feign 接口方法返回原生基本类型 [%s] 无法接收 null 载荷，请修改方法返回类型为包装类型", clazz.getName()));
        }
        return result;
    }

    private Response buildBufferedResponse(Response response, byte[] bodyBytes, boolean decompressed) {
        if (!decompressed || response.headers() == null || response.headers().isEmpty()) {
            return response.toBuilder().body(bodyBytes).build();
        }
        Map<String, Collection<String>> updatedHeaders = new LinkedHashMap<>();
        boolean hadContentLength = false;
        for (Map.Entry<String, Collection<String>> entry : response.headers().entrySet()) {
            String key = entry.getKey();
            if (HttpHeaders.CONTENT_ENCODING.equalsIgnoreCase(key)) {
                continue;
            }
            if (HttpHeaders.CONTENT_LENGTH.equalsIgnoreCase(key)) {
                hadContentLength = true;
                continue;
            }
            updatedHeaders.put(key, entry.getValue());
        }
        if (hadContentLength) {
            updatedHeaders.put(HttpHeaders.CONTENT_LENGTH, List.of(String.valueOf(bodyBytes.length)));
        }
        return response.toBuilder()
                .headers(updatedHeaders)
                .body(bodyBytes)
                .build();
    }

    private static HttpHeaders toSpringHeaders(Response response) {
        HttpHeaders httpHeaders = new HttpHeaders();
        if (response != null && response.headers() != null) {
            for (Map.Entry<String, Collection<String>> entry : response.headers().entrySet()) {
                if (entry.getKey() != null && entry.getValue() != null) {
                    httpHeaders.addAll(entry.getKey(), List.copyOf(entry.getValue()));
                }
            }
        }
        return httpHeaders;
    }

    private static Type extractSingleTypeArgument(Type type) {
        if (type instanceof ParameterizedType pType) {
            Type[] args = pType.getActualTypeArguments();
            if (args.length > 0) {
                return args[0];
            }
        }
        return Object.class;
    }

    private static boolean isOptionalType(Type type) {
        if (type instanceof Class<?> clazz) {
            return Optional.class == clazz;
        }
        if (type instanceof ParameterizedType pType) {
            return pType.getRawType() instanceof Class<?> clazz && Optional.class == clazz;
        }
        return false;
    }

    private static boolean isResponseEntityType(Type type) {
        if (type instanceof Class<?> clazz) {
            return ResponseEntity.class.isAssignableFrom(clazz);
        }
        if (type instanceof ParameterizedType pType) {
            return pType.getRawType() instanceof Class<?> clazz && ResponseEntity.class.isAssignableFrom(clazz);
        }
        return false;
    }

    private static boolean isHttpEntityType(Type type) {
        if (type instanceof Class<?> clazz) {
            return HttpEntity.class.isAssignableFrom(clazz) && !ResponseEntity.class.isAssignableFrom(clazz);
        }
        if (type instanceof ParameterizedType pType) {
            return pType.getRawType() instanceof Class<?> clazz
                    && HttpEntity.class.isAssignableFrom(clazz)
                    && !ResponseEntity.class.isAssignableFrom(clazz);
        }
        return false;
    }

    private boolean isResultType(Type type) {
        if (type instanceof Class<?> clazz) {
            return Result.class.isAssignableFrom(clazz);
        }
        if (type instanceof ParameterizedType pType) {
            Type rawType = pType.getRawType();
            if (rawType instanceof Class<?> clazz) {
                return Result.class.isAssignableFrom(clazz);
            }
        }
        return false;
    }

    /**
     * 判断目标返回类型是否属于二进制或流式透传类型（公开供安全日志门面复用，保持统一口径）
     *
     * @param type 方法声明返回类型
     * @return true 表示属于流式/二进制透传白名单
     */
    public static boolean isStreamOrBinaryType(Type type) {
        if (type instanceof Class<?> clazz) {
            return Response.class.isAssignableFrom(clazz)
                    || byte[].class.isAssignableFrom(clazz)
                    || InputStream.class.isAssignableFrom(clazz)
                    || File.class.isAssignableFrom(clazz)
                    || Resource.class.isAssignableFrom(clazz);
        }
        if (type instanceof ParameterizedType pType) {
            Type rawType = pType.getRawType();
            if (rawType instanceof Class<?> clazz) {
                if (Resource.class.isAssignableFrom(clazz)
                        || HttpEntity.class.isAssignableFrom(clazz)
                        || Optional.class == clazz) {
                    Type[] args = pType.getActualTypeArguments();
                    if (args.length > 0) {
                        return isStreamOrBinaryType(args[0]);
                    }
                    return Resource.class.isAssignableFrom(clazz);
                }
            }
        }
        return false;
    }

    private boolean isUnwrapEnabled(Response response, List<String> candidateNames) {
        // 1. 最高优先级：方法级别 @AdaptiveUnwrap 声明式注解
        Method method = extractMethod(response);
        if (method != null && method.isAnnotationPresent(AdaptiveUnwrap.class)) {
            return method.getAnnotation(AdaptiveUnwrap.class).value();
        }

        // 2. 次高优先级：类/接口级别 @AdaptiveUnwrap 声明式注解
        Class<?> targetType = FeignTargetSupport.resolveTargetType(extractRequestTemplate(response));
        if (targetType != null && targetType.isAnnotationPresent(AdaptiveUnwrap.class)) {
            return targetType.getAnnotation(AdaptiveUnwrap.class).value();
        }

        // 3. 按 contextId 优先、name 回退的顺序匹配单客户端覆盖配置与排除白名单，最终回退全局开关
        return FeignTargetSupport.resolveClientAdaptiveUnwrap(properties, candidateNames);
    }

    private feign.RequestTemplate extractRequestTemplate(Response response) {
        if (response != null && response.request() != null) {
            return response.request().requestTemplate();
        }
        return null;
    }

    private Method extractMethod(Response response) {
        feign.RequestTemplate template = extractRequestTemplate(response);
        if (template != null && template.methodMetadata() != null) {
            return template.methodMetadata().method();
        }
        return null;
    }
}
