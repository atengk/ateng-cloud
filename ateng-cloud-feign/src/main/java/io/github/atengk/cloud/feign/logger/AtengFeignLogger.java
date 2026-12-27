package io.github.atengk.cloud.feign.logger;

import feign.Logger;
import feign.Request;
import feign.RequestTemplate;
import feign.Response;
import feign.Util;
import io.github.atengk.boot.core.code.CommonResultCode;
import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.cloud.feign.decoder.AtengFeignDecoder;
import io.github.atengk.cloud.feign.metrics.FeignMetricsManager;
import io.github.atengk.cloud.feign.properties.AtengFeignLoggingProperties;
import io.github.atengk.cloud.feign.properties.AtengFeignProperties;
import io.github.atengk.cloud.feign.support.FeignStreamCompressionSupport;
import io.github.atengk.cloud.feign.support.FeignTargetSupport;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpHeaders;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;
import org.springframework.util.unit.DataSize;

import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Type;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * 生产级安全脱敏与防爆截断 Feign 请求响应日志门面
 * <p>
 * 继承 Feign 原生 {@link Logger}，依托 SLF4J 门面提供工业级日志审计与内存护栏：
 * 1. 对敏感请求/响应头（内置集合 + {@code logging.sensitive-headers} 扩展）、URL 敏感查询参数与文本 JSON 敏感字段执行掩码脱敏；
 * 2. 在 {@code DEBUG + Level.FULL} 模式下，前置识别流式/二进制响应、压缩响应及超限 {@code Content-Length}，
 * 绝不提前无界缓冲流，彻底守住 {@code Payload Guard} 与 {@code StreamPassthrough} 防线，并对大文本体按 {@code max-body-length}（默认 4KB）截断输出；
 * 3. 与 {@code AtengFeignMetricsCapability} 协同避免重复慢调用告警，独立使用时仍保留响应与 {@code IOException} 慢调用 WARN 告警能力。
 * </p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class AtengFeignLogger extends Logger {

    private static final long DEFAULT_MAX_BODY_LOG_BYTES = DataSize.ofKilobytes(4).toBytes();

    /**
     * 默认机密脱敏标头集合 (全小写匹配)
     */
    private static final Set<String> SENSITIVE_HEADERS = Set.of(
            "same-token",
            "same_token",
            "sa-same-token",
            "authorization",
            "proxy-authorization",
            "cookie",
            "set-cookie",
            "token",
            "satoken",
            "x-token",
            "x-auth-token",
            "x-api-key",
            "api-key",
            "x-secret",
            "x-access-token"
    );

    /**
     * URL 敏感查询参数键集合 (全小写匹配)
     */
    private static final Set<String> SENSITIVE_QUERY_KEYS = Set.of(
            "token",
            "access_token",
            "accesstoken",
            "refresh_token",
            "refreshtoken",
            "same_token",
            "same-token",
            "satoken",
            "password",
            "passwd",
            "pwd",
            "secret",
            "appsecret",
            "client_secret",
            "api_key",
            "apikey",
            "sign",
            "signature",
            "key"
    );

    private static final List<String> BINARY_MEDIA_PREFIXES = List.of(
            "image/",
            "audio/",
            "video/",
            "multipart/"
    );

    private static final Set<String> BINARY_MEDIA_TYPES = Set.of(
            "application/octet-stream",
            "application/pdf",
            "application/zip",
            "application/gzip",
            "application/x-gzip",
            "application/msword",
            "application/vnd.ms-excel",
            "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
            "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
    );

    private static final int MAX_CACHED_BODY_FIELD_PATTERNS = 128;
    private static final Map<String, Pattern> SENSITIVE_BODY_FIELD_PATTERN_CACHE =
            new java.util.concurrent.ConcurrentHashMap<>();

    private final org.slf4j.Logger logger;
    @Nullable
    private final Class<?> clientType;
    @Nullable
    private final AtengFeignProperties properties;
    @Nullable
    private final FeignMetricsManager metricsManager;
    private final boolean externalSlowCallDetection;

    public AtengFeignLogger() {
        this(LoggerFactory.getLogger(AtengFeignLogger.class), null, null, null, false);
    }

    public AtengFeignLogger(Class<?> clazz) {
        this(clazz, null);
    }

    public AtengFeignLogger(String name) {
        this(LoggerFactory.getLogger(name != null ? name : AtengFeignLogger.class.getName()), null, null, null, false);
    }

    public AtengFeignLogger(org.slf4j.Logger logger) {
        this(logger, null, null, null, false);
    }

    public AtengFeignLogger(Class<?> clazz, AtengFeignProperties properties) {
        this(LoggerFactory.getLogger(clazz != null ? clazz : AtengFeignLogger.class), clazz, properties, null, false);
    }

    public AtengFeignLogger(org.slf4j.Logger logger, AtengFeignProperties properties) {
        this(logger, null, properties, null, false);
    }

    public AtengFeignLogger(org.slf4j.Logger logger, Class<?> clientType, AtengFeignProperties properties) {
        this(logger, clientType, properties, null, false);
    }

    public AtengFeignLogger(org.slf4j.Logger logger,
                            @Nullable Class<?> clientType,
                            @Nullable AtengFeignProperties properties,
                            @Nullable FeignMetricsManager metricsManager,
                            boolean externalSlowCallDetection) {
        this.logger = logger != null ? logger : LoggerFactory.getLogger(AtengFeignLogger.class);
        this.clientType = clientType;
        this.properties = properties;
        this.metricsManager = metricsManager;
        this.externalSlowCallDetection = externalSlowCallDetection;
    }

    /**
     * 返回关闭内部重复慢调用告警的视图实例（由 {@code AtengFeignMetricsCapability#enrich(Logger)} 调用，零 ThreadLocal 零泄露）
     *
     * @return 开启外部慢调用托管的日志视图
     */
    public AtengFeignLogger withExternalSlowCallDetection() {
        if (this.externalSlowCallDetection) {
            return this;
        }
        return new AtengFeignLogger(this.logger, this.clientType, this.properties, this.metricsManager, true);
    }

    @Override
    protected void logRequest(String configKey, Level logLevel, Request request) {
        if (!logger.isDebugEnabled() || logLevel == Level.NONE || request == null) {
            return;
        }
        AtengFeignLoggingProperties loggingProps = resolveLoggingProperties();
        String safeUrl = loggingProps.isMaskQueryParams() ? maskUrlQueryParams(request.url()) : request.url();
        log(configKey, "---> %s %s HTTP/1.1", request.httpMethod().name(), safeUrl);

        if (logLevel.ordinal() >= Level.HEADERS.ordinal()) {
            for (Map.Entry<String, Collection<String>> entry : request.headers().entrySet()) {
                String field = entry.getKey();
                if (entry.getValue() == null) {
                    continue;
                }
                for (String value : entry.getValue()) {
                    log(configKey, "%s: %s", field, value);
                }
            }

            int bodyLength = request.length();
            if (request.body() != null && logLevel.ordinal() >= Level.FULL.ordinal()) {
                log(configKey, "");
                if (request.isBinary() || isBinaryOrCompressedHeaders(request.headers())) {
                    log(configKey, "(binary/compressed request body omitted, %d bytes)", bodyLength);
                } else {
                    Charset charset = request.charset() != null ? request.charset() : StandardCharsets.UTF_8;
                    String formatted = formatAndMaskBody(request.body(), charset, loggingProps);
                    if (formatted != null) {
                        log(configKey, "%s", formatted);
                    }
                }
            }
            log(configKey, "---> END HTTP (%d-byte body)", bodyLength);
        }
    }

    @Override
    protected Response logAndRebufferResponse(String configKey, Level logLevel, Response response, long elapsedTime)
            throws IOException {
        if (!externalSlowCallDetection) {
            detectAndWarnSlowCall(configKey, response, elapsedTime, null);
        }
        if (!logger.isDebugEnabled() || logLevel == Level.NONE || response == null) {
            return response;
        }

        String reason = response.reason() != null && logLevel.compareTo(Level.NONE) > 0
                ? " " + response.reason() : "";
        int status = response.status();
        log(configKey, "<--- HTTP/1.1 %s%s (%sms)", status, reason, elapsedTime);

        if (logLevel.ordinal() >= Level.HEADERS.ordinal()) {
            if (response.headers() != null) {
                for (Map.Entry<String, Collection<String>> entry : response.headers().entrySet()) {
                    String field = entry.getKey();
                    if (entry.getValue() == null) {
                        continue;
                    }
                    for (String value : entry.getValue()) {
                        log(configKey, "%s: %s", field, value);
                    }
                }
            }

            if (response.body() != null && !(status == 204 || status == 205)) {
                if (logLevel.ordinal() >= Level.FULL.ordinal()) {
                    return logFullResponseSafely(configKey, response);
                }
            }
            log(configKey, "<--- END HTTP (body not logged at %s)", logLevel.name());
        }
        return response;
    }

    @Override
    protected IOException logIOException(String configKey, Level logLevel, IOException ioe, long elapsedTime) {
        if (!externalSlowCallDetection) {
            detectAndWarnSlowCall(configKey, null, elapsedTime, ioe);
        }
        if (!logger.isDebugEnabled() || logLevel == Level.NONE) {
            return ioe;
        }
        return super.logIOException(configKey, logLevel, ioe, elapsedTime);
    }

    /**
     * 在 {@code DEBUG + FULL} 下执行防爆安全缓冲与截断日志打印，彻底杜绝击穿 {@code Payload Guard}、{@code StreamPassthrough}
     * 以及非 {@code 2xx} 错误体的 {@code max-error-body-size} / 原始状态码保留契约
     */
    private Response logFullResponseSafely(String configKey, Response response) throws IOException {
        List<String> candidateNames = resolveCandidateNames(response);
        String clientName = FeignTargetSupport.resolvePrimaryClientName(candidateNames);
        int status = response.status();

        // 1. 流式 / 二进制方法返回类型或二进制/压缩内容：绝不缓冲流，直接原样放行给 Decoder
        if (isStreamOrBinaryReturnType(response) || isBinaryOrCompressedHeaders(response.headers())) {
            log(configKey, "<--- END HTTP (stream/binary/compressed response body omitted)");
            return response;
        }

        // 2. 非 2xx 响应：保护 dismiss404 与 AtengFeignErrorDecoder 的 max-error-body-size 有界截断契约，严禁在日志层抛出 413 篡改原始故障码
        if (status < 200 || status >= 300) {
            if (status == 404) {
                log(configKey, "<--- END HTTP (404 response body omitted to preserve dismiss404/ErrorDecoder contract)");
                return response;
            }
            long maxErrorBytes = FeignTargetSupport.resolveMaxErrorBodySizeBytes(properties, candidateNames);
            Long contentLength = extractContentLength(response.headers());
            if (contentLength == null || contentLength > maxErrorBytes) {
                log(configKey, "<--- END HTTP (non-2xx response body omitted for ErrorDecoder bounded truncation, status=%d)", status);
                return response;
            }
            FeignStreamCompressionSupport.BoundedReadResult errRead;
            try (InputStream is = response.body().asInputStream()) {
                errRead = FeignStreamCompressionSupport.readBoundedTruncated(is, maxErrorBytes);
            }
            byte[] errBytes = errRead.bytes();
            AtengFeignLoggingProperties loggingProps = resolveLoggingProperties();
            if (errBytes.length > 0) {
                log(configKey, "");
                Charset respCharset = response.charset() != null ? response.charset() : StandardCharsets.UTF_8;
                String formatted = formatAndMaskBody(errBytes, respCharset, loggingProps);
                if (formatted != null) {
                    log(configKey, "%s", formatted);
                }
            }
            log(configKey, "<--- END HTTP (%d-byte error body)", errBytes.length);
            return response.toBuilder().body(errBytes).build();
        }

        // 3. 2xx 响应前置 Content-Length 校验：超出 maxResponseSize 时跳过日志缓冲，交由 AtengFeignDecoder 抛出 413
        long maxResponseBytes = FeignTargetSupport.resolveMaxResponseSizeBytes(properties, candidateNames);
        Long contentLength = extractContentLength(response.headers());
        if (contentLength != null && contentLength > maxResponseBytes) {
            if (metricsManager != null) {
                metricsManager.recordPayloadGuardRejected(clientName, "logger_skipped");
            }
            log(configKey, "<--- END HTTP (oversized response body omitted, Content-Length=%d > max=%d)",
                    contentLength, maxResponseBytes);
            return response;
        }

        // 4. 2xx 响应有界读取（最多 maxResponseBytes），杜绝分块超大流在日志层引发 OOM
        FeignStreamCompressionSupport.BoundedReadResult readResult;
        try (InputStream is = response.body().asInputStream()) {
            readResult = FeignStreamCompressionSupport.readBoundedTruncated(is, maxResponseBytes);
        }
        if (readResult.truncated()) {
            if (metricsManager != null) {
                metricsManager.recordPayloadGuardRejected(clientName, "stream_body");
            }
            throw new BusinessException(CommonResultCode.PAYLOAD_TOO_LARGE,
                    String.format("Feign 响应体大小超出硬防爆限制 [%d 字节]，已熔断防御客户端内存溢出", maxResponseBytes));
        }

        byte[] bodyBytes = readResult.bytes();
        AtengFeignLoggingProperties loggingProps = resolveLoggingProperties();
        if (bodyBytes.length > 0) {
            log(configKey, "");
            Charset respCharset = response.charset() != null ? response.charset() : StandardCharsets.UTF_8;
            String formatted = formatAndMaskBody(bodyBytes, respCharset, loggingProps);
            if (formatted != null) {
                log(configKey, "%s", formatted);
            }
        }
        log(configKey, "<--- END HTTP (%d-byte body)", bodyBytes.length);
        return response.toBuilder().body(bodyBytes).build();
    }

    private void detectAndWarnSlowCall(String configKey,
                                       @Nullable Response response,
                                       long elapsedTime,
                                       @Nullable IOException ioe) {
        if (elapsedTime < 0) {
            return;
        }
        List<String> candidateNames = resolveCandidateNames(response);
        Duration effectiveThreshold = FeignTargetSupport.resolveSlowCallThreshold(properties, candidateNames);
        if (effectiveThreshold == null || effectiveThreshold.compareTo(Duration.ZERO) <= 0) {
            return;
        }
        if (Duration.ofMillis(elapsedTime).compareTo(effectiveThreshold) < 0) {
            return;
        }
        String clientName = FeignTargetSupport.resolvePrimaryClientName(candidateNames);
        if (!StringUtils.hasText(clientName)) {
            clientName = "unknown";
        }
        String method = StringUtils.hasText(configKey) ? configKey : "unknown";
        Object statusDisplay = ioe != null
                ? ioe.getClass().getSimpleName()
                : (response != null ? response.status() : "unknown");
        if (metricsManager != null) {
            String outcome = ioe != null ? "io_error" : (response != null && response.status() >= 400 ? "error" : "success");
            metricsManager.recordSlowCall(clientName, method, outcome);
        }
        logger.warn("Feign 慢调用告警: client={}, method={}, status={}, elapsed={}ms, threshold={}ms",
                clientName, method, statusDisplay, elapsedTime, effectiveThreshold.toMillis());
    }

    private List<String> resolveCandidateNames(@Nullable Response response) {
        RequestTemplate template = response != null && response.request() != null
                ? response.request().requestTemplate()
                : null;
        Class<?> responseTargetType = FeignTargetSupport.resolveTargetType(template);
        Class<?> effectiveType = (responseTargetType != null
                && !FeignTargetSupport.resolveCandidateNames(responseTargetType, null, null).isEmpty())
                ? responseTargetType
                : (clientType != null ? clientType : responseTargetType);
        String targetName = template != null && template.feignTarget() != null
                ? template.feignTarget().name()
                : null;
        return FeignTargetSupport.resolveCandidateNames(effectiveType, null, targetName);
    }

    @Override
    protected void log(String configKey, String format, Object... args) {
        if (!logger.isDebugEnabled()) {
            return;
        }
        Object[] processedArgs = sanitizeArgs(format, args);
        logger.debug(String.format(methodTag(configKey) + format, processedArgs));
    }

    /**
     * 针对键值对标头日志参数执行安全脱敏清洗
     *
     * @param format 格式化模版
     * @param args   日志参数
     * @return 脱敏后的日志参数
     */
    protected Object[] sanitizeArgs(String format, Object[] args) {
        if ("%s: %s".equals(format) && args != null && args.length >= 2 && args[0] != null) {
            String headerName = String.valueOf(args[0]);
            if (isSensitiveHeader(headerName)) {
                Object[] copy = args.clone();
                String rawValue = args[1] != null ? String.valueOf(args[1]) : "";
                copy[1] = maskHeader(headerName, rawValue);
                return copy;
            }
        }
        return args;
    }

    /**
     * 判断指定标头是否属于机密凭据标头（内置敏感头集合 + {@code logging.sensitive-headers} 扩展配置）
     *
     * @param headerName 标头名称
     * @return true 表示属于敏感机密标头
     */
    public boolean isSensitiveHeader(String headerName) {
        if (headerName == null || headerName.isBlank()) {
            return false;
        }
        String lower = headerName.trim().toLowerCase(Locale.ROOT);
        if (SENSITIVE_HEADERS.contains(lower)) {
            return true;
        }
        AtengFeignLoggingProperties loggingProps = properties != null ? properties.getLogging() : null;
        if (loggingProps != null && loggingProps.getSensitiveHeaders() != null) {
            for (String custom : loggingProps.getSensitiveHeaders()) {
                if (custom != null && lower.equals(custom.trim().toLowerCase(Locale.ROOT))) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * 对敏感机密标头值执行星号掩码脱敏
     *
     * @param headerName 标头名称
     * @param rawValue   原始明文凭据
     * @return 脱敏掩码凭据
     */
    public String maskHeader(String headerName, String rawValue) {
        if (rawValue == null || rawValue.isBlank()) {
            return "******";
        }
        int len = rawValue.length();
        if (len <= 6) {
            return "******";
        }
        return rawValue.substring(0, 2) + "******" + rawValue.substring(len - 2);
    }

    /**
     * 对 URL 查询参数中的敏感键（如 {@code token}、{@code password}、{@code secret}、{@code api_key}）执行掩码脱敏
     *
     * @param rawUrl 原始请求 URL
     * @return 脱敏后的安全 URL
     */
    public String maskUrlQueryParams(String rawUrl) {
        if (!StringUtils.hasText(rawUrl)) {
            return rawUrl;
        }
        int qIdx = rawUrl.indexOf('?');
        if (qIdx < 0 || qIdx == rawUrl.length() - 1) {
            return rawUrl;
        }
        String base = rawUrl.substring(0, qIdx + 1);
        String query = rawUrl.substring(qIdx + 1);
        String[] pairs = query.split("&", -1);
        StringBuilder sb = new StringBuilder(rawUrl.length());
        sb.append(base);
        for (int i = 0; i < pairs.length; i++) {
            if (i > 0) {
                sb.append('&');
            }
            String pair = pairs[i];
            int eqIdx = pair.indexOf('=');
            if (eqIdx > 0) {
                String key = pair.substring(0, eqIdx);
                String val = pair.substring(eqIdx + 1);
                if (SENSITIVE_QUERY_KEYS.contains(key.trim().toLowerCase(Locale.ROOT))) {
                    sb.append(key).append('=').append(maskHeader(key, val));
                } else {
                    sb.append(pair);
                }
            } else {
                sb.append(pair);
            }
        }
        return sb.toString();
    }

    /**
     * 对文本请求/响应体执行截断与轻量 JSON 敏感字段掩码
     *
     * @param bodyBytes    原始字节数组
     * @param charset      字符集
     * @param loggingProps 日志配置属性
     * @return 格式化并脱敏后的日志文本；若 {@code maxBodyLength == 0} 返回 {@code null}
     */
    @Nullable
    public String formatAndMaskBody(byte[] bodyBytes, Charset charset, AtengFeignLoggingProperties loggingProps) {
        long maxLogBytes = resolveMaxBodyLogBytes(loggingProps);
        if (maxLogBytes == 0L) {
            return null;
        }
        boolean truncated = bodyBytes.length > maxLogBytes;
        int sliceLen = truncated ? (int) maxLogBytes : bodyBytes.length;
        String text = new String(bodyBytes, 0, sliceLen, charset != null ? charset : StandardCharsets.UTF_8);
        if (loggingProps.isMaskBodyFields()) {
            text = maskSensitiveJsonFields(text, loggingProps.getSensitiveBodyFields());
        }
        if (truncated) {
            return text + "...(truncated, total " + bodyBytes.length + " bytes)";
        }
        return text;
    }

    /**
     * 对文本 JSON 中的敏感字符串字段值执行轻量正则掩码
     *
     * @param rawBody        原始文本体
     * @param sensitiveFields 敏感字段名集合
     * @return 脱敏后的文本
     */
    public String maskSensitiveJsonFields(String rawBody, List<String> sensitiveFields) {
        if (!StringUtils.hasText(rawBody) || sensitiveFields == null || sensitiveFields.isEmpty()) {
            return rawBody;
        }
        String result = rawBody;
        for (String field : sensitiveFields) {
            if (!StringUtils.hasText(field)) {
                continue;
            }
            Pattern pattern = resolveSensitiveFieldPattern(field.trim());
            Matcher matcher = pattern.matcher(result);
            if (matcher.find()) {
                StringBuilder sb = new StringBuilder();
                do {
                    String masked = maskHeader(field, matcher.group(2));
                    matcher.appendReplacement(sb, Matcher.quoteReplacement(matcher.group(1) + masked + matcher.group(3)));
                } while (matcher.find());
                matcher.appendTail(sb);
                result = sb.toString();
            }
        }
        return result;
    }

    private static Pattern resolveSensitiveFieldPattern(String trimmedField) {
        String key = trimmedField.toLowerCase(Locale.ROOT);
        Pattern cached = SENSITIVE_BODY_FIELD_PATTERN_CACHE.get(key);
        if (cached != null) {
            return cached;
        }
        Pattern compiled = Pattern.compile(
                "(\"" + Pattern.quote(trimmedField) + "\"\\s*:\\s*\")([^\"\\\\]*(?:\\\\.[^\"\\\\]*)*)(\")",
                Pattern.CASE_INSENSITIVE
        );
        if (SENSITIVE_BODY_FIELD_PATTERN_CACHE.size() < MAX_CACHED_BODY_FIELD_PATTERNS) {
            SENSITIVE_BODY_FIELD_PATTERN_CACHE.putIfAbsent(key, compiled);
        }
        return compiled;
    }

    private long resolveMaxBodyLogBytes(AtengFeignLoggingProperties loggingProps) {
        if (loggingProps == null || loggingProps.getMaxBodyLength() == null) {
            return DEFAULT_MAX_BODY_LOG_BYTES;
        }
        long bytes = loggingProps.getMaxBodyLength().toBytes();
        if (bytes < 0) {
            throw new IllegalArgumentException("Feign logging.max-body-length 不能为负数: " + loggingProps.getMaxBodyLength());
        }
        return bytes;
    }

    private AtengFeignLoggingProperties resolveLoggingProperties() {
        return properties != null && properties.getLogging() != null
                ? properties.getLogging()
                : new AtengFeignLoggingProperties();
    }

    private static boolean isStreamOrBinaryReturnType(Response response) {
        if (response == null || response.request() == null || response.request().requestTemplate() == null) {
            return false;
        }
        var metadata = response.request().requestTemplate().methodMetadata();
        if (metadata == null) {
            return false;
        }
        Type returnType = metadata.returnType();
        return returnType != null && AtengFeignDecoder.isStreamOrBinaryType(returnType);
    }

    private static boolean isBinaryOrCompressedHeaders(@Nullable Map<String, Collection<String>> headers) {
        if (headers == null || headers.isEmpty()) {
            return false;
        }
        for (Map.Entry<String, Collection<String>> entry : headers.entrySet()) {
            String key = entry.getKey();
            Collection<String> values = entry.getValue();
            if (key == null || values == null) {
                continue;
            }
            if (HttpHeaders.CONTENT_ENCODING.equalsIgnoreCase(key)) {
                for (String val : values) {
                    if (StringUtils.hasText(val) && !"identity".equalsIgnoreCase(val.trim())) {
                        return true;
                    }
                }
            }
            if (HttpHeaders.CONTENT_TYPE.equalsIgnoreCase(key)) {
                for (String val : values) {
                    if (!StringUtils.hasText(val)) {
                        continue;
                    }
                    int semi = val.indexOf(';');
                    String essence = (semi >= 0 ? val.substring(0, semi) : val).trim().toLowerCase(Locale.ROOT);
                    if (BINARY_MEDIA_TYPES.contains(essence)) {
                        return true;
                    }
                    for (String prefix : BINARY_MEDIA_PREFIXES) {
                        if (essence.startsWith(prefix)) {
                            return true;
                        }
                    }
                }
            }
        }
        return false;
    }

    @Nullable
    private static Long extractContentLength(@Nullable Map<String, Collection<String>> headers) {
        if (headers == null || headers.isEmpty()) {
            return null;
        }
        for (Map.Entry<String, Collection<String>> entry : headers.entrySet()) {
            if (HttpHeaders.CONTENT_LENGTH.equalsIgnoreCase(entry.getKey()) && entry.getValue() != null) {
                for (String raw : entry.getValue()) {
                    try {
                        long val = Long.parseLong(raw.trim());
                        if (val >= 0) {
                            return val;
                        }
                    } catch (NumberFormatException ignored) {
                    }
                }
            }
        }
        return null;
    }
}
