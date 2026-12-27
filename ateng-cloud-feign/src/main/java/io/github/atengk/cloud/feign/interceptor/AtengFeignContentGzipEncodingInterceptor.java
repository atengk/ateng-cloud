package io.github.atengk.cloud.feign.interceptor;

import feign.RequestInterceptor;
import feign.RequestTemplate;
import io.github.atengk.boot.core.code.CommonResultCode;
import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.cloud.feign.properties.AtengFeignCompressionProperties;
import io.github.atengk.cloud.feign.properties.AtengFeignProperties;
import io.github.atengk.cloud.feign.support.FeignTargetSupport;
import org.springframework.core.Ordered;
import org.springframework.http.HttpHeaders;
import org.springframework.util.StringUtils;
import org.springframework.util.unit.DataSize;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.zip.GZIPOutputStream;

/**
 * Feign GZIP 请求体内容压缩拦截器
 * <p>
 * 1. 实现 {@link Ordered#LOWEST_PRECEDENCE}，确保排在上下文注入与业务明文签名拦截器之后执行，避免前置签名读到已压缩二进制体；
 * 2. 支持持有外层 {@link AtengFeignProperties} 实现配置动态热更与单 Client 级 {@code request-compression} 精确覆盖；
 * 3. 采用剥离媒体参数后的精确 MIME 匹配（支持 {@code type/*} 通配）与真实 {@link GZIPOutputStream} 压缩。
 * </p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class AtengFeignContentGzipEncodingInterceptor implements RequestInterceptor, Ordered {

    private static final long DEFAULT_MIN_REQUEST_SIZE_BYTES = DataSize.ofKilobytes(2).toBytes();
    private static final String GZIP_ENCODING = "gzip";

    private final AtengFeignProperties rootProperties;
    private final AtengFeignCompressionProperties fallbackProperties;

    public AtengFeignContentGzipEncodingInterceptor(AtengFeignCompressionProperties properties) {
        this.rootProperties = null;
        this.fallbackProperties = properties;
    }

    public AtengFeignContentGzipEncodingInterceptor(AtengFeignProperties rootProperties) {
        this.rootProperties = rootProperties;
        this.fallbackProperties = null;
    }

    @Override
    public int getOrder() {
        return Ordered.LOWEST_PRECEDENCE;
    }

    @Override
    public void apply(RequestTemplate template) {
        if (template == null) {
            return;
        }
        AtengFeignCompressionProperties compressionProps = resolveCompressionProperties();
        if (compressionProps == null) {
            return;
        }
        if (!isCompressionEnabledForTemplate(template, compressionProps)) {
            return;
        }
        byte[] rawBody = template.body();
        if (rawBody == null || rawBody.length == 0) {
            return;
        }
        long minBytes = resolveMinRequestSizeBytes(compressionProps.getMinRequestSize());
        if (rawBody.length < minBytes) {
            return;
        }
        if (hasHeaderIgnoreCase(template, HttpHeaders.CONTENT_ENCODING)) {
            return;
        }
        Collection<String> contentTypes = findHeaderValuesIgnoreCase(template, HttpHeaders.CONTENT_TYPE);
        if (contentTypes.isEmpty() || !matchesMimeType(contentTypes, compressionProps.getMimeTypes())) {
            return;
        }

        byte[] compressedBody = compressGzip(rawBody);
        removeHeaderIgnoreCase(template, HttpHeaders.CONTENT_LENGTH);
        template.body(compressedBody, null);
        template.header(HttpHeaders.CONTENT_ENCODING, GZIP_ENCODING);
    }

    private AtengFeignCompressionProperties resolveCompressionProperties() {
        if (rootProperties != null) {
            return rootProperties.getCompression();
        }
        return fallbackProperties;
    }

    private boolean isCompressionEnabledForTemplate(RequestTemplate template,
                                                    AtengFeignCompressionProperties compressionProps) {
        if (rootProperties != null) {
            List<String> candidateNames = FeignTargetSupport.resolveCandidateNames(template);
            return FeignTargetSupport.resolveClientRequestCompression(rootProperties, candidateNames);
        }
        return compressionProps.isRequestEnabled();
    }

    private long resolveMinRequestSizeBytes(DataSize minRequestSize) {
        if (minRequestSize == null) {
            return DEFAULT_MIN_REQUEST_SIZE_BYTES;
        }
        long bytes = minRequestSize.toBytes();
        if (bytes < 0) {
            throw new IllegalArgumentException("Feign compression.min-request-size 不能为负数: " + minRequestSize);
        }
        return bytes;
    }

    private byte[] compressGzip(byte[] rawBody) {
        ByteArrayOutputStream baos = new ByteArrayOutputStream(Math.max(256, rawBody.length / 2));
        try (GZIPOutputStream gzipOut = new GZIPOutputStream(baos)) {
            gzipOut.write(rawBody);
        } catch (IOException e) {
            throw new BusinessException(CommonResultCode.INTERNAL_SERVER_ERROR,
                    "Feign 请求体 GZIP 压缩失败", e);
        }
        return baos.toByteArray();
    }

    private boolean hasHeaderIgnoreCase(RequestTemplate template, String headerName) {
        return !findHeaderValuesIgnoreCase(template, headerName).isEmpty();
    }

    private Collection<String> findHeaderValuesIgnoreCase(RequestTemplate template, String headerName) {
        List<String> matched = new ArrayList<>();
        for (Map.Entry<String, Collection<String>> entry : template.headers().entrySet()) {
            if (headerName.equalsIgnoreCase(entry.getKey()) && entry.getValue() != null) {
                for (String value : entry.getValue()) {
                    if (StringUtils.hasText(value)) {
                        matched.add(value);
                    }
                }
            }
        }
        return matched;
    }

    private void removeHeaderIgnoreCase(RequestTemplate template, String headerName) {
        List<String> keysToRemove = new ArrayList<>();
        for (String key : template.headers().keySet()) {
            if (headerName.equalsIgnoreCase(key)) {
                keysToRemove.add(key);
            }
        }
        for (String key : keysToRemove) {
            template.removeHeader(key);
        }
    }

    private boolean matchesMimeType(Collection<String> contentTypes, List<String> allowedMimeTypes) {
        if (allowedMimeTypes == null || allowedMimeTypes.isEmpty()) {
            return true;
        }
        for (String contentType : contentTypes) {
            String mediaEssence = extractMediaEssence(contentType);
            if (mediaEssence == null) {
                continue;
            }
            for (String allowed : allowedMimeTypes) {
                String allowedEssence = extractMediaEssence(allowed);
                if (allowedEssence == null) {
                    continue;
                }
                if ("*/*".equals(allowedEssence) || mediaEssence.equals(allowedEssence)) {
                    return true;
                }
                if (allowedEssence.endsWith("/*")) {
                    String prefix = allowedEssence.substring(0, allowedEssence.length() - 1);
                    if (mediaEssence.startsWith(prefix)) {
                        return true;
                    }
                }
            }
        }
        return false;
    }

    private static String extractMediaEssence(String rawContentType) {
        if (!StringUtils.hasText(rawContentType)) {
            return null;
        }
        int semiIdx = rawContentType.indexOf(';');
        String base = semiIdx >= 0 ? rawContentType.substring(0, semiIdx) : rawContentType;
        String trimmed = base.trim().toLowerCase(Locale.ROOT);
        return trimmed.isEmpty() ? null : trimmed;
    }
}
