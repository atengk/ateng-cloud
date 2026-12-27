package io.github.atengk.cloud.gateway.ratelimit;

import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import io.github.atengk.cloud.gateway.properties.AtengGatewayRateLimiterProperties;
import io.github.atengk.cloud.gateway.util.GatewayPathNormalizer;
import org.springframework.cloud.gateway.filter.ratelimit.KeyResolver;
import org.springframework.http.HttpHeaders;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * 基于 HTTP 请求头维度的分布式限流键解析器
 *
 * <p>核心加固特性：
 * <ol>
 *     <li><b>可信验签应用优先</b>：当候选标头包含 {@code X-App-Id} / {@code X-Sign-App-Id} 且上游签名过滤器已写入
 *     {@link GatewayConstants#ATTR_SIGN_APP_ID} 时，优先采用已验签的权威应用标识；</li>
 *     <li><b>RESTful 路径归一化与键安全清洗</b>：开启 {@code includePath} 时复用 {@link ApiKeyResolver#normalizePathForRateLimit}
 *     并统一执行 {@code {}} 剥离与超长哈希折叠，杜绝 Redis Key 膨胀与 Cluster HashTag 槽倾斜；</li>
 *     <li><b>缺省安全回退 IP</b>：未携带有效请求头时按配置安全降级至客户端真实 IP，或返回空序列触发网关拒绝空键策略。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-12-10
 */
public class HeaderKeyResolver implements KeyResolver {

    private final List<String> candidateHeaders;
    private final boolean includePath;
    private final boolean fallbackToIp;
    private final boolean normalizeApiPath;
    private final int maxKeyLength;

    public HeaderKeyResolver() {
        this(GatewayConstants.X_APP_KEY, Collections.emptyList(), false, true, true, ApiKeyResolver.DEFAULT_MAX_KEY_LENGTH);
    }

    public HeaderKeyResolver(String headerName) {
        this(headerName, Collections.emptyList(), false, true, true, ApiKeyResolver.DEFAULT_MAX_KEY_LENGTH);
    }

    public HeaderKeyResolver(String headerName, boolean includePath) {
        this(headerName, Collections.emptyList(), includePath, true, true, ApiKeyResolver.DEFAULT_MAX_KEY_LENGTH);
    }

    public HeaderKeyResolver(String headerName, boolean includePath, boolean fallbackToIp) {
        this(headerName, Collections.emptyList(), includePath, fallbackToIp, true, ApiKeyResolver.DEFAULT_MAX_KEY_LENGTH);
    }

    public HeaderKeyResolver(@Nullable AtengGatewayRateLimiterProperties properties) {
        this(
                properties != null ? properties.getHeaderName() : GatewayConstants.X_APP_KEY,
                properties != null ? properties.getHeaderFallbackNames() : Collections.emptyList(),
                properties != null && properties.isHeaderIncludePath(),
                properties == null || properties.isHeaderFallbackToIp(),
                properties == null || properties.isNormalizeApiPath(),
                (properties != null && properties.getMaxKeyLength() > 0)
                        ? properties.getMaxKeyLength()
                        : ApiKeyResolver.DEFAULT_MAX_KEY_LENGTH
        );
    }

    public HeaderKeyResolver(String headerName,
                             List<String> fallbackHeaderNames,
                             boolean includePath,
                             boolean fallbackToIp) {
        this(headerName, fallbackHeaderNames, includePath, fallbackToIp, true, ApiKeyResolver.DEFAULT_MAX_KEY_LENGTH);
    }

    public HeaderKeyResolver(String headerName,
                             List<String> fallbackHeaderNames,
                             boolean includePath,
                             boolean fallbackToIp,
                             boolean normalizeApiPath,
                             int maxKeyLength) {
        this.candidateHeaders = normalizeCandidateHeaders(headerName, fallbackHeaderNames);
        this.includePath = includePath;
        this.fallbackToIp = fallbackToIp;
        this.normalizeApiPath = normalizeApiPath;
        this.maxKeyLength = maxKeyLength > 16 ? maxKeyLength : ApiKeyResolver.DEFAULT_MAX_KEY_LENGTH;
    }

    @Override
    public Mono<String> resolve(ServerWebExchange exchange) {
        if (exchange == null) {
            return fallbackToIp ? Mono.just(IpKeyResolver.resolveClientIp(null)) : Mono.empty();
        }

        String headerValue = extractHeaderValue(exchange);
        if (StringUtils.hasText(headerValue)) {
            if (!includePath) {
                return Mono.just(ApiKeyResolver.sanitizeRateLimitKey(headerValue, maxKeyLength));
            }
            String path = GatewayPathNormalizer.resolveNormalizedPath(exchange);
            if (normalizeApiPath) {
                path = ApiKeyResolver.normalizePathForRateLimit(path);
            }
            return Mono.just(ApiKeyResolver.sanitizeRateLimitKey(headerValue + ":" + path, maxKeyLength));
        }

        if (fallbackToIp) {
            return Mono.just(IpKeyResolver.resolveClientIp(exchange));
        }
        return Mono.empty();
    }

    @Nullable
    private String extractHeaderValue(ServerWebExchange exchange) {
        HttpHeaders headers = exchange.getRequest().getHeaders();
        if (headers == null || candidateHeaders.isEmpty()) {
            return null;
        }
        String verifiedSignAppId = exchange.getAttribute(GatewayConstants.ATTR_SIGN_APP_ID);
        for (String headerName : candidateHeaders) {
            // 若命中签名应用标识标头且验签阶段已产出权威应用 ID，则优先采信已验证身份
            if (StringUtils.hasText(verifiedSignAppId)
                    && (GatewayConstants.X_APP_ID.equalsIgnoreCase(headerName)
                    || GatewayConstants.X_SIGN_APP_ID.equalsIgnoreCase(headerName))) {
                return verifiedSignAppId.trim();
            }
            String value = headers.getFirst(headerName);
            if (StringUtils.hasText(value)) {
                return value.trim();
            }
        }
        return null;
    }

    private static List<String> normalizeCandidateHeaders(String headerName, List<String> fallbackHeaderNames) {
        Set<String> ordered = new LinkedHashSet<>();
        String primary = StringUtils.hasText(headerName) ? headerName.trim() : GatewayConstants.X_APP_KEY;
        ordered.add(primary);
        if (fallbackHeaderNames != null) {
            for (String candidate : fallbackHeaderNames) {
                if (StringUtils.hasText(candidate)) {
                    ordered.add(candidate.trim());
                }
            }
        }
        return List.copyOf(new ArrayList<>(ordered));
    }

    public List<String> getCandidateHeaders() {
        return candidateHeaders;
    }

    public boolean isIncludePath() {
        return includePath;
    }

    public boolean isFallbackToIp() {
        return fallbackToIp;
    }
}
