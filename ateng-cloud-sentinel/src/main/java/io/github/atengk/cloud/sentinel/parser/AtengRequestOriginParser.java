package io.github.atengk.cloud.sentinel.parser;

import com.alibaba.csp.sentinel.adapter.spring.webmvc_v6x.callback.RequestOriginParser;
import io.github.atengk.boot.core.context.TenantContextHolder;
import io.github.atengk.cloud.sentinel.properties.AtengSentinelProperties;
import io.github.atengk.cloud.sentinel.properties.AtengSentinelProperties.OriginParserProperties;
import io.github.atengk.cloud.sentinel.properties.AtengSentinelProperties.OriginParserProperties.OriginHeadersOrder;
import io.github.atengk.cloud.sentinel.util.SentinelServletUtil;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.util.StringUtils;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.ReentrantLock;
import java.util.regex.Pattern;

/**
 * Sentinel 多维请求调用源解析器（含可信代理防伪造与来源基数 OOM 守卫）
 *
 * <p>微服务调用溯源与黑白名单授权防卫（Trusted Origin Cardinality Guard）：
 * <ul>
 *     <li><b>全渠道字符清洗与长度封顶</b>：对自定义来源头、{@code X-Origin-Service}、{@code X-Gateway-Caller}、
 *     租户上下文与客户端 IP 等所有来源渠道统一剔除非白名单字符并按 {@code origin-max-length}（默认 128）截断；</li>
 *     <li><b>可信代理防伪造 IP 回退</b>：依托 {@link SentinelServletUtil#resolveClientIp(HttpServletRequest, java.util.Collection, int)}
 *     结合 CIDR 白名单 / 自右向左跳数剥离提取权威客户端 IP，封堵左侧 XFF 欺诈；</li>
 *     <li><b>来源基数上限防 OOM 守卫</b>：追踪已放行的不同来源集合，当达到 {@code max-distinct-origins}（默认 256）上限时，
 *     新出现的高基数来源统一归并至固定溢出桶 {@code overflow-origin}（默认 {@code "__overflow__"}），彻底阻断 Sentinel
 *     {@code ClusterNode.originCountMap} 无界膨胀与锁风暴。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-29
 */
public class AtengRequestOriginParser implements RequestOriginParser, OriginCardinalityStats {

    private static final int DEFAULT_ORIGIN_MAX_LENGTH = 128;
    private static final String DEFAULT_OVERFLOW_ORIGIN = "__overflow__";
    private static final Pattern DISALLOWED_ORIGIN_CHARS = Pattern.compile("[^a-zA-Z0-9._:@/-]+");

    private final AtengSentinelProperties properties;
    private final Set<String> trackedOrigins = ConcurrentHashMap.newKeySet();
    private final ReentrantLock cardinalityLock = new ReentrantLock();
    private final LongAdder overflowCount = new LongAdder();

    public AtengRequestOriginParser(AtengSentinelProperties properties) {
        this.properties = properties != null ? properties : new AtengSentinelProperties();
    }

    @Override
    public String parseOrigin(HttpServletRequest request) {
        OriginParserProperties parserProps = properties.getOriginParser();
        int maxLength = resolveMaxLength(parserProps);
        String fallbackOrigin = sanitizeAndTruncate(parserProps.getDefaultOrigin(), maxLength);
        if (!StringUtils.hasText(fallbackOrigin)) {
            fallbackOrigin = "default";
        }

        String resolved = resolveRawOrigin(request, parserProps, fallbackOrigin, maxLength);
        return applyCardinalityGuard(resolved, fallbackOrigin, parserProps, maxLength);
    }

    private String resolveRawOrigin(
            HttpServletRequest request,
            OriginParserProperties parserProps,
            String fallbackOrigin,
            int maxLength) {
        if (request == null) {
            String tenantOrigin = resolveTenantOrigin(parserProps, maxLength);
            return tenantOrigin != null ? tenantOrigin : fallbackOrigin;
        }

        boolean customBeforeInternal = parserProps.getOriginHeadersOrder() == null
                || parserProps.getOriginHeadersOrder() == OriginHeadersOrder.BEFORE_INTERNAL;

        // 0. 可配最高优先级：按顺序读取自定义外部来源请求头列表（默认空列表跳过，100% 向后兼容）
        if (customBeforeInternal) {
            String customOrigin = resolveCustomOriginHeaders(request, parserProps, maxLength);
            if (customOrigin != null) {
                return customOrigin;
            }
        }

        // 1. 读取微服务出站注入的服务名标头 (默认 X-Origin-Service，全渠道统一清洗与截断)
        String originService = resolveSanitizedHeader(request, parserProps.getOriginHeader(), maxLength);
        if (originService != null) {
            return originService;
        }

        // 2. 读取网关注入的调用方标头 (默认 X-Gateway-Caller，全渠道统一清洗与截断)
        String gatewayCaller = resolveSanitizedHeader(request, parserProps.getGatewayHeader(), maxLength);
        if (gatewayCaller != null) {
            return gatewayCaller;
        }

        // 2.5 可配次级优先级：位于内部标头之后、租户上下文与客户端 IP 之前
        if (!customBeforeInternal) {
            String customOrigin = resolveCustomOriginHeaders(request, parserProps, maxLength);
            if (customOrigin != null) {
                return customOrigin;
            }
        }

        // 3. 可选多租户上下文溯源 (若启用租户回退，统一清洗与截断)
        String tenantOrigin = resolveTenantOrigin(parserProps, maxLength);
        if (tenantOrigin != null) {
            return tenantOrigin;
        }

        // 4. 提取可信代理防伪造客户端 IP (若启用 IP 回退)
        if (parserProps.isEnableClientIpFallback()) {
            String clientIp = SentinelServletUtil.resolveClientIp(
                    request, parserProps.getTrustedProxyCidrs(), parserProps.getTrustedProxyCount());
            if (StringUtils.hasText(clientIp) && !"unknown".equalsIgnoreCase(clientIp)) {
                String safeIp = sanitizeAndTruncate(clientIp, maxLength);
                if (safeIp != null) {
                    return safeIp;
                }
            }
        }

        // 5. 兜底默认来源
        return fallbackOrigin;
    }

    /**
     * 对解析后的来源执行有界基数守卫：热路径命中已追踪集合无锁 O(1) 返回；
     * 仅新来源写入时通过轻量 {@link ReentrantLock} 原子校验上限，超限归并至固定溢出桶防 OOM。
     */
    private String applyCardinalityGuard(
            String candidate,
            String fallbackOrigin,
            OriginParserProperties parserProps,
            int maxLength) {
        int limit = parserProps.getMaxDistinctOrigins();
        if (limit <= 0 || !StringUtils.hasText(candidate)) {
            return candidate;
        }
        String overflowOrigin = resolveOverflowOrigin(parserProps, maxLength);
        if (candidate.equals(fallbackOrigin) || candidate.equals(overflowOrigin)) {
            return candidate;
        }
        if (trackedOrigins.contains(candidate)) {
            return candidate;
        }
        cardinalityLock.lock();
        try {
            if (trackedOrigins.contains(candidate)) {
                return candidate;
            }
            if (trackedOrigins.size() < limit) {
                trackedOrigins.add(candidate);
                return candidate;
            }
        } finally {
            if (cardinalityLock.isHeldByCurrentThread()) {
                cardinalityLock.unlock();
            }
        }
        overflowCount.increment();
        return overflowOrigin;
    }

    /**
     * 获取当前已被放行追踪的不同来源（origin）基数
     *
     * @return 当前追踪的不同来源数量
     */
    public int getTrackedOriginCount() {
        return trackedOrigins.size();
    }

    /**
     * 获取当前配置的来源基数上限（0 表示未限制）
     *
     * @return 配置的最大不同来源数量
     */
    public int getMaxDistinctOrigins() {
        return Math.max(0, properties.getOriginParser().getMaxDistinctOrigins());
    }

    /**
     * 获取累计因超出基数上限被归并到溢出桶的次数
     *
     * @return 溢出归并总次数
     */
    public long getOverflowCount() {
        return overflowCount.sum();
    }

    /**
     * 重置已追踪来源集合与溢出计数（用于运维清理或单元测试隔离）
     */
    public void resetTrackedOrigins() {
        cardinalityLock.lock();
        try {
            trackedOrigins.clear();
            overflowCount.reset();
        } finally {
            if (cardinalityLock.isHeldByCurrentThread()) {
                cardinalityLock.unlock();
            }
        }
    }

    private String resolveSanitizedHeader(HttpServletRequest request, String headerName, int maxLength) {
        if (!StringUtils.hasText(headerName)) {
            return null;
        }
        String rawValue = request.getHeader(headerName.trim());
        return sanitizeAndTruncate(rawValue, maxLength);
    }

    private String resolveCustomOriginHeaders(
            HttpServletRequest request,
            OriginParserProperties parserProps,
            int maxLength) {
        List<String> originHeaders = parserProps.getOriginHeaders();
        if (originHeaders == null || originHeaders.isEmpty()) {
            return null;
        }
        for (String headerName : originHeaders) {
            if (!StringUtils.hasText(headerName)) {
                continue;
            }
            String trimmedHeader = headerName.trim();
            String rawValue = request.getHeader(trimmedHeader);
            String sanitized = sanitizeOriginValue(rawValue);
            if (!StringUtils.hasText(sanitized)) {
                continue;
            }
            String prefix = resolveHeaderPrefix(trimmedHeader, parserProps);
            String safePrefix = sanitizeOriginValue(prefix);
            String combined = (safePrefix != null ? safePrefix : "") + sanitized;
            return truncate(combined, maxLength);
        }
        return null;
    }

    private String resolveTenantOrigin(OriginParserProperties parserProps, int maxLength) {
        if (!parserProps.isEnableTenantFallback()) {
            return null;
        }
        String tenantId = TenantContextHolder.getTenantId();
        String safeTenant = sanitizeOriginValue(tenantId);
        if (!StringUtils.hasText(safeTenant)) {
            return null;
        }
        String safePrefix = sanitizeOriginValue(parserProps.getTenantPrefix());
        String combined = (safePrefix != null ? safePrefix : "") + safeTenant;
        return truncate(combined, maxLength);
    }

    private static String resolveOverflowOrigin(OriginParserProperties parserProps, int maxLength) {
        String safe = sanitizeAndTruncate(parserProps.getOverflowOrigin(), maxLength);
        return StringUtils.hasText(safe) ? safe : DEFAULT_OVERFLOW_ORIGIN;
    }

    private static int resolveMaxLength(OriginParserProperties parserProps) {
        int configured = parserProps.getOriginMaxLength();
        return configured > 0 ? configured : DEFAULT_ORIGIN_MAX_LENGTH;
    }

    private static String sanitizeAndTruncate(String rawValue, int maxLength) {
        String cleaned = sanitizeOriginValue(rawValue);
        return cleaned != null ? truncate(cleaned, maxLength) : null;
    }

    private static String truncate(String value, int maxLength) {
        if (value == null || value.length() <= maxLength) {
            return value;
        }
        return value.substring(0, maxLength);
    }

    private static String sanitizeOriginValue(String rawValue) {
        if (!StringUtils.hasText(rawValue)) {
            return null;
        }
        String trimmed = rawValue.trim();
        String cleaned = DISALLOWED_ORIGIN_CHARS.matcher(trimmed).replaceAll("");
        return StringUtils.hasText(cleaned) ? cleaned : null;
    }

    private static String resolveHeaderPrefix(String headerName, OriginParserProperties parserProps) {
        Map<String, String> prefixMap = parserProps.getOriginHeaderPrefixes();
        if (prefixMap != null && !prefixMap.isEmpty()) {
            if (prefixMap.containsKey(headerName)) {
                String value = prefixMap.get(headerName);
                return value != null ? value.trim() : "";
            }
            for (Map.Entry<String, String> entry : prefixMap.entrySet()) {
                if (entry.getKey() != null && entry.getKey().trim().equalsIgnoreCase(headerName)) {
                    String value = entry.getValue();
                    return value != null ? value.trim() : "";
                }
            }
        }
        String globalPrefix = parserProps.getOriginHeaderPrefix();
        return globalPrefix != null ? globalPrefix.trim() : "";
    }
}
