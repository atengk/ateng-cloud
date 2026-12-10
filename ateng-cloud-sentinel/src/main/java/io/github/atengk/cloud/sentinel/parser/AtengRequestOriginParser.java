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
import java.util.regex.Pattern;

/**
 * Sentinel 多维请求调用源解析器
 *
 * <p>微服务调用溯源与黑白名单授权防卫：
 * <ul>
 *     <li><b>可配自定义来源请求头列表（{@code origin-headers}）</b>：支持按声明顺序读取外部应用标识头（如 {@code X-App-Key}），
 *     提供 {@code BEFORE_INTERNAL}/{@code AFTER_INTERNAL} 顺位控制、可选来源前缀（全局或按头映射）及长度截断/非法字符清洗；
 *     未配置时 100% 保持既有四级优先级；</li>
 *     <li><b>微服务调用标头优先</b>：读取配置指定的微服务身份标头（默认 {@code X-Origin-Service}）；</li>
 *     <li><b>网关来源标头二次回溯</b>：读取网关注入的受信调用源标头（默认 {@code X-Gateway-Caller}）；</li>
 *     <li><b>可选多租户上下文回溯</b>：若启用租户回退，读取 {@link TenantContextHolder#getTenantId()} 并附加命名空间前缀；</li>
 *     <li><b>真实客户端 IP 兜底溯源</b>：若启用 IP 回退，解析 {@code X-Forwarded-For} / {@code X-Real-IP} 提取发起方真实 IP；</li>
 *     <li><b>保底默认源</b>：无任何来源特征时回退为配置的默认源（默认 {@code default}）。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-29
 */
public class AtengRequestOriginParser implements RequestOriginParser {

    private static final int DEFAULT_ORIGIN_MAX_LENGTH = 128;
    private static final Pattern DISALLOWED_ORIGIN_CHARS = Pattern.compile("[^a-zA-Z0-9._:@/-]+");

    private final AtengSentinelProperties properties;

    public AtengRequestOriginParser(AtengSentinelProperties properties) {
        this.properties = properties != null ? properties : new AtengSentinelProperties();
    }

    @Override
    public String parseOrigin(HttpServletRequest request) {
        OriginParserProperties parserProps = properties.getOriginParser();
        String defaultOrigin = parserProps.getDefaultOrigin();
        String fallbackOrigin = StringUtils.hasText(defaultOrigin) ? defaultOrigin.trim() : "default";

        if (request == null) {
            return resolveTenantFallbackOrDefault(fallbackOrigin);
        }

        boolean customBeforeInternal = parserProps.getOriginHeadersOrder() == null
                || parserProps.getOriginHeadersOrder() == OriginHeadersOrder.BEFORE_INTERNAL;

        // 0. 可配最高优先级：按顺序读取自定义外部来源请求头列表（默认空列表跳过，100% 向后兼容）
        if (customBeforeInternal) {
            String customOrigin = resolveCustomOriginHeaders(request, parserProps);
            if (customOrigin != null) {
                return customOrigin;
            }
        }

        // 1. 读取微服务出站注入的服务名标头 (默认 X-Origin-Service)
        String originHeader = parserProps.getOriginHeader();
        if (StringUtils.hasText(originHeader)) {
            String originService = request.getHeader(originHeader.trim());
            if (StringUtils.hasText(originService)) {
                return originService.trim();
            }
        }

        // 2. 读取网关注入的调用方标头 (默认 X-Gateway-Caller)
        String gatewayHeader = parserProps.getGatewayHeader();
        if (StringUtils.hasText(gatewayHeader)) {
            String gatewayCaller = request.getHeader(gatewayHeader.trim());
            if (StringUtils.hasText(gatewayCaller)) {
                return gatewayCaller.trim();
            }
        }

        // 2.5 可配次级优先级：位于内部标头之后、租户上下文与客户端 IP 之前
        if (!customBeforeInternal) {
            String customOrigin = resolveCustomOriginHeaders(request, parserProps);
            if (customOrigin != null) {
                return customOrigin;
            }
        }

        // 3. 可选多租户上下文溯源 (若启用租户回退)
        String tenantOrigin = resolveTenantOrigin();
        if (tenantOrigin != null) {
            return tenantOrigin;
        }

        // 4. 提取真实客户端 IP (若启用 IP 回退)
        if (parserProps.isEnableClientIpFallback()) {
            String clientIp = SentinelServletUtil.resolveClientIp(request);
            if (StringUtils.hasText(clientIp) && !"unknown".equalsIgnoreCase(clientIp)) {
                return clientIp;
            }
        }

        // 5. 兜底默认来源
        return fallbackOrigin;
    }

    private String resolveCustomOriginHeaders(HttpServletRequest request, OriginParserProperties parserProps) {
        List<String> originHeaders = parserProps.getOriginHeaders();
        if (originHeaders == null || originHeaders.isEmpty()) {
            return null;
        }
        int maxLength = parserProps.getOriginMaxLength() > 0
                ? parserProps.getOriginMaxLength()
                : DEFAULT_ORIGIN_MAX_LENGTH;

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
            String combined = prefix + sanitized;
            if (combined.length() > maxLength) {
                return combined.substring(0, maxLength);
            }
            return combined;
        }
        return null;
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

    private String resolveTenantFallbackOrDefault(String fallbackOrigin) {
        String tenantOrigin = resolveTenantOrigin();
        return tenantOrigin != null ? tenantOrigin : fallbackOrigin;
    }

    private String resolveTenantOrigin() {
        if (!properties.getOriginParser().isEnableTenantFallback()) {
            return null;
        }
        String tenantId = TenantContextHolder.getTenantId();
        if (!StringUtils.hasText(tenantId)) {
            return null;
        }
        String prefix = properties.getOriginParser().getTenantPrefix();
        String safePrefix = prefix != null ? prefix.trim() : "";
        return safePrefix + tenantId.trim();
    }
}
