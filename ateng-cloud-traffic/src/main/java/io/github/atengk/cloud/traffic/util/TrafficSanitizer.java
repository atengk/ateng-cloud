package io.github.atengk.cloud.traffic.util;

import io.github.atengk.boot.core.util.CidrMatcher;
import io.github.atengk.cloud.traffic.constant.TrafficConstants;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.regex.Pattern;

/**
 * 流量染色安全消毒、格式校验、日志防注入与可信代理客户端 IP 解析工具
 *
 * <p>集中收敛 {@code ateng-cloud-traffic} 全域安全边界：
 * <ol>
 *     <li>严格约束流量染色标签字符集（{@code ^[A-Za-z0-9._-]{1,64}$}，排除 {@code "null"}）与泳道/规则元数据字符集；</li>
 *     <li>统一基线保留字（空、{@code default}、{@code baseline}、{@code none}）归一化语义；</li>
 *     <li>提供日志防 CRLF 注入清洗与常见敏感凭据掩码截断，杜绝外部可控输入污染日志或诊断端点；</li>
 *     <li>内置与 {@code ateng-cloud-gateway}/{@code ateng-cloud-sentinel} 完全对齐的双模可信代理 IP 解析（CIDR Fail-Closed 与跳数倒推），
 *     纯字节零 DNS 校验并剥离端口与 IPv6 Scope ID。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public final class TrafficSanitizer {

    /**
     * 合法流量染色标签正则（与网关 GatewayTrafficTagFilter 100% 对齐）
     */
    private static final Pattern VALID_TAG_PATTERN = Pattern.compile("^[A-Za-z0-9._-]{1,64}$");

    /**
     * 合法泳道名 / 命中规则标识正则
     */
    private static final Pattern VALID_METADATA_PATTERN = Pattern.compile("^[A-Za-z0-9._:/-]{1,128}$");

    /**
     * 合法 HTTP Header 名称（RFC 7230 token 子集）
     */
    private static final Pattern VALID_HEADER_NAME_PATTERN = Pattern.compile("^[A-Za-z0-9-]{1,64}$");

    /**
     * 合法 URL Query 参数名称
     */
    private static final Pattern VALID_PARAM_NAME_PATTERN = Pattern.compile("^[A-Za-z0-9._-]{1,64}$");

    /**
     * 敏感键值对凭据掩码正则（仅用于日志与异常错误摘要脱敏）
     */
    private static final Pattern SENSITIVE_KV_PATTERN = Pattern.compile(
            "(?i)(password|passwd|pwd|secret|secretKey|accessKey|token|authorization)\\s*([=:])\\s*([^\\s,;&'\"\\]\\}]+)");

    /**
     * URL 内嵌凭据掩码正则（如 http://user:pass@host）
     */
    private static final Pattern URL_USERINFO_PATTERN = Pattern.compile("(https?://)([^/@\\s]+):([^/@\\s]+)@");

    private TrafficSanitizer() {
    }

    // ==================== 1. 标签与元数据校验 ====================

    /**
     * 判断给定标签是否为基线保留字（空白、{@code default}、{@code baseline}、{@code none}，忽略大小写）
     *
     * @param tag 待判断流量标签
     * @return true 表示属于基线无染色语义
     */
    public static boolean isBaselineTag(@Nullable String tag) {
        if (!StringUtils.hasText(tag)) {
            return true;
        }
        String trimmed = tag.trim();
        return TrafficConstants.DEFAULT_TAG.equalsIgnoreCase(trimmed)
                || TrafficConstants.TAG_BASELINE.equalsIgnoreCase(trimmed)
                || TrafficConstants.TAG_NONE.equalsIgnoreCase(trimmed);
    }

    /**
     * 校验非基线流量染色标签是否满足安全字符集与长度边界（{@code ^[A-Za-z0-9._-]{1,64}$} 且非 {@code "null"}）
     *
     * @param tag 待校验标签
     * @return true 表示合法
     */
    public static boolean isValidTagFormat(@Nullable String tag) {
        if (!StringUtils.hasText(tag) || containsControlChar(tag)) {
            return false;
        }
        String trimmed = tag.trim();
        return !"null".equalsIgnoreCase(trimmed) && VALID_TAG_PATTERN.matcher(trimmed).matches();
    }

    /**
     * 规范化并校验泳道名或规则 ID 元数据（{@code ^[A-Za-z0-9._:/-]{1,128}$} 且非 {@code "null"}）
     *
     * @param raw 原始字符串
     * @return 合法时返回 trim 后的值，非法或空返回 null
     */
    @Nullable
    public static String sanitizeMetadataValue(@Nullable String raw) {
        if (!StringUtils.hasText(raw) || containsControlChar(raw)) {
            return null;
        }
        String trimmed = raw.trim();
        if ("null".equalsIgnoreCase(trimmed) || !VALID_METADATA_PATTERN.matcher(trimmed).matches()) {
            return null;
        }
        return trimmed;
    }

    /**
     * 校验 HTTP Header 名称是否为合法安全 token
     *
     * @param headerName 标头名称
     * @return true 表示合法
     */
    public static boolean isValidHeaderName(@Nullable String headerName) {
        if (!StringUtils.hasText(headerName) || containsControlChar(headerName)) {
            return false;
        }
        return VALID_HEADER_NAME_PATTERN.matcher(headerName.trim()).matches();
    }

    /**
     * 校验 URL Query 参数名称是否为合法安全标识
     *
     * @param paramName 参数名称
     * @return true 表示合法
     */
    public static boolean isValidParamName(@Nullable String paramName) {
        if (!StringUtils.hasText(paramName) || containsControlChar(paramName)) {
            return false;
        }
        return VALID_PARAM_NAME_PATTERN.matcher(paramName.trim()).matches();
    }

    /**
     * 判断出站流量标签标头值是否纯净（非空、非 {@code "null"} 且无控制字符）
     *
     * @param raw 原始标头值
     * @return true 表示纯净可保留
     */
    public static boolean isCleanOutboundTagHeaderValue(@Nullable String raw) {
        return raw != null
                && StringUtils.hasText(raw)
                && !"null".equalsIgnoreCase(raw.trim())
                && !containsControlChar(raw);
    }

    /**
     * 清洗出站标头值集合（供 RestTemplate / RestClient / Feign / WebClient 统一复用）
     *
     * @param values       原始标头值集合
     * @param metadataMode true 表示按泳道/规则元数据正则 {@code ^[A-Za-z0-9._:/-]{1,128}$} 严格校验；
     *                     false 表示按出站标签纯净性校验
     * @return 清洗后的合法值列表（与原集合一致且全合法时返回 {@code null} 表示无需改写；否则返回清洗后的新列表，可能为空）
     */
    @Nullable
    public static List<String> sanitizeOutboundHeaderValues(@Nullable Collection<String> values, boolean metadataMode) {
        if (values == null || values.isEmpty()) {
            return null;
        }
        List<String> valid = new ArrayList<>(values.size());
        boolean dirty = false;
        for (String val : values) {
            if (metadataMode) {
                String clean = sanitizeMetadataValue(val);
                if (clean != null) {
                    valid.add(clean);
                    if (!clean.equals(val)) {
                        dirty = true;
                    }
                } else {
                    dirty = true;
                }
            } else {
                if (isCleanOutboundTagHeaderValue(val)) {
                    String trimmed = val.trim();
                    valid.add(trimmed);
                    if (!trimmed.equals(val)) {
                        dirty = true;
                    }
                } else {
                    dirty = true;
                }
            }
        }
        return dirty ? valid : null;
    }

    /**
     * 判断字符串是否包含 ASCII 控制字符（含 CR/LF/NUL/DEL）
     *
     * @param text 待检测文本
     * @return true 表示包含控制字符
     */
    public static boolean containsControlChar(@Nullable String text) {
        if (text == null) {
            return false;
        }
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (c < 0x20 || c == 0x7F) {
                return true;
            }
        }
        return false;
    }

    // ==================== 2. 日志防注入与诊断脱敏 ====================

    /**
     * 清洗外部可控字符串用于日志与诊断摘要输出：剔除/替换控制字符防 CRLF 注入，并按上限截断
     *
     * @param raw       原始文本
     * @param maxLength 最大保留长度（<= 0 时按 128 处理）
     * @return 安全可打印文本；入参为 null 时返回空字符串
     */
    public static String sanitizeForLog(@Nullable String raw, int maxLength) {
        if (raw == null) {
            return "";
        }
        int limit = maxLength > 0 ? maxLength : 128;
        StringBuilder sb = new StringBuilder(Math.min(raw.length(), limit + 3));
        int count = 0;
        for (int i = 0; i < raw.length(); i++) {
            char c = raw.charAt(i);
            if (c == '\r' || c == '\n' || c == '\t') {
                sb.append(' ');
            } else if (c < 0x20 || c == 0x7F) {
                continue;
            } else {
                sb.append(c);
            }
            count++;
            if (count >= limit) {
                if (i + 1 < raw.length()) {
                    sb.append("...");
                }
                break;
            }
        }
        return sb.toString();
    }

    /**
     * 对错误摘要或配置异常文本执行敏感凭据脱敏与防 CRLF 截断
     *
     * @param raw       原始文本
     * @param maxLength 最大保留长度
     * @return 脱敏并截断后的安全文本
     */
    public static String maskSensitiveText(@Nullable String raw, int maxLength) {
        if (!StringUtils.hasText(raw)) {
            return "";
        }
        String masked = URL_USERINFO_PATTERN.matcher(raw).replaceAll("$1***:***@");
        masked = SENSITIVE_KV_PATTERN.matcher(masked).replaceAll("$1$2***");
        return sanitizeForLog(masked, maxLength);
    }

    // ==================== 3. 可信代理防伪造客户端 IP 解析 ====================

    /**
     * 结合可信代理 CIDR 白名单与可信代理跳数安全解析客户端真实 IP（对齐网关与 Sentinel 防 XFF 欺诈契约）
     *
     * <ol>
     *     <li>当 {@code trustedProxyCidrs} 非空时进入 <b>CIDR Fail-Closed 模式</b>：仅当物理对端 {@code remoteAddr}
     *     命中白名单网段时才读取代理头，并自右向左剥离属于可信代理网段的跳；否则直接返回物理对端 IP；</li>
     *     <li>当 {@code trustedProxyCidrs} 为空时进入 <b>跳数倒推模式</b>：{@code trustedProxyCount <= 0} 时不信任任何代理头，
     *     直接返回物理对端 IP；否则从有效代理链最右端倒推 {@code trustedProxyCount} 跳；</li>
     *     <li>所有候选 IP 强制剥离端口与 IPv6 Scope ID，并经 {@link CidrMatcher} 纯字节零 DNS 校验。</li>
     * </ol>
     *
     * @param remoteAddr        底层物理连接对端 IP
     * @param forwardedHeaders  全部 {@code X-Forwarded-For} / {@code X-Original-Forwarded-For} 标头值集合（按顺序）
     * @param xRealIp           {@code X-Real-IP} 标头值
     * @param trustedProxyCidrs 可信代理 CIDR/IP 白名单（可为空）
     * @param trustedProxyCount 前置可信代理跳数（未配 CIDR 时生效，<= 0 表示直连不信任代理头）
     * @return 规范化客户端真实 IP；无法解析时返回 null
     */
    @Nullable
    public static String resolveClientIp(@Nullable String remoteAddr,
                                         @Nullable Collection<String> forwardedHeaders,
                                         @Nullable String xRealIp,
                                         @Nullable Collection<String> trustedProxyCidrs,
                                         int trustedProxyCount) {
        String directRemoteIp = extractValidIpCandidate(remoteAddr);

        // 1. 可信代理 CIDR 白名单模式（Fail-Closed）
        if (hasValidEntries(trustedProxyCidrs)) {
            if (directRemoteIp == null || !CidrMatcher.matchesAny(directRemoteIp, trustedProxyCidrs)) {
                return directRemoteIp;
            }
            List<String> xffHops = parseValidForwardedHops(forwardedHeaders);
            if (!xffHops.isEmpty()) {
                for (int i = xffHops.size() - 1; i >= 0; i--) {
                    String candidate = xffHops.get(i);
                    if (!CidrMatcher.matchesAny(candidate, trustedProxyCidrs)) {
                        return candidate;
                    }
                }
                return xffHops.get(0);
            }
            String realIp = extractValidIpCandidate(xRealIp);
            return realIp != null ? realIp : directRemoteIp;
        }

        // 2. 跳数倒推模式（<= 0 时不信任任何代理头，杜绝公网伪造 XFF）
        if (trustedProxyCount <= 0) {
            return directRemoteIp;
        }

        List<String> xffHops = parseValidForwardedHops(forwardedHeaders);
        if (!xffHops.isEmpty()) {
            int targetIndex = Math.max(0, xffHops.size() - trustedProxyCount);
            return xffHops.get(targetIndex);
        }

        String realIp = extractValidIpCandidate(xRealIp);
        return realIp != null ? realIp : directRemoteIp;
    }

    /**
     * 清洗并校验单个 IP 字面量（剥离合法数字端口、IPv6 中括号与 Scope ID，纯字节零 DNS 校验）
     *
     * @param raw 原始 IP 字符串
     * @return 规范化纯 IP；非法时返回 null
     */
    @Nullable
    public static String extractValidIpCandidate(@Nullable String raw) {
        if (!StringUtils.hasText(raw)) {
            return null;
        }
        String trimmed = raw.trim();
        if ("unknown".equalsIgnoreCase(trimmed) || containsControlChar(trimmed)) {
            return null;
        }
        String stripped = stripPortStrictly(trimmed);
        if (!StringUtils.hasText(stripped)) {
            return null;
        }
        int scopeIdx = stripped.indexOf('%');
        if (scopeIdx >= 0) {
            stripped = stripped.substring(0, scopeIdx).trim();
        }
        if (!StringUtils.hasText(stripped) || stripped.indexOf('/') >= 0) {
            return null;
        }
        return CidrMatcher.matches(stripped, stripped) ? stripped : null;
    }

    /**
     * 校验给定字符串是否为合法的单个 IP 或 CIDR 网段（纯字节零 DNS，兼容 IPv4 与 IPv6）
     *
     * @param cidrOrIp IP 或 CIDR 字符串（如 {@code 10.0.0.0/8}、{@code 192.168.1.1}、{@code fe80::/10}）
     * @return true 表示格式与掩码前缀均合法
     */
    public static boolean isValidCidrOrIp(@Nullable String cidrOrIp) {
        if (!StringUtils.hasText(cidrOrIp) || containsControlChar(cidrOrIp)) {
            return false;
        }
        String rule = cidrOrIp.trim();
        int slashIdx = rule.indexOf('/');
        if (slashIdx < 0) {
            return extractValidIpCandidate(rule) != null;
        }
        if (rule.indexOf('/', slashIdx + 1) >= 0) {
            return false;
        }
        String baseIp = rule.substring(0, slashIdx).trim();
        String prefixPart = rule.substring(slashIdx + 1).trim();
        String validBaseIp = extractValidIpCandidate(baseIp);
        if (validBaseIp == null || prefixPart.isEmpty()) {
            return false;
        }
        int prefixLength;
        try {
            prefixLength = Integer.parseInt(prefixPart);
        } catch (NumberFormatException ex) {
            return false;
        }
        boolean isIpv6 = validBaseIp.indexOf(':') >= 0;
        int maxPrefix = isIpv6 ? 128 : 32;
        if (prefixLength < 0 || prefixLength > maxPrefix) {
            return false;
        }
        return CidrMatcher.matches(validBaseIp, rule);
    }

    private static List<String> parseValidForwardedHops(@Nullable Collection<String> forwardedHeaders) {
        List<String> hops = new ArrayList<>();
        if (forwardedHeaders == null || forwardedHeaders.isEmpty()) {
            return hops;
        }
        for (String headerValue : forwardedHeaders) {
            if (!StringUtils.hasText(headerValue)) {
                continue;
            }
            int start = 0;
            int len = headerValue.length();
            while (start <= len) {
                int comma = headerValue.indexOf(',', start);
                String segment = comma >= 0 ? headerValue.substring(start, comma) : headerValue.substring(start);
                String valid = extractValidIpCandidate(segment);
                if (valid != null) {
                    hops.add(valid);
                }
                if (comma < 0) {
                    break;
                }
                start = comma + 1;
            }
        }
        return hops;
    }

    private static String stripPortStrictly(String ip) {
        if (ip.startsWith("[")) {
            int closeBracket = ip.indexOf(']');
            if (closeBracket > 1) {
                if (closeBracket == ip.length() - 1) {
                    return ip.substring(1, closeBracket);
                }
                if (ip.charAt(closeBracket + 1) == ':' && isNumericPort(ip.substring(closeBracket + 2))) {
                    return ip.substring(1, closeBracket);
                }
            }
            return ip;
        }
        int colonIndex = ip.indexOf(':');
        if (colonIndex > 0 && ip.indexOf(':', colonIndex + 1) < 0 && ip.contains(".")) {
            String portPart = ip.substring(colonIndex + 1);
            if (isNumericPort(portPart)) {
                return ip.substring(0, colonIndex);
            }
        }
        return ip;
    }

    private static boolean isNumericPort(String portPart) {
        if (portPart == null || portPart.isEmpty() || portPart.length() > 5) {
            return false;
        }
        int val = 0;
        for (int i = 0; i < portPart.length(); i++) {
            char c = portPart.charAt(i);
            if (c < '0' || c > '9') {
                return false;
            }
            val = val * 10 + (c - '0');
        }
        return val >= 1 && val <= 65535;
    }

    private static boolean hasValidEntries(@Nullable Collection<String> items) {
        if (items == null || items.isEmpty()) {
            return false;
        }
        for (String item : items) {
            if (StringUtils.hasText(item)) {
                return true;
            }
        }
        return false;
    }
}
