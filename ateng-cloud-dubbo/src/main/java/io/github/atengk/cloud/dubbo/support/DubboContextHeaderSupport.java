package io.github.atengk.cloud.dubbo.support;

import org.slf4j.MDC;
import org.springframework.context.i18n.LocaleContext;
import org.springframework.context.i18n.LocaleContextHolder;
import org.springframework.lang.Nullable;
import org.springframework.util.PatternMatchUtils;
import org.springframework.util.StringUtils;

import java.util.List;
import java.util.Locale;

/**
 * Dubbo 上下文标头、安全字符集校验、W3C traceparent 解析、语种解析与接口通配匹配共享工具
 * <p>
 * 与 {@code ateng-cloud-feign} ({@code FeignContextHeaderSupport}) 及 {@code ateng-cloud-gateway} 保持 100% 一致的零信任边界防卫契约：
 * <ul>
 *     <li>拒绝 ASCII 控制字符（{@code <= 0x1F} 与 {@code 0x7F}，防 CRLF/NUL 头注入与日志注入）；</li>
 *     <li>过滤空白与忽略大小写的 {@code "null"} 脏字面量，并强制有界长度上限；</li>
 *     <li>入站 {@code X-Trace-Id} 64 字符白名单校验与严格 W3C {@code traceparent} 提取；</li>
 *     <li>入站 {@code X-Tenant-Id} 64 字符严格格式校验（首字符字母数字，禁止 {@code ..} 及尾点）；</li>
 *     <li>接口白名单通配匹配 Fail-Closed 防卫（未知或空接口名绝不误放行）。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public final class DubboContextHeaderSupport {

    /**
     * 合法入站 TraceId 最大长度上限（与 {@code TraceFilter} / {@code GatewayTraceFilter} / {@code FeignContextHeaderSupport} 对齐）
     */
    public static final int MAX_TRACE_ID_LENGTH = 64;

    /**
     * 合法入站 TenantId 最大长度上限（与 {@code GatewayTenantFilter} / {@code FeignContextHeaderSupport} 对齐）
     */
    public static final int MAX_TENANT_ID_LENGTH = 64;

    /**
     * 通用上下文附件值最大长度上限
     */
    public static final int MAX_HEADER_VALUE_LENGTH = 256;

    /**
     * 标准直接上游调用源服务名附件键（与 Feign / Sentinel 联动对齐）
     */
    public static final String ORIGIN_SERVICE = "X-Origin-Service";

    /**
     * 标准 W3C Trace Context 透传键
     */
    public static final String W3C_TRACEPARENT = "traceparent";

    private static final String ZERO_W3C_TRACE_ID = "00000000000000000000000000000000";
    private static final String ZERO_W3C_PARENT_ID = "0000000000000000";

    private DubboContextHeaderSupport() {
    }

    /**
     * 规范化上下文文本值，剔除 {@code null}、纯空白、控制字符（CR/LF/NUL）及字面量 {@code "null"}
     *
     * @param value 待规范化原始文本
     * @return 安全有效文本，非法或空值返回 {@code null}
     */
    @Nullable
    public static String normalize(@Nullable String value) {
        if (!StringUtils.hasText(value) || containsControlChars(value)) {
            return null;
        }
        String trimmed = value.trim();
        return "null".equalsIgnoreCase(trimmed) ? null : trimmed;
    }

    /**
     * 规范化上下文文本值并强制最大长度上限
     *
     * @param value     待规范化原始文本
     * @param maxLength 允许最大字符长度
     * @return 安全有效文本，超长或非法返回 {@code null}
     */
    @Nullable
    public static String normalizeBounded(@Nullable String value, int maxLength) {
        String normalized = normalize(value);
        if (normalized == null || (maxLength > 0 && normalized.length() > maxLength)) {
            return null;
        }
        return normalized;
    }

    /**
     * 检测文本是否包含 ASCII 控制字符（{@code <= 0x1F} 或 {@code 0x7F}）
     *
     * @param value 待检测文本
     * @return 含控制字符返回 {@code true}
     */
    public static boolean containsControlChars(@Nullable String value) {
        if (value == null) {
            return false;
        }
        for (int i = 0; i < value.length(); i++) {
            char ch = value.charAt(i);
            if (ch <= 0x1F || ch == 0x7F) {
                return true;
            }
        }
        return false;
    }

    /**
     * 校验入站链路追踪号是否符合安全契约（非空、长度 1~64 且仅含 {@code [a-zA-Z0-9\-_.:]}）
     *
     * @param traceId 待校验链路号
     * @return 合法返回 {@code true}
     */
    public static boolean isValidTraceId(@Nullable String traceId) {
        if (traceId == null || traceId.isEmpty() || traceId.length() > MAX_TRACE_ID_LENGTH) {
            return false;
        }
        if ("null".equalsIgnoreCase(traceId)) {
            return false;
        }
        for (int i = 0; i < traceId.length(); i++) {
            char ch = traceId.charAt(i);
            boolean allowed = isAsciiAlphaNumeric(ch)
                    || ch == '-'
                    || ch == '_'
                    || ch == '.'
                    || ch == ':';
            if (!allowed) {
                return false;
            }
        }
        return true;
    }

    /**
     * 从 W3C {@code traceparent} 标头严格提取安全有效的 32 位十六进制 TraceId
     * （规范：{@code <2hex-version(!=ff)>-<32hex-traceId(!=全0)>-<16hex-parentId(!=全0)>-<2hex-flags>}）
     *
     * @param traceparent W3C traceparent 原始值
     * @return 32 位十六进制 TraceId，非法返回 {@code null}
     */
    @Nullable
    public static String extractTraceIdFromTraceparent(@Nullable String traceparent) {
        if (!StringUtils.hasText(traceparent) || containsControlChars(traceparent)) {
            return null;
        }
        String[] parts = traceparent.trim().split("-");
        if (parts.length != 4) {
            return null;
        }
        String version = parts[0];
        String traceId = parts[1];
        String parentId = parts[2];
        String flags = parts[3];
        if (!isLowerHex(version, 2) || "ff".equals(version)) {
            return null;
        }
        if (!isLowerHex(traceId, 32) || ZERO_W3C_TRACE_ID.equals(traceId)) {
            return null;
        }
        if (!isLowerHex(parentId, 16) || ZERO_W3C_PARENT_ID.equals(parentId)) {
            return null;
        }
        if (!isLowerHex(flags, 2)) {
            return null;
        }
        return traceId;
    }

    /**
     * 校验入站多租户标识是否符合严格安全格式：
     * 首字符为 ASCII 字母或数字，后续仅允许 {@code [a-zA-Z0-9._-]}，总长 1~64，且禁止 {@code ..} 或尾部 {@code .}
     *
     * @param tenantId 待校验租户标识
     * @return 合法返回 {@code true}
     */
    public static boolean isValidTenantId(@Nullable String tenantId) {
        if (tenantId == null || tenantId.isEmpty() || tenantId.length() > MAX_TENANT_ID_LENGTH) {
            return false;
        }
        if ("null".equalsIgnoreCase(tenantId) || tenantId.contains("..") || tenantId.endsWith(".")) {
            return false;
        }
        if (!isAsciiAlphaNumeric(tenantId.charAt(0))) {
            return false;
        }
        for (int i = 1; i < tenantId.length(); i++) {
            char ch = tenantId.charAt(i);
            if (!isAsciiAlphaNumeric(ch) && ch != '.' && ch != '_' && ch != '-') {
                return false;
            }
        }
        return true;
    }

    /**
     * 提取当前线程 {@link LocaleContextHolder} 的合法 BCP-47 语种标签（排除 {@code und}）
     *
     * @return 有效语言标签，未绑定或无效返回 {@code null}
     */
    @Nullable
    public static String resolveCurrentLocaleTag() {
        LocaleContext localeContext = LocaleContextHolder.getLocaleContext();
        if (localeContext == null) {
            return null;
        }
        Locale locale = localeContext.getLocale();
        if (locale == null) {
            return null;
        }
        String tag = normalizeBounded(locale.toLanguageTag(), MAX_HEADER_VALUE_LENGTH);
        return (tag != null && !"und".equalsIgnoreCase(tag)) ? tag : null;
    }

    /**
     * 解析入站 {@code Accept-Language} 语种标签（兼容单值 BCP-47 与多权重 RFC 4647 列表）
     *
     * @param rawLocale 原始 Accept-Language 文本
     * @return 解析得到的合法 {@link Locale}，无效返回 {@code null}
     */
    @Nullable
    public static Locale parseLocale(@Nullable String rawLocale) {
        String clean = normalizeBounded(rawLocale, MAX_HEADER_VALUE_LENGTH);
        if (clean == null) {
            return null;
        }
        if (clean.contains(",") || clean.contains(";")) {
            try {
                List<Locale.LanguageRange> ranges = Locale.LanguageRange.parse(clean);
                for (Locale.LanguageRange range : ranges) {
                    String rangeTag = range.getRange();
                    if ("*".equals(rangeTag)) {
                        continue;
                    }
                    Locale candidate = Locale.forLanguageTag(rangeTag);
                    if (isValidResolvedLocale(candidate)) {
                        return candidate;
                    }
                }
            } catch (IllegalArgumentException ignored) {
                return null;
            }
            return null;
        }
        Locale candidate = Locale.forLanguageTag(clean);
        return isValidResolvedLocale(candidate) ? candidate : null;
    }

    /**
     * 按优先级顺序从 SLF4J MDC 提取首个合法规范化值
     *
     * @param keys 候选 MDC 键名序列
     * @return 首个有效值或 {@code null}
     */
    @Nullable
    public static String firstValidMdcValue(String... keys) {
        if (keys == null || keys.length == 0) {
            return null;
        }
        for (String key : keys) {
            if (!StringUtils.hasText(key)) {
                continue;
            }
            String value = normalize(MDC.get(key));
            if (value != null) {
                return value;
            }
        }
        return null;
    }

    /**
     * 基于 {@link PatternMatchUtils#simpleMatch(String, String)} 匹配接口全限定名通配规则（Fail-Closed：接口名为空一律返回 false）
     *
     * @param interfaceName 接口全限定名
     * @param patterns      精确或通配符模式列表（支持 {@code *}）
     * @return 命中任意非空模式返回 {@code true}
     */
    public static boolean matchesInterfacePattern(@Nullable String interfaceName, @Nullable List<String> patterns) {
        if (!StringUtils.hasText(interfaceName) || patterns == null || patterns.isEmpty()) {
            return false;
        }
        String trimmedInterface = interfaceName.trim();
        for (String pattern : patterns) {
            if (StringUtils.hasText(pattern) && PatternMatchUtils.simpleMatch(pattern.trim(), trimmedInterface)) {
                return true;
            }
        }
        return false;
    }

    private static boolean isValidResolvedLocale(@Nullable Locale locale) {
        return locale != null
                && StringUtils.hasText(locale.getLanguage())
                && !"und".equalsIgnoreCase(locale.getLanguage());
    }

    private static boolean isLowerHex(String value, int expectedLength) {
        if (value == null || value.length() != expectedLength) {
            return false;
        }
        for (int i = 0; i < expectedLength; i++) {
            char ch = value.charAt(i);
            boolean hex = (ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'f');
            if (!hex) {
                return false;
            }
        }
        return true;
    }

    private static boolean isAsciiAlphaNumeric(char ch) {
        return (ch >= 'a' && ch <= 'z')
                || (ch >= 'A' && ch <= 'Z')
                || (ch >= '0' && ch <= '9');
    }
}
