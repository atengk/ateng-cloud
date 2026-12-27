package io.github.atengk.cloud.feign.support;

import org.slf4j.MDC;
import org.springframework.context.i18n.LocaleContext;
import org.springframework.context.i18n.LocaleContextHolder;
import org.springframework.util.StringUtils;

import java.util.List;
import java.util.Locale;

/**
 * Feign 上下文标头、安全字符校验与语种解析共享辅助工具
 * <p>
 * 统一收敛空值、纯空白、{@code "null"} 脏字面量、CR/LF 控制字符拦截、长度边界、
 * {@code X-Trace-Id} / W3C {@code traceparent} 合法性校验、{@code X-Tenant-Id} 格式防卫以及
 * {@code Accept-Language} 语种解析逻辑，确保出站拦截器、入站过滤器与跨模块桥接器语义 100% 一致。
 * </p>
 *
 * @author Ateng
 * @since 2026-11-12
 */
public final class FeignContextHeaderSupport {

    /**
     * 合法入站 TraceId 最大长度上限（与 {@code ateng-boot-web} {@code TraceFilter} 及 {@code GatewayTraceFilter} 严格对齐）
     */
    public static final int MAX_TRACE_ID_LENGTH = 64;

    /**
     * 合法入站 TenantId 最大长度上限（与 {@code GatewayTenantFilter} 严格对齐）
     */
    public static final int MAX_TENANT_ID_LENGTH = 64;

    /**
     * 通用上下文标头值最大长度上限（对齐 {@code MessageContextPropagator.MAX_HEADER_VALUE_LENGTH}）
     */
    public static final int MAX_HEADER_VALUE_LENGTH = 256;

    /**
     * W3C traceparent 全零无效 TraceId 占位符
     */
    private static final String ZERO_W3C_TRACE_ID = "00000000000000000000000000000000";

    private FeignContextHeaderSupport() {
    }

    /**
     * 规范化上下文文本值，剔除 {@code null}、纯空白字符、控制字符（CR/LF/NUL 等）以及忽略大小写的 {@code "null"} 脏字面量
     *
     * @param value 待规范化的原始文本
     * @return 去除首尾空白后的有效文本，非法或空值返回 {@code null}
     */
    public static String normalize(String value) {
        if (!StringUtils.hasText(value) || containsControlChars(value)) {
            return null;
        }
        String trimmed = value.trim();
        return "null".equalsIgnoreCase(trimmed) ? null : trimmed;
    }

    /**
     * 规范化上下文文本值并校验最大长度上限（拒绝控制字符、{@code "null"} 脏字面量及超长文本）
     *
     * @param value     待规范化的原始文本
     * @param maxLength 最大允许字符长度
     * @return 规范化后的安全文本，超长或非法返回 {@code null}
     */
    public static String normalizeBounded(String value, int maxLength) {
        String normalized = normalize(value);
        if (normalized == null || (maxLength > 0 && normalized.length() > maxLength)) {
            return null;
        }
        return normalized;
    }

    /**
     * 检测文本是否包含 ASCII 控制字符（{@code <= 0x1F} 或 {@code 0x7F}，含 {@code \r}、{@code \n}、{@code \0}），防范 HTTP 头注入与日志注入
     *
     * @param value 待检测文本
     * @return true 表示包含危险控制字符
     */
    public static boolean containsControlChars(String value) {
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
     * 校验入站链路追踪号是否符合安全契约（非空、长度不超过 64 且仅含 {@code [a-zA-Z0-9\-_.:]}）
     *
     * @param traceId 待校验的链路追踪标识
     * @return 合法返回 {@code true}，否则返回 {@code false}
     */
    public static boolean isValidTraceId(String traceId) {
        if (traceId == null || traceId.isEmpty() || traceId.length() > MAX_TRACE_ID_LENGTH) {
            return false;
        }
        if ("null".equalsIgnoreCase(traceId)) {
            return false;
        }
        for (int i = 0; i < traceId.length(); i++) {
            char ch = traceId.charAt(i);
            boolean allowed = (ch >= 'a' && ch <= 'z')
                    || (ch >= 'A' && ch <= 'Z')
                    || (ch >= '0' && ch <= '9')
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
     * （遵循 W3C Trace Context 规范：{@code <2hex-version(!=ff)>-<32hex-traceId(!=全0)>-<16hex-parentId(!=全0)>-<2hex-flags>}）
     *
     * @param traceparent W3C traceparent 原始值
     * @return 有效 32 位十六进制 TraceId 或 {@code null}
     */
    public static String extractTraceIdFromTraceparent(String traceparent) {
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
        if (!isLowerHex(parentId, 16) || "0000000000000000".equals(parentId)) {
            return null;
        }
        if (!isLowerHex(flags, 2)) {
            return null;
        }
        return traceId;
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

    /**
     * 校验入站多租户标识是否符合严格安全格式（对齐 {@code GatewayTenantFilter}：
     * 首字符为字母或数字，后续仅允许 {@code [a-zA-Z0-9._-]}，总长 1~64，且禁止包含 {@code ..} 或以 {@code .} 结尾）
     *
     * @param tenantId 待校验的租户标识
     * @return 合法返回 {@code true}，否则返回 {@code false}
     */
    public static boolean isValidTenantId(String tenantId) {
        if (tenantId == null || tenantId.isEmpty() || tenantId.length() > MAX_TENANT_ID_LENGTH) {
            return false;
        }
        if ("null".equalsIgnoreCase(tenantId) || tenantId.contains("..") || tenantId.endsWith(".")) {
            return false;
        }
        char first = tenantId.charAt(0);
        if (!isAsciiAlphaNumeric(first)) {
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

    private static boolean isAsciiAlphaNumeric(char ch) {
        return (ch >= 'a' && ch <= 'z')
                || (ch >= 'A' && ch <= 'Z')
                || (ch >= '0' && ch <= '9');
    }

    /**
     * 提取当前线程 {@link LocaleContextHolder} 的 BCP-47 语种标签（如 {@code zh-CN}、{@code en-US}）
     *
     * @return 合法语言标签，未显式绑定或无效（如 {@code und}）返回 {@code null}
     */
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
     * 解析入站 {@code Accept-Language} 标头值（支持单值 BCP-47 标签与 RFC 4647 多语种权重列表）
     *
     * @param rawLocale 原始 Accept-Language 请求头值
     * @return 首个合法解析的 {@link Locale}，无效或缺失返回 {@code null}
     */
    public static Locale parseLocale(String rawLocale) {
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

    private static boolean isValidResolvedLocale(Locale locale) {
        return locale != null
                && StringUtils.hasText(locale.getLanguage())
                && !"und".equalsIgnoreCase(locale.getLanguage());
    }

    /**
     * 按候选键优先级顺序读取并规范化 SLF4J MDC 中的首个有效值
     *
     * @param keys 候选 MDC 键名序列
     * @return 首个有效规范化值，全为空或非法时返回 {@code null}
     */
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
}
