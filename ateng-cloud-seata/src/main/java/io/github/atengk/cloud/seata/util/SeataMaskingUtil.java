package io.github.atengk.cloud.seata.util;

import org.springframework.lang.Nullable;

import java.util.regex.Pattern;

/**
 * Seata 日志、凭据与诊断摘要安全脱敏工具类
 * <p>
 * 负责清洗控制字符（防 CRLF 日志注入）、有界截断长错误文本，以及对 JDBC URL / 异常堆栈中的
 * 用户名密码或敏感查询参数执行确定性掩码脱敏，确保日志与 Actuator 诊断端点零凭据泄露。
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public final class SeataMaskingUtil {

    private static final int DEFAULT_MAX_LOG_LENGTH = 512;

    /**
     * 匹配 URL 用户凭据片段（如 scheme://user:pass@host）
     */
    private static final Pattern USERINFO_PATTERN = Pattern.compile("(://[^/@\\s:]+:)[^/@\\s]+(@)");

    /**
     * 匹配敏感查询/键值参数（password / passwd / pwd / secret / token / accessKey / secretKey）
     */
    private static final Pattern SENSITIVE_KV_PATTERN = Pattern.compile(
            "(?i)(\\b(?:password|passwd|pwd|secret|secretKey|accessKey|token)\\b\\s*[=:]\\s*)([^&;,\\s\"'\\]\\}]+)");

    private SeataMaskingUtil() {
    }

    /**
     * 清洗字符串中的换行、回车与控制字符并按最大长度安全截断
     *
     * @param raw       原始文本
     * @param maxLength 最大保留字符数（<= 0 时使用默认 512）
     * @return 清洗后的单行文本，入参为 null 时返回 null
     */
    @Nullable
    public static String sanitizeForLog(@Nullable String raw, int maxLength) {
        if (raw == null) {
            return null;
        }
        int limit = maxLength > 0 ? maxLength : DEFAULT_MAX_LOG_LENGTH;
        StringBuilder sb = new StringBuilder(Math.min(raw.length(), limit));
        for (int i = 0; i < raw.length() && sb.length() < limit; i++) {
            char c = raw.charAt(i);
            if (c == '\r' || c == '\n' || c == '\t') {
                sb.append(' ');
            } else if (c >= 0x20 && c != 0x7F) {
                sb.append(c);
            }
        }
        if (raw.length() > limit) {
            sb.append("...");
        }
        return sb.toString().trim();
    }

    /**
     * 对可能包含数据库密码或密钥的文本执行脱敏并清洗控制字符
     *
     * @param raw       原始文本（如 JDBC URL 或异常消息）
     * @param maxLength 最大保留长度
     * @return 脱敏清洗后的安全文本
     */
    @Nullable
    public static String maskSensitiveText(@Nullable String raw, int maxLength) {
        if (raw == null) {
            return null;
        }
        String masked = USERINFO_PATTERN.matcher(raw).replaceAll("$1******$2");
        masked = SENSITIVE_KV_PATTERN.matcher(masked).replaceAll("$1******");
        return sanitizeForLog(masked, maxLength);
    }

    /**
     * 对 JDBC URL 进行凭据脱敏（剥离密码查询参数与内嵌凭据）
     *
     * @param jdbcUrl 原始 JDBC 连接串
     * @return 脱敏后的连接串
     */
    @Nullable
    public static String maskJdbcUrl(@Nullable String jdbcUrl) {
        if (jdbcUrl == null || jdbcUrl.isBlank()) {
            return jdbcUrl;
        }
        return maskSensitiveText(jdbcUrl, 256);
    }

    /**
     * 判断文本是否包含不可见控制字符（防 HTTP 头与 MDC 注入）
     *
     * @param value 待检测文本
     * @return true 表示包含控制字符
     */
    public static boolean containsControlChars(@Nullable String value) {
        if (value == null) {
            return false;
        }
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c < 0x20 || c == 0x7F) {
                return true;
            }
        }
        return false;
    }
}
