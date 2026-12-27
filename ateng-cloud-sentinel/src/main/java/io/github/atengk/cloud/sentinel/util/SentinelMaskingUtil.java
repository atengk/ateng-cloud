package io.github.atengk.cloud.sentinel.util;

import org.springframework.util.StringUtils;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Properties;
import java.util.regex.Pattern;

/**
 * Sentinel 日志防注入与凭据安全脱敏工具类
 *
 * <p>用于统一处理：
 * <ul>
 *     <li>日志与异常摘要的 CRLF 及控制字符清洗（杜绝日志伪造注入）；</li>
 *     <li>Nacos 连接属性与错误摘要中的密码、AccessKey、SecretKey、Bearer Token 与 URL 内嵌凭据脱敏；</li>
 *     <li>诊断报文文本的有界安全截断。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public final class SentinelMaskingUtil {

    /**
     * 脱敏统一掩码文本
     */
    public static final String MASK = "******";

    private static final int DEFAULT_MAX_LOG_LENGTH = 512;

    /**
     * 匹配常见键值对形式敏感凭据（如 password=xxx、secretKey: xxx、"password":"xxx"）
     */
    private static final Pattern KV_SECRET_PATTERN = Pattern.compile(
            "(?i)(password|passwd|pwd|secretKey|secret_key|accessKey|access_key|secret|token|apiKey|api_key)\\s*([=:])\\s*(\"[^\"]*\"|'[^']*'|[^\\s,;})\\]]+)"
    );

    /**
     * 匹配 Bearer 令牌文本
     */
    private static final Pattern BEARER_PATTERN = Pattern.compile("(?i)(Bearer\\s+)[A-Za-z0-9._~+/=-]+");

    /**
     * 匹配 URL 内嵌账号密码（如 http://user:pass@host）
     */
    private static final Pattern URL_USERINFO_PATTERN = Pattern.compile("(https?://[^\\s/@:]+:)[^\\s/@]+(@)");

    private SentinelMaskingUtil() {
    }

    /**
     * 对单值凭据执行脱敏（非空返回 {@code "******"}，空白返回 {@code null}）
     *
     * @param rawSecret 原始敏感值
     * @return 脱敏掩码或 {@code null}
     */
    public static String maskSecret(String rawSecret) {
        return StringUtils.hasText(rawSecret) ? MASK : null;
    }

    /**
     * 清洗日志字段中的换行符与不可见控制字符并执行有界截断，防止 CRLF 日志注入
     *
     * @param value     原始文本
     * @param maxLength 最大输出长度（小于等于 0 时使用默认 512）
     * @return 清洗后的安全文本；入参为 {@code null} 时返回 {@code null}
     */
    public static String sanitizeForLog(String value, int maxLength) {
        if (value == null) {
            return null;
        }
        int limit = maxLength > 0 ? maxLength : DEFAULT_MAX_LOG_LENGTH;
        StringBuilder sb = new StringBuilder(Math.min(value.length(), limit + 3));
        for (int i = 0; i < value.length(); i++) {
            char ch = value.charAt(i);
            if (ch == '\r' || ch == '\n' || ch == '\t') {
                sb.append(' ');
            } else if (ch < 0x20 || ch == 0x7F) {
                continue;
            } else {
                sb.append(ch);
            }
            if (sb.length() >= limit) {
                if (i + 1 < value.length()) {
                    sb.append("...");
                }
                break;
            }
        }
        return sb.toString().trim();
    }

    /**
     * 使用默认长度上限（512）清洗日志文本
     *
     * @param value 原始文本
     * @return 清洗后的安全文本
     */
    public static String sanitizeForLog(String value) {
        return sanitizeForLog(value, DEFAULT_MAX_LOG_LENGTH);
    }

    /**
     * 对异常消息或诊断摘要同步执行凭据脱敏、CRLF 清洗与有界截断
     *
     * @param text      原始文本
     * @param maxLength 最大输出长度（小于等于 0 时使用默认 512）
     * @return 脱敏且清洗后的安全文本
     */
    public static String maskSensitiveText(String text, int maxLength) {
        if (text == null) {
            return null;
        }
        String masked = URL_USERINFO_PATTERN.matcher(text).replaceAll("$1" + MASK + "$2");
        masked = BEARER_PATTERN.matcher(masked).replaceAll("$1" + MASK);
        masked = KV_SECRET_PATTERN.matcher(masked).replaceAll("$1$2" + MASK);
        return sanitizeForLog(masked, maxLength);
    }

    /**
     * 将 Nacos 连接 {@link Properties} 转为零明文凭据的脱敏视图字符串，供启动/监听日志安全输出
     *
     * @param properties Nacos 连接属性
     * @return 脱敏后的属性摘要
     */
    public static String formatMaskedNacosProperties(Properties properties) {
        if (properties == null || properties.isEmpty()) {
            return "{}";
        }
        Map<String, String> safeMap = new LinkedHashMap<>();
        for (String name : properties.stringPropertyNames()) {
            String value = properties.getProperty(name);
            if (isSensitiveKey(name)) {
                safeMap.put(name, StringUtils.hasText(value) ? MASK : "");
            } else {
                safeMap.put(name, sanitizeForLog(value, 128));
            }
        }
        return safeMap.toString();
    }

    private static boolean isSensitiveKey(String key) {
        if (!StringUtils.hasText(key)) {
            return false;
        }
        String lower = key.trim().toLowerCase();
        return "password".equals(lower)
                || "secretkey".equals(lower)
                || "accesskey".equals(lower)
                || lower.contains("password")
                || lower.contains("secret")
                || lower.contains("token")
                || lower.contains("accesskey");
    }
}
