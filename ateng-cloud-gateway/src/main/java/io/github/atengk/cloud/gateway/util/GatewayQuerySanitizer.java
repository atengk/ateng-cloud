package io.github.atengk.cloud.gateway.util;

import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.Locale;
import java.util.Set;

/**
 * 网关访问审计 Query 参数脱敏、截断与旁路隔离工具类
 *
 * <p>核心治理语义：
 * <ol>
 *     <li>支持内置精确敏感词（覆盖常规凭据、Sa-Token、OAuth2 与 WS 短票据参数）、归一化键名（抹平驼峰/下划线/连字符差异）
 *     及高危敏感词根子串兜底（如 {@code password}/{@code secret}/{@code token}/{@code privatekey}），杜绝复合键名漏脱敏；</li>
 *     <li>严格拦截全部 ASCII 控制字符（含 {@code \t} 与 {@code 0x7F}）及非法 {@code %} 编码序列；</li>
 *     <li>执行前置扫描上限与安全截断（保护 UTF-8 代理对不劈断），超出硬限制追加 {@code ...(truncated)}，防止超大入参放大 CPU/内存；</li>
 *     <li>绝对旁路隔离防线：任何异常均安全降级为 {@code [malformed-query]}，绝不中断业务请求链路。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-31
 */
public final class GatewayQuerySanitizer {

    /**
     * 清洗后 Query 字符串默认硬限制最大字符长度
     */
    public static final int MAX_QUERY_LENGTH = 256;

    /**
     * 防止超大畸形 Query 触发 CPU/内存放大的单次最大扫描字符上限
     */
    private static final int MAX_SCAN_INPUT_LENGTH = 8192;

    /**
     * 超过最大字符长度时的截断后缀标记
     */
    public static final String TRUNCATED_SUFFIX = "...(truncated)";

    /**
     * 畸形 Query 字符串安全降级占位符
     */
    public static final String MALFORMED_QUERY = "[malformed-query]";

    /**
     * 空 Query 占位符
     */
    public static final String EMPTY_QUERY = "-";

    /**
     * 敏感参数脱敏掩码值
     */
    public static final String MASK_REPLACEMENT = "***";

    /**
     * 内置高频敏感参数键名（小写集合，对外兼容保留）
     */
    public static final Set<String> DEFAULT_MASK_KEYS = Set.of(
            "password",
            "pwd",
            "token",
            "secret",
            "key",
            "authorization",
            "auth",
            "access_token",
            "refresh_token",
            "satoken",
            "ticket",
            "ws_ticket",
            "wsticket",
            "mobile",
            "phone",
            "idcard",
            "apikey",
            "appsecret",
            "clientsecret",
            "signature",
            "sign",
            "jwt",
            "code"
    );

    /**
     * 归一化（去除下划线/连字符转小写）后的内置精确匹配集合
     */
    private static final Set<String> DEFAULT_NORMALIZED_KEYS = buildNormalizedSet(DEFAULT_MASK_KEYS);

    /**
     * 归一化键名包含以下高危词根时强制脱敏（覆盖 userPassword / apiKey / client_secret / refreshToken / idCardNo 等复合命名）
     */
    private static final String[] SENSITIVE_KEY_SUBSTRINGS = {
            "password",
            "passwd",
            "secret",
            "token",
            "privatekey",
            "apikey",
            "appkey",
            "ticket",
            "credential",
            "idcard",
            "bankcard",
            "signature"
    };

    private GatewayQuerySanitizer() {
    }

    /**
     * 使用内置敏感词集合脱敏 Query 查询参数
     */
    public static String sanitize(String rawQuery) {
        return sanitize(rawQuery, null, MAX_QUERY_LENGTH);
    }

    /**
     * 使用内置敏感词及自定义敏感词集合脱敏 Query 查询参数
     */
    public static String sanitize(String rawQuery, Collection<String> customMaskKeys) {
        return sanitize(rawQuery, customMaskKeys, MAX_QUERY_LENGTH);
    }

    /**
     * 使用内置敏感词、自定义敏感词集合及自定义最大长度脱敏 Query 查询参数
     *
     * @param rawQuery       原始 Query 字符串
     * @param customMaskKeys 自定义脱敏敏感词集合（不区分大小写）
     * @param maxLength      最大保留字符数（<= 0 回退 {@link #MAX_QUERY_LENGTH}）
     * @return 脱敏并防爆截断后的 Query 字符串
     */
    public static String sanitize(String rawQuery, Collection<String> customMaskKeys, int maxLength) {
        if (rawQuery == null || rawQuery.isEmpty()) {
            return EMPTY_QUERY;
        }
        int effectiveMaxLen = maxLength > 0 ? maxLength : MAX_QUERY_LENGTH;

        try {
            // 1. 旁路安全防卫：快速检测并拦截全部 ASCII 控制字符（0x00~0x1F 含 \t 与 0x7F）及非法百分号编码
            int scanLen = Math.min(rawQuery.length(), MAX_SCAN_INPUT_LENGTH);
            if (!validateCharsAndPercentEncoding(rawQuery, scanLen)) {
                return MALFORMED_QUERY;
            }
            boolean inputTruncated = rawQuery.length() > MAX_SCAN_INPUT_LENGTH;

            Set<String> normalizedCustomKeys = buildNormalizedCustomKeys(customMaskKeys);
            StringBuilder sb = new StringBuilder(Math.min(scanLen, effectiveMaxLen + 32));

            int start = 0;
            boolean first = true;
            boolean truncated = inputTruncated;
            while (start <= scanLen) {
                int ampIdx = rawQuery.indexOf('&', start);
                int end = (ampIdx < 0 || ampIdx > scanLen) ? scanLen : ampIdx;
                String pair = rawQuery.substring(start, end);

                if (!first) {
                    sb.append('&');
                }
                first = false;

                int eqIdx = pair.indexOf('=');
                String rawKey = (eqIdx == -1) ? pair : pair.substring(0, eqIdx);
                String rawVal = (eqIdx == -1) ? null : pair.substring(eqIdx + 1);
                String decodedKey = decodePercentSafely(rawKey);

                if (isMaskKey(decodedKey, normalizedCustomKeys)) {
                    sb.append(rawKey).append('=').append(MASK_REPLACEMENT);
                } else if (rawVal != null) {
                    sb.append(rawKey).append('=').append(rawVal);
                } else {
                    sb.append(rawKey);
                }

                if (sb.length() > effectiveMaxLen) {
                    truncated = true;
                    break;
                }
                if (ampIdx < 0 || ampIdx >= scanLen) {
                    break;
                }
                start = ampIdx + 1;
            }

            if (truncated || sb.length() > effectiveMaxLen) {
                return safeTruncate(sb.toString(), effectiveMaxLen) + TRUNCATED_SUFFIX;
            }
            return sb.toString();
        } catch (Throwable t) {
            return MALFORMED_QUERY;
        }
    }

    /**
     * 校验前 scanLen 个字符不含 ASCII 控制字符（含 \t / 0x7F）且所有 % 转义后紧跟合法两位十六进制字符
     */
    private static boolean validateCharsAndPercentEncoding(String str, int scanLen) {
        for (int i = 0; i < scanLen; i++) {
            char c = str.charAt(i);
            if (c < 0x20 || c == 0x7F) {
                return false;
            }
            if (c == '%') {
                if (i + 2 >= str.length()
                        || !isHexDigit(str.charAt(i + 1))
                        || !isHexDigit(str.charAt(i + 2))) {
                    return false;
                }
                i += 2;
            }
        }
        return true;
    }

    private static String decodePercentSafely(String rawKey) {
        if (rawKey == null || rawKey.isEmpty() || rawKey.indexOf('%') < 0) {
            return rawKey != null ? rawKey : "";
        }
        int len = rawKey.length();
        byte[] buf = new byte[len];
        int out = 0;
        for (int i = 0; i < len; i++) {
            char c = rawKey.charAt(i);
            if (c == '%' && i + 2 < len) {
                int hi = Character.digit(rawKey.charAt(i + 1), 16);
                int lo = Character.digit(rawKey.charAt(i + 2), 16);
                if (hi >= 0 && lo >= 0) {
                    buf[out++] = (byte) ((hi << 4) | lo);
                    i += 2;
                    continue;
                }
            }
            byte[] utf8 = String.valueOf(c).getBytes(StandardCharsets.UTF_8);
            if (out + utf8.length > buf.length) {
                byte[] grown = new byte[Math.max(buf.length * 2, out + utf8.length)];
                System.arraycopy(buf, 0, grown, 0, out);
                buf = grown;
            }
            System.arraycopy(utf8, 0, buf, out, utf8.length);
            out += utf8.length;
        }
        return new String(buf, 0, out, StandardCharsets.UTF_8);
    }

    private static boolean isMaskKey(String key, Set<String> normalizedCustomKeys) {
        if (key == null || key.isBlank()) {
            return false;
        }
        String normalized = normalizeKey(key);
        if (normalized.isEmpty()) {
            return false;
        }
        if (DEFAULT_NORMALIZED_KEYS.contains(normalized) || normalizedCustomKeys.contains(normalized)) {
            return true;
        }
        for (String token : SENSITIVE_KEY_SUBSTRINGS) {
            if (normalized.contains(token)) {
                return true;
            }
        }
        return false;
    }

    private static String normalizeKey(String key) {
        String trimmed = key.trim();
        StringBuilder sb = new StringBuilder(trimmed.length());
        for (int i = 0; i < trimmed.length(); i++) {
            char c = trimmed.charAt(i);
            if (c == '_' || c == '-' || c == '.') {
                continue;
            }
            sb.append(Character.toLowerCase(c));
        }
        return sb.toString();
    }

    private static Set<String> buildNormalizedSet(Collection<String> keys) {
        Set<String> set = new HashSet<>(keys.size() * 2);
        for (String k : keys) {
            if (k != null && !k.isBlank()) {
                set.add(normalizeKey(k));
            }
        }
        return Collections.unmodifiableSet(set);
    }

    private static Set<String> buildNormalizedCustomKeys(Collection<String> customMaskKeys) {
        if (customMaskKeys == null || customMaskKeys.isEmpty()) {
            return Collections.emptySet();
        }
        Set<String> set = new HashSet<>(customMaskKeys.size() * 2);
        for (String k : customMaskKeys) {
            if (k != null && !k.isBlank()) {
                set.add(normalizeKey(k));
            }
        }
        return set;
    }

    private static String safeTruncate(String text, int maxLen) {
        if (text.length() <= maxLen) {
            return text;
        }
        int end = maxLen;
        // 避免劈断 UTF-16 高代理项
        if (end > 0 && Character.isHighSurrogate(text.charAt(end - 1))) {
            end--;
        }
        return text.substring(0, end);
    }

    private static boolean isHexDigit(char c) {
        return (c >= '0' && c <= '9')
                || (c >= 'a' && c <= 'f')
                || (c >= 'A' && c <= 'F');
    }
}
