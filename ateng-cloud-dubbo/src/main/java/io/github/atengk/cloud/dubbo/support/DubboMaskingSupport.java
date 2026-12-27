package io.github.atengk.cloud.dubbo.support;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.databind.node.TextNode;
import io.github.atengk.boot.core.util.JsonUtil;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;

import java.io.InputStream;
import java.io.OutputStream;
import java.net.URI;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Dubbo 日志载荷有界截断、敏感字段深度脱敏与凭据安全掩码工具
 * <p>
 * 1. 为 {@code DubboAccessLogFilter} 提供安全可控的入参/出参摘要渲染，自动跳过二进制流与 {@code StreamObserver}，
 *    递归脱敏内置与自定义敏感字段，并强制执行有界截断防止大对象打爆日志磁盘；
 * 2. 为 {@code DubboSameTokenFilter} 与 {@code DubboServicesEndpoint} 提供凭据/URL 脱敏掩码能力，严禁明文凭据外泄。
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public final class DubboMaskingSupport {

    public static final String MASKED_VALUE = "******";
    public static final int DEFAULT_MAX_PAYLOAD_CHARS = 4096;
    private static final int MAX_MASK_DEPTH = 12;

    private static final Set<String> BUILTIN_SENSITIVE_FIELDS = Set.of(
            "password",
            "passwd",
            "pwd",
            "secret",
            "secretkey",
            "accesssecret",
            "accesskey",
            "apikey",
            "token",
            "sametoken",
            "sasametoken",
            "accesstoken",
            "refreshtoken",
            "authorization",
            "cookie",
            "privatekey",
            "credential",
            "credentials",
            "idcard",
            "identityno",
            "mobile",
            "phone",
            "phonenumber",
            "bankcard",
            "cardno",
            "cvv"
    );

    private DubboMaskingSupport() {
    }

    /**
     * 对 Same-Token 或内部凭据执行安全掩码，严禁在日志中输出明文凭据
     *
     * @param token 原始凭据字符串
     * @return 脱敏后的掩码摘要（仅保留长度与极短掩码标识）
     */
    public static String maskToken(@Nullable String token) {
        if (!StringUtils.hasText(token)) {
            return "<empty>";
        }
        String trimmed = token.trim();
        int len = trimmed.length();
        if (len <= 6) {
            return MASKED_VALUE + "(len=" + len + ")";
        }
        return trimmed.substring(0, 2) + MASKED_VALUE + trimmed.substring(len - 2) + "(len=" + len + ")";
    }

    /**
     * 脱敏 Dubbo/注册中心 URL，剥离潜在的 {@code userInfo}（用户名密码）及敏感查询参数
     *
     * @param rawUrl 原始 URL 字符串
     * @return 脱敏后的安全展示字符串
     */
    public static String sanitizeUrl(@Nullable String rawUrl) {
        if (!StringUtils.hasText(rawUrl)) {
            return "";
        }
        String trimmed = rawUrl.trim();
        try {
            URI uri = URI.create(trimmed);
            if (uri.getScheme() != null && uri.getHost() != null) {
                StringBuilder sb = new StringBuilder();
                sb.append(uri.getScheme()).append("://").append(uri.getHost());
                if (uri.getPort() > 0) {
                    sb.append(':').append(uri.getPort());
                }
                if (StringUtils.hasText(uri.getPath())) {
                    sb.append(uri.getPath());
                }
                return sb.toString();
            }
        } catch (IllegalArgumentException ignored) {
            // 非标准 URI 时回退截断查询串与凭据段
        }
        int atIdx = trimmed.indexOf('@');
        int schemeEnd = trimmed.indexOf("://");
        String cleaned = trimmed;
        if (schemeEnd >= 0 && atIdx > schemeEnd) {
            cleaned = trimmed.substring(0, schemeEnd + 3) + MASKED_VALUE + "@" + trimmed.substring(atIdx + 1);
        }
        int qIdx = cleaned.indexOf('?');
        return qIdx >= 0 ? cleaned.substring(0, qIdx) : cleaned;
    }

    /**
     * 安全格式化 RPC 调用入参数组为有界且敏感字段已脱敏的日志摘要
     *
     * @param arguments            入参数组
     * @param maxChars             最大输出字符数（小于等于 0 时使用默认值）
     * @param extraSensitiveFields 自定义追加敏感字段列表
     * @return 有界脱敏文本
     */
    public static String formatArguments(@Nullable Object[] arguments,
                                         int maxChars,
                                         @Nullable List<String> extraSensitiveFields) {
        if (arguments == null || arguments.length == 0) {
            return "[]";
        }
        int limit = maxChars > 0 ? maxChars : DEFAULT_MAX_PAYLOAD_CHARS;
        Set<String> sensitiveKeys = buildSensitiveKeySet(extraSensitiveFields);
        List<Object> safeArgs = new ArrayList<>(arguments.length);
        for (Object arg : arguments) {
            safeArgs.add(preparePayloadForSummary(arg));
        }
        return serializeAndMask(safeArgs, limit, sensitiveKeys);
    }

    /**
     * 安全格式化 RPC 调用返回值为有界且敏感字段已脱敏的日志摘要
     *
     * @param value                返回值对象
     * @param maxChars             最大输出字符数（小于等于 0 时使用默认值）
     * @param extraSensitiveFields 自定义追加敏感字段列表
     * @return 有界脱敏文本
     */
    public static String formatReturnValue(@Nullable Object value,
                                           int maxChars,
                                           @Nullable List<String> extraSensitiveFields) {
        if (value == null) {
            return "null";
        }
        int limit = maxChars > 0 ? maxChars : DEFAULT_MAX_PAYLOAD_CHARS;
        Set<String> sensitiveKeys = buildSensitiveKeySet(extraSensitiveFields);
        return serializeAndMask(preparePayloadForSummary(value), limit, sensitiveKeys);
    }

    private static Object preparePayloadForSummary(@Nullable Object value) {
        if (value == null) {
            return null;
        }
        Class<?> clazz = value.getClass();
        if (DubboExceptionUtils.isStreamObserver(clazz)) {
            return "<StreamObserver>";
        }
        if (value instanceof byte[] bytes) {
            return "<binary len=" + bytes.length + ">";
        }
        if (value instanceof InputStream) {
            return "<InputStream>";
        }
        if (value instanceof OutputStream) {
            return "<OutputStream>";
        }
        if (value instanceof CharSequence seq && seq.length() > DEFAULT_MAX_PAYLOAD_CHARS * 2) {
            return seq.subSequence(0, DEFAULT_MAX_PAYLOAD_CHARS) + "...[truncated len=" + seq.length() + "]";
        }
        return value;
    }

    private static String serializeAndMask(Object payload, int maxChars, Set<String> sensitiveKeys) {
        try {
            ObjectMapper mapper = JsonUtil.getObjectMapper();
            JsonNode tree = mapper.valueToTree(payload);
            maskJsonNode(tree, sensitiveKeys, 0);
            String json = mapper.writeValueAsString(tree);
            return truncateBounded(json, maxChars);
        } catch (Throwable ex) {
            // 某些复杂非标准对象无法转 JSON 时回退安全 toString 截断
            String fallback = safeFallbackToString(payload);
            return truncateBounded(fallback, maxChars);
        }
    }

    private static void maskJsonNode(@Nullable JsonNode node, Set<String> sensitiveKeys, int depth) {
        if (node == null || depth >= MAX_MASK_DEPTH) {
            return;
        }
        if (node instanceof ObjectNode objectNode) {
            Iterator<Map.Entry<String, JsonNode>> fields = objectNode.fields();
            List<String> keysToMask = new ArrayList<>();
            while (fields.hasNext()) {
                Map.Entry<String, JsonNode> entry = fields.next();
                String fieldName = entry.getKey();
                if (isSensitiveKey(fieldName, sensitiveKeys)) {
                    keysToMask.add(fieldName);
                } else {
                    maskJsonNode(entry.getValue(), sensitiveKeys, depth + 1);
                }
            }
            for (String key : keysToMask) {
                objectNode.set(key, TextNode.valueOf(MASKED_VALUE));
            }
        } else if (node instanceof ArrayNode arrayNode) {
            for (int i = 0; i < arrayNode.size(); i++) {
                maskJsonNode(arrayNode.get(i), sensitiveKeys, depth + 1);
            }
        }
    }

    static boolean isSensitiveKey(@Nullable String fieldName, Set<String> sensitiveKeys) {
        if (!StringUtils.hasText(fieldName)) {
            return false;
        }
        String normalized = normalizeKeyName(fieldName);
        if (sensitiveKeys.contains(normalized)) {
            return true;
        }
        return normalized.contains("password")
                || normalized.contains("secret")
                || normalized.contains("token")
                || normalized.contains("privatekey");
    }

    private static Set<String> buildSensitiveKeySet(@Nullable List<String> extraSensitiveFields) {
        if (extraSensitiveFields == null || extraSensitiveFields.isEmpty()) {
            return BUILTIN_SENSITIVE_FIELDS;
        }
        Set<String> merged = new HashSet<>(BUILTIN_SENSITIVE_FIELDS);
        for (String field : extraSensitiveFields) {
            if (StringUtils.hasText(field)) {
                merged.add(normalizeKeyName(field));
            }
        }
        return merged;
    }

    private static String normalizeKeyName(String key) {
        StringBuilder sb = new StringBuilder(key.length());
        for (int i = 0; i < key.length(); i++) {
            char ch = key.charAt(i);
            if (ch != '-' && ch != '_' && ch != ' ') {
                sb.append(Character.toLowerCase(ch));
            }
        }
        return sb.toString();
    }

    private static String truncateBounded(String text, int maxChars) {
        if (text == null) {
            return "null";
        }
        if (text.length() <= maxChars) {
            return text;
        }
        return text.substring(0, maxChars) + "...[truncated totalChars=" + text.length() + "]";
    }

    private static String safeFallbackToString(@Nullable Object payload) {
        if (payload == null) {
            return "null";
        }
        if (payload instanceof Collection<?> col) {
            return "<Collection size=" + col.size() + ">";
        }
        if (payload instanceof Map<?, ?> map) {
            return "<Map size=" + map.size() + ">";
        }
        return payload.getClass().getSimpleName() + "@" + Integer.toHexString(System.identityHashCode(payload));
    }
}
