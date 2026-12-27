package io.github.atengk.cloud.nacos.mask;

import io.github.atengk.boot.core.util.DesensitizeUtil;
import org.springframework.util.StringUtils;

import java.util.*;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Nacos 动态配置敏感属性脱敏屏障
 *
 * <p>微服务数据安全铁律：在配置变更审计日志、事件 toString 打印、热更异常消息与外部运维端点边界，
 * 自动识别内置与自定义扩展敏感特征键（password、secret、token、private_key、access_key、authorization、
 * jwt、bearer、cookie、cert、pem、salt 等）并实施星号掩码脱敏（{@code ******}），
 * 严格恪守“内存真明文”不变量，仅在日志与事件边界脱敏，杜绝明文凭据外泄。</p>
 *
 * @author Ateng
 * @since 2026-10-27
 */
public final class ConfigMasker {

    private static final String MASKED_PLACEHOLDER = "******";

    private static final List<String> SENSITIVE_KEYWORDS = Arrays.asList(
            "password",
            "passwd",
            "pwd",
            "secret",
            "token",
            "credential",
            "passphrase",
            "private-key",
            "private_key",
            "privatekey",
            "privkey",
            "access-key",
            "access_key",
            "accesskey",
            "secret-key",
            "secret_key",
            "secretkey",
            "apikey",
            "api-key",
            "api_key",
            "authorization",
            "jwt",
            "bearer",
            "cookie"
    );

    /**
     * 严格按分隔符段或驼峰词尾匹配的短词敏感特征，避免误伤普通配置键（如 certain、key-prefix）
     */
    private static final List<String> SENSITIVE_SUFFIXES_OR_EXACT = Arrays.asList(
            "key",
            "auth",
            "cert",
            "pem",
            "salt"
    );

    /**
     * 驼峰词尾匹配正则（如 sslCert、hashSalt、clientPem、apiKey、basicAuth）
     */
    private static final Pattern CAMEL_CASE_BOUNDARY = Pattern.compile("([a-z0-9])([A-Z])");

    /**
     * JSR-303 / Binder 校验异常中的 rejected value 片段：
     * 例如 {@code on field 'dbPassword': rejected value [Root@123]}
     */
    private static final Pattern REJECTED_VALUE_PATTERN = Pattern.compile(
            "(?i)((?:on\\s+field|property|field)\\s+['\"]([a-zA-Z0-9_.$\\[\\]-]+)['\"][^\\n\\r]{0,120}?rejected\\s+value\\s+\\[)([^\\]\\n\\r]*)(\\])");

    /**
     * 带引号的键值片段（JSON / 日志格式）：如 {@code "password": "secret"} 或 {@code token='abc'}
     */
    private static final Pattern QUOTED_KV_PATTERN = Pattern.compile(
            "(?<![a-zA-Z0-9_.-])([\"']?)([a-zA-Z][a-zA-Z0-9_.-]{1,100})\\1(\\s*[=:]\\s*)([\"'])([^\"'\\n\\r]*)\\4");

    /**
     * 无引号的键值片段：如 {@code spring.datasource.password=Root@123} 或 {@code api_key: sk-123}
     */
    private static final Pattern UNQUOTED_KV_PATTERN = Pattern.compile(
            "(?<![a-zA-Z0-9_.-])([a-zA-Z][a-zA-Z0-9_.-]{1,100})(\\s*[=:]\\s*)([^\\s,;\\]\\)}\"'\\n\\r]+)");

    /**
     * HTTP Authorization Bearer 凭据片段
     */
    private static final Pattern BEARER_PATTERN = Pattern.compile(
            "(?i)\\b(Bearer\\s+)([A-Za-z0-9._~+/=-]{4,})");

    /**
     * 全局注册的业务自定义扩展敏感词集合（由自动装配根据 ateng.cloud.nacos.config.sensitive-keys 注入）
     */
    private static volatile Set<String> customSensitiveKeywords = Collections.emptySet();

    private ConfigMasker() {
    }

    /**
     * 注册业务自定义敏感属性关键词（覆盖式原子替换，线程安全）
     *
     * @param keywords 自定义敏感关键词集合，null 或空集合表示清空自定义扩展
     */
    public static void setCustomSensitiveKeys(Collection<String> keywords) {
        if (keywords == null || keywords.isEmpty()) {
            customSensitiveKeywords = Collections.emptySet();
            return;
        }
        Set<String> normalized = new LinkedHashSet<>();
        for (String keyword : keywords) {
            if (StringUtils.hasText(keyword)) {
                normalized.add(keyword.trim().toLowerCase(Locale.ROOT));
            }
        }
        customSensitiveKeywords = normalized.isEmpty()
                ? Collections.emptySet()
                : Collections.unmodifiableSet(normalized);
    }

    /**
     * 清空已注册的自定义敏感属性关键词（多用于测试收尾隔离）
     */
    public static void clearCustomSensitiveKeys() {
        customSensitiveKeywords = Collections.emptySet();
    }

    /**
     * 获取当前全局生效的自定义敏感属性关键词只读视图
     *
     * @return 不可变关键词集合
     */
    public static Set<String> getCustomSensitiveKeys() {
        return customSensitiveKeywords;
    }

    /**
     * 判断配置键是否匹配敏感特征（综合内置规则与全局自定义扩展词）
     *
     * @param key 配置属性键名
     * @return 若命中敏感特征返回 true，否则返回 false
     */
    public static boolean isSensitive(String key) {
        return isSensitive(key, null);
    }

    /**
     * 判断配置键是否匹配敏感特征（支持调用点临时追加敏感关键词）
     *
     * @param key           配置属性键名
     * @param extraKeywords 额外自定义敏感关键词集合（可为 null）
     * @return 若命中敏感特征返回 true，否则返回 false
     */
    public static boolean isSensitive(String key, Collection<String> extraKeywords) {
        if (!StringUtils.hasText(key)) {
            return false;
        }
        String trimmedKey = key.trim();
        String normalizedKey = trimmedKey.toLowerCase(Locale.ROOT);

        // 1. 检查内置包含型敏感词
        for (String keyword : SENSITIVE_KEYWORDS) {
            if (normalizedKey.contains(keyword)) {
                return true;
            }
        }

        // 2. 检查全局自定义与调用点追加敏感词
        for (String custom : customSensitiveKeywords) {
            if (normalizedKey.contains(custom)) {
                return true;
            }
        }
        if (extraKeywords != null) {
            for (String extra : extraKeywords) {
                if (StringUtils.hasText(extra) && normalizedKey.contains(extra.trim().toLowerCase(Locale.ROOT))) {
                    return true;
                }
            }
        }

        // 3. 检查后缀或独立段落型敏感词（同时兼容驼峰词边界，如 sslCert、hashSalt、clientPem）
        String hyphenatedKey = CAMEL_CASE_BOUNDARY.matcher(trimmedKey).replaceAll("$1-$2").toLowerCase(Locale.ROOT);
        for (String suffix : SENSITIVE_SUFFIXES_OR_EXACT) {
            if (matchesSegmentOrSuffix(normalizedKey, suffix) || matchesSegmentOrSuffix(hyphenatedKey, suffix)) {
                return true;
            }
        }

        return false;
    }

    private static boolean matchesSegmentOrSuffix(String key, String segment) {
        return key.equals(segment)
                || key.endsWith("." + segment)
                || key.endsWith("-" + segment)
                || key.endsWith("_" + segment)
                || key.contains("." + segment + ".")
                || key.contains("-" + segment + "-")
                || key.contains("_" + segment + "_");
    }

    /**
     * 对配置值执行防御性脱敏掩码
     *
     * @param key   配置属性键名
     * @param value 原始真实明文配置值
     * @return 若为敏感属性且非空则返回星号掩码（{@code ******}），否则返回原始值
     */
    public static String mask(String key, String value) {
        return mask(key, value, null);
    }

    /**
     * 对配置值执行防御性脱敏掩码（支持临时追加敏感关键词）
     *
     * @param key           配置属性键名
     * @param value         原始真实明文配置值
     * @param extraKeywords 额外自定义敏感关键词集合（可为 null）
     * @return 若为敏感属性且非空则返回星号掩码（{@code ******}），否则返回原始值
     */
    public static String mask(String key, String value, Collection<String> extraKeywords) {
        if (value == null || !isSensitive(key, extraKeywords)) {
            return value;
        }
        if (value.isEmpty()) {
            return "";
        }
        // 复用 ateng-boot-core 的通用脱敏原语
        return DesensitizeUtil.password(value);
    }

    /**
     * 对键值对字典执行防御性脱敏拷贝（不修改原 Map，返回保留顺序的新 Map）
     *
     * @param source 原始字典（可为 null）
     * @return 脱敏后的新字典（入参为 null 时返回空不可变 Map）
     */
    public static Map<String, String> maskMap(Map<String, String> source) {
        return maskMap(source, null);
    }

    /**
     * 对键值对字典执行防御性脱敏拷贝（支持临时追加敏感关键词）
     *
     * @param source        原始字典（可为 null）
     * @param extraKeywords 额外自定义敏感关键词集合（可为 null）
     * @return 脱敏后的新字典（入参为 null 时返回空不可变 Map）
     */
    public static Map<String, String> maskMap(Map<String, String> source, Collection<String> extraKeywords) {
        if (source == null || source.isEmpty()) {
            return Collections.emptyMap();
        }
        Map<String, String> masked = new LinkedHashMap<>(source.size());
        source.forEach((k, v) -> masked.put(k, mask(k, v, extraKeywords)));
        return masked;
    }

    /**
     * 对日志、校验失败或异常描述消息中的内联敏感值执行脱敏清洗
     *
     * <p>专门防御 JSR-303 校验异常（如 {@code on field 'password': rejected value [secret]}）、
     * 键值对片段（{@code password=xxx}、{@code "secretKey":"xxx"}）与 Bearer 令牌明文泄漏。</p>
     *
     * @param message 原始异常或诊断消息（可为 null）
     * @return 脱敏后的安全消息文本
     */
    public static String maskMessage(String message) {
        return maskMessage(message, null);
    }

    /**
     * 对日志、校验失败或异常描述消息中的内联敏感值执行脱敏清洗（支持临时追加敏感关键词）
     *
     * @param message       原始异常或诊断消息（可为 null）
     * @param extraKeywords 额外自定义敏感关键词集合（可为 null）
     * @return 脱敏后的安全消息文本
     */
    public static String maskMessage(String message, Collection<String> extraKeywords) {
        if (!StringUtils.hasText(message)) {
            return message;
        }
        // 1. 清洗 Spring Binding / JSR-303 rejected value 片段
        String result = replaceWithSensitiveCheck(message, REJECTED_VALUE_PATTERN, 2, 3,
                m -> m.group(1) + MASKED_PLACEHOLDER + m.group(4), extraKeywords);
        // 2. 清洗带引号键值对（JSON / 日志格式）
        result = replaceWithSensitiveCheck(result, QUOTED_KV_PATTERN, 2, 5,
                m -> m.group(1) + m.group(2) + m.group(1) + m.group(3) + m.group(4) + MASKED_PLACEHOLDER + m.group(4),
                extraKeywords);
        // 3. 清洗无引号键值对（key=value / key: value）
        result = replaceWithSensitiveCheck(result, UNQUOTED_KV_PATTERN, 1, 3,
                m -> m.group(1) + m.group(2) + MASKED_PLACEHOLDER, extraKeywords);
        // 4. 清洗 Bearer 令牌
        Matcher bearerMatcher = BEARER_PATTERN.matcher(result);
        if (bearerMatcher.find()) {
            StringBuilder sb = new StringBuilder();
            bearerMatcher.reset();
            while (bearerMatcher.find()) {
                bearerMatcher.appendReplacement(sb, Matcher.quoteReplacement(bearerMatcher.group(1) + MASKED_PLACEHOLDER));
            }
            bearerMatcher.appendTail(sb);
            result = sb.toString();
        }
        return result;
    }

    private static String replaceWithSensitiveCheck(String input,
                                                    Pattern pattern,
                                                    int keyGroup,
                                                    int valueGroup,
                                                    java.util.function.Function<Matcher, String> replacementBuilder,
                                                    Collection<String> extraKeywords) {
        Matcher matcher = pattern.matcher(input);
        StringBuilder sb = null;
        while (matcher.find()) {
            String key = matcher.group(keyGroup);
            String value = matcher.group(valueGroup);
            if (isSensitive(key, extraKeywords) && StringUtils.hasLength(value) && !MASKED_PLACEHOLDER.equals(value)) {
                if (sb == null) {
                    sb = new StringBuilder(input.length());
                }
                matcher.appendReplacement(sb, Matcher.quoteReplacement(replacementBuilder.apply(matcher)));
            }
        }
        if (sb == null) {
            return input;
        }
        matcher.appendTail(sb);
        return sb.toString();
    }
}
