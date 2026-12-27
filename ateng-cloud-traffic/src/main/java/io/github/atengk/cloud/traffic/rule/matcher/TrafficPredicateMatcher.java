package io.github.atengk.cloud.traffic.rule.matcher;

import io.github.atengk.boot.core.util.CidrMatcher;
import io.github.atengk.cloud.traffic.rule.model.TrafficCondition;
import io.github.atengk.cloud.traffic.rule.model.TrafficMatchOperator;
import io.github.atengk.cloud.traffic.rule.validator.TrafficRuleValidator;
import io.github.atengk.cloud.traffic.util.TrafficSanitizer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.util.AntPathMatcher;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.locks.ReentrantLock;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

/**
 * 纳秒级高性能多维谓词轻量匹配器
 *
 * <p>支持 16 种纯原生谓词操作符（{@code EXACT/NOT_EXACT}、{@code IN/NOT_IN}、{@code PREFIX/NOT_PREFIX}、
 * {@code SUFFIX/NOT_SUFFIX}、{@code CONTAINS/NOT_CONTAINS}、{@code CIDR/NOT_CIDR}、{@code ANT_PATH}、
 * {@code EXISTS/NOT_EXISTS}、{@code REGEX}）：
 * <ul>
 *     <li>坚决杜绝 SpEL 等脚本引擎；</li>
 *     <li>对 {@code REGEX} 实施模式长度（≤ 256）、输入长度（≤ 4096）与嵌套量词 ReDoS 防护，配合有界 LRU 编译缓存；</li>
 *     <li>对逗号分隔的 {@code IN}/{@code CIDR} 期望值实施有界 LRU 预切分缓存，消除热路径重复 {@code split(",")} 内存分配；</li>
 *     <li>全链路互斥锁采用 {@link ReentrantLock} 杜绝 JDK 21+ 虚拟线程 Carrier Pinning。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-29
 */
public class TrafficPredicateMatcher {

    private static final Logger log = LoggerFactory.getLogger(TrafficPredicateMatcher.class);

    /**
     * 预编译正则表达式 LRU 缓存容量上限（防御规则热更或动态正则导致的内存泄漏）
     */
    static final int MAX_PATTERN_CACHE_SIZE = 256;

    /**
     * 逗号分隔列表预解析 LRU 缓存容量上限（加速 IN / CIDR 热路径判定）
     */
    static final int MAX_SPLIT_CACHE_SIZE = 512;

    /**
     * REGEX 单次待匹配输入字符串最大允许长度（防御超长恶意 Header/Path 触发回溯耗尽 CPU）
     */
    static final int MAX_REGEX_INPUT_LENGTH = 4096;

    private static final AntPathMatcher CASE_SENSITIVE_ANT_MATCHER = createAntPathMatcher(true);
    private static final AntPathMatcher CASE_INSENSITIVE_ANT_MATCHER = createAntPathMatcher(false);

    /**
     * 守护有界 LRU 缓存的互斥锁（使用 ReentrantLock 替代 synchronized，杜绝虚拟线程 Carrier Pinning）
     */
    private final ReentrantLock cacheLock = new ReentrantLock();

    /**
     * 正则表达式有界 LRU 编译缓存: key = pattern:caseSensitive
     */
    private final Map<String, Pattern> patternCache = new LinkedHashMap<>(16, 0.75f, true) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<String, Pattern> eldest) {
            return size() > MAX_PATTERN_CACHE_SIZE;
        }
    };

    /**
     * 逗号分隔期望值预切分有界 LRU 缓存
     */
    private final Map<String, List<String>> splitCache = new LinkedHashMap<>(16, 0.75f, true) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<String, List<String>> eldest) {
            return size() > MAX_SPLIT_CACHE_SIZE;
        }
    };

    /**
     * 执行单条件谓词匹配判断
     *
     * @param condition   匹配条件
     * @param actualValue 实际提取到的值（可为 null）
     * @return true 表示符合条件，false 表示不符合
     */
    public boolean matches(TrafficCondition condition, String actualValue) {
        if (condition == null) {
            return true;
        }

        TrafficMatchOperator operator = condition.getOperator();
        if (operator == null) {
            operator = TrafficMatchOperator.EXACT;
        }

        return switch (operator) {
            case EXACT -> matchExact(condition, actualValue);
            case NOT_EXACT -> !matchExact(condition, actualValue);
            case IN -> matchIn(condition, actualValue);
            case NOT_IN -> !matchIn(condition, actualValue);
            case PREFIX -> matchPrefix(condition, actualValue);
            case NOT_PREFIX -> !matchPrefix(condition, actualValue);
            case SUFFIX -> matchSuffix(condition, actualValue);
            case NOT_SUFFIX -> !matchSuffix(condition, actualValue);
            case CONTAINS -> matchContains(condition, actualValue);
            case NOT_CONTAINS -> !matchContains(condition, actualValue);
            case REGEX -> matchRegex(condition, actualValue);
            case CIDR -> matchCidr(condition, actualValue);
            case NOT_CIDR -> !matchCidr(condition, actualValue);
            case ANT_PATH -> matchAntPath(condition, actualValue);
            case EXISTS -> matchExists(actualValue);
            case NOT_EXISTS -> !matchExists(actualValue);
        };
    }

    /**
     * 精确匹配
     */
    private boolean matchExact(TrafficCondition condition, String actualValue) {
        return equalsString(actualValue, condition.getExpectedValue(), condition.isCaseSensitive());
    }

    /**
     * 集合包含匹配（支持 expectedValues 列表以及预切分缓存的逗号分隔 expectedValue）
     */
    private boolean matchIn(TrafficCondition condition, String actualValue) {
        if (actualValue == null) {
            return false;
        }

        List<String> expectedValues = condition.getExpectedValues();
        boolean caseSensitive = condition.isCaseSensitive();

        // 1. 优先匹配 expectedValues 集合
        if (expectedValues != null && !expectedValues.isEmpty()) {
            for (String expected : expectedValues) {
                if (equalsString(actualValue, expected, caseSensitive)) {
                    return true;
                }
            }
        }

        // 2. 兜底匹配逗号分隔的 expectedValue（经有界 LRU 预切分缓存）
        String expectedValue = condition.getExpectedValue();
        if (expectedValue != null && !expectedValue.isBlank()) {
            List<String> items = getOrSplitCommaList(expectedValue);
            for (String item : items) {
                if (equalsString(actualValue, item, caseSensitive)) {
                    return true;
                }
            }
        }

        return false;
    }

    /**
     * IP/CIDR 网段归属匹配（复用 ateng-boot-core CidrMatcher 纯字节零 DNS 校验，兼容 IPv4 与 IPv6）
     */
    private boolean matchCidr(TrafficCondition condition, String actualValue) {
        String normalizedIp = TrafficSanitizer.extractValidIpCandidate(actualValue);
        if (normalizedIp == null) {
            return false;
        }

        List<String> expectedValues = condition.getExpectedValues();
        if (expectedValues != null && !expectedValues.isEmpty()) {
            for (String cidr : expectedValues) {
                if (cidr != null && !cidr.isBlank() && CidrMatcher.matches(normalizedIp, cidr.trim())) {
                    return true;
                }
            }
        }

        String expectedValue = condition.getExpectedValue();
        if (expectedValue != null && !expectedValue.isBlank()) {
            List<String> cidrs = getOrSplitCommaList(expectedValue);
            for (String cidr : cidrs) {
                if (CidrMatcher.matches(normalizedIp, cidr)) {
                    return true;
                }
            }
        }

        return false;
    }

    /**
     * Ant 风格路径通配符匹配（支持 {@code *}、{@code **}、{@code ?}，如 {@code /api/v1/orders/**}）
     */
    private boolean matchAntPath(TrafficCondition condition, String actualValue) {
        if (actualValue == null) {
            return false;
        }
        String pattern = condition.getExpectedValue();
        if (pattern == null || pattern.isBlank()) {
            return false;
        }
        AntPathMatcher matcher = condition.isCaseSensitive()
                ? CASE_SENSITIVE_ANT_MATCHER
                : CASE_INSENSITIVE_ANT_MATCHER;
        return matcher.match(pattern.trim(), actualValue);
    }

    /**
     * 存在性匹配（字段值非 null 且非纯空白字符）
     */
    private boolean matchExists(String actualValue) {
        return actualValue != null && !actualValue.isBlank();
    }

    /**
     * 辅助字符串判等，依据 caseSensitive 执行区分大小写或忽略大小写比较
     */
    private boolean equalsString(String actual, String expected, boolean caseSensitive) {
        if (actual == null) {
            return expected == null;
        }
        if (expected == null) {
            return false;
        }
        return caseSensitive ? actual.equals(expected) : actual.equalsIgnoreCase(expected);
    }

    /**
     * 前缀匹配
     */
    private boolean matchPrefix(TrafficCondition condition, String actualValue) {
        if (actualValue == null) {
            return false;
        }
        String prefix = condition.getExpectedValue();
        if (prefix == null) {
            return false;
        }
        if (condition.isCaseSensitive()) {
            return actualValue.startsWith(prefix);
        }
        return actualValue.regionMatches(true, 0, prefix, 0, prefix.length());
    }

    /**
     * 后缀匹配
     */
    private boolean matchSuffix(TrafficCondition condition, String actualValue) {
        if (actualValue == null) {
            return false;
        }
        String suffix = condition.getExpectedValue();
        if (suffix == null) {
            return false;
        }
        if (condition.isCaseSensitive()) {
            return actualValue.endsWith(suffix);
        }
        int toffset = actualValue.length() - suffix.length();
        if (toffset < 0) {
            return false;
        }
        return actualValue.regionMatches(true, toffset, suffix, 0, suffix.length());
    }

    /**
     * 包含匹配（子串包含）
     */
    private boolean matchContains(TrafficCondition condition, String actualValue) {
        if (actualValue == null) {
            return false;
        }
        String sub = condition.getExpectedValue();
        if (sub == null) {
            return false;
        }
        if (condition.isCaseSensitive()) {
            return actualValue.contains(sub);
        }
        int max = actualValue.length() - sub.length();
        if (max < 0) {
            return false;
        }
        for (int i = 0; i <= max; i++) {
            if (actualValue.regionMatches(true, i, sub, 0, sub.length())) {
                return true;
            }
        }
        return false;
    }

    /**
     * 正则表达式匹配（强制执行长度护栏与嵌套量词 ReDoS 静态拦截）
     */
    private boolean matchRegex(TrafficCondition condition, String actualValue) {
        if (actualValue == null) {
            return false;
        }
        if (actualValue.length() > MAX_REGEX_INPUT_LENGTH) {
            log.warn("[TrafficPredicateMatcher] REGEX 待匹配输入超长 ({} > {})，为防御 ReDoS 直接判定未命中",
                    actualValue.length(), MAX_REGEX_INPUT_LENGTH);
            return false;
        }
        String regex = condition.getExpectedValue();
        if (regex == null || regex.isEmpty()) {
            return false;
        }

        // 先走有界 LRU 缓存快速命中，仅在缓存未命中时执行词法 ReDoS 检测与 Pattern.compile
        Pattern pattern = getOrCreatePattern(regex, condition.isCaseSensitive());
        if (pattern == null) {
            return false;
        }
        return pattern.matcher(actualValue).matches();
    }

    /**
     * 从有界 LRU 缓存获取或校验并编译正则表达式
     */
    private Pattern getOrCreatePattern(String regex, boolean caseSensitive) {
        String cacheKey = buildCacheKey(regex, caseSensitive);
        cacheLock.lock();
        try {
            Pattern cached = patternCache.get(cacheKey);
            if (cached != null) {
                return cached;
            }
        } finally {
            if (cacheLock.isHeldByCurrentThread()) {
                cacheLock.unlock();
            }
        }

        if (!TrafficRuleValidator.isLexicallySafeRegex(regex)) {
            log.warn("[TrafficPredicateMatcher] 拒绝执行超长或含 ReDoS 嵌套量词风险的正则 [regex='{}']",
                    TrafficSanitizer.sanitizeForLog(regex, 64));
            return null;
        }

        Pattern compiled;
        try {
            int flags = caseSensitive ? 0 : Pattern.CASE_INSENSITIVE;
            compiled = Pattern.compile(regex, flags);
        } catch (PatternSyntaxException e) {
            log.warn("[TrafficPredicateMatcher] 正则表达式语法非法，忽略该规则判定 [regex='{}', caseSensitive={}]",
                    TrafficSanitizer.sanitizeForLog(regex, 64), caseSensitive);
            return null;
        }

        cacheLock.lock();
        try {
            Pattern existing = patternCache.get(cacheKey);
            if (existing != null) {
                return existing;
            }
            patternCache.put(cacheKey, compiled);
            return compiled;
        } finally {
            if (cacheLock.isHeldByCurrentThread()) {
                cacheLock.unlock();
            }
        }
    }

    /**
     * 从有界 LRU 缓存获取逗号分隔解析结果，避免热路径反复触发正则切分与临时数组分配
     */
    private List<String> getOrSplitCommaList(String csv) {
        cacheLock.lock();
        try {
            List<String> cached = splitCache.get(csv);
            if (cached != null) {
                return cached;
            }
        } finally {
            if (cacheLock.isHeldByCurrentThread()) {
                cacheLock.unlock();
            }
        }

        List<String> parsed = new ArrayList<>();
        int start = 0;
        int len = csv.length();
        while (start <= len) {
            int comma = csv.indexOf(',', start);
            String token = comma >= 0 ? csv.substring(start, comma) : csv.substring(start);
            String trimmed = token.trim();
            if (!trimmed.isEmpty()) {
                parsed.add(trimmed);
            }
            if (comma < 0) {
                break;
            }
            start = comma + 1;
        }
        List<String> immutable = parsed.isEmpty() ? Collections.emptyList() : List.copyOf(parsed);

        cacheLock.lock();
        try {
            List<String> existing = splitCache.get(csv);
            if (existing != null) {
                return existing;
            }
            splitCache.put(csv, immutable);
            return immutable;
        } finally {
            if (cacheLock.isHeldByCurrentThread()) {
                cacheLock.unlock();
            }
        }
    }

    private static AntPathMatcher createAntPathMatcher(boolean caseSensitive) {
        AntPathMatcher matcher = new AntPathMatcher();
        matcher.setCaseSensitive(caseSensitive);
        return matcher;
    }

    private static String buildCacheKey(String regex, boolean caseSensitive) {
        return regex + ":" + caseSensitive;
    }

    int getPatternCacheSize() {
        cacheLock.lock();
        try {
            return patternCache.size();
        } finally {
            if (cacheLock.isHeldByCurrentThread()) {
                cacheLock.unlock();
            }
        }
    }

    boolean isPatternCached(String regex, boolean caseSensitive) {
        cacheLock.lock();
        try {
            return patternCache.containsKey(buildCacheKey(regex, caseSensitive));
        } finally {
            if (cacheLock.isHeldByCurrentThread()) {
                cacheLock.unlock();
            }
        }
    }

    int getSplitCacheSize() {
        cacheLock.lock();
        try {
            return splitCache.size();
        } finally {
            if (cacheLock.isHeldByCurrentThread()) {
                cacheLock.unlock();
            }
        }
    }

    /**
     * 清理正则编译与列表解析缓存
     */
    public void clearCache() {
        cacheLock.lock();
        try {
            patternCache.clear();
            splitCache.clear();
        } finally {
            if (cacheLock.isHeldByCurrentThread()) {
                cacheLock.unlock();
            }
        }
    }
}
