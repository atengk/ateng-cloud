package io.github.atengk.cloud.traffic.rule.validator;

import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.cloud.traffic.code.TrafficResultCode;
import io.github.atengk.cloud.traffic.rule.hash.StickyHashPartitioner;
import io.github.atengk.cloud.traffic.rule.model.TrafficCondition;
import io.github.atengk.cloud.traffic.rule.model.TrafficFieldSource;
import io.github.atengk.cloud.traffic.rule.model.TrafficMatchOperator;
import io.github.atengk.cloud.traffic.rule.model.TrafficRule;
import io.github.atengk.cloud.traffic.util.TrafficSanitizer;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;

import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

/**
 * 流量分流规则全量语义校验器（Fail-Fast &amp; Nacos Fail-Safe 统一真理源）
 *
 * <p>在启动期静态配置校验与 Nacos 动态热更前执行全量语义防卫，任一规则存在缺陷立即抛出
 * {@link BusinessException}（错误码 {@link TrafficResultCode#INVALID_TRAFFIC_RULE} {@code 4213}），
 * 防止畸形规则污染内存或触发 ReDoS/全量误染色：
 * <ul>
 *     <li>校验规则非空、同批非空 {@code id} 唯一性；</li>
 *     <li>校验 {@code targetTag} 合法字符集（允许基线保留字）与可选 {@code laneName} 格式；</li>
 *     <li>校验 {@code percentage}、{@code percentageDecimal}、{@code percentageRange} 数值边界与 {@code hashKeyName} 完备性；</li>
 *     <li>校验 {@code [validFrom, validTo)} 时间窗合法性；</li>
 *     <li>校验每条谓词条件的字段名、非空期望值、{@code CIDR/NOT_CIDR} 纯字节网段格式与 {@code REGEX} 长度/语法/ReDoS 风险。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public final class TrafficRuleValidator {

    /**
     * REGEX 正则模式最大允许字符长度（防御超长恶意正则）
     */
    public static final int MAX_REGEX_LENGTH = 256;

    /**
     * 静态检测高危 ReDoS 嵌套量词模式（如 {@code (a+)+}、{@code (.*)+}、{@code (\d+){2,}} 等指数回溯风险）
     */
    private static final Pattern NESTED_QUANTIFIER_PATTERN = Pattern.compile(
            "\\([^()]*[+*][^()]*\\)[+*?]|\\([^()]*[+*][^()]*\\)\\{\\d+,|\\([^()]*\\{\\d+,\\d*\\}[^()]*\\)[+*]");

    private TrafficRuleValidator() {
    }

    /**
     * 校验整批流量分流规则列表语义合法性
     *
     * @param rules 规则列表（null 或空列表视作合法空规则集）
     * @throws BusinessException 存在非法规则时抛出 4213 业务异常
     */
    public static void validateRules(@Nullable List<TrafficRule> rules) {
        if (rules == null || rules.isEmpty()) {
            return;
        }
        Set<String> seenIds = new HashSet<>(rules.size());
        for (int i = 0; i < rules.size(); i++) {
            TrafficRule rule = rules.get(i);
            if (rule == null) {
                throw invalid("第 " + i + " 条流量规则不能为 null");
            }
            if (StringUtils.hasText(rule.getId())) {
                String normalizedId = rule.getId().trim();
                if (!seenIds.add(normalizedId)) {
                    throw invalid("存在重复的流量规则 ID: '" + TrafficSanitizer.sanitizeForLog(normalizedId, 64) + "'");
                }
            }
            validateRule(rule, i);
        }
    }

    /**
     * 校验单条流量分流规则语义合法性
     *
     * @param rule 流量规则
     * @throws BusinessException 规则非法时抛出 4213 业务异常
     */
    public static void validateRule(@Nullable TrafficRule rule) {
        validateRule(rule, 0);
    }

    private static void validateRule(@Nullable TrafficRule rule, int index) {
        if (rule == null) {
            throw invalid("第 " + index + " 条流量规则不能为 null");
        }
        String ruleLabel = StringUtils.hasText(rule.getId())
                ? "ruleId='" + TrafficSanitizer.sanitizeForLog(rule.getId().trim(), 64) + "'"
                : "index=" + index;

        // 1. 校验 targetTag（必填，且须为合法标签或基线保留字）
        String targetTag = rule.getTargetTag();
        if (!StringUtils.hasText(targetTag)) {
            throw invalid("流量规则 [" + ruleLabel + "] 的 targetTag 不能为空");
        }
        String trimmedTag = targetTag.trim();
        if (!TrafficSanitizer.isBaselineTag(trimmedTag) && !TrafficSanitizer.isValidTagFormat(trimmedTag)) {
            throw invalid("流量规则 [" + ruleLabel + "] 的 targetTag 非法: '"
                    + TrafficSanitizer.sanitizeForLog(trimmedTag, 64) + "'（仅允许 [A-Za-z0-9._-]{1,64}）");
        }

        // 2. 校验可选 laneName 与 id 元数据格式
        if (StringUtils.hasText(rule.getId()) && TrafficSanitizer.sanitizeMetadataValue(rule.getId()) == null) {
            throw invalid("流量规则 [" + ruleLabel + "] 的 id 包含非法字符或超出 128 字符限制");
        }
        if (StringUtils.hasText(rule.getLaneName()) && TrafficSanitizer.sanitizeMetadataValue(rule.getLaneName()) == null) {
            throw invalid("流量规则 [" + ruleLabel + "] 的 laneName 包含非法字符或超出 128 字符限制");
        }

        // 3. 校验生效时间窗 [validFrom, validTo)
        if (rule.getValidFrom() != null && rule.getValidTo() != null
                && !rule.getValidFrom().isBefore(rule.getValidTo())) {
            throw invalid("流量规则 [" + ruleLabel + "] 的时间窗非法: validFrom (" + rule.getValidFrom()
                    + ") 必须早于 validTo (" + rule.getValidTo() + ")");
        }

        // 4. 校验比例放量参数及哈希键字段完备性
        boolean needsHashKey = false;
        int[] range = rule.getPercentageRange();
        if (range != null) {
            if (range.length != 2 || !StickyHashPartitioner.isValidRange(range[0], range[1])) {
                throw invalid("流量规则 [" + ruleLabel + "] 的 percentageRange 非法: 必须满足长度为 2 且 0 <= min < max <= 100");
            }
            if (!(range[0] == 0 && range[1] == 100)) {
                needsHashKey = true;
            }
        }
        Double decimal = rule.getPercentageDecimal();
        if (decimal != null) {
            if (!Double.isFinite(decimal) || decimal < 0.0d || decimal > 100.0d) {
                throw invalid("流量规则 [" + ruleLabel + "] 的 percentageDecimal 越界: " + decimal + "（要求 0.0 ~ 100.0）");
            }
            if (range == null && decimal > 0.0d && decimal < 100.0d) {
                needsHashKey = true;
            }
        }
        Integer percentage = rule.getPercentage();
        if (percentage != null) {
            if (percentage < 0 || percentage > 100) {
                throw invalid("流量规则 [" + ruleLabel + "] 的 percentage 越界: " + percentage + "（要求 0 ~ 100）");
            }
            if (range == null && decimal == null && percentage > 0 && percentage < 100) {
                needsHashKey = true;
            }
        }
        if (needsHashKey && requiresFieldName(rule.getHashKeySource()) && !StringUtils.hasText(rule.getHashKeyName())) {
            throw invalid("流量规则 [" + ruleLabel + "] 指定了 hashKeySource=" + rule.getHashKeySource()
                    + "，但缺少必填的 hashKeyName");
        }

        // 5. 逐条校验谓词条件
        List<TrafficCondition> conditions = rule.getConditions();
        if (conditions != null) {
            for (int cIdx = 0; cIdx < conditions.size(); cIdx++) {
                validateCondition(conditions.get(cIdx), ruleLabel, cIdx);
            }
        }
    }

    private static void validateCondition(@Nullable TrafficCondition condition, String ruleLabel, int condIndex) {
        if (condition == null) {
            throw invalid("流量规则 [" + ruleLabel + "] 的第 " + condIndex + " 条条件不能为 null");
        }
        TrafficFieldSource source = condition.getFieldSource() != null
                ? condition.getFieldSource() : TrafficFieldSource.HEADER;
        if (requiresFieldName(source) && !StringUtils.hasText(condition.getFieldName())) {
            throw invalid("流量规则 [" + ruleLabel + "] 第 " + condIndex + " 条条件 (source=" + source + ") 缺少必填 fieldName");
        }

        TrafficMatchOperator op = condition.getOperator() != null
                ? condition.getOperator() : TrafficMatchOperator.EXACT;
        if (op == TrafficMatchOperator.EXISTS || op == TrafficMatchOperator.NOT_EXISTS) {
            return;
        }

        boolean hasSingle = StringUtils.hasText(condition.getExpectedValue());
        boolean hasMulti = hasNonBlankElements(condition.getExpectedValues());

        if (op == TrafficMatchOperator.IN || op == TrafficMatchOperator.NOT_IN
                || op == TrafficMatchOperator.CIDR || op == TrafficMatchOperator.NOT_CIDR) {
            if (!hasSingle && !hasMulti) {
                throw invalid("流量规则 [" + ruleLabel + "] 第 " + condIndex + " 条条件 (operator=" + op
                        + ") 必须提供非空的 expectedValue 或 expectedValues");
            }
            if (op == TrafficMatchOperator.CIDR || op == TrafficMatchOperator.NOT_CIDR) {
                validateCidrEntries(condition, ruleLabel, condIndex);
            }
            return;
        }

        if (!hasSingle) {
            throw invalid("流量规则 [" + ruleLabel + "] 第 " + condIndex + " 条条件 (operator=" + op
                    + ") 必须提供非空的 expectedValue");
        }

        if (op == TrafficMatchOperator.REGEX) {
            validateRegexPattern(condition.getExpectedValue(), condition.isCaseSensitive(), ruleLabel, condIndex);
        }
    }

    private static void validateCidrEntries(TrafficCondition condition, String ruleLabel, int condIndex) {
        List<String> values = condition.getExpectedValues();
        if (values != null) {
            for (String entry : values) {
                if (StringUtils.hasText(entry) && !TrafficSanitizer.isValidCidrOrIp(entry)) {
                    throw invalid("流量规则 [" + ruleLabel + "] 第 " + condIndex + " 条条件包含非法 IP/CIDR: '"
                            + TrafficSanitizer.sanitizeForLog(entry, 64) + "'");
                }
            }
        }
        String single = condition.getExpectedValue();
        if (StringUtils.hasText(single)) {
            for (String item : single.split(",")) {
                if (StringUtils.hasText(item) && !TrafficSanitizer.isValidCidrOrIp(item)) {
                    throw invalid("流量规则 [" + ruleLabel + "] 第 " + condIndex + " 条条件包含非法 IP/CIDR: '"
                            + TrafficSanitizer.sanitizeForLog(item, 64) + "'");
                }
            }
        }
    }

    /**
     * 静态词法检测正则表达式长度与潜在嵌套量词 ReDoS 风险（不触发 {@link Pattern#compile}，适合配合编译缓存热路径调用）
     *
     * @param regex 正则表达式
     * @return true 表示通过词法长度与 ReDoS 防卫校验
     */
    public static boolean isLexicallySafeRegex(@Nullable String regex) {
        if (!StringUtils.hasText(regex) || regex.length() > MAX_REGEX_LENGTH) {
            return false;
        }
        return !NESTED_QUANTIFIER_PATTERN.matcher(regex).find();
    }

    /**
     * 静态检测正则表达式长度、编译语法与潜在嵌套量词 ReDoS 风险
     *
     * @param regex         正则表达式
     * @param caseSensitive 是否区分大小写
     * @return true 表示安全可编译
     */
    public static boolean isSafeRegex(@Nullable String regex, boolean caseSensitive) {
        if (!isLexicallySafeRegex(regex)) {
            return false;
        }
        try {
            Pattern.compile(regex, caseSensitive ? 0 : Pattern.CASE_INSENSITIVE);
            return true;
        } catch (PatternSyntaxException ex) {
            return false;
        }
    }

    private static void validateRegexPattern(String regex, boolean caseSensitive, String ruleLabel, int condIndex) {
        if (regex.length() > MAX_REGEX_LENGTH) {
            throw invalid("流量规则 [" + ruleLabel + "] 第 " + condIndex + " 条 REGEX 条件超长 ("
                    + regex.length() + " > " + MAX_REGEX_LENGTH + ")");
        }
        if (NESTED_QUANTIFIER_PATTERN.matcher(regex).find()) {
            throw invalid("流量规则 [" + ruleLabel + "] 第 " + condIndex + " 条 REGEX 条件包含高危嵌套量词 (ReDoS 风险): '"
                    + TrafficSanitizer.sanitizeForLog(regex, 64) + "'");
        }
        try {
            Pattern.compile(regex, caseSensitive ? 0 : Pattern.CASE_INSENSITIVE);
        } catch (PatternSyntaxException ex) {
            throw invalid("流量规则 [" + ruleLabel + "] 第 " + condIndex + " 条 REGEX 语法非法: "
                    + TrafficSanitizer.sanitizeForLog(ex.getDescription(), 128), ex);
        }
    }

    private static boolean requiresFieldName(@Nullable TrafficFieldSource source) {
        return source == TrafficFieldSource.HEADER
                || source == TrafficFieldSource.QUERY
                || source == TrafficFieldSource.COOKIE;
    }

    private static boolean hasNonBlankElements(@Nullable List<String> list) {
        if (list == null || list.isEmpty()) {
            return false;
        }
        for (String item : list) {
            if (StringUtils.hasText(item)) {
                return true;
            }
        }
        return false;
    }

    private static BusinessException invalid(String message) {
        return new BusinessException(TrafficResultCode.INVALID_TRAFFIC_RULE, message);
    }

    private static BusinessException invalid(String message, Throwable cause) {
        return new BusinessException(TrafficResultCode.INVALID_TRAFFIC_RULE, message, cause);
    }
}
