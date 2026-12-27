package io.github.atengk.cloud.traffic.rule.matcher;

import io.github.atengk.cloud.traffic.rule.hash.StickyHashPartitioner;
import io.github.atengk.cloud.traffic.rule.model.TrafficCondition;
import io.github.atengk.cloud.traffic.rule.model.TrafficConditionRelation;
import io.github.atengk.cloud.traffic.rule.model.TrafficFieldSource;
import io.github.atengk.cloud.traffic.rule.model.TrafficRule;
import io.github.atengk.cloud.traffic.util.TrafficSanitizer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.lang.Nullable;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;

/**
 * 纳秒级高性能全链路流量染色与金丝雀灰度规则决策引擎
 *
 * <p>核心评估管线（严格短路与零分配热路径）：
 * <ol>
 *     <li>优先走零分配预排序快速通道（当输入规则已全量启用且按 {@code priority} 升序排列时直接原地遍历）；</li>
 *     <li>依次校验规则启用态、{@code applyServices} 目标应用归属与 {@code [validFrom, validTo)} 生效时间窗；</li>
 *     <li>执行多维谓词（Header/Query/Cookie/Path/Method/UserId/TenantId/IP）快速失败判定；</li>
 *     <li>按严格优先级 {@code percentageRange -> percentageDecimal -> percentage} 执行带可选正交盐值（{@code hashSalt}）
 *     的 MurmurHash3 粘性切流，任意 100% 全量表达在缺 {@code hashKey} 时直接命中。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-29
 */
public class TrafficRuleMatcher {

    private static final Logger log = LoggerFactory.getLogger(TrafficRuleMatcher.class);

    private final StickyHashPartitioner stickyHashPartitioner;
    private final TrafficPredicateMatcher predicateMatcher;
    private final Clock clock;

    public TrafficRuleMatcher() {
        this(new StickyHashPartitioner(), new TrafficPredicateMatcher(), Clock.systemUTC());
    }

    public TrafficRuleMatcher(StickyHashPartitioner stickyHashPartitioner, TrafficPredicateMatcher predicateMatcher) {
        this(stickyHashPartitioner, predicateMatcher, Clock.systemUTC());
    }

    public TrafficRuleMatcher(@Nullable StickyHashPartitioner stickyHashPartitioner,
                              @Nullable TrafficPredicateMatcher predicateMatcher,
                              @Nullable Clock clock) {
        this.stickyHashPartitioner = stickyHashPartitioner != null ? stickyHashPartitioner : new StickyHashPartitioner();
        this.predicateMatcher = predicateMatcher != null ? predicateMatcher : new TrafficPredicateMatcher();
        this.clock = clock != null ? clock : Clock.systemUTC();
    }

    /**
     * 评估规则列表并返回首个命中的流量染色标签
     *
     * @param rules   规则列表
     * @param context 评估上下文
     * @return 命中的流量染色标签（如 {@code gray}、{@code v2}），未命中返回 null
     */
    public String matchTag(List<TrafficRule> rules, TrafficEvaluationContext context) {
        return matchTag(rules, context, null);
    }

    /**
     * 按当前应用名评估规则列表并返回首个命中的流量染色标签
     *
     * @param rules       规则列表
     * @param context     评估上下文
     * @param serviceName 当前应用名称（{@code spring.application.name}，可为 null）
     * @return 命中的流量染色标签，未命中返回 null
     */
    public String matchTag(List<TrafficRule> rules, TrafficEvaluationContext context, @Nullable String serviceName) {
        TrafficRule matchedRule = matchRule(rules, context, serviceName);
        return matchedRule != null ? matchedRule.getTargetTag() : null;
    }

    /**
     * 评估规则列表并返回首个命中的流量规则
     *
     * @param rules   规则列表
     * @param context 评估上下文
     * @return 命中的流量规则，未命中返回 null
     */
    public TrafficRule matchRule(List<TrafficRule> rules, TrafficEvaluationContext context) {
        return matchRule(rules, context, null, null);
    }

    /**
     * 按当前应用名评估规则列表并返回首个命中的流量规则
     *
     * @param rules       规则列表
     * @param context     评估上下文
     * @param serviceName 当前应用名（用于匹配 {@code applyServices}，可为 null）
     * @return 命中的流量规则，未命中返回 null
     */
    public TrafficRule matchRule(List<TrafficRule> rules, TrafficEvaluationContext context, @Nullable String serviceName) {
        return matchRule(rules, context, serviceName, null);
    }

    /**
     * 按指定应用名与评估时刻执行规则列表匹配
     *
     * @param rules          规则列表
     * @param context        评估上下文
     * @param serviceName    当前应用名（可为 null）
     * @param evaluationTime 评估时刻（为 null 时取引擎时钟当前时刻）
     * @return 命中的流量规则，未命中返回 null
     */
    public TrafficRule matchRule(List<TrafficRule> rules,
                                 TrafficEvaluationContext context,
                                 @Nullable String serviceName,
                                 @Nullable Instant evaluationTime) {
        if (rules == null || rules.isEmpty() || context == null) {
            return null;
        }

        List<TrafficRule> orderedRules = prepareOrderedRules(rules);
        if (orderedRules.isEmpty()) {
            return null;
        }

        Instant now = evaluationTime != null ? evaluationTime : clock.instant();
        for (TrafficRule rule : orderedRules) {
            if (rule == null || !rule.isEnabled()) {
                continue;
            }
            if (matches(rule, context, serviceName, now)) {
                if (log.isDebugEnabled()) {
                    log.debug("[TrafficRuleMatcher] 请求命中流量灰度规则 [ruleId='{}', name='{}', priority={}, targetTag='{}', lane='{}']",
                            TrafficSanitizer.sanitizeForLog(rule.getId(), 64),
                            TrafficSanitizer.sanitizeForLog(rule.getName(), 64),
                            rule.getPriority(),
                            TrafficSanitizer.sanitizeForLog(rule.getTargetTag(), 64),
                            TrafficSanitizer.sanitizeForLog(rule.getLaneName(), 64));
                }
                return rule;
            }
        }

        return null;
    }

    /**
     * 判定单条规则是否整体命中（启用态 + 应用归属 + 时间窗 + 多维条件 + 百分比放量）
     *
     * @param rule    流量规则
     * @param context 评估上下文
     * @return true 表示命中
     */
    public boolean matches(TrafficRule rule, TrafficEvaluationContext context) {
        return matches(rule, context, null, null);
    }

    /**
     * 按指定应用名与时刻判定单条规则是否整体命中
     *
     * @param rule           流量规则
     * @param context        评估上下文
     * @param serviceName    当前应用名（可为 null）
     * @param evaluationTime 评估时刻（为 null 时取当前时刻）
     * @return true 表示命中
     */
    public boolean matches(TrafficRule rule,
                           TrafficEvaluationContext context,
                           @Nullable String serviceName,
                           @Nullable Instant evaluationTime) {
        if (rule == null || !rule.isEnabled() || context == null) {
            return false;
        }
        // 1. 应用归属过滤（applyServices 为空表示全应用生效）
        if (!rule.appliesToService(serviceName)) {
            return false;
        }
        // 2. 生效时间窗校验 [validFrom, validTo)
        Instant now = evaluationTime != null ? evaluationTime : clock.instant();
        if (!rule.isActiveAt(now)) {
            return false;
        }
        // 3. 多维谓词条件评估
        if (!matchesConditions(rule, context)) {
            return false;
        }
        // 4. 一致性哈希比例放量判定
        return matchesPercentage(rule, context);
    }

    /**
     * 执行带全量逐规则追踪的模拟评估（专供 {@code /actuator/traffic/simulate} 诊断沙箱使用，100% 无副作用）
     *
     * @param rules          规则列表
     * @param context        评估上下文
     * @param serviceName    模拟评估的目标应用名
     * @param evaluationTime 评估时刻（可为 null）
     * @return 包含首个命中规则与逐条规则命中/跳过原因的追踪快照
     */
    public EvaluationTraceResult evaluateWithTrace(@Nullable List<TrafficRule> rules,
                                                   @Nullable TrafficEvaluationContext context,
                                                   @Nullable String serviceName,
                                                   @Nullable Instant evaluationTime) {
        if (rules == null || rules.isEmpty() || context == null) {
            return new EvaluationTraceResult(null, Collections.emptyList());
        }

        List<TrafficRule> sorted = new ArrayList<>(rules.size());
        for (TrafficRule rule : rules) {
            if (rule != null) {
                sorted.add(rule);
            }
        }
        if (sorted.size() > 1) {
            sorted.sort(Comparator.comparingInt(TrafficRule::getPriority));
        }

        Instant now = evaluationTime != null ? evaluationTime : clock.instant();
        TrafficRule matchedRule = null;
        List<RuleTrace> traces = new ArrayList<>(sorted.size());

        for (TrafficRule rule : sorted) {
            if (matchedRule != null) {
                traces.add(new RuleTrace(rule.getId(), rule.getName(), rule.getPriority(),
                        rule.getTargetTag(), rule.getLaneName(), false, "SKIPPED_AFTER_MATCH",
                        Collections.emptyList(), null, null, null, rule.getHashSalt()));
                continue;
            }

            if (!rule.isEnabled()) {
                traces.add(new RuleTrace(rule.getId(), rule.getName(), rule.getPriority(),
                        rule.getTargetTag(), rule.getLaneName(), false, "DISABLED",
                        Collections.emptyList(), null, null, null, rule.getHashSalt()));
                continue;
            }
            if (!rule.appliesToService(serviceName)) {
                traces.add(new RuleTrace(rule.getId(), rule.getName(), rule.getPriority(),
                        rule.getTargetTag(), rule.getLaneName(), false, "SERVICE_MISMATCH",
                        Collections.emptyList(), null, null, null, rule.getHashSalt()));
                continue;
            }
            if (!rule.isActiveAt(now)) {
                traces.add(new RuleTrace(rule.getId(), rule.getName(), rule.getPriority(),
                        rule.getTargetTag(), rule.getLaneName(), false, "OUT_OF_TIME_WINDOW",
                        Collections.emptyList(), null, null, null, rule.getHashSalt()));
                continue;
            }

            List<ConditionTrace> conditionTraces = evaluateConditionTraces(rule, context);
            boolean conditionsHit = isConditionsHit(rule, conditionTraces);
            if (!conditionsHit) {
                traces.add(new RuleTrace(rule.getId(), rule.getName(), rule.getPriority(),
                        rule.getTargetTag(), rule.getLaneName(), false, "CONDITIONS_NOT_MET",
                        conditionTraces, null, null, null, rule.getHashSalt()));
                continue;
            }

            String hashKey = extractHashKey(rule, context);
            String salt = rule.getHashSalt();
            Integer bucket = (hashKey != null && !hashKey.isBlank())
                    ? stickyHashPartitioner.partition(hashKey, salt) : null;
            Integer basisPoint = (hashKey != null && !hashKey.isBlank())
                    ? stickyHashPartitioner.partitionBasisPoints(hashKey, salt) : null;

            boolean percentageHit = matchesPercentage(rule, context);
            if (!percentageHit) {
                traces.add(new RuleTrace(rule.getId(), rule.getName(), rule.getPriority(),
                        rule.getTargetTag(), rule.getLaneName(), false, "PERCENTAGE_MISS",
                        conditionTraces, hashKey, bucket, basisPoint, salt));
                continue;
            }

            matchedRule = rule;
            traces.add(new RuleTrace(rule.getId(), rule.getName(), rule.getPriority(),
                    rule.getTargetTag(), rule.getLaneName(), true, "MATCHED",
                    conditionTraces, hashKey, bucket, basisPoint, salt));
        }

        return new EvaluationTraceResult(matchedRule, Collections.unmodifiableList(traces));
    }

    /**
     * 判定规则的多维条件是否匹配
     *
     * @param rule    流量规则
     * @param context 评估上下文
     * @return true 表示条件匹配
     */
    public boolean matchesConditions(TrafficRule rule, TrafficEvaluationContext context) {
        List<TrafficCondition> conditions = rule.getConditions();
        if (conditions == null || conditions.isEmpty()) {
            return true;
        }

        TrafficConditionRelation relation = rule.getConditionRelation();
        if (relation == null) {
            relation = TrafficConditionRelation.AND;
        }

        if (relation == TrafficConditionRelation.AND) {
            for (TrafficCondition condition : conditions) {
                if (!matchCondition(condition, context)) {
                    return false;
                }
            }
            return true;
        } else {
            for (TrafficCondition condition : conditions) {
                if (matchCondition(condition, context)) {
                    return true;
                }
            }
            return false;
        }
    }

    /**
     * 判定单个条件是否匹配
     *
     * @param condition 匹配条件
     * @param context   评估上下文
     * @return true 表示满足条件
     */
    public boolean matchCondition(TrafficCondition condition, TrafficEvaluationContext context) {
        if (condition == null) {
            return true;
        }
        String actualValue = extractFieldValue(condition.getFieldSource(), condition.getFieldName(), context);
        return predicateMatcher.matches(condition, actualValue);
    }

    /**
     * 判定规则的百分比粘性抽样是否命中（优先级：{@code percentageRange -> percentageDecimal -> percentage}）
     *
     * <p>任意 100% 全量放量表达（{@code [0, 100]}、{@code percentageDecimal >= 100.0}、
     * {@code percentage == null || percentage >= 100}）在缺失 {@code hashKey} 时直接命中。</p>
     *
     * @param rule    流量规则
     * @param context 评估上下文
     * @return true 表示命中放量
     */
    public boolean matchesPercentage(TrafficRule rule, TrafficEvaluationContext context) {
        String salt = rule.getHashSalt();

        // 1. 优先判定多版本并行分桶 percentageRange [min, max)
        int[] range = rule.getPercentageRange();
        if (range != null) {
            if (range.length != 2) {
                log.warn("[TrafficRuleMatcher] 规则 percentageRange 配置格式非法 (期望长度为 2 的数组 [min, max]，实际长度={})，判定为未命中 [ruleId='{}']",
                        range.length, TrafficSanitizer.sanitizeForLog(rule.getId(), 64));
                return false;
            }
            int min = range[0];
            int max = range[1];
            if (!StickyHashPartitioner.isValidRange(min, max)) {
                log.warn("[TrafficRuleMatcher] 规则 percentageRange 越界或颠倒 (要求 0 <= min < max <= 100，实际 [{}, {}])，判定为未命中 [ruleId='{}']",
                        min, max, TrafficSanitizer.sanitizeForLog(rule.getId(), 64));
                return false;
            }
            if (min == 0 && max == 100) {
                return true;
            }

            String hashKey = extractHashKey(rule, context);
            if (hashKey == null || hashKey.isBlank()) {
                log.debug("[TrafficRuleMatcher] 规则要求百分比区间切流但无法从上下文中提取哈希键，未命中放量 [ruleId='{}', source={}]",
                        TrafficSanitizer.sanitizeForLog(rule.getId(), 64), rule.getHashKeySource());
                return false;
            }

            return stickyHashPartitioner.isHitRange(hashKey, min, max, salt);
        }

        // 2. 次选判定万分位高精度 percentageDecimal (0.00 ~ 100.00)
        Double percentageDecimal = rule.getPercentageDecimal();
        if (percentageDecimal != null) {
            if (!Double.isFinite(percentageDecimal) || percentageDecimal <= 0.0d) {
                return false;
            }
            if (percentageDecimal >= 100.0d) {
                return true;
            }
            String hashKey = extractHashKey(rule, context);
            if (hashKey == null || hashKey.isBlank()) {
                log.debug("[TrafficRuleMatcher] 规则要求万分位小数百分比切流但无法提取哈希键，未命中放量 [ruleId='{}', source={}]",
                        TrafficSanitizer.sanitizeForLog(rule.getId(), 64), rule.getHashKeySource());
                return false;
            }
            return stickyHashPartitioner.isHit(hashKey, percentageDecimal, salt);
        }

        // 3. 平滑回退至既有整型 percentage [0, percentage)
        Integer percentage = rule.getPercentage();
        if (percentage == null || percentage >= 100) {
            return true;
        }
        if (percentage <= 0) {
            return false;
        }

        String hashKey = extractHashKey(rule, context);
        if (hashKey == null || hashKey.isBlank()) {
            log.debug("[TrafficRuleMatcher] 规则要求百分比切流但无法从上下文中提取哈希键，未命中放量 [ruleId='{}', source={}]",
                    TrafficSanitizer.sanitizeForLog(rule.getId(), 64), rule.getHashKeySource());
            return false;
        }

        return stickyHashPartitioner.isHit(hashKey, percentage, salt);
    }

    /**
     * 根据来源与字段名称从评估上下文中提取实际值
     *
     * @param source    字段来源
     * @param fieldName 字段名称（仅对 HEADER、QUERY、COOKIE 必选）
     * @param context   评估上下文
     * @return 实际值
     */
    public String extractFieldValue(TrafficFieldSource source, String fieldName, TrafficEvaluationContext context) {
        if (context == null) {
            return null;
        }
        if (source == null) {
            source = TrafficFieldSource.HEADER;
        }
        return switch (source) {
            case HEADER -> context.getHeader(fieldName);
            case QUERY -> context.getQueryParam(fieldName);
            case COOKIE -> context.getCookie(fieldName);
            case PATH -> context.getPath();
            case METHOD -> context.getMethod();
            case USER_ID -> context.getUserId();
            case TENANT_ID -> context.getTenantId();
            case IP -> context.getClientIp();
        };
    }

    /**
     * 提取用于一致性哈希计算的种子键
     *
     * @param rule    流量规则
     * @param context 评估上下文
     * @return 哈希种子键
     */
    public String extractHashKey(TrafficRule rule, TrafficEvaluationContext context) {
        if (rule == null || context == null) {
            return null;
        }
        TrafficFieldSource source = rule.getHashKeySource();
        if (source == null) {
            source = TrafficFieldSource.USER_ID;
        }
        return extractFieldValue(source, rule.getHashKeyName(), context);
    }

    public StickyHashPartitioner getStickyHashPartitioner() {
        return stickyHashPartitioner;
    }

    public TrafficPredicateMatcher getPredicateMatcher() {
        return predicateMatcher;
    }

    /**
     * 零分配快速路径校验：当入参列表已按 {@code priority} 升序排列（即使包含已禁用规则）时直接原地返回原列表，
     * 由主循环跳过禁用项；仅在乱序时才执行过滤与排序拷贝，彻底消除热路径每请求临时集合分配与排序。
     */
    private static List<TrafficRule> prepareOrderedRules(List<TrafficRule> rules) {
        boolean alreadySorted = true;
        boolean hasPrevPriority = false;
        int prevPriority = Integer.MIN_VALUE;
        for (int i = 0; i < rules.size(); i++) {
            TrafficRule rule = rules.get(i);
            if (rule == null || !rule.isEnabled()) {
                continue;
            }
            int priority = rule.getPriority();
            if (hasPrevPriority && priority < prevPriority) {
                alreadySorted = false;
                break;
            }
            prevPriority = priority;
            hasPrevPriority = true;
        }
        if (!hasPrevPriority) {
            return Collections.emptyList();
        }
        if (alreadySorted) {
            return rules;
        }

        List<TrafficRule> activeRules = new ArrayList<>(rules.size());
        for (TrafficRule rule : rules) {
            if (rule != null && rule.isEnabled()) {
                activeRules.add(rule);
            }
        }
        if (activeRules.size() > 1) {
            activeRules.sort(Comparator.comparingInt(TrafficRule::getPriority));
        }
        return activeRules;
    }

    private List<ConditionTrace> evaluateConditionTraces(TrafficRule rule, TrafficEvaluationContext context) {
        List<TrafficCondition> conditions = rule.getConditions();
        if (conditions == null || conditions.isEmpty()) {
            return Collections.emptyList();
        }
        List<ConditionTrace> list = new ArrayList<>(conditions.size());
        for (TrafficCondition cond : conditions) {
            if (cond == null) {
                continue;
            }
            String actual = extractFieldValue(cond.getFieldSource(), cond.getFieldName(), context);
            boolean hit = predicateMatcher.matches(cond, actual);
            list.add(new ConditionTrace(
                    cond.getFieldSource() != null ? cond.getFieldSource().name() : TrafficFieldSource.HEADER.name(),
                    cond.getFieldName(),
                    cond.getOperator() != null ? cond.getOperator().name() : "EXACT",
                    cond.getExpectedValue(),
                    cond.getExpectedValues(),
                    actual,
                    hit));
        }
        return Collections.unmodifiableList(list);
    }

    private static boolean isConditionsHit(TrafficRule rule, List<ConditionTrace> conditionTraces) {
        if (conditionTraces.isEmpty()) {
            return true;
        }
        TrafficConditionRelation relation = rule.getConditionRelation() != null
                ? rule.getConditionRelation() : TrafficConditionRelation.AND;
        if (relation == TrafficConditionRelation.AND) {
            for (ConditionTrace trace : conditionTraces) {
                if (!trace.hit()) {
                    return false;
                }
            }
            return true;
        }
        for (ConditionTrace trace : conditionTraces) {
            if (trace.hit()) {
                return true;
            }
        }
        return false;
    }

    /**
     * 规则模拟评估追踪聚合结果
     */
    public record EvaluationTraceResult(@Nullable TrafficRule matchedRule, List<RuleTrace> ruleTraces) {
    }

    /**
     * 单条规则的模拟评估轨迹明细
     */
    public record RuleTrace(
            @Nullable String ruleId,
            @Nullable String ruleName,
            int priority,
            @Nullable String targetTag,
            @Nullable String laneName,
            boolean matched,
            String reason,
            List<ConditionTrace> conditions,
            @Nullable String hashKey,
            @Nullable Integer hashBucket,
            @Nullable Integer hashBasisPoint,
            @Nullable String hashSalt) {
    }

    /**
     * 单条谓词条件的评估追踪明细
     */
    public record ConditionTrace(
            String source,
            @Nullable String field,
            String operator,
            @Nullable String expected,
            @Nullable List<String> expectedValues,
            @Nullable String actual,
            boolean hit) {
    }
}
