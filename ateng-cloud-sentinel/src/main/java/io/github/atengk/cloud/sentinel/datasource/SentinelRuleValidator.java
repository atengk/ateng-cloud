package io.github.atengk.cloud.sentinel.datasource;

import com.alibaba.csp.sentinel.slots.block.RuleConstant;
import com.alibaba.csp.sentinel.slots.block.RuleManager;
import com.alibaba.csp.sentinel.slots.block.authority.AuthorityRule;
import com.alibaba.csp.sentinel.slots.block.authority.AuthorityRuleManager;
import com.alibaba.csp.sentinel.slots.block.degrade.DegradeRule;
import com.alibaba.csp.sentinel.slots.block.degrade.DegradeRuleManager;
import com.alibaba.csp.sentinel.slots.block.flow.FlowRule;
import com.alibaba.csp.sentinel.slots.block.flow.FlowRuleUtil;
import com.alibaba.csp.sentinel.slots.block.flow.param.ParamFlowItem;
import com.alibaba.csp.sentinel.slots.block.flow.param.ParamFlowRule;
import com.alibaba.csp.sentinel.slots.block.flow.param.ParamFlowRuleUtil;
import com.alibaba.csp.sentinel.slots.system.SystemRule;
import org.springframework.util.StringUtils;

import java.util.List;

/**
 * Sentinel 5 大规则全量语义校验器（严格对齐 Sentinel 1.8.8 原生标准）
 *
 * <p>同时用于入站 Nacos 规则拉取/监听（Rule Fail-Safe 防线）与出站 Sentinel Dashboard 规则回写 Nacos 前置校验：
 * <ul>
 *     <li><b>FlowRule</b>：校验资源名、有限非负阈值、grade/strategy/controlBehavior 枚举合法性、关联/链路必填 refResource、
 *     WarmUp/RateLimiter 必填正参数、正则语法及集群配置合法性；</li>
 *     <li><b>DegradeRule</b>：校验资源名、有限非负阈值、{@code timeWindow > 0}、{@code minRequestAmount > 0}、
 *     {@code statIntervalMs > 0}、慢调用比例 {@code [0, 1]} 与异常比例 {@code [0, 1]} 边界；</li>
 *     <li><b>ParamFlowRule</b>：校验资源名、非负 {@code paramIdx}、{@code durationInSec > 0}、非负 {@code burstCount}/
 *     {@code maxQueueingTimeMs} 及 {@code paramFlowItemList} 子项合法性；</li>
 *     <li><b>SystemRule</b>：封堵 Sentinel 1.8.8 {@code SystemRuleManager.loadSystemConf()} 缺陷——强制要求至少激活一项有效阈值，
 *     严禁非法 {@code highestCpuUsage > 1.0}、非有限浮点数或小于 {@code -1} 的畸形负阈值，防止末尾脏规则将全局系统保护静默关闭；</li>
 *     <li><b>AuthorityRule</b>：校验资源名、非空 {@code limitApp}、{@code strategy}（0=白名单 / 1=黑名单）及正则合法性。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public final class SentinelRuleValidator {

    private SentinelRuleValidator() {
    }

    /**
     * 校验指定规则列表的全部元素，发现任何语义违法立即抛出携带精确索引与原因的 {@link IllegalArgumentException}
     *
     * @param rules        待校验规则列表
     * @param ruleTypeName 规则类型名称（用于诊断错误文案）
     * @param <T>          规则类型
     */
    public static <T> void validate(List<T> rules, String ruleTypeName) {
        if (rules == null || rules.isEmpty()) {
            return;
        }
        String safeType = StringUtils.hasText(ruleTypeName) ? ruleTypeName : "Rule";
        for (int i = 0; i < rules.size(); i++) {
            T rule = rules.get(i);
            if (rule == null) {
                throw fail(safeType, i, "rule element must not be null");
            }
            if (rule instanceof FlowRule flowRule) {
                validateFlowRule(flowRule, safeType, i);
            } else if (rule instanceof DegradeRule degradeRule) {
                validateDegradeRule(degradeRule, safeType, i);
            } else if (rule instanceof ParamFlowRule paramFlowRule) {
                validateParamFlowRule(paramFlowRule, safeType, i);
            } else if (rule instanceof SystemRule systemRule) {
                validateSystemRule(systemRule, safeType, i);
            } else if (rule instanceof AuthorityRule authorityRule) {
                validateAuthorityRule(authorityRule, safeType, i);
            }
        }
    }

    private static void validateFlowRule(FlowRule rule, String type, int index) {
        requireNonBlankResource(rule.getResource(), type, index);
        requireNonNegativeFinite(rule.getCount(), "count", type, index);

        int grade = rule.getGrade();
        if (grade != RuleConstant.FLOW_GRADE_THREAD && grade != RuleConstant.FLOW_GRADE_QPS) {
            throw fail(type, index, "grade must be 0 (THREAD) or 1 (QPS), actual=" + grade);
        }
        int strategy = rule.getStrategy();
        if (strategy != RuleConstant.STRATEGY_DIRECT
                && strategy != RuleConstant.STRATEGY_RELATE
                && strategy != RuleConstant.STRATEGY_CHAIN) {
            throw fail(type, index, "strategy must be 0 (DIRECT), 1 (RELATE) or 2 (CHAIN), actual=" + strategy);
        }
        if ((strategy == RuleConstant.STRATEGY_RELATE || strategy == RuleConstant.STRATEGY_CHAIN)
                && !StringUtils.hasText(rule.getRefResource())) {
            throw fail(type, index, "refResource must not be blank when strategy is RELATE or CHAIN");
        }
        int controlBehavior = rule.getControlBehavior();
        if (controlBehavior < RuleConstant.CONTROL_BEHAVIOR_DEFAULT
                || controlBehavior > RuleConstant.CONTROL_BEHAVIOR_WARM_UP_RATE_LIMITER) {
            throw fail(type, index, "controlBehavior out of range [0..3], actual=" + controlBehavior);
        }
        if (grade == RuleConstant.FLOW_GRADE_QPS) {
            if ((controlBehavior == RuleConstant.CONTROL_BEHAVIOR_WARM_UP
                    || controlBehavior == RuleConstant.CONTROL_BEHAVIOR_WARM_UP_RATE_LIMITER)
                    && rule.getWarmUpPeriodSec() <= 0) {
                throw fail(type, index, "warmUpPeriodSec must be > 0 for WARM_UP behavior, actual=" + rule.getWarmUpPeriodSec());
            }
            if ((controlBehavior == RuleConstant.CONTROL_BEHAVIOR_RATE_LIMITER
                    || controlBehavior == RuleConstant.CONTROL_BEHAVIOR_WARM_UP_RATE_LIMITER)
                    && rule.getMaxQueueingTimeMs() <= 0) {
                throw fail(type, index, "maxQueueingTimeMs must be > 0 for RATE_LIMITER behavior, actual=" + rule.getMaxQueueingTimeMs());
            }
        }
        if (!RuleManager.checkRegexResourceField(rule)) {
            throw fail(type, index, "invalid regex resource pattern: " + rule.getResource());
        }
        if (!FlowRuleUtil.isValidRule(rule)) {
            throw fail(type, index, "failed Sentinel FlowRuleUtil.isValidRule check (check cluster/regex/shaping config)");
        }
    }

    private static void validateDegradeRule(DegradeRule rule, String type, int index) {
        requireNonBlankResource(rule.getResource(), type, index);
        requireNonNegativeFinite(rule.getCount(), "count", type, index);

        if (rule.getTimeWindow() <= 0) {
            throw fail(type, index, "timeWindow must be > 0, actual=" + rule.getTimeWindow());
        }
        if (rule.getMinRequestAmount() <= 0) {
            throw fail(type, index, "minRequestAmount must be > 0, actual=" + rule.getMinRequestAmount());
        }
        if (rule.getStatIntervalMs() <= 0) {
            throw fail(type, index, "statIntervalMs must be > 0, actual=" + rule.getStatIntervalMs());
        }
        int grade = rule.getGrade();
        if (grade == RuleConstant.DEGRADE_GRADE_RT) {
            double slowRatio = rule.getSlowRatioThreshold();
            if (!Double.isFinite(slowRatio) || slowRatio < 0.0d || slowRatio > 1.0d) {
                throw fail(type, index, "slowRatioThreshold must be in [0.0, 1.0], actual=" + slowRatio);
            }
        } else if (grade == RuleConstant.DEGRADE_GRADE_EXCEPTION_RATIO) {
            if (rule.getCount() > 1.0d) {
                throw fail(type, index, "count (exception ratio) must be in [0.0, 1.0], actual=" + rule.getCount());
            }
        } else if (grade != RuleConstant.DEGRADE_GRADE_EXCEPTION_COUNT) {
            throw fail(type, index, "grade must be 0 (RT), 1 (EXCEPTION_RATIO) or 2 (EXCEPTION_COUNT), actual=" + grade);
        }
        if (!RuleManager.checkRegexResourceField(rule)) {
            throw fail(type, index, "invalid regex resource pattern: " + rule.getResource());
        }
        if (!DegradeRuleManager.isValidRule(rule)) {
            throw fail(type, index, "failed Sentinel DegradeRuleManager.isValidRule check");
        }
    }

    private static void validateParamFlowRule(ParamFlowRule rule, String type, int index) {
        requireNonBlankResource(rule.getResource(), type, index);
        requireNonNegativeFinite(rule.getCount(), "count", type, index);

        if (rule.getParamIdx() == null || rule.getParamIdx() < 0) {
            throw fail(type, index, "paramIdx must not be null and must be >= 0, actual=" + rule.getParamIdx());
        }
        if (rule.getGrade() != RuleConstant.FLOW_GRADE_THREAD && rule.getGrade() != RuleConstant.FLOW_GRADE_QPS) {
            throw fail(type, index, "grade must be 0 or 1, actual=" + rule.getGrade());
        }
        if (rule.getDurationInSec() <= 0) {
            throw fail(type, index, "durationInSec must be > 0, actual=" + rule.getDurationInSec());
        }
        if (rule.getBurstCount() < 0) {
            throw fail(type, index, "burstCount must be >= 0, actual=" + rule.getBurstCount());
        }
        if (rule.getMaxQueueingTimeMs() < 0) {
            throw fail(type, index, "maxQueueingTimeMs must be >= 0, actual=" + rule.getMaxQueueingTimeMs());
        }
        List<ParamFlowItem> items = rule.getParamFlowItemList();
        if (items != null) {
            for (int j = 0; j < items.size(); j++) {
                ParamFlowItem item = items.get(j);
                if (item == null || item.getObject() == null || item.getCount() == null || item.getCount() < 0) {
                    throw fail(type, index, "paramFlowItemList[" + j + "] must have non-null object and count >= 0");
                }
            }
        }
        if (!ParamFlowRuleUtil.isValidRule(rule)) {
            throw fail(type, index, "failed Sentinel ParamFlowRuleUtil.isValidRule check");
        }
    }

    private static void validateSystemRule(SystemRule rule, String type, int index) {
        double load = rule.getHighestSystemLoad();
        double cpu = rule.getHighestCpuUsage();
        double qps = rule.getQps();
        long avgRt = rule.getAvgRt();
        long maxThread = rule.getMaxThread();

        if (!Double.isFinite(load) || (load < 0.0d && Double.compare(load, -1.0d) != 0)) {
            throw fail(type, index, "highestSystemLoad must be -1 (unset) or finite >= 0, actual=" + load);
        }
        if (!Double.isFinite(cpu) || (cpu < 0.0d && Double.compare(cpu, -1.0d) != 0) || cpu > 1.0d) {
            throw fail(type, index, "highestCpuUsage must be -1 (unset) or in [0.0, 1.0], actual=" + cpu);
        }
        if (!Double.isFinite(qps) || (qps < 0.0d && Double.compare(qps, -1.0d) != 0)) {
            throw fail(type, index, "qps must be -1 (unset) or finite >= 0, actual=" + qps);
        }
        if (avgRt < 0 && avgRt != -1L) {
            throw fail(type, index, "avgRt must be -1 (unset) or >= 0, actual=" + avgRt);
        }
        if (maxThread < 0 && maxThread != -1L) {
            throw fail(type, index, "maxThread must be -1 (unset) or >= 0, actual=" + maxThread);
        }

        // 封堵 Sentinel 1.8.8 SystemRuleManager.loadSystemConf 缺陷：全未设置(-1)的末尾规则会将全局 checkSystemStatus 置为 false
        boolean hasAnyActiveThreshold = load >= 0.0d
                || (cpu >= 0.0d && cpu <= 1.0d)
                || qps >= 0.0d
                || avgRt >= 0L
                || maxThread >= 0L;
        if (!hasAnyActiveThreshold) {
            throw fail(type, index, "at least one SystemRule threshold (highestSystemLoad/highestCpuUsage/qps/avgRt/maxThread) must be >= 0");
        }
    }

    private static void validateAuthorityRule(AuthorityRule rule, String type, int index) {
        requireNonBlankResource(rule.getResource(), type, index);
        if (!StringUtils.hasText(rule.getLimitApp())) {
            throw fail(type, index, "limitApp must not be blank");
        }
        int strategy = rule.getStrategy();
        if (strategy != RuleConstant.AUTHORITY_WHITE && strategy != RuleConstant.AUTHORITY_BLACK) {
            throw fail(type, index, "strategy must be 0 (WHITE) or 1 (BLACK), actual=" + strategy);
        }
        if (!AuthorityRuleManager.isValidRule(rule)) {
            throw fail(type, index, "failed Sentinel AuthorityRuleManager.isValidRule check");
        }
    }

    private static void requireNonBlankResource(String resource, String type, int index) {
        if (!StringUtils.hasText(resource)) {
            throw fail(type, index, "resource must not be blank");
        }
    }

    private static void requireNonNegativeFinite(double value, String fieldName, String type, int index) {
        if (!Double.isFinite(value) || value < 0.0d) {
            throw fail(type, index, fieldName + " must be finite and >= 0, actual=" + value);
        }
    }

    private static IllegalArgumentException fail(String type, int index, String reason) {
        return new IllegalArgumentException(
                "Sentinel " + type + " semantic validation failed at index " + index + ": " + reason);
    }
}
