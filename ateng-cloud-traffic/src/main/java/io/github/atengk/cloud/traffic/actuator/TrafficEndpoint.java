package io.github.atengk.cloud.traffic.actuator;

import io.github.atengk.boot.core.util.JsonUtil;
import io.github.atengk.cloud.traffic.constant.TrafficConstants;
import io.github.atengk.cloud.traffic.filter.TrafficInboundTagResolver;
import io.github.atengk.cloud.traffic.health.TrafficHealthSnapshotBuilder;
import io.github.atengk.cloud.traffic.metrics.TrafficMetricsManager;
import io.github.atengk.cloud.traffic.nacos.NacosTrafficRuleListener;
import io.github.atengk.cloud.traffic.properties.AtengTrafficProperties;
import io.github.atengk.cloud.traffic.properties.TrafficActuatorProperties;
import io.github.atengk.cloud.traffic.properties.TrafficWhitelistAction;
import io.github.atengk.cloud.traffic.rule.hash.StickyHashPartitioner;
import io.github.atengk.cloud.traffic.rule.matcher.SimpleTrafficEvaluationContext;
import io.github.atengk.cloud.traffic.rule.matcher.TrafficPredicateMatcher;
import io.github.atengk.cloud.traffic.rule.matcher.TrafficRuleMatcher;
import io.github.atengk.cloud.traffic.rule.model.TrafficRule;
import io.github.atengk.cloud.traffic.rule.provider.TrafficRuleProvider;
import io.github.atengk.cloud.traffic.util.TrafficSanitizer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.actuate.endpoint.annotation.Endpoint;
import org.springframework.boot.actuate.endpoint.annotation.ReadOperation;
import org.springframework.boot.actuate.endpoint.annotation.Selector;
import org.springframework.boot.actuate.endpoint.annotation.WriteOperation;
import org.springframework.core.env.Environment;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 全链路流量治理与金丝雀灰度运维诊断端点
 *
 * <p>暴露路径为 {@code /actuator/traffic}：
 * <ul>
 *     <li>GET {@code /actuator/traffic}：只读全景状态查询（本机实例标签、全量安全/调度配置快照、Nacos 同步指纹/Fail-Safe/本地快照诊断、
 *     受 {@code include-rule-details} 控制的规则快照及低基数监控统计）；</li>
 *     <li>POST {@code /actuator/traffic/simulate}：无副作用全链路模拟沙箱（严密隔离管理员线程上下文，完整模拟
 *     {@code Header ➔ Query ➔ Rule ➔ Whitelist ➔ 路由强隔离预测}，并受 {@code simulate-enabled} 门禁管控）。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-31
 */
@Endpoint(id = "traffic")
public class TrafficEndpoint {

    private static final Logger log = LoggerFactory.getLogger(TrafficEndpoint.class);

    private final AtengTrafficProperties properties;
    private final TrafficRuleProvider ruleProvider;
    private final TrafficRuleMatcher ruleMatcher;
    private final StickyHashPartitioner stickyHashPartitioner;
    private final TrafficPredicateMatcher predicateMatcher;
    private final TrafficMetricsManager metricsManager;
    private final Environment environment;

    public TrafficEndpoint(AtengTrafficProperties properties,
                           @Nullable TrafficRuleProvider ruleProvider,
                           @Nullable TrafficRuleMatcher ruleMatcher,
                           @Nullable StickyHashPartitioner stickyHashPartitioner,
                           @Nullable TrafficPredicateMatcher predicateMatcher,
                           @Nullable TrafficMetricsManager metricsManager,
                           @Nullable Environment environment) {
        this.properties = properties != null ? properties : new AtengTrafficProperties();
        this.ruleProvider = ruleProvider;
        this.ruleMatcher = ruleMatcher != null ? ruleMatcher : new TrafficRuleMatcher();
        this.stickyHashPartitioner = stickyHashPartitioner != null ? stickyHashPartitioner : new StickyHashPartitioner();
        this.predicateMatcher = predicateMatcher != null ? predicateMatcher : new TrafficPredicateMatcher();
        this.metricsManager = metricsManager;
        this.environment = environment;
    }

    /**
     * 读取当前微服务流量治理全景状态与诊断信息
     *
     * @return 全景状态字典
     */
    @ReadOperation
    public Map<String, Object> getTrafficOverview() {
        Map<String, Object> overview = new LinkedHashMap<>();
        overview.put("status", properties.isEnabled() ? "UP" : "DISABLED");
        overview.put("serviceName", resolveCurrentServiceName());
        overview.put("instanceTag", TrafficHealthSnapshotBuilder.resolveInstanceTag(properties, environment));

        TrafficActuatorProperties actuatorProps = properties.getActuator() != null
                ? properties.getActuator() : new TrafficActuatorProperties();

        // 1. 配置项全景快照
        Map<String, Object> configSnapshot = new LinkedHashMap<>();
        configSnapshot.put("enabled", properties.isEnabled());
        configSnapshot.put("tag", properties.getTag());
        configSnapshot.put("headerName", properties.resolveHeaderName());
        configSnapshot.put("paramName", properties.resolveParamName());
        configSnapshot.put("allowInboundTag", properties.isAllowInboundTag());
        configSnapshot.put("allowHeaderTag", properties.isAllowHeaderTag());
        configSnapshot.put("allowQueryTag", properties.isAllowQueryTag());
        configSnapshot.put("strictLane", properties.isStrictLane());
        configSnapshot.put("strictLaneServices", properties.getStrictLaneServices());
        configSnapshot.put("strictLaneTags", properties.getStrictLaneTags());
        configSnapshot.put("fallbackToDefault", properties.isFallbackToDefault());
        configSnapshot.put("laneContinuity", properties.isLaneContinuity());
        configSnapshot.put("filterOrder", properties.getFilterOrder());
        configSnapshot.put("cacheTtl", properties.getCacheTtl() != null ? properties.getCacheTtl().toString() : "3s");
        configSnapshot.put("allowedTags", properties.getAllowedTags());
        configSnapshot.put("whitelistAction", properties.getWhitelistAction().name());
        configSnapshot.put("rejectHttpStatus", properties.getRejectHttpStatus());
        configSnapshot.put("trustedProxyCidrs", properties.getTrustedProxyCidrs());
        configSnapshot.put("trustedProxyCount", properties.getTrustedProxyCount());
        configSnapshot.put("allowHeaderIdentityFallback", properties.isAllowHeaderIdentityFallback());
        configSnapshot.put("allowQueryIdentityFallback", properties.isAllowQueryIdentityFallback());
        configSnapshot.put("responseEchoEnabled", properties.getResponseEcho() != null && properties.getResponseEcho().isEnabled());
        configSnapshot.put("gatewayBridgeEnabled", properties.getGatewayBridge() != null && properties.getGatewayBridge().isEnabled());
        configSnapshot.put("simulateEnabled", actuatorProps.isSimulateEnabled());
        configSnapshot.put("includeRuleDetails", actuatorProps.isIncludeRuleDetails());
        overview.put("properties", configSnapshot);

        // 2. 内存活跃分流规则与 Nacos 托管诊断快照
        Map<String, Object> rulesSnapshot = new LinkedHashMap<>();
        List<TrafficRule> activeRules = ruleProvider != null ? ruleProvider.getActiveRules() : Collections.emptyList();
        int activeCount = activeRules != null ? activeRules.size() : 0;
        rulesSnapshot.put("activeRulesCount", activeCount);
        if (actuatorProps.isIncludeRuleDetails()) {
            rulesSnapshot.put("activeRules", activeRules != null ? activeRules : Collections.emptyList());
        } else {
            rulesSnapshot.put("ruleDetailsHidden", true);
        }

        int localRulesCount = ruleProvider instanceof NacosTrafficRuleListener nacosListenerForLocal
                ? nacosListenerForLocal.getLocalRules().size()
                : properties.resolveLocalRules().size();
        rulesSnapshot.put("localRulesCount", localRulesCount);

        if (ruleProvider instanceof NacosTrafficRuleListener nacosListener) {
            Map<String, Object> nacosSnapshot = new LinkedHashMap<>();
            nacosSnapshot.put("strategy", nacosListener.getStrategy() != null ? nacosListener.getStrategy().name() : "OVERWRITE");
            nacosSnapshot.put("preferApp", nacosListener.isPreferApp());
            nacosSnapshot.put("appRulesCount", nacosListener.getAppRules().size());
            nacosSnapshot.put("globalRulesCount", nacosListener.getGlobalRules().size());
            nacosSnapshot.put("appDataId", nacosListener.getResolvedAppDataId());
            nacosSnapshot.put("globalDataId", nacosListener.getResolvedGlobalDataId());
            nacosSnapshot.put("group", nacosListener.getResolvedGroup());
            nacosSnapshot.put("initialized", nacosListener.isInitialized());
            nacosSnapshot.put("subscriptionHealthy", nacosListener.isSubscriptionHealthy());
            nacosSnapshot.put("usingLocalSnapshot", nacosListener.isUsingLocalSnapshot());
            nacosSnapshot.put("lastRefreshSuccess", nacosListener.isLastRefreshSuccess());
            nacosSnapshot.put("lastRefreshTime", nacosListener.getLastRefreshTime() != null
                    ? nacosListener.getLastRefreshTime().toString() : null);
            nacosSnapshot.put("failSafeCount", nacosListener.getFailSafeCount());
            nacosSnapshot.put("lastFailSafeError", nacosListener.getLastFailSafeError());
            nacosSnapshot.put("appFingerprint", nacosListener.getAppFingerprint());
            nacosSnapshot.put("globalFingerprint", nacosListener.getGlobalFingerprint());
            nacosSnapshot.put("localSnapshotDirectory", nacosListener.getLocalSnapshotDirectory());
            rulesSnapshot.put("nacos", nacosSnapshot);
        }
        overview.put("rules", rulesSnapshot);

        // 3. 核心监控度量与基数水位统计快照
        if (metricsManager != null) {
            overview.put("metrics", metricsManager.getMetricsSummary());
        }

        return overview;
    }

    /**
     * POST /actuator/traffic/simulate 全链路模拟匹配沙箱（支持扩展 method / serviceName / targetService 参数）
     */
    @WriteOperation
    public Map<String, Object> simulateWithAction(
            @Selector String action,
            @Nullable Object headers,
            @Nullable Object queryParams,
            @Nullable Object cookies,
            @Nullable String path,
            @Nullable String userId,
            @Nullable String tenantId,
            @Nullable String clientIp,
            @Nullable String method,
            @Nullable String serviceName,
            @Nullable String targetService) {
        if (!"simulate".equalsIgnoreCase(action)) {
            Map<String, Object> err = new LinkedHashMap<>();
            err.put("success", false);
            err.put("error", "Unsupported action: '" + TrafficSanitizer.sanitizeForLog(action, 64)
                    + "'. Supported actions: 'simulate'");
            return err;
        }
        return doSimulate(headers, queryParams, cookies, path, userId, tenantId, clientIp, method, serviceName, targetService);
    }

    /**
     * 兼容历史 8 参 Java 调用重载
     */
    public Map<String, Object> simulateWithAction(
            String action,
            @Nullable Object headers,
            @Nullable Object queryParams,
            @Nullable Object cookies,
            @Nullable String path,
            @Nullable String userId,
            @Nullable String tenantId,
            @Nullable String clientIp) {
        return simulateWithAction(action, headers, queryParams, cookies, path, userId, tenantId, clientIp, null, null, null);
    }

    /**
     * POST /actuator/traffic 全链路模拟匹配沙箱（支持直接向根端点 POST 发起模拟）
     */
    @WriteOperation
    public Map<String, Object> simulate(
            @Nullable Object headers,
            @Nullable Object queryParams,
            @Nullable Object cookies,
            @Nullable String path,
            @Nullable String userId,
            @Nullable String tenantId,
            @Nullable String clientIp,
            @Nullable String method,
            @Nullable String serviceName,
            @Nullable String targetService) {
        return doSimulate(headers, queryParams, cookies, path, userId, tenantId, clientIp, method, serviceName, targetService);
    }

    /**
     * 兼容历史 7 参 Java 调用重载
     */
    public Map<String, Object> simulate(
            @Nullable Object headers,
            @Nullable Object queryParams,
            @Nullable Object cookies,
            @Nullable String path,
            @Nullable String userId,
            @Nullable String tenantId,
            @Nullable String clientIp) {
        return simulate(headers, queryParams, cookies, path, userId, tenantId, clientIp, null, null, null);
    }

    private Map<String, Object> doSimulate(
            @Nullable Object headers,
            @Nullable Object queryParams,
            @Nullable Object cookies,
            @Nullable String path,
            @Nullable String userId,
            @Nullable String tenantId,
            @Nullable String clientIp,
            @Nullable String method,
            @Nullable String serviceName,
            @Nullable String targetService) {
        TrafficActuatorProperties actuatorProps = properties.getActuator() != null
                ? properties.getActuator() : new TrafficActuatorProperties();
        if (!actuatorProps.isSimulateEnabled()) {
            Map<String, Object> disabled = new LinkedHashMap<>();
            disabled.put("success", false);
            disabled.put("error", "Traffic simulation sandbox is disabled (ateng.cloud.traffic.actuator.simulate-enabled=false)");
            return disabled;
        }

        long startTime = System.nanoTime();

        // 1. 构建 100% 隔离且无副作用的评估上下文（fallbackToThreadContext=false，杜绝误读管理员线程身份）
        SimpleTrafficEvaluationContext.Builder builder = SimpleTrafficEvaluationContext.builder()
                .fallbackToThreadContext(false);
        Map<String, String> headerMap = parseMap(headers);
        Map<String, String> queryParamMap = parseMap(queryParams);
        Map<String, String> cookieMap = parseMap(cookies);

        headerMap.forEach(builder::header);
        queryParamMap.forEach(builder::queryParam);
        cookieMap.forEach(builder::cookie);
        if (StringUtils.hasText(path)) {
            builder.path(path.trim());
        }
        if (StringUtils.hasText(method)) {
            builder.method(method.trim());
        }
        if (StringUtils.hasText(userId)) {
            builder.userId(userId.trim());
        }
        if (StringUtils.hasText(tenantId)) {
            builder.tenantId(tenantId.trim());
        }
        if (StringUtils.hasText(clientIp)) {
            builder.clientIp(clientIp.trim());
        }
        SimpleTrafficEvaluationContext evalContext = builder.build();

        String effectiveServiceName = StringUtils.hasText(serviceName)
                ? serviceName.trim() : resolveCurrentServiceName();
        List<TrafficRule> allRules = ruleProvider != null ? ruleProvider.getRules() : Collections.emptyList();
        if (allRules == null) {
            allRules = Collections.emptyList();
        }
        List<TrafficRule> activeRules = ruleProvider != null ? ruleProvider.getActiveRules() : Collections.emptyList();
        int activeCount = activeRules != null ? activeRules.size() : 0;

        // 2. 完整模拟运行期「Header ➔ Query ➔ Rule ➔ Whitelist」解析管线（纯内存，不写上下文也不打监控指标）
        TrafficInboundTagResolver.ResolutionSource resolvedSource = TrafficInboundTagResolver.ResolutionSource.NONE;
        String candidateTag = null;
        String resolvedLane = null;
        TrafficRule matchedRule = null;
        TrafficRuleMatcher.EvaluationTraceResult traceResult = null;

        String headerName = properties.resolveHeaderName();
        String paramName = properties.resolveParamName();
        String rawHeaderTag = evalContext.getHeader(headerName);
        String rawParamTag = evalContext.getQueryParam(paramName);

        if (StringUtils.hasText(rawHeaderTag) && properties.isAllowInboundTag() && properties.isAllowHeaderTag()) {
            resolvedSource = TrafficInboundTagResolver.ResolutionSource.HEADER;
            candidateTag = rawHeaderTag.trim();
            resolvedLane = TrafficSanitizer.sanitizeMetadataValue(evalContext.getHeader(TrafficConstants.HEADER_TRAFFIC_LANE));
        } else if (StringUtils.hasText(rawParamTag) && properties.isAllowInboundTag() && properties.isAllowQueryTag()) {
            resolvedSource = TrafficInboundTagResolver.ResolutionSource.QUERY;
            candidateTag = rawParamTag.trim();
        } else {
            traceResult = ruleMatcher.evaluateWithTrace(allRules, evalContext, effectiveServiceName, null);
            matchedRule = traceResult.matchedRule();
            if (matchedRule != null) {
                resolvedSource = TrafficInboundTagResolver.ResolutionSource.RULE;
                candidateTag = matchedRule.getTargetTag() != null ? matchedRule.getTargetTag().trim() : null;
                resolvedLane = TrafficSanitizer.sanitizeMetadataValue(matchedRule.getLaneName());
            }
        }

        long durationNanos = System.nanoTime() - startTime;

        // 3. 白名单与格式合法性预测（与 TrafficInboundTagResolver 100% 对齐）
        boolean isBaseline = TrafficSanitizer.isBaselineTag(candidateTag);
        boolean formatValid = isBaseline || TrafficSanitizer.isValidTagFormat(candidateTag);
        boolean whitelistAllowed = isBaseline || (formatValid && properties.isTagAllowed(candidateTag));
        String effectiveTag = (!isBaseline && formatValid && whitelistAllowed) ? candidateTag : null;

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("success", true);
        result.put("durationNanos", durationNanos);
        result.put("rulesEvaluatedCount", activeCount);
        result.put("serviceName", effectiveServiceName);
        result.put("resolvedSource", resolvedSource.name());
        result.put("effectiveTag", effectiveTag);
        result.put("laneName", effectiveTag != null ? resolvedLane : null);
        result.put("formatValid", formatValid);
        result.put("whitelistAllowed", whitelistAllowed);
        if (properties.getAllowedTags() != null && !properties.getAllowedTags().isEmpty() || !whitelistAllowed) {
            result.put("whitelistAction", properties.getWhitelistAction().name());
        }

        if (matchedRule != null) {
            result.put("matched", true);
            result.put("matchedRuleId", matchedRule.getId());
            result.put("matchedRuleName", matchedRule.getName());
            result.put("priority", matchedRule.getPriority());
            result.put("targetTag", matchedRule.getTargetTag());

            TrafficRuleMatcher.RuleTrace matchedTrace = findMatchedTrace(traceResult);
            result.put("hitCondition", buildHitConditionMap(matchedRule, matchedTrace));

            String hashKey = matchedTrace != null ? matchedTrace.hashKey() : ruleMatcher.extractHashKey(matchedRule, evalContext);
            if (hashKey != null) {
                Integer bucket = matchedTrace != null && matchedTrace.hashBucket() != null
                        ? matchedTrace.hashBucket()
                        : stickyHashPartitioner.partition(hashKey, matchedRule.getHashSalt());
                Integer basisPoint = matchedTrace != null && matchedTrace.hashBasisPoint() != null
                        ? matchedTrace.hashBasisPoint()
                        : stickyHashPartitioner.partitionBasisPoints(hashKey, matchedRule.getHashSalt());
                result.put("hashKey", hashKey);
                result.put("hashBucket", bucket);
                result.put("hashBasisPoint", basisPoint);
                if (StringUtils.hasText(matchedRule.getHashSalt())) {
                    result.put("hashSalt", matchedRule.getHashSalt());
                }
            }
        } else if (resolvedSource == TrafficInboundTagResolver.ResolutionSource.HEADER
                || resolvedSource == TrafficInboundTagResolver.ResolutionSource.QUERY) {
            result.put("matched", true);
            result.put("matchedRuleId", null);
            result.put("targetTag", candidateTag);
            result.put("hitCondition", null);
        } else {
            result.put("matched", false);
            result.put("matchedRuleId", null);
            result.put("targetTag", null);
            result.put("hitCondition", null);
        }

        // 4. 逐条规则诊断轨迹（受 include-rule-details 控制）
        if (actuatorProps.isIncludeRuleDetails() && traceResult != null) {
            result.put("ruleTraces", buildRuleTraceMaps(traceResult.ruleTraces()));
        }

        // 5. 下游路由与强隔离预测
        boolean strictRequired = effectiveTag != null && properties.isStrictLaneRequired(targetService, effectiveTag);
        result.put("strictLaneRequired", strictRequired);
        Map<String, Object> routingPrediction = new LinkedHashMap<>();
        routingPrediction.put("targetService", StringUtils.hasText(targetService) ? targetService.trim() : null);
        routingPrediction.put("effectiveTag", effectiveTag);
        routingPrediction.put("strictLaneRequired", strictRequired);
        routingPrediction.put("fallbackToDefault", properties.isFallbackToDefault());
        if (!whitelistAllowed && properties.getWhitelistAction() == TrafficWhitelistAction.REJECT) {
            routingPrediction.put("decision", "REJECT_4212");
        } else if (effectiveTag == null) {
            routingPrediction.put("decision", "ROUTE_BASELINE");
        } else if (strictRequired) {
            routingPrediction.put("decision", "ROUTE_GRAY_OR_STRICT_BLOCK_4210");
        } else if (properties.isFallbackToDefault()) {
            routingPrediction.put("decision", "ROUTE_GRAY_OR_FALLBACK_BASELINE");
        } else {
            routingPrediction.put("decision", "ROUTE_GRAY_OR_EMPTY");
        }
        result.put("routingPrediction", routingPrediction);

        return result;
    }

    private String resolveCurrentServiceName() {
        return environment != null ? environment.getProperty("spring.application.name", "unknown") : "unknown";
    }

    @Nullable
    private static TrafficRuleMatcher.RuleTrace findMatchedTrace(@Nullable TrafficRuleMatcher.EvaluationTraceResult traceResult) {
        if (traceResult == null || traceResult.ruleTraces() == null) {
            return null;
        }
        for (TrafficRuleMatcher.RuleTrace trace : traceResult.ruleTraces()) {
            if (trace.matched()) {
                return trace;
            }
        }
        return null;
    }

    private static Map<String, Object> buildHitConditionMap(TrafficRule matchedRule,
                                                            @Nullable TrafficRuleMatcher.RuleTrace matchedTrace) {
        Map<String, Object> hitCondition = new LinkedHashMap<>();
        hitCondition.put("relation", matchedRule.getConditionRelation() != null
                ? matchedRule.getConditionRelation().name() : "AND");
        List<Map<String, Object>> conditionsDetail = new ArrayList<>();
        if (matchedTrace != null && matchedTrace.conditions() != null) {
            for (TrafficRuleMatcher.ConditionTrace ct : matchedTrace.conditions()) {
                Map<String, Object> cd = new LinkedHashMap<>();
                cd.put("source", ct.source());
                cd.put("field", ct.field());
                cd.put("operator", ct.operator());
                cd.put("expected", ct.expected());
                if (ct.expectedValues() != null && !ct.expectedValues().isEmpty()) {
                    cd.put("expectedValues", ct.expectedValues());
                }
                cd.put("actual", ct.actual());
                cd.put("hit", ct.hit());
                conditionsDetail.add(cd);
            }
        }
        hitCondition.put("conditions", conditionsDetail);
        return hitCondition;
    }

    private static List<Map<String, Object>> buildRuleTraceMaps(List<TrafficRuleMatcher.RuleTrace> traces) {
        List<Map<String, Object>> list = new ArrayList<>(traces.size());
        for (TrafficRuleMatcher.RuleTrace trace : traces) {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("ruleId", trace.ruleId());
            item.put("ruleName", trace.ruleName());
            item.put("priority", trace.priority());
            item.put("targetTag", trace.targetTag());
            item.put("laneName", trace.laneName());
            item.put("matched", trace.matched());
            item.put("reason", trace.reason());
            if (trace.hashKey() != null) {
                item.put("hashKey", trace.hashKey());
                item.put("hashBucket", trace.hashBucket());
                item.put("hashBasisPoint", trace.hashBasisPoint());
            }
            list.add(item);
        }
        return list;
    }

    @SuppressWarnings("unchecked")
    private Map<String, String> parseMap(@Nullable Object obj) {
        if (obj == null) {
            return Collections.emptyMap();
        }
        if (obj instanceof Map<?, ?> map) {
            Map<String, String> result = new LinkedHashMap<>();
            for (Map.Entry<?, ?> entry : map.entrySet()) {
                if (entry.getKey() != null) {
                    result.put(String.valueOf(entry.getKey()), entry.getValue() != null ? String.valueOf(entry.getValue()) : null);
                }
            }
            return Collections.unmodifiableMap(result);
        }
        if (obj instanceof String str && StringUtils.hasText(str)) {
            String trimmed = str.trim();
            if (trimmed.startsWith("{") && trimmed.endsWith("}")) {
                try {
                    Map<String, Object> rawMap = JsonUtil.parseObject(trimmed, Map.class);
                    if (rawMap != null) {
                        Map<String, String> result = new LinkedHashMap<>();
                        for (Map.Entry<String, Object> entry : rawMap.entrySet()) {
                            result.put(entry.getKey(), entry.getValue() != null ? String.valueOf(entry.getValue()) : null);
                        }
                        return Collections.unmodifiableMap(result);
                    }
                } catch (Exception ex) {
                    log.debug("[TrafficEndpoint] 尝试解析模拟入参 JSON 字符串失败，回退为空集合 [cause='{}']",
                            TrafficSanitizer.sanitizeForLog(ex.getMessage(), 128));
                }
            }
        }
        return Collections.emptyMap();
    }
}
