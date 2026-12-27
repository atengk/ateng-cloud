package io.github.atengk.cloud.traffic.filter;

import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.boot.core.model.Result;
import io.github.atengk.boot.core.util.JsonUtil;
import io.github.atengk.cloud.traffic.code.TrafficResultCode;
import io.github.atengk.cloud.traffic.constant.TrafficConstants;
import io.github.atengk.cloud.traffic.context.TrafficContext;
import io.github.atengk.cloud.traffic.metrics.TrafficMetricsManager;
import io.github.atengk.cloud.traffic.properties.AtengTrafficProperties;
import io.github.atengk.cloud.traffic.properties.TrafficWhitelistAction;
import io.github.atengk.cloud.traffic.rule.matcher.TrafficEvaluationContext;
import io.github.atengk.cloud.traffic.rule.matcher.TrafficRuleMatcher;
import io.github.atengk.cloud.traffic.rule.model.TrafficRule;
import io.github.atengk.cloud.traffic.rule.provider.TrafficRuleProvider;
import io.github.atengk.cloud.traffic.util.TrafficSanitizer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;

import java.util.List;
import java.util.function.Supplier;

/**
 * 传输栈无关的入站流量三元组解析与零信任白名单纵深校验器
 *
 * <p>核心防卫语义（Servlet 与 WebFlux 唯一真理源）：
 * <ol>
 *     <li>严格按「Header ➔ Query ➔ 动态/静态分流规则」三级解析，并受 {@code allow-inbound-tag}、
 *     {@code allow-header-tag}、{@code allow-query-tag} 精细门控；</li>
 *     <li>当某入站渠道被门控关闭时，标记需物理剥离该渠道伪造标头并<b>继续执行</b>后续动态/静态规则评估；
 *     当渠道允许但传入标签未通过格式/白名单校验触发 {@code STRIP}（或为基线保留字）时，直接归基线不再二次回退 Query/规则；</li>
 *     <li>全入口强制校验标签字符集 {@code ^[A-Za-z0-9._-]{1,64}$}（排除 {@code "null"}）与忽略大小写 {@code allowed-tags}，
 *     并在日志与异常文案中强制清洗控制字符防 CRLF 注入；</li>
 *     <li>端到端维护 {@code Traffic Triad}（{@code Tag / Lane / Rule}）：仅合法 Header 透传时提取安全清洗后的 {@code Lane/Rule}，
 *     命中本地规则时强制使用规则 {@code laneName} 与 {@code id} 覆写三元组，基线化或剥离时同步清零。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-11-13
 */
public final class TrafficInboundTagResolver {

    private static final Logger log = LoggerFactory.getLogger(TrafficInboundTagResolver.class);

    private final AtengTrafficProperties properties;
    private final Supplier<TrafficRuleMatcher> ruleMatcherSupplier;
    private final Supplier<TrafficRuleProvider> ruleProviderSupplier;
    private final Supplier<TrafficMetricsManager> metricsManagerSupplier;
    @Nullable
    private final String serviceName;

    /**
     * 构造入站流量标签解析器
     *
     * @param properties             流量治理配置属性
     * @param ruleMatcherSupplier    规则匹配引擎提供者
     * @param ruleProviderSupplier   规则源提供者
     * @param metricsManagerSupplier 监控指标管理器提供者
     */
    public TrafficInboundTagResolver(AtengTrafficProperties properties,
                                     Supplier<TrafficRuleMatcher> ruleMatcherSupplier,
                                     Supplier<TrafficRuleProvider> ruleProviderSupplier,
                                     Supplier<TrafficMetricsManager> metricsManagerSupplier) {
        this(properties, ruleMatcherSupplier, ruleProviderSupplier, metricsManagerSupplier, null);
    }

    /**
     * 构造绑定当前应用名称的入站流量标签解析器（用于规则 {@code applyServices} 精准过滤）
     *
     * @param properties             流量治理配置属性
     * @param ruleMatcherSupplier    规则匹配引擎提供者
     * @param ruleProviderSupplier   规则源提供者
     * @param metricsManagerSupplier 监控指标管理器提供者
     * @param serviceName            当前微服务应用名称（{@code spring.application.name}，可为 null）
     */
    public TrafficInboundTagResolver(AtengTrafficProperties properties,
                                     Supplier<TrafficRuleMatcher> ruleMatcherSupplier,
                                     Supplier<TrafficRuleProvider> ruleProviderSupplier,
                                     Supplier<TrafficMetricsManager> metricsManagerSupplier,
                                     @Nullable String serviceName) {
        this.properties = properties != null ? properties : new AtengTrafficProperties();
        this.ruleMatcherSupplier = ruleMatcherSupplier != null ? ruleMatcherSupplier : () -> null;
        this.ruleProviderSupplier = ruleProviderSupplier != null ? ruleProviderSupplier : () -> null;
        this.metricsManagerSupplier = metricsManagerSupplier != null ? metricsManagerSupplier : () -> null;
        this.serviceName = StringUtils.hasText(serviceName) ? serviceName.trim() : null;
    }

    /**
     * 获取当前生效的流量染色 HTTP 请求头名称
     *
     * @return 请求头名称
     */
    public String resolveHeaderName() {
        return properties.resolveHeaderName();
    }

    /**
     * 获取当前生效的流量染色 URL Query 参数名称
     *
     * @return 查询参数名称
     */
    public String resolveParamName() {
        return properties.resolveParamName();
    }

    /**
     * 执行「Header ➔ Query ➔ 动态分流规则」三级提取并应用安全防卫，返回最终生效的 {@link TrafficContext}
     *
     * @param evaluationContext 协议无关的评估上下文
     * @return 校验通过的流量上下文；未命中或被 STRIP 剥离/归一化为基线时返回 null
     * @throws BusinessException 当白名单策略为 REJECT 且标签非法或未授权时抛出 4212 业务异常
     */
    @Nullable
    public TrafficContext resolveAndGuard(TrafficEvaluationContext evaluationContext) {
        return resolveDetailed(evaluationContext, this.serviceName).context();
    }

    /**
     * 执行带来源与清洗状态明细的完整入站流量三元组解析
     *
     * @param evaluationContext 协议无关的评估上下文
     * @return 解析结果快照（包含上下文、来源及是否触发了入站标头剥离）
     * @throws BusinessException 当策略为 REJECT 且标签非法或未授权时抛出 4212 业务异常
     */
    public TrafficInboundResolution resolveDetailed(@Nullable TrafficEvaluationContext evaluationContext) {
        return resolveDetailed(evaluationContext, this.serviceName);
    }

    /**
     * 按指定应用名执行带来源与清洗状态明细的完整入站流量三元组解析
     *
     * @param evaluationContext   协议无关的评估上下文
     * @param overrideServiceName 覆盖评估使用的应用名称（可为 null）
     * @return 解析结果快照
     */
    public TrafficInboundResolution resolveDetailed(@Nullable TrafficEvaluationContext evaluationContext,
                                                    @Nullable String overrideServiceName) {
        if (evaluationContext == null) {
            return new TrafficInboundResolution(null, ResolutionSource.NONE, false);
        }

        boolean cleanedInbound = false;
        String effectiveServiceName = StringUtils.hasText(overrideServiceName)
                ? overrideServiceName.trim() : this.serviceName;

        // 1. 渠道一：HTTP 请求头提取（受 allow-inbound-tag 与 allow-header-tag 双重门控）
        String headerTag = evaluationContext.getHeader(resolveHeaderName());
        if (StringUtils.hasText(headerTag)) {
            if (properties.isAllowInboundTag() && properties.isAllowHeaderTag()) {
                String sanitizedTag = validateAndSanitizeTag(headerTag.trim(), evaluationContext);
                if (StringUtils.hasText(sanitizedTag)) {
                    String lane = TrafficSanitizer.sanitizeMetadataValue(
                            evaluationContext.getHeader(TrafficConstants.HEADER_TRAFFIC_LANE));
                    String rule = TrafficSanitizer.sanitizeMetadataValue(
                            evaluationContext.getHeader(TrafficConstants.HEADER_TRAFFIC_RULE));
                    return new TrafficInboundResolution(
                            TrafficContext.of(sanitizedTag, lane, rule), ResolutionSource.HEADER, false);
                }
                // 渠道允许但标签被 STRIP 或显式传入基线保留字：直接归基线，不二次回退 Query/规则
                return new TrafficInboundResolution(null, ResolutionSource.NONE, true);
            }
            // 渠道被显式关闭：标记物理清洗外部标头，并继续执行后续允许渠道或规则评估
            cleanedInbound = true;
        }

        // 2. 渠道二：URL Query 参数提取（受 allow-inbound-tag 与 allow-query-tag 双重门控）
        String paramTag = evaluationContext.getQueryParam(resolveParamName());
        if (StringUtils.hasText(paramTag)) {
            if (properties.isAllowInboundTag() && properties.isAllowQueryTag()) {
                String sanitizedTag = validateAndSanitizeTag(paramTag.trim(), evaluationContext);
                if (StringUtils.hasText(sanitizedTag)) {
                    // Query 来源不采信外部附带的伪造 X-Traffic-Lane / X-Traffic-Rule
                    return new TrafficInboundResolution(
                            TrafficContext.of(sanitizedTag), ResolutionSource.QUERY, cleanedInbound);
                }
                return new TrafficInboundResolution(null, ResolutionSource.NONE, true);
            }
            cleanedInbound = true;
        }

        // 3. 渠道三：动态/静态流量分流规则决策引擎
        TrafficRuleMatcher ruleMatcher = ruleMatcherSupplier.get();
        TrafficRuleProvider ruleProvider = ruleProviderSupplier.get();
        if (ruleMatcher != null && ruleProvider != null) {
            List<TrafficRule> rules = ruleProvider.getRules();
            if (rules != null && !rules.isEmpty()) {
                TrafficRule matchedRule = ruleMatcher.matchRule(rules, evaluationContext, effectiveServiceName);
                if (matchedRule != null && StringUtils.hasText(matchedRule.getTargetTag())) {
                    String matchedTag = validateAndSanitizeTag(matchedRule.getTargetTag().trim(), evaluationContext);
                    if (StringUtils.hasText(matchedTag)) {
                        String laneName = TrafficSanitizer.sanitizeMetadataValue(matchedRule.getLaneName());
                        String ruleId = TrafficSanitizer.sanitizeMetadataValue(matchedRule.getId());
                        TrafficMetricsManager metricsManager = metricsManagerSupplier.get();
                        if (metricsManager != null) {
                            metricsManager.recordRuleMatched(matchedTag);
                        }
                        if (log.isDebugEnabled()) {
                            log.debug("[TrafficFilter] 入站请求通过动态流量规则成功染色 [tag='{}', lane='{}', ruleId='{}', uri='{}']",
                                    matchedTag,
                                    laneName != null ? laneName : "",
                                    ruleId != null ? ruleId : "",
                                    TrafficSanitizer.sanitizeForLog(evaluationContext.getPath(), 128));
                        }
                        return new TrafficInboundResolution(
                                TrafficContext.of(matchedTag, laneName, ruleId), ResolutionSource.RULE, cleanedInbound);
                    }
                    return new TrafficInboundResolution(null, ResolutionSource.NONE, true);
                }
            }
        }

        return new TrafficInboundResolution(null, ResolutionSource.NONE, cleanedInbound);
    }

    /**
     * 判断当前请求是否应触发响应头三元组调试回显
     *
     * @param evaluationContext 请求评估上下文
     * @return true 表示允许在响应头回写 {@code X-Traffic-Tag} / {@code X-Traffic-Lane} / {@code X-Traffic-Rule}
     */
    public boolean shouldEchoResponse(@Nullable TrafficEvaluationContext evaluationContext) {
        AtengTrafficProperties.ResponseEchoProperties echoProps = properties.getResponseEcho();
        if (echoProps == null || !echoProps.isEnabled()) {
            return false;
        }
        String debugHeaderName = echoProps.getDebugHeaderName();
        if (!StringUtils.hasText(debugHeaderName)) {
            return true;
        }
        if (evaluationContext == null) {
            return false;
        }
        String headerVal = evaluationContext.getHeader(debugHeaderName);
        if (!StringUtils.hasText(headerVal)) {
            return false;
        }
        String trimmed = headerVal.trim();
        return !"false".equalsIgnoreCase(trimmed) && !"0".equals(trimmed);
    }

    /**
     * 将白名单或格式拒绝异常序列化为统一 {@link Result} JSON 响应文本
     *
     * @param exception 业务阻断异常
     * @return UTF-8 JSON 字符串
     */
    public String toFailureJson(BusinessException exception) {
        Result<?> result = Result.failure(
                exception.getResultCode() != null ? exception.getResultCode() : TrafficResultCode.UNAUTHORIZED_TRAFFIC_TAG,
                exception.getMessage());
        return JsonUtil.toJsonString(result);
    }

    /**
     * 校验非基线标签格式合法性及白名单授权，依据策略执行放行、剥离（STRIP）或阻断（REJECT 4212）
     */
    @Nullable
    private String validateAndSanitizeTag(String rawTag, TrafficEvaluationContext evaluationContext) {
        if (!StringUtils.hasText(rawTag) || TrafficSanitizer.isBaselineTag(rawTag)) {
            return null;
        }

        boolean validFormat = TrafficSanitizer.isValidTagFormat(rawTag);
        String trimmed = rawTag.trim();
        boolean allowed = validFormat && properties.isTagAllowed(trimmed);
        if (validFormat && allowed) {
            return trimmed;
        }

        String safeTag = TrafficSanitizer.sanitizeForLog(rawTag, 64);
        String safePath = TrafficSanitizer.sanitizeForLog(evaluationContext.getPath(), 128);
        String clientIp = evaluationContext.getClientIp();
        String safeIp = StringUtils.hasText(clientIp) ? TrafficSanitizer.sanitizeForLog(clientIp, 64) : "unknown";
        String reason = !validFormat ? "格式非法" : "未在授权白名单内";

        TrafficWhitelistAction action = properties.getWhitelistAction();
        TrafficMetricsManager metricsManager = metricsManagerSupplier.get();
        if (action == TrafficWhitelistAction.REJECT) {
            if (metricsManager != null) {
                metricsManager.recordWhitelistRejected(safeTag);
            }
            log.warn("[TrafficFilter] 拒绝{}的流量染色标签 (REJECT) [tag='{}', uri='{}', clientIp='{}', allowedTags={}]",
                    reason, safeTag, safePath, safeIp, properties.getAllowedTags());
            throw new BusinessException(TrafficResultCode.UNAUTHORIZED_TRAFFIC_TAG,
                    String.format("未授权或格式非法的流量染色标签 '%s'，已被安全防卫阻断 (unauthorized traffic-tag rejected)", safeTag));
        }

        if (metricsManager != null) {
            metricsManager.recordWhitelistStripped(safeTag);
        }
        log.warn("[TrafficFilter] 检测到{}的流量染色标签，执行安全剥离降级至基线 (STRIP) [tag='{}', uri='{}', clientIp='{}', allowedTags={}]",
                reason, safeTag, safePath, safeIp, properties.getAllowedTags());
        return null;
    }

    /**
     * 判断给定流量标签是否为内置基线保留字（空白、{@code default}、{@code baseline}、{@code none}，忽略大小写）
     *
     * @param tag 流量标签
     * @return 为基线语义时返回 {@code true}
     */
    public static boolean isBaselineTag(@Nullable String tag) {
        return TrafficSanitizer.isBaselineTag(tag);
    }

    /**
     * 入站流量染色解析来源枚举
     */
    public enum ResolutionSource {
        HEADER,
        QUERY,
        RULE,
        NONE
    }

    /**
     * 入站流量三元组解析结果快照
     *
     * @param context         解析得到的流量上下文（基线或剥离时为 null）
     * @param source          解析命中来源
     * @param strippedOrCleaned 是否触发了入站伪造/禁用/基线标头清洗
     */
    public record TrafficInboundResolution(@Nullable TrafficContext context,
                                           ResolutionSource source,
                                           boolean strippedOrCleaned) {
        public boolean hasTag() {
            return context != null && context.hasTag();
        }
    }
}
