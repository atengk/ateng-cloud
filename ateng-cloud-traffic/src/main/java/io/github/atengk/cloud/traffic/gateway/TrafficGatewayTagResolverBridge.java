package io.github.atengk.cloud.traffic.gateway;

import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import io.github.atengk.cloud.gateway.properties.AtengGatewayTrafficProperties;
import io.github.atengk.cloud.gateway.spi.TrafficTagResolver;
import io.github.atengk.cloud.traffic.properties.AtengTrafficProperties;
import io.github.atengk.cloud.traffic.rule.matcher.ReactiveTrafficEvaluationContext;
import io.github.atengk.cloud.traffic.rule.matcher.TrafficEvaluationContext;
import io.github.atengk.cloud.traffic.rule.matcher.TrafficRuleMatcher;
import io.github.atengk.cloud.traffic.rule.model.TrafficRule;
import io.github.atengk.cloud.traffic.rule.provider.TrafficRuleProvider;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;
import org.springframework.web.server.ServerWebExchange;

import java.util.List;
import java.util.function.Supplier;

/**
 * 响应式网关 {@link TrafficTagResolver} 无侵入动态分流规则桥接实现
 *
 * <p>当应用同时引入 {@code ateng-cloud-gateway} 与 {@code ateng-cloud-traffic} 时，
 * 通过实现网关标准 {@link TrafficTagResolver} SPI 无缝将 Nacos 动态/本地静态流量分流规则接入网关边缘染色管道，
 * 无需修改 {@code ateng-cloud-gateway} 任何源码：
 * <ol>
 *     <li>双重入站门控：仅当网关 {@code ateng.cloud.gateway.traffic.allow-inbound-tag} 与 Traffic
 *     {@code ateng.cloud.traffic.allow-inbound-tag} 均开启时，才按配置的 Header / Query 开关提取外部入站标签；</li>
 *     <li>规则自动染色：当外部未传入标签或入站标签被门控禁止时，依托网关已验证的用户、租户、真实客户端 IP 与规范路径属性
 *     （{@code ateng.gateway.userId} / {@code tenantId} / {@code clientIp} / {@code normalizedPath}）评估分流规则；</li>
 *     <li>统一防卫收敛：返回的标签由网关 {@code GatewayTrafficTagFilter} 统一执行最终字符集校验、白名单校验、
 *     基线归一化与 {@code STRIP/REJECT} 处置，保持网关边缘治理单一职责。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class TrafficGatewayTagResolverBridge implements TrafficTagResolver {

    private final AtengTrafficProperties trafficProperties;
    @Nullable
    private final AtengGatewayTrafficProperties gatewayTrafficProperties;
    private final Supplier<TrafficRuleMatcher> ruleMatcherSupplier;
    private final Supplier<TrafficRuleProvider> ruleProviderSupplier;
    @Nullable
    private final String serviceName;

    public TrafficGatewayTagResolverBridge(AtengTrafficProperties trafficProperties,
                                           @Nullable AtengGatewayTrafficProperties gatewayTrafficProperties,
                                           @Nullable TrafficRuleMatcher ruleMatcher,
                                           @Nullable TrafficRuleProvider ruleProvider,
                                           @Nullable String serviceName) {
        this(trafficProperties, gatewayTrafficProperties, () -> ruleMatcher, () -> ruleProvider, serviceName);
    }

    public TrafficGatewayTagResolverBridge(AtengTrafficProperties trafficProperties,
                                           @Nullable AtengGatewayTrafficProperties gatewayTrafficProperties,
                                           Supplier<TrafficRuleMatcher> ruleMatcherSupplier,
                                           Supplier<TrafficRuleProvider> ruleProviderSupplier,
                                           @Nullable String serviceName) {
        this.trafficProperties = trafficProperties != null ? trafficProperties : new AtengTrafficProperties();
        this.gatewayTrafficProperties = gatewayTrafficProperties;
        this.ruleMatcherSupplier = ruleMatcherSupplier != null ? ruleMatcherSupplier : () -> null;
        this.ruleProviderSupplier = ruleProviderSupplier != null ? ruleProviderSupplier : () -> null;
        this.serviceName = StringUtils.hasText(serviceName) ? serviceName.trim() : null;
    }

    @Override
    @Nullable
    public String resolveTag(ServerWebExchange exchange) {
        if (exchange == null || exchange.getRequest() == null) {
            return null;
        }

        // 1. 遵循网关与 Traffic 双边 allow-inbound-tag 门控提取外部入站标签
        boolean gatewayAllowInbound = gatewayTrafficProperties == null || gatewayTrafficProperties.isAllowInboundTag();
        boolean allowInbound = gatewayAllowInbound && trafficProperties.isAllowInboundTag();
        if (allowInbound) {
            if (trafficProperties.isAllowHeaderTag()) {
                String headerTag = extractFirstHeader(exchange, trafficProperties.resolveHeaderName(), GatewayConstants.X_TRAFFIC_TAG);
                if (StringUtils.hasText(headerTag)) {
                    return headerTag.trim();
                }
            }
            if (trafficProperties.isAllowQueryTag()) {
                String queryTag = extractFirstQuery(exchange, trafficProperties.resolveParamName(), GatewayConstants.QUERY_TRAFFIC_TAG);
                if (StringUtils.hasText(queryTag)) {
                    return queryTag.trim();
                }
            }
        }

        // 2. 外部无标或入站受限场景下，自动走 Traffic 动态/静态分流规则决策引擎
        TrafficRuleMatcher ruleMatcher = ruleMatcherSupplier.get();
        TrafficRuleProvider ruleProvider = ruleProviderSupplier.get();
        if (ruleMatcher == null || ruleProvider == null) {
            return null;
        }
        List<TrafficRule> rules = ruleProvider.getRules();
        if (rules == null || rules.isEmpty()) {
            return null;
        }

        TrafficEvaluationContext evalContext = new GatewayExchangeEvaluationContext(exchange, trafficProperties);
        TrafficRule matchedRule = ruleMatcher.matchRule(rules, evalContext, serviceName);
        if (matchedRule != null && StringUtils.hasText(matchedRule.getTargetTag())) {
            return matchedRule.getTargetTag().trim();
        }
        return null;
    }

    @Nullable
    private static String extractFirstHeader(ServerWebExchange exchange, String primaryName, String fallbackName) {
        String val = exchange.getRequest().getHeaders().getFirst(primaryName);
        if (!StringUtils.hasText(val) && !primaryName.equalsIgnoreCase(fallbackName)) {
            val = exchange.getRequest().getHeaders().getFirst(fallbackName);
        }
        return val;
    }

    @Nullable
    private static String extractFirstQuery(ServerWebExchange exchange, String primaryName, String fallbackName) {
        String val = exchange.getRequest().getQueryParams().getFirst(primaryName);
        if (!StringUtils.hasText(val) && !primaryName.equals(fallbackName)) {
            val = exchange.getRequest().getQueryParams().getFirst(fallbackName);
        }
        return val;
    }

    /**
     * 优先复用网关鉴权/租户/真实 IP/路径规范化前置过滤器写入的权威 Exchange Attribute，
     * 缺失时平滑回退至 {@link ReactiveTrafficEvaluationContext}
     */
    private static final class GatewayExchangeEvaluationContext implements TrafficEvaluationContext {

        private final ServerWebExchange exchange;
        private final ReactiveTrafficEvaluationContext delegate;

        GatewayExchangeEvaluationContext(ServerWebExchange exchange, AtengTrafficProperties properties) {
            this.exchange = exchange;
            this.delegate = ReactiveTrafficEvaluationContext.from(exchange.getRequest(), properties);
        }

        @Override
        public String getHeader(String name) {
            return delegate.getHeader(name);
        }

        @Override
        public String getQueryParam(String name) {
            return delegate.getQueryParam(name);
        }

        @Override
        public String getCookie(String name) {
            return delegate.getCookie(name);
        }

        @Override
        public String getPath() {
            String normalized = readStringAttr(GatewayConstants.ATTR_NORMALIZED_PATH);
            return normalized != null ? normalized : delegate.getPath();
        }

        @Override
        public String getMethod() {
            return delegate.getMethod();
        }

        @Override
        public String getUserId() {
            String userId = readStringAttr(GatewayConstants.ATTR_USER_ID);
            return userId != null ? userId : delegate.getUserId();
        }

        @Override
        public String getTenantId() {
            String tenantId = readStringAttr(GatewayConstants.ATTR_TENANT_ID);
            return tenantId != null ? tenantId : delegate.getTenantId();
        }

        @Override
        public String getClientIp() {
            String clientIp = readStringAttr(GatewayConstants.ATTR_CLIENT_IP);
            return clientIp != null ? clientIp : delegate.getClientIp();
        }

        @Nullable
        private String readStringAttr(String key) {
            Object val = exchange.getAttribute(key);
            if (val != null) {
                String text = String.valueOf(val).trim();
                if (!text.isEmpty()) {
                    return text;
                }
            }
            return null;
        }
    }
}
