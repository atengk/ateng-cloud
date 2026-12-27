package io.github.atengk.cloud.sentinel.health;

import com.alibaba.cloud.sentinel.endpoint.SentinelHealthIndicator;
import com.alibaba.csp.sentinel.Constants;
import com.alibaba.csp.sentinel.CtSph;
import com.alibaba.csp.sentinel.context.ContextUtil;
import com.alibaba.csp.sentinel.slots.block.authority.AuthorityRuleManager;
import com.alibaba.csp.sentinel.slots.block.degrade.DegradeRuleManager;
import com.alibaba.csp.sentinel.slots.block.flow.FlowRuleManager;
import com.alibaba.csp.sentinel.slots.block.flow.param.ParamFlowRuleManager;
import com.alibaba.csp.sentinel.slots.system.SystemRuleManager;
import io.github.atengk.cloud.sentinel.datasource.SentinelNacosRuleSubscriber;
import io.github.atengk.cloud.sentinel.event.SentinelCircuitBreakerObserver;
import io.github.atengk.cloud.sentinel.parser.OriginCardinalityStats;
import io.github.atengk.cloud.sentinel.properties.AtengSentinelProperties;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.actuate.health.Health;
import org.springframework.lang.Nullable;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * K8s 安全纯内存无阻塞 Sentinel 健康探针（Non-Blocking Sentinel Health Probe）
 *
 * <p>继承并经由 {@code @ConditionalOnMissingBean} 无缝接管 Spring Cloud Alibaba 默认阻塞式
 * {@link SentinelHealthIndicator}，彻底消除原生探针在每次 {@code /actuator/health} 探测时同步发送
 * Dashboard 网络心跳与远端 Nacos {@code loadConfig()} RPC 所引发的 K8s 探针雪崩风险。</p>
 *
 * <p>仅读取纯内存原子快照，覆盖五大维度体检：
 * <ul>
 *     <li>Sentinel 全局总开关状态（{@link Constants#ON}）；</li>
 *     <li>资源槽链容量（{@code CtSph.entrySize() / 6000}）、调用上下文容量（{@code ContextUtil.contextSize() / 2000}）
 *     与来源基数水位（默认预警阈值 {@code 0.80}）；</li>
 *     <li>Nacos 受管规则订阅健康态、Fail-Safe 拦截计数与本地 Failover 快照兜底态；</li>
 *     <li>熔断器实时处于 {@code OPEN} / {@code HALF_OPEN} 的数量；</li>
 *     <li>默认遵循 {@code down-on-degraded=false} 防雪崩保活策略：存在降级告警时保持 {@code UP} + {@code degraded=true} +
 *     结构化 {@code warnings}；显式切严后返回 {@code DOWN}。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class AtengSentinelHealthIndicator extends SentinelHealthIndicator {

    private final ObjectProvider<AtengSentinelProperties> propertiesProvider;
    private final ObjectProvider<SentinelNacosRuleSubscriber> subscriberProvider;
    private final ObjectProvider<? extends OriginCardinalityStats> originStatsProvider;
    private final ObjectProvider<SentinelCircuitBreakerObserver> circuitBreakerObserverProvider;

    public AtengSentinelHealthIndicator(
            @Nullable ObjectProvider<AtengSentinelProperties> propertiesProvider,
            @Nullable ObjectProvider<SentinelNacosRuleSubscriber> subscriberProvider,
            @Nullable ObjectProvider<? extends OriginCardinalityStats> originStatsProvider,
            @Nullable ObjectProvider<SentinelCircuitBreakerObserver> circuitBreakerObserverProvider) {
        super(null, null);
        this.propertiesProvider = propertiesProvider;
        this.subscriberProvider = subscriberProvider;
        this.originStatsProvider = originStatsProvider;
        this.circuitBreakerObserverProvider = circuitBreakerObserverProvider;
    }

    @Override
    protected void doHealthCheck(Health.Builder builder) {
        AtengSentinelProperties props = propertiesProvider != null
                ? propertiesProvider.getIfAvailable(AtengSentinelProperties::new)
                : new AtengSentinelProperties();
        AtengSentinelProperties.HealthProperties healthProps = props.getHealth();

        List<String> warnings = new ArrayList<>();
        boolean degraded = false;

        // 1. Sentinel 全局运行时开关检查
        boolean switchOn = Constants.ON;
        if (!switchOn) {
            degraded = true;
            warnings.add("Sentinel global switch (Constants.ON) is turned OFF; traffic protection is bypassed");
        }

        // 2. 资源槽链、调用上下文与来源基数容量水位检查
        int resourceCount = CtSph.entrySize();
        int maxResources = Constants.MAX_SLOT_CHAIN_SIZE;
        double resourceRatio = maxResources > 0 ? (double) resourceCount / maxResources : 0.0d;
        if (resourceRatio >= healthProps.getResourceCapacityWarningRatio()) {
            degraded = true;
            warnings.add(String.format("Sentinel resource slot chain capacity high: %d/%d (%.1f%%)",
                    resourceCount, maxResources, resourceRatio * 100.0d));
        }

        int contextCount = ContextUtil.contextSize();
        int maxContexts = Constants.MAX_CONTEXT_NAME_SIZE;
        double contextRatio = maxContexts > 0 ? (double) contextCount / maxContexts : 0.0d;
        if (contextRatio >= healthProps.getContextCapacityWarningRatio()) {
            degraded = true;
            warnings.add(String.format("Sentinel context capacity high: %d/%d (%.1f%%)",
                    contextCount, maxContexts, contextRatio * 100.0d));
        }

        OriginCardinalityStats originStats = originStatsProvider != null ? originStatsProvider.getIfAvailable() : null;
        int trackedOrigins = originStats != null ? originStats.getTrackedOriginCount() : 0;
        int maxOrigins = originStats != null ? originStats.getMaxDistinctOrigins() : 0;
        long originOverflows = originStats != null ? originStats.getOverflowCount() : 0L;
        if (maxOrigins > 0) {
            double originRatio = (double) trackedOrigins / maxOrigins;
            if (originRatio >= healthProps.getOriginCapacityWarningRatio()) {
                degraded = true;
                warnings.add(String.format("Sentinel tracked origin cardinality high: %d/%d (overflows=%d)",
                        trackedOrigins, maxOrigins, originOverflows));
            }
        }

        // 3. Nacos 规则引擎订阅与 Fail-Safe 状态检查
        SentinelNacosRuleSubscriber subscriber = subscriberProvider != null ? subscriberProvider.getIfAvailable() : null;
        Map<String, Object> nacosDetails = new LinkedHashMap<>();
        if (subscriber != null && subscriber.getProperties() != null && subscriber.getProperties().isEnabled()) {
            boolean allHealthy = subscriber.isAllSubscriptionsHealthy();
            boolean usingSnapshot = subscriber.isAnyUsingLocalSnapshot();
            long failSafeCount = subscriber.getFailSafeCount();
            nacosDetails.put("enabled", true);
            nacosDetails.put("dataSourceCount", subscriber.getDataSources().size());
            nacosDetails.put("healthyCount", subscriber.getHealthySubscriptionCount());
            nacosDetails.put("allSubscriptionsHealthy", allHealthy);
            nacosDetails.put("usingLocalSnapshot", usingSnapshot);
            nacosDetails.put("failSafeCount", failSafeCount);
            if (!allHealthy) {
                degraded = true;
                warnings.add("One or more Sentinel Nacos rule subscriptions are unhealthy");
            }
            if (usingSnapshot) {
                degraded = true;
                warnings.add("Sentinel Nacos rule engine is currently running on local failover snapshot");
            }
            if (failSafeCount > 0) {
                degraded = true;
                warnings.add("Sentinel Nacos rule Fail-Safe interceptions detected: count=" + failSafeCount);
            }
        } else {
            nacosDetails.put("enabled", false);
        }

        // 4. 熔断器实时状态检查
        SentinelCircuitBreakerObserver cbObserver = circuitBreakerObserverProvider != null
                ? circuitBreakerObserverProvider.getIfAvailable() : null;
        int openBreakers = cbObserver != null ? cbObserver.getOpenCount() : 0;
        int halfOpenBreakers = cbObserver != null ? cbObserver.getHalfOpenCount() : 0;
        if (openBreakers > 0) {
            warnings.add("Active OPEN Sentinel circuit breakers: " + openBreakers);
        }

        // 5. 聚合无阻塞内存详情
        Map<String, Object> capacityDetails = new LinkedHashMap<>();
        capacityDetails.put("resources", resourceCount);
        capacityDetails.put("maxResources", maxResources);
        capacityDetails.put("resourceRatio", roundRatio(resourceRatio));
        capacityDetails.put("contexts", contextCount);
        capacityDetails.put("maxContexts", maxContexts);
        capacityDetails.put("contextRatio", roundRatio(contextRatio));
        capacityDetails.put("trackedOrigins", trackedOrigins);
        capacityDetails.put("maxDistinctOrigins", maxOrigins);
        capacityDetails.put("originOverflows", originOverflows);

        Map<String, Object> rulesDetails = new LinkedHashMap<>();
        rulesDetails.put("flow", safeSize(FlowRuleManager.getRules()));
        rulesDetails.put("degrade", safeSize(DegradeRuleManager.getRules()));
        rulesDetails.put("paramFlow", safeSize(ParamFlowRuleManager.getRules()));
        rulesDetails.put("system", safeSize(SystemRuleManager.getRules()));
        rulesDetails.put("authority", safeSize(AuthorityRuleManager.getRules()));

        Map<String, Object> cbDetails = new LinkedHashMap<>();
        cbDetails.put("openCount", openBreakers);
        cbDetails.put("halfOpenCount", halfOpenBreakers);

        Map<String, Object> details = new LinkedHashMap<>();
        details.put("sentinelSwitchOn", switchOn);
        details.put("degraded", degraded);
        details.put("nonBlocking", true);
        details.put("capacity", capacityDetails);
        details.put("rules", rulesDetails);
        details.put("circuitBreakers", cbDetails);
        details.put("nacosRules", nacosDetails);
        if (!warnings.isEmpty()) {
            details.put("warnings", warnings);
        }

        if (degraded && healthProps.isDownOnDegraded()) {
            builder.down().withDetails(details);
        } else {
            builder.up().withDetails(details);
        }
    }

    private static int safeSize(@Nullable List<?> list) {
        return list != null ? list.size() : 0;
    }

    private static double roundRatio(double ratio) {
        return Math.round(ratio * 10000.0d) / 10000.0d;
    }
}
