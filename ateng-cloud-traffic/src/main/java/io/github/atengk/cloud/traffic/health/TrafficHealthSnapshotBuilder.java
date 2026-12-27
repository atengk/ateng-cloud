package io.github.atengk.cloud.traffic.health;

import io.github.atengk.cloud.traffic.metrics.TrafficMetricsManager;
import io.github.atengk.cloud.traffic.nacos.NacosTrafficRuleListener;
import io.github.atengk.cloud.traffic.properties.AtengTrafficProperties;
import io.github.atengk.cloud.traffic.rule.model.TrafficRule;
import io.github.atengk.cloud.traffic.rule.provider.TrafficRuleProvider;
import org.springframework.boot.actuate.health.Health;
import org.springframework.core.env.Environment;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * K8s 安全纯内存无阻塞流量治理健康快照构建器（Servlet / WebFlux 双栈共享核心）
 *
 * <p>严守零网络 I/O 与防探针雪崩原则：
 * <ol>
 *     <li>仅读取内存原子字段，微秒级返回，绝不发起任何 Nacos RPC 或磁盘扫描；</li>
 *     <li>聚合总开关、本机实例标签、活跃规则数、Nacos 订阅健康态/本地快照兜底态/Fail-Safe 计数及监控基数水位；</li>
 *     <li>默认遵循 {@code ateng.cloud.traffic.health.down-on-degraded=false} 保活策略：出现降级迹象时保持
 *     {@code UP} 并输出 {@code degraded=true} 与结构化 {@code warnings}；显式切严后返回 {@code DOWN}。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public final class TrafficHealthSnapshotBuilder {

    private TrafficHealthSnapshotBuilder() {
    }

    /**
     * 构建纯内存无阻塞 {@link Health} 对象
     *
     * @param properties     流量治理配置属性
     * @param ruleProvider   当前生效的规则提供者（可为 null）
     * @param metricsManager 监控指标管理器（可为 null）
     * @param environment    Spring 环境（可为 null）
     * @return Actuator 健康对象
     */
    public static Health build(@Nullable AtengTrafficProperties properties,
                               @Nullable TrafficRuleProvider ruleProvider,
                               @Nullable TrafficMetricsManager metricsManager,
                               @Nullable Environment environment) {
        AtengTrafficProperties props = properties != null ? properties : new AtengTrafficProperties();
        AtengTrafficProperties.HealthProperties healthProps = props.getHealth() != null
                ? props.getHealth() : new AtengTrafficProperties.HealthProperties();

        List<String> warnings = new ArrayList<>();
        boolean degraded = false;

        // 1. 解析本机实例归属标签与活跃规则数
        String instanceTag = resolveInstanceTag(props, environment);
        List<TrafficRule> activeRules = ruleProvider != null ? ruleProvider.getActiveRules() : List.of();
        int activeRulesCount = activeRules != null ? activeRules.size() : 0;

        // 2. 检测 Nacos 受管动态规则引擎健康态（仅读取原子标志，零网络 I/O）
        Map<String, Object> nacosDetails = new LinkedHashMap<>();
        if (ruleProvider instanceof NacosTrafficRuleListener nacosListener) {
            boolean subHealthy = nacosListener.isSubscriptionHealthy();
            boolean usingSnapshot = nacosListener.isUsingLocalSnapshot();
            boolean lastOk = nacosListener.isLastRefreshSuccess();
            long failSafeCount = nacosListener.getFailSafeCount();

            nacosDetails.put("enabled", true);
            nacosDetails.put("subscriptionHealthy", subHealthy);
            nacosDetails.put("usingLocalSnapshot", usingSnapshot);
            nacosDetails.put("lastRefreshSuccess", lastOk);
            nacosDetails.put("failSafeCount", failSafeCount);
            nacosDetails.put("appDataId", nacosListener.getResolvedAppDataId());
            nacosDetails.put("globalDataId", nacosListener.getResolvedGlobalDataId());
            nacosDetails.put("group", nacosListener.getResolvedGroup());
            if (StringUtils.hasText(nacosListener.getLastFailSafeError())) {
                nacosDetails.put("lastFailSafeError", nacosListener.getLastFailSafeError());
            }

            if (!subHealthy) {
                degraded = true;
                warnings.add("Traffic Nacos rule subscription is currently unhealthy or offline");
            }
            if (usingSnapshot) {
                degraded = true;
                warnings.add("Traffic rule engine is running on local failover snapshot");
            }
            if (!lastOk) {
                degraded = true;
                warnings.add("Last Nacos traffic rule refresh failed and retained Last-Known-Good snapshot");
            }
        } else {
            nacosDetails.put("enabled", false);
        }

        // 3. 检测监控指标低基数防爆水位
        Map<String, Object> cardinalityDetails = new LinkedHashMap<>();
        if (metricsManager != null) {
            long serviceOverflows = metricsManager.getServiceOverflowCount();
            long tagOverflows = metricsManager.getTagOverflowCount();
            cardinalityDetails.put("meterRegistryBound", metricsManager.isRegistryBound());
            cardinalityDetails.put("trackedServices", metricsManager.getTrackedServiceCount());
            cardinalityDetails.put("maxDistinctServices", metricsManager.getMaxDistinctServices());
            cardinalityDetails.put("serviceOverflows", serviceOverflows);
            cardinalityDetails.put("trackedTags", metricsManager.getTrackedTagCount());
            cardinalityDetails.put("maxDistinctTags", metricsManager.getMaxDistinctTags());
            cardinalityDetails.put("tagOverflows", tagOverflows);
            if (serviceOverflows > 0 || tagOverflows > 0) {
                degraded = true;
                warnings.add(String.format("Traffic metrics cardinality overflow detected (serviceOverflows=%d, tagOverflows=%d)",
                        serviceOverflows, tagOverflows));
            }
        }

        // 4. 聚合健康详情并依据 downOnDegraded 策略决定 UP / DOWN
        Map<String, Object> details = new LinkedHashMap<>();
        details.put("enabled", props.isEnabled());
        details.put("instanceTag", instanceTag);
        details.put("activeRulesCount", activeRulesCount);
        details.put("degraded", degraded);
        details.put("nonBlocking", true);
        details.put("nacos", nacosDetails);
        if (!cardinalityDetails.isEmpty()) {
            details.put("metricsCardinality", cardinalityDetails);
        }
        if (!warnings.isEmpty()) {
            details.put("warnings", warnings);
        }

        if (degraded && healthProps.isDownOnDegraded()) {
            return Health.down().withDetails(details).build();
        }
        return Health.up().withDetails(details).build();
    }

    /**
     * 解析当前微服务实例所属的灰度标签（依次回退 {@code ateng.cloud.traffic.tag} ➔
     * {@code ateng.cloud.nacos.metadata.traffic-tag} ➔ {@code "baseline"}）
     */
    public static String resolveInstanceTag(@Nullable AtengTrafficProperties properties,
                                            @Nullable Environment environment) {
        if (properties != null && StringUtils.hasText(properties.getTag())) {
            return properties.getTag().trim();
        }
        if (environment != null) {
            String nacosTag = environment.getProperty("ateng.cloud.nacos.metadata.traffic-tag");
            if (StringUtils.hasText(nacosTag)) {
                return nacosTag.trim();
            }
        }
        return "baseline";
    }
}
