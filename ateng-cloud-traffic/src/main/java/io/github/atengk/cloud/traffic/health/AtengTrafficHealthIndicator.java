package io.github.atengk.cloud.traffic.health;

import io.github.atengk.cloud.traffic.metrics.TrafficMetricsManager;
import io.github.atengk.cloud.traffic.properties.AtengTrafficProperties;
import io.github.atengk.cloud.traffic.rule.provider.TrafficRuleProvider;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.core.env.Environment;
import org.springframework.lang.Nullable;

/**
 * Servlet 栈 K8s 纯内存无阻塞流量治理健康探针（Non-Blocking Traffic Health Probe）
 *
 * <p>接入 Spring Boot Actuator {@code /actuator/health} 下的 {@code traffic} 组件，
 * 全程纯内存只读无锁快照，绝不触发任何 Nacos 网络调用，默认 {@code down-on-degraded=false} 防 K8s 探针雪崩。</p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class AtengTrafficHealthIndicator implements HealthIndicator {

    @Nullable
    private final ObjectProvider<AtengTrafficProperties> propertiesProvider;
    @Nullable
    private final ObjectProvider<TrafficRuleProvider> ruleProvider;
    @Nullable
    private final ObjectProvider<TrafficMetricsManager> metricsManagerProvider;
    @Nullable
    private final Environment environment;

    public AtengTrafficHealthIndicator(@Nullable ObjectProvider<AtengTrafficProperties> propertiesProvider,
                                       @Nullable ObjectProvider<TrafficRuleProvider> ruleProvider,
                                       @Nullable ObjectProvider<TrafficMetricsManager> metricsManagerProvider,
                                       @Nullable Environment environment) {
        this.propertiesProvider = propertiesProvider;
        this.ruleProvider = ruleProvider;
        this.metricsManagerProvider = metricsManagerProvider;
        this.environment = environment;
    }

    @Override
    public Health health() {
        return TrafficHealthSnapshotBuilder.build(
                propertiesProvider != null ? propertiesProvider.getIfAvailable() : null,
                ruleProvider != null ? ruleProvider.getIfAvailable() : null,
                metricsManagerProvider != null ? metricsManagerProvider.getIfAvailable() : null,
                environment);
    }
}
