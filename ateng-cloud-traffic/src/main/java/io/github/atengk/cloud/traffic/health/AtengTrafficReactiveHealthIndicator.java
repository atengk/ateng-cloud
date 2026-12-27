package io.github.atengk.cloud.traffic.health;

import io.github.atengk.cloud.traffic.metrics.TrafficMetricsManager;
import io.github.atengk.cloud.traffic.properties.AtengTrafficProperties;
import io.github.atengk.cloud.traffic.rule.provider.TrafficRuleProvider;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.ReactiveHealthIndicator;
import org.springframework.core.env.Environment;
import org.springframework.lang.Nullable;
import reactor.core.publisher.Mono;

/**
 * WebFlux 响应式栈 K8s 纯内存无阻塞流量治理健康探针（Non-Blocking Traffic Health Probe）
 *
 * <p>通过 {@link Mono#fromSupplier} 返回纯内存健康快照，严守 Netty EventLoop 零阻塞铁律，
 * 默认 {@code down-on-degraded=false} 防 K8s 探针雪崩。</p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class AtengTrafficReactiveHealthIndicator implements ReactiveHealthIndicator {

    @Nullable
    private final ObjectProvider<AtengTrafficProperties> propertiesProvider;
    @Nullable
    private final ObjectProvider<TrafficRuleProvider> ruleProvider;
    @Nullable
    private final ObjectProvider<TrafficMetricsManager> metricsManagerProvider;
    @Nullable
    private final Environment environment;

    public AtengTrafficReactiveHealthIndicator(@Nullable ObjectProvider<AtengTrafficProperties> propertiesProvider,
                                               @Nullable ObjectProvider<TrafficRuleProvider> ruleProvider,
                                               @Nullable ObjectProvider<TrafficMetricsManager> metricsManagerProvider,
                                               @Nullable Environment environment) {
        this.propertiesProvider = propertiesProvider;
        this.ruleProvider = ruleProvider;
        this.metricsManagerProvider = metricsManagerProvider;
        this.environment = environment;
    }

    @Override
    public Mono<Health> health() {
        return Mono.fromSupplier(() -> TrafficHealthSnapshotBuilder.build(
                propertiesProvider != null ? propertiesProvider.getIfAvailable() : null,
                ruleProvider != null ? ruleProvider.getIfAvailable() : null,
                metricsManagerProvider != null ? metricsManagerProvider.getIfAvailable() : null,
                environment));
    }
}
