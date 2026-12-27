package io.github.atengk.cloud.nacos.health;

import io.github.atengk.cloud.nacos.lifecycle.NacosInstanceLifecycleState;
import io.github.atengk.cloud.nacos.lifecycle.NacosLifecycleStateMachine;
import io.github.atengk.cloud.nacos.metadata.NacosMetadataProvider;
import io.github.atengk.cloud.nacos.metadata.NacosTopologyResolver;
import io.github.atengk.cloud.nacos.metrics.NacosMetricsManager;
import io.github.atengk.cloud.nacos.properties.AtengNacosProperties;
import io.github.atengk.cloud.nacos.template.NacosTemplate;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.core.env.Environment;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Nacos 治理健康探针（Spring Boot Actuator {@link HealthIndicator}）
 *
 * <p>遵循 Kubernetes 生产防雪崩降级语义：
 * <ul>
 *     <li><b>离线/双关模式</b>：当注册发现与配置中心均显式关闭时返回 {@code UP}（{@code mode=OFFLINE/DISABLED}），绝不误报宕机；</li>
 *     <li><b>优雅下线联动</b>：当实例生命周期处于 {@code DRAINING} 或 {@code OUT_OF_SERVICE} 时明确返回 {@code OUT_OF_SERVICE}，联动 K8s Readiness 摘流；</li>
 *     <li><b>默认降级防雪崩</b>：当 Nacos gRPC 瞬断或本地快照目录不可写时，默认（{@code down-on-disconnected=false}）保持 {@code UP}
 *     并附带 {@code degraded=true} 与告警详情，避免注册中心瞬时抖动触发集群全量重启雪崩；
 *     仅当显式开启 {@code ateng.cloud.nacos.health.down-on-disconnected=true} 时才上报 {@code DOWN}。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class NacosHealthIndicator implements HealthIndicator {

    private final AtengNacosProperties properties;
    private final Environment environment;
    @Nullable
    private final ObjectProvider<NacosLifecycleStateMachine> stateMachineProvider;
    @Nullable
    private final ObjectProvider<NacosHealthChecker> healthCheckerProvider;
    @Nullable
    private final ObjectProvider<NacosMetricsManager> metricsManagerProvider;
    @Nullable
    private final ObjectProvider<NacosMetadataProvider> metadataProvider;
    @Nullable
    private final ObjectProvider<NacosTemplate> nacosTemplateProvider;

    public NacosHealthIndicator(AtengNacosProperties properties,
                                Environment environment,
                                @Nullable ObjectProvider<NacosLifecycleStateMachine> stateMachineProvider,
                                @Nullable ObjectProvider<NacosHealthChecker> healthCheckerProvider,
                                @Nullable ObjectProvider<NacosMetricsManager> metricsManagerProvider,
                                @Nullable ObjectProvider<NacosMetadataProvider> metadataProvider,
                                @Nullable ObjectProvider<NacosTemplate> nacosTemplateProvider) {
        this.properties = properties;
        this.environment = environment;
        this.stateMachineProvider = stateMachineProvider;
        this.healthCheckerProvider = healthCheckerProvider;
        this.metricsManagerProvider = metricsManagerProvider;
        this.metadataProvider = metadataProvider;
        this.nacosTemplateProvider = nacosTemplateProvider;
    }

    @Override
    public Health health() {
        boolean discoveryEnabled = environment == null
                || environment.getProperty("spring.cloud.nacos.discovery.enabled", Boolean.class, true);
        boolean configEnabled = environment == null
                || environment.getProperty("spring.cloud.nacos.config.enabled", Boolean.class, true);

        NacosMetadataProvider meta = metadataProvider != null ? metadataProvider.getIfAvailable() : null;
        Map<String, String> metaMap = meta != null ? meta.getMetadata() : null;
        String zone = NacosTopologyResolver.resolveEffectiveZone(metaMap, properties, environment);
        String cluster = NacosTopologyResolver.resolveEffectiveCluster(metaMap, properties, environment);

        // 1. 生命周期处于 DRAINING 或 OUT_OF_SERVICE 时优先上报 OUT_OF_SERVICE（即使在离线模式也精准响应运维摘牌）
        NacosLifecycleStateMachine stateMachine = stateMachineProvider != null ? stateMachineProvider.getIfAvailable() : null;
        NacosInstanceLifecycleState lifecycleState = stateMachine != null ? stateMachine.getState() : NacosInstanceLifecycleState.UP;
        if (lifecycleState != NacosInstanceLifecycleState.UP) {
            return Health.outOfService()
                    .withDetail("lifecycleState", lifecycleState.name())
                    .withDetail("zone", StringUtils.hasText(zone) ? zone : "N/A")
                    .withDetail("cluster", StringUtils.hasText(cluster) ? cluster : "DEFAULT")
                    .build();
        }

        // 2. 双关离线模式：安全返回 UP 并声明 OFFLINE/DISABLED，避免误杀健康检查
        if (!discoveryEnabled && !configEnabled) {
            return Health.up()
                    .withDetail("mode", "OFFLINE/DISABLED")
                    .withDetail("lifecycleState", lifecycleState.name())
                    .withDetail("degraded", false)
                    .build();
        }

        // 3. 探查 Nacos 服务端连通态、gRPC 指标状态与容灾快照目录可写性
        NacosHealthChecker healthChecker = healthCheckerProvider != null ? healthCheckerProvider.getIfAvailable() : null;
        NacosMetricsManager metricsManager = metricsManagerProvider != null ? metricsManagerProvider.getIfAvailable() : null;
        NacosTemplate nacosTemplate = nacosTemplateProvider != null ? nacosTemplateProvider.getIfAvailable() : null;

        String serverStatus = healthChecker != null ? healthChecker.detectServerStatus() : "UNKNOWN";
        Boolean grpcConnected = metricsManager != null ? (metricsManager.getGrpcConnectionStatus() > 0.0) : null;
        boolean snapshotWritable = healthChecker == null || healthChecker.checkActiveSnapshotDirectoriesWritable();

        List<String> warnings = new ArrayList<>();
        boolean disconnected = "DISCONNECTED".equalsIgnoreCase(serverStatus)
                || "DOWN".equalsIgnoreCase(serverStatus)
                || Boolean.FALSE.equals(grpcConnected);
        if (disconnected) {
            warnings.add("Nacos gRPC connection is disconnected or server status is " + serverStatus);
        }
        if (!snapshotWritable) {
            warnings.add("Nacos local failover snapshot directory is not writable");
        }

        boolean degraded = !warnings.isEmpty();
        boolean downOnDisconnected = properties != null
                && properties.getHealth() != null
                && properties.getHealth().isDownOnDisconnected();

        Health.Builder builder = (degraded && downOnDisconnected) ? Health.down() : Health.up();
        builder.withDetail("lifecycleState", lifecycleState.name())
                .withDetail("serverStatus", serverStatus)
                .withDetail("snapshotWritable", snapshotWritable)
                .withDetail("degraded", degraded)
                .withDetail("zone", StringUtils.hasText(zone) ? zone : "N/A")
                .withDetail("cluster", StringUtils.hasText(cluster) ? cluster : "DEFAULT");

        if (grpcConnected != null) {
            builder.withDetail("grpcConnected", grpcConnected);
        }
        if (nacosTemplate != null) {
            builder.withDetail("activeSubscriptions", nacosTemplate.getActiveSubscriptionCount());
        }
        if (degraded) {
            builder.withDetail("warnings", warnings);
        }

        return builder.build();
    }
}
