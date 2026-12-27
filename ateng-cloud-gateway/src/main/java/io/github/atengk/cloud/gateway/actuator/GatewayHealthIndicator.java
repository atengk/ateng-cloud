package io.github.atengk.cloud.gateway.actuator;

import io.github.atengk.cloud.gateway.metrics.GatewayMetricsManager;
import io.github.atengk.cloud.gateway.properties.AtengGatewayProperties;
import io.github.atengk.cloud.gateway.route.GatewayRouteRefreshListener;
import io.github.atengk.cloud.gateway.route.NacosRouteDefinitionRepository;
import io.github.atengk.cloud.gateway.util.GatewayPathNormalizer;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.ReactiveHealthIndicator;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;
import reactor.core.publisher.Mono;

/**
 * 响应式网关 Actuator 健康检查指示器（{@code /actuator/health} 联动）
 *
 * <p>核心治理契约（对标 {@code NacosHealthIndicator} / {@code DubboHealthIndicator}）：
 * <ul>
 *     <li><b>纯内存无锁零 I/O</b>：仅读取双轨动态路由内存快照与 {@link GatewayMetricsManager} 计数，微秒级响应，不拖慢 K8s 探针；</li>
 *     <li><b>默认降级保活策略</b>：当动态路由最近一次刷新校验失败但 Last-Known Good 快照仍在线兜底服务时，
 *     默认上报 {@code UP} + {@code degraded=true}（避免 K8s Readiness 误摘除全部健康实例）；
 *     可通过 {@code ateng.cloud.gateway.health.down-on-route-degraded=true} 切换为强报警 {@code DOWN}。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class GatewayHealthIndicator implements ReactiveHealthIndicator {

    private static final int MAX_ERROR_DETAIL_LEN = 256;

    @Nullable
    private final ObjectProvider<AtengGatewayProperties> propertiesProvider;
    @Nullable
    private final ObjectProvider<NacosRouteDefinitionRepository> nacosRepoProvider;
    @Nullable
    private final ObjectProvider<GatewayRouteRefreshListener> routeRefreshListenerProvider;
    @Nullable
    private final ObjectProvider<GatewayMetricsManager> metricsManagerProvider;

    public GatewayHealthIndicator(
            @Nullable ObjectProvider<AtengGatewayProperties> propertiesProvider,
            @Nullable ObjectProvider<NacosRouteDefinitionRepository> nacosRepoProvider,
            @Nullable ObjectProvider<GatewayRouteRefreshListener> routeRefreshListenerProvider,
            @Nullable ObjectProvider<GatewayMetricsManager> metricsManagerProvider) {
        this.propertiesProvider = propertiesProvider;
        this.nacosRepoProvider = nacosRepoProvider;
        this.routeRefreshListenerProvider = routeRefreshListenerProvider;
        this.metricsManagerProvider = metricsManagerProvider;
    }

    @Override
    public Mono<Health> health() {
        return Mono.fromSupplier(this::buildHealth);
    }

    Health buildHealth() {
        AtengGatewayProperties props = propertiesProvider != null ? propertiesProvider.getIfAvailable() : null;
        NacosRouteDefinitionRepository nacosRepo = nacosRepoProvider != null ? nacosRepoProvider.getIfAvailable() : null;
        GatewayRouteRefreshListener refreshListener = routeRefreshListenerProvider != null
                ? routeRefreshListenerProvider.getIfAvailable() : null;
        GatewayMetricsManager metricsManager = metricsManagerProvider != null
                ? metricsManagerProvider.getIfAvailable() : GatewayMetricsManager.getActiveInstance();

        boolean nacosHealthy = nacosRepo == null || nacosRepo.isSnapshotHealthy();
        boolean mainHealthy = refreshListener == null || refreshListener.isSnapshotHealthy();
        boolean degraded = !nacosHealthy || !mainHealthy;
        boolean downOnDegraded = props != null && props.getHealth() != null
                && props.getHealth().isDownOnRouteDegraded();

        Health.Builder builder = (degraded && downOnDegraded) ? Health.down() : Health.up();
        builder.withDetail("degraded", degraded);
        builder.withDetail("nacosRouteHealthy", nacosHealthy);
        builder.withDetail("nacosRouteCount", nacosRepo != null ? nacosRepo.getRouteCount() : 0);
        builder.withDetail("mainRouteHealthy", mainHealthy);
        builder.withDetail("mainRouteCount", refreshListener != null ? refreshListener.getRouteCount() : 0);

        if (degraded) {
            builder.withDetail("statusDetail", "DEGRADED_LAST_KNOWN_GOOD_SNAPSHOT");
            if (nacosRepo != null && StringUtils.hasText(nacosRepo.getLastRefreshError())) {
                builder.withDetail("nacosLastError",
                        GatewayPathNormalizer.sanitizeForLog(nacosRepo.getLastRefreshError(), MAX_ERROR_DETAIL_LEN));
            }
            if (refreshListener != null && StringUtils.hasText(refreshListener.getLastRefreshError())) {
                builder.withDetail("mainLastError",
                        GatewayPathNormalizer.sanitizeForLog(refreshListener.getLastRefreshError(), MAX_ERROR_DETAIL_LEN));
            }
        }
        if (metricsManager != null) {
            builder.withDetail("meterRegistryBound", metricsManager.isRegistryBound());
        }
        return builder.build();
    }
}
