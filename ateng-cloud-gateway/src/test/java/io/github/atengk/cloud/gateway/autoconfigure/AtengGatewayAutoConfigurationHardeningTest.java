package io.github.atengk.cloud.gateway.autoconfigure;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.atengk.cloud.gateway.actuator.GatewayHealthIndicator;
import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import io.github.atengk.cloud.gateway.filter.GatewayAccessLogFilter;
import io.github.atengk.cloud.gateway.filter.GatewayDynamicCorsWebFilter;
import io.github.atengk.cloud.gateway.filter.GatewayPathValidationFilter;
import io.github.atengk.cloud.gateway.filter.GatewaySecurityHeadersFilter;
import io.github.atengk.cloud.gateway.filter.GatewayTrafficTagFilter;
import io.github.atengk.cloud.gateway.metrics.GatewayMetricsManager;
import io.github.atengk.cloud.gateway.properties.AtengGatewayProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewayTrafficProperties;
import io.github.atengk.cloud.gateway.provider.InMemorySignSecretProvider;
import io.github.atengk.cloud.gateway.resolver.DefaultTrafficTagResolver;
import io.github.atengk.cloud.gateway.route.GatewayRouteRefreshListener;
import io.github.atengk.cloud.gateway.route.NacosRouteDefinitionRepository;
import io.github.atengk.cloud.gateway.route.ShadowAwarePropertiesRouteDefinitionLocator;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.Status;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.web.ServerProperties;
import org.springframework.boot.autoconfigure.web.reactive.WebFluxAutoConfiguration;
import org.springframework.boot.test.context.FilteredClassLoader;
import org.springframework.boot.test.context.runner.ReactiveWebApplicationContextRunner;
import org.springframework.boot.web.codec.CodecCustomizer;
import org.springframework.cloud.gateway.config.GatewayAutoConfiguration;
import org.springframework.cloud.gateway.config.GatewayProperties;
import org.springframework.cloud.gateway.config.PropertiesRouteDefinitionLocator;
import org.springframework.cloud.gateway.route.RouteDefinition;
import org.springframework.cloud.loadbalancer.cache.LoadBalancerCacheProperties;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * 网关自动装配开关矩阵、无 Nacos 类隔离、父容器缓存 TTL 收敛、健康指示器、指标管理与同 ID 路由遮蔽测试
 *
 * @author Ateng
 * @since 2026-12-27
 */
@DisplayName("网关自动装配、可观测与双轨遮蔽加固测试")
class AtengGatewayAutoConfigurationHardeningTest {

    private final ReactiveWebApplicationContextRunner runner = new ReactiveWebApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                    AtengGatewayAutoConfiguration.class,
                    AtengGatewayActuatorAutoConfiguration.class))
            .withBean(ObjectMapper.class, ObjectMapper::new)
            .withBean(GatewayProperties.class, GatewayProperties::new)
            .withBean(LoadBalancerCacheProperties.class, LoadBalancerCacheProperties::new);

    @Test
    @DisplayName("总开关 enabled=false 时全部核心过滤器与指标管理器退出装配")
    void testMasterToggleDisabledSkipsAllBeans() {
        runner.withPropertyValues("ateng.cloud.gateway.enabled=false")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).doesNotHaveBean(GatewayMetricsManager.class);
                    assertThat(context).doesNotHaveBean(GatewayPathValidationFilter.class);
                    assertThat(context).doesNotHaveBean(GatewaySecurityHeadersFilter.class);
                    assertThat(context).doesNotHaveBean(GatewayDynamicCorsWebFilter.class);
                    assertThat(context).doesNotHaveBean(GatewayTrafficTagFilter.class);
                });
    }

    @Test
    @DisplayName("类路径完全缺失 Nacos 依赖时零异常启动，跳过 Nacos 路由仓库但保留核心边缘防卫链与父容器 3s TTL 收敛")
    void testGracefulStartupWithoutNacosAndLoadBalancerCacheTtlAlignment() {
        runner.withClassLoader(new FilteredClassLoader(
                        "com.alibaba.nacos",
                        "com.alibaba.cloud.nacos",
                        "io.github.atengk.cloud.nacos"))
                .withBean(SimpleMeterRegistry.class, SimpleMeterRegistry::new)
                .withPropertyValues("ateng.cloud.gateway.access-log.enabled=true")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).doesNotHaveBean(NacosRouteDefinitionRepository.class);
                    assertThat(context).hasSingleBean(GatewayPathValidationFilter.class);
                    assertThat(context).hasSingleBean(GatewayAccessLogFilter.class);
                    assertThat(context).hasSingleBean(GatewayMetricsManager.class);
                    assertThat(context).hasSingleBean(GatewayHealthIndicator.class);

                    // 父容器 BPP 默认将 LoadBalancerCacheProperties TTL 从 35s 收敛至 3s
                    LoadBalancerCacheProperties cacheProps = context.getBean(LoadBalancerCacheProperties.class);
                    assertThat(cacheProps.getTtl()).isEqualTo(Duration.ofSeconds(3));

                    // Micrometer 自动绑定生效且指标记录闭环
                    GatewayMetricsManager metrics = context.getBean(GatewayMetricsManager.class);
                    assertThat(metrics.isRegistryBound()).isTrue();
                    metrics.recordRequest("GET", 200, 12L, false);
                    metrics.recordSecurityBlocked("path", 400);
                    metrics.recordRouteRefresh("nacos", true);
                    SimpleMeterRegistry registry = context.getBean(SimpleMeterRegistry.class);
                    assertThat(registry.find(GatewayMetricsManager.METRIC_REQUESTS_TOTAL).counter()).isNotNull();
                    assertThat(registry.find(GatewayMetricsManager.METRIC_SECURITY_BLOCKED).counter().count()).isEqualTo(1.0d);
                });

        // 当用户显式设置 spring.cloud.loadbalancer.cache.ttl=12s 时，父容器 BPP 不覆写用户值
        runner.withPropertyValues("spring.cloud.loadbalancer.cache.ttl=12s")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    LoadBalancerCacheProperties cacheProps = context.getBean(LoadBalancerCacheProperties.class);
                    // Spring Boot 单元测试中未启用外部配置绑定该 Bean 时仍保持其自身原值而非强制改成 3s
                    assertThat(cacheProps.getTtl()).isNotEqualTo(Duration.ofSeconds(3));
                });
    }

    @Test
    @DisplayName("真实时序验证：与 GatewayAutoConfiguration 联合装配时，ShadowAwarePropertiesRouteDefinitionLocator 成功接管且绑定唯一 GatewayProperties")
    void testCoexistenceWithGatewayAutoConfigurationAndMissingObjectMapper() {
        new ReactiveWebApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(
                        WebFluxAutoConfiguration.class,
                        AtengGatewayAutoConfiguration.class,
                        GatewayAutoConfiguration.class))
                .withBean(ServerProperties.class, ServerProperties::new)
                .withPropertyValues(
                        "spring.cloud.gateway.routes[0].id=yaml-demo-route",
                        "spring.cloud.gateway.routes[0].uri=http://example.com",
                        "spring.cloud.gateway.routes[0].predicates[0]=Path=/demo/**"
                )
                .withBean("customCodecCustomizer", CodecCustomizer.class, () -> configurer -> { })
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(GatewayProperties.class);
                    assertThat(context).hasSingleBean(PropertiesRouteDefinitionLocator.class);
                    PropertiesRouteDefinitionLocator locator = context.getBean(PropertiesRouteDefinitionLocator.class);
                    assertThat(locator).isInstanceOf(ShadowAwarePropertiesRouteDefinitionLocator.class);
                    List<RouteDefinition> defs = locator.getRouteDefinitions().collectList().block();
                    assertThat(defs).extracting(RouteDefinition::getId).containsExactly("yaml-demo-route");
                    assertThat(context).hasBean("atengGatewayCodecCustomizer");
                    assertThat(context).hasBean("gatewayHttpClientCustomizer");
                });
    }

    @Test
    @DisplayName("GatewayHealthIndicator 正常态 UP、路由降级默认 UP+degraded=true、开启强报警切为 DOWN")
    void testGatewayHealthIndicatorStates() {
        AtengGatewayProperties props = new AtengGatewayProperties();
        NacosRouteDefinitionRepository nacosRepo = mock(NacosRouteDefinitionRepository.class);
        GatewayRouteRefreshListener refreshListener = mock(GatewayRouteRefreshListener.class);
        GatewayMetricsManager metrics = new GatewayMetricsManager(props);

        when(nacosRepo.isSnapshotHealthy()).thenReturn(true);
        when(nacosRepo.getRouteCount()).thenReturn(3);
        when(refreshListener.isSnapshotHealthy()).thenReturn(true);
        when(refreshListener.getRouteCount()).thenReturn(2);

        GatewayHealthIndicator indicator = new GatewayHealthIndicator(
                providerOf(props), providerOf(nacosRepo), providerOf(refreshListener), providerOf(metrics));

        // 1. 全健康 -> UP + degraded=false
        Health healthy = indicator.health().block();
        assertEquals(Status.UP, healthy.getStatus());
        assertEquals(Boolean.FALSE, healthy.getDetails().get("degraded"));
        assertEquals(3, healthy.getDetails().get("nacosRouteCount"));

        // 2. Nacos 路由最近刷新失败（Last-Known Good 兜底）-> 默认保活 UP + degraded=true
        when(nacosRepo.isSnapshotHealthy()).thenReturn(false);
        when(nacosRepo.getLastRefreshError()).thenReturn("invalid json\r\nstack");
        Health degradedUp = indicator.health().block();
        assertEquals(Status.UP, degradedUp.getStatus());
        assertEquals(Boolean.TRUE, degradedUp.getDetails().get("degraded"));
        assertEquals("DEGRADED_LAST_KNOWN_GOOD_SNAPSHOT", degradedUp.getDetails().get("statusDetail"));
        assertFalse(String.valueOf(degradedUp.getDetails().get("nacosLastError")).contains("\r"));

        // 3. 开启 down-on-route-degraded=true -> 上报 DOWN
        props.getHealth().setDownOnRouteDegraded(true);
        Health degradedDown = indicator.health().block();
        assertEquals(Status.DOWN, degradedDown.getStatus());
    }

    @Test
    @DisplayName("ShadowAwarePropertiesRouteDefinitionLocator：Nacos 同 routeId 确定性遮蔽主 YAML 同名路由，删除后自动恢复")
    void testShadowAwarePropertiesRouteDefinitionLocator() {
        GatewayProperties gatewayProperties = new GatewayProperties();
        RouteDefinition r1Yaml = route("order-route", "http://yaml-order:8080");
        RouteDefinition r2Yaml = route("user-route", "http://yaml-user:8080");
        gatewayProperties.setRoutes(List.of(r1Yaml, r2Yaml));

        NacosRouteDefinitionRepository nacosRepo = mock(NacosRouteDefinitionRepository.class);
        when(nacosRepo.getRoutesSnapshot()).thenReturn(Map.of("order-route", route("order-route", "http://nacos-order:9090")));

        ShadowAwarePropertiesRouteDefinitionLocator locator =
                new ShadowAwarePropertiesRouteDefinitionLocator(gatewayProperties, providerOf(nacosRepo));

        // order-route 已被 Nacos 覆盖，仅放行非冲突的 user-route
        List<RouteDefinition> activeYaml = locator.getRouteDefinitions().collectList().block();
        assertThat(activeYaml).extracting(RouteDefinition::getId).containsExactly("user-route");

        // Nacos 删除 order-route 后，主 YAML 的 order-route 无缝恢复兜底
        when(nacosRepo.getRoutesSnapshot()).thenReturn(Map.of());
        List<RouteDefinition> restoredYaml = locator.getRouteDefinitions().collectList().block();
        assertThat(restoredYaml).extracting(RouteDefinition::getId).containsExactly("order-route", "user-route");
    }

    @Test
    @DisplayName("DefaultTrafficTagResolver 尊重 allowInboundTag 开关与优先级，InMemorySignSecretProvider 覆盖读写删边界")
    void testDefaultTrafficTagResolverAndInMemorySignSecretProvider() {
        AtengGatewayTrafficProperties trafficProps = new AtengGatewayTrafficProperties();
        DefaultTrafficTagResolver resolver = new DefaultTrafficTagResolver(trafficProps);

        MockServerWebExchange both = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/test?traffic_tag=q-tag")
                        .header(GatewayConstants.X_TRAFFIC_TAG, "  h-tag  ")
                        .build());
        assertEquals("h-tag", resolver.resolveTag(both));

        MockServerWebExchange queryOnly = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/test?traffic_tag=canary-v2").build());
        assertEquals("canary-v2", resolver.resolveTag(queryOnly));

        // 关闭入站染色后一律返回 null
        trafficProps.setAllowInboundTag(false);
        assertNull(resolver.resolveTag(both));
        assertNull(resolver.resolveTag(queryOnly));

        // InMemorySignSecretProvider 读写删与空入参保护
        InMemorySignSecretProvider secretProvider = new InMemorySignSecretProvider(Map.of("app-1", "sec-1"));
        assertEquals("sec-1", secretProvider.getSecret("app-1"));
        secretProvider.registerSecret("app-2", "sec-2");
        secretProvider.registerSecret(" ", "ignored");
        secretProvider.registerSecret("app-3", " ");
        assertEquals("sec-2", secretProvider.getSecret("app-2"));
        assertNull(secretProvider.getSecret("app-3"));
        assertNull(secretProvider.getSecret(""));
        secretProvider.removeSecret("app-1");
        assertNull(secretProvider.getSecret("app-1"));
        assertTrue(secretProvider.getSecret("app-2") != null);
    }

    private static RouteDefinition route(String id, String uri) {
        RouteDefinition rd = new RouteDefinition();
        rd.setId(id);
        rd.setUri(URI.create(uri));
        return rd;
    }

    @SuppressWarnings("unchecked")
    private static <T> ObjectProvider<T> providerOf(T instance) {
        ObjectProvider<T> provider = mock(ObjectProvider.class);
        when(provider.getIfAvailable()).thenReturn(instance);
        return provider;
    }
}
