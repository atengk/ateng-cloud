package io.github.atengk.cloud.traffic.actuator;

import io.github.atengk.boot.core.context.TenantContextHolder;
import io.github.atengk.boot.core.context.UserContextHolder;
import io.github.atengk.cloud.gateway.autoconfigure.AtengGatewayAutoConfiguration;
import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import io.github.atengk.cloud.gateway.properties.AtengGatewayTrafficProperties;
import io.github.atengk.cloud.gateway.spi.TrafficTagResolver;
import io.github.atengk.cloud.traffic.autoconfigure.AtengTrafficActuatorAutoConfiguration;
import io.github.atengk.cloud.traffic.autoconfigure.AtengTrafficAutoConfiguration;
import io.github.atengk.cloud.traffic.autoconfigure.AtengTrafficGatewayBridgeAutoConfiguration;
import io.github.atengk.cloud.traffic.constant.TrafficConstants;
import io.github.atengk.cloud.traffic.gateway.TrafficGatewayTagResolverBridge;
import io.github.atengk.cloud.traffic.health.AtengTrafficHealthIndicator;
import io.github.atengk.cloud.traffic.health.AtengTrafficReactiveHealthIndicator;
import io.github.atengk.cloud.traffic.metrics.TrafficMetricsManager;
import io.github.atengk.cloud.traffic.nacos.NacosTrafficRuleListener;
import io.github.atengk.cloud.traffic.properties.AtengTrafficProperties;
import io.github.atengk.cloud.traffic.rule.hash.StickyHashPartitioner;
import io.github.atengk.cloud.traffic.rule.matcher.TrafficPredicateMatcher;
import io.github.atengk.cloud.traffic.rule.matcher.TrafficRuleMatcher;
import io.github.atengk.cloud.traffic.rule.model.TrafficCondition;
import io.github.atengk.cloud.traffic.rule.model.TrafficFieldSource;
import io.github.atengk.cloud.traffic.rule.model.TrafficMatchOperator;
import io.github.atengk.cloud.traffic.rule.model.TrafficRule;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.Status;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ReactiveWebApplicationContextRunner;
import org.springframework.boot.test.context.runner.WebApplicationContextRunner;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * 低基数防爆指标、双栈 K8s 无阻塞健康探针、升级版 /actuator/traffic 沙箱与网关动态规则桥接测试
 *
 * @author Ateng
 * @since 2026-12-27
 */
class TrafficObservabilityAndGatewayBridgeTest {

    @AfterEach
    void tearDown() {
        UserContextHolder.clear();
        TenantContextHolder.clear();
    }

    @Test
    @DisplayName("低基数防爆压测：500 随机伪造标签恒收敛为单一 __unauthorized__，service/tag 严守基数上限溢出至 __overflow__")
    void testLowCardinalityAntiOomProtection() {
        AtengTrafficProperties props = new AtengTrafficProperties();
        props.getMetrics().setMaxDistinctServices(5);
        props.getMetrics().setMaxDistinctTags(3);

        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        TrafficMetricsManager manager = new TrafficMetricsManager(registry, null, props);

        // 1. 模拟 500 个随机伪造恶意标签攻击 -> 全部收敛为单一 __unauthorized__ 时间序列
        for (int i = 0; i < 500; i++) {
            manager.recordWhitelistRejected("random-attack-tag-" + i);
            manager.recordWhitelistStripped("random-strip-tag-" + i);
        }
        assertThat(registry.find(TrafficMetricsManager.METRIC_REQUESTS_TOTAL)
                .tag("tag", TrafficConstants.METRIC_TAG_UNAUTHORIZED)
                .counters()).hasSize(2);
        assertThat(manager.getTrackedTagCount()).isZero();

        // 2. 模拟 20 个不同服务与 10 个不同正常标签 -> 严格封顶并归并至 __overflow__
        for (int s = 0; s < 20; s++) {
            manager.recordGrayHit("svc-" + s, "tag-" + (s % 10));
        }
        assertThat(manager.getTrackedServiceCount()).isEqualTo(5);
        assertThat(manager.getServiceOverflowCount()).isEqualTo(15L);
        assertThat(manager.getTrackedTagCount()).isEqualTo(3);
        assertThat(manager.getTagOverflowCount()).isGreaterThan(0L);
        assertThat(registry.find(TrafficMetricsManager.METRIC_REQUESTS_TOTAL)
                .tag("service", TrafficConstants.METRIC_TAG_OVERFLOW).counters()).isNotEmpty();
    }

    @Test
    @DisplayName("K8s 双栈无阻塞健康探针测试：正常 UP、降级保活 UP(degraded=true) 与切严 DOWN")
    void testNonBlockingHealthIndicatorsDualStack() {
        // 1. Servlet 自动装配验证
        new WebApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(
                        AtengTrafficAutoConfiguration.class,
                        AtengTrafficActuatorAutoConfiguration.class
                ))
                .withPropertyValues("ateng.cloud.traffic.tag=canary-v2")
                .run(context -> {
                    assertThat(context).hasBean("trafficHealthIndicator");
                    AtengTrafficHealthIndicator indicator = context.getBean(AtengTrafficHealthIndicator.class);
                    Health health = indicator.health();
                    assertThat(health.getStatus()).isEqualTo(Status.UP);
                    assertThat(health.getDetails().get("instanceTag")).isEqualTo("canary-v2");
                    assertThat(health.getDetails().get("nonBlocking")).isEqualTo(true);
                    assertThat(health.getDetails().get("degraded")).isEqualTo(false);
                });

        // 2. WebFlux 自动装配验证 + 降级保活/切严验证
        NacosTrafficRuleListener degradedNacos = mock(NacosTrafficRuleListener.class);
        when(degradedNacos.isSubscriptionHealthy()).thenReturn(false);
        when(degradedNacos.isUsingLocalSnapshot()).thenReturn(true);
        when(degradedNacos.isLastRefreshSuccess()).thenReturn(false);
        when(degradedNacos.getFailSafeCount()).thenReturn(2L);
        when(degradedNacos.getLastFailSafeError()).thenReturn("invalid json");
        when(degradedNacos.getActiveRules()).thenReturn(List.of());

        new ReactiveWebApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(
                        AtengTrafficAutoConfiguration.class,
                        AtengTrafficActuatorAutoConfiguration.class
                ))
                .withBean(NacosTrafficRuleListener.class, () -> degradedNacos)
                .run(context -> {
                    AtengTrafficReactiveHealthIndicator indicator = context.getBean(AtengTrafficReactiveHealthIndicator.class);
                    Health health = indicator.health().block();
                    assertThat(health).isNotNull();
                    // 默认 down-on-degraded=false：防 K8s 探针雪崩保持 UP + degraded=true
                    assertThat(health.getStatus()).isEqualTo(Status.UP);
                    assertThat(health.getDetails().get("degraded")).isEqualTo(true);
                });

        new ReactiveWebApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(
                        AtengTrafficAutoConfiguration.class,
                        AtengTrafficActuatorAutoConfiguration.class
                ))
                .withPropertyValues("ateng.cloud.traffic.health.down-on-degraded=true")
                .withBean(NacosTrafficRuleListener.class, () -> degradedNacos)
                .run(context -> {
                    AtengTrafficReactiveHealthIndicator indicator = context.getBean(AtengTrafficReactiveHealthIndicator.class);
                    Health health = indicator.health().block();
                    assertThat(health).isNotNull();
                    assertThat(health.getStatus()).isEqualTo(Status.DOWN);
                });
    }

    @Test
    @DisplayName("/actuator/traffic 升级测试：隔离管理员线程上下文、全链路 simulate 路由预测、门禁控制与规则详情脱敏")
    void testUpgradedTrafficEndpointSandboxAndGates() {
        // 模拟管理员线程持有自身身份上下文 -> simulate 绝不可误读
        UserContextHolder.setUserId("admin-ops-999");
        TenantContextHolder.setTenantId("admin-tenant");

        AtengTrafficProperties props = new AtengTrafficProperties();
        props.setTag("canary-node");
        props.setStrictLaneServices(Set.of("payment-service"));
        TrafficRule rule = TrafficRule.builder()
                .id("rule-admin-check")
                .targetTag("v2")
                .laneName("lane-pay-v2")
                .addCondition(TrafficCondition.builder()
                        .fieldSource(TrafficFieldSource.USER_ID)
                        .operator(TrafficMatchOperator.EXACT)
                        .expectedValue("admin-ops-999")
                        .build())
                .build();
        TrafficRule postRule = TrafficRule.builder()
                .id("rule-post-orders")
                .priority(20)
                .targetTag("v2")
                .laneName("lane-orders")
                .addCondition(TrafficCondition.builder()
                        .fieldSource(TrafficFieldSource.METHOD)
                        .operator(TrafficMatchOperator.EXACT)
                        .expectedValue("POST")
                        .build())
                .build();

        TrafficEndpoint endpoint = new TrafficEndpoint(
                props,
                () -> List.of(rule, postRule),
                new TrafficRuleMatcher(),
                new StickyHashPartitioner(),
                new TrafficPredicateMatcher(),
                new TrafficMetricsManager(),
                new MockEnvironment().withProperty("spring.application.name", "order-service")
        );

        // 1. 不传 userId 时绝不误读管理员线程的 admin-ops-999，转而命中 POST 规则并预测 payment-service 强隔离
        Map<String, Object> sim = endpoint.simulate(
                null, null, null, "/api/orders", null, null, null, "POST", "order-service", "payment-service");
        assertThat(sim.get("success")).isEqualTo(true);
        assertThat(sim.get("resolvedSource")).isEqualTo("RULE");
        assertThat(sim.get("matchedRuleId")).isEqualTo("rule-post-orders");
        assertThat(sim.get("effectiveTag")).isEqualTo("v2");
        assertThat(sim.get("laneName")).isEqualTo("lane-orders");
        assertThat(sim.get("strictLaneRequired")).isEqualTo(true);
        @SuppressWarnings("unchecked")
        Map<String, Object> prediction = (Map<String, Object>) sim.get("routingPrediction");
        assertThat(prediction.get("decision")).isEqualTo("ROUTE_GRAY_OR_STRICT_BLOCK_4210");
        assertThat(sim.get("ruleTraces")).isNotNull();

        // 2. Header 直通模拟
        Map<String, Object> headerSim = endpoint.simulate(
                Map.of(TrafficConstants.HEADER_TRAFFIC_TAG, "v3"),
                null, null, "/api/orders", null, null, null, "GET", "order-service", "logistics-service");
        assertThat(headerSim.get("resolvedSource")).isEqualTo("HEADER");
        assertThat(headerSim.get("effectiveTag")).isEqualTo("v3");

        // 3. include-rule-details=false 隐藏规则明细；simulate-enabled=false 禁用沙箱
        props.getActuator().setIncludeRuleDetails(false);
        props.getActuator().setSimulateEnabled(false);
        Map<String, Object> overview = endpoint.getTrafficOverview();
        assertThat(overview.get("instanceTag")).isEqualTo("canary-node");
        @SuppressWarnings("unchecked")
        Map<String, Object> rulesMap = (Map<String, Object>) overview.get("rules");
        assertThat(rulesMap.get("ruleDetailsHidden")).isEqualTo(true);
        assertThat(rulesMap).doesNotContainKey("activeRules");

        Map<String, Object> disabledSim = endpoint.simulate(null, null, null, null, null, null, null);
        assertThat(disabledSim.get("success")).isEqualTo(false);
    }

    @Test
    @DisplayName("响应式网关无侵入动态规则桥接测试：双边 allow-inbound-tag 门控、网关属性复用与自动装配优先级")
    void testGatewayDynamicRuleBridge() {
        TrafficRule tenantRule = TrafficRule.builder()
                .id("rule-gw-vip-tenant")
                .targetTag("v2")
                .addCondition(TrafficCondition.builder()
                        .fieldSource(TrafficFieldSource.TENANT_ID)
                        .operator(TrafficMatchOperator.EXACT)
                        .expectedValue("tenant-vip")
                        .build())
                .build();

        AtengTrafficProperties trafficProps = new AtengTrafficProperties();
        AtengGatewayTrafficProperties gwProps = new AtengGatewayTrafficProperties();
        gwProps.setAllowInboundTag(false); // 网关关闭公网直传染色，但允许桥接规则引擎动态染色

        TrafficGatewayTagResolverBridge bridge = new TrafficGatewayTagResolverBridge(
                trafficProps, gwProps, new TrafficRuleMatcher(), () -> List.of(tenantRule), "api-gateway");

        MockServerWebExchange exchange = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/orders")
                        .header(GatewayConstants.X_TRAFFIC_TAG, "forged-public-tag")
                        .build());
        exchange.getAttributes().put(GatewayConstants.ATTR_TENANT_ID, "tenant-vip");

        // 外部伪造标头被网关门控屏蔽，规则引擎读取网关已认证租户属性精准染色为 v2
        assertThat(bridge.resolveTag(exchange)).isEqualTo("v2");

        // 开启双边 allow-inbound-tag 后优先提取入站标头（交由 GatewayTrafficTagFilter 统一做白名单校验）
        gwProps.setAllowInboundTag(true);
        assertThat(bridge.resolveTag(exchange)).isEqualTo("forged-public-tag");

        // 验证自动装配顺序：TrafficGatewayTagResolverBridge 优先于网关默认 DefaultTrafficTagResolver 生效
        new ReactiveWebApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(
                        AtengTrafficAutoConfiguration.class,
                        AtengTrafficGatewayBridgeAutoConfiguration.class,
                        AtengGatewayAutoConfiguration.class
                ))
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(TrafficTagResolver.class);
                    assertThat(context.getBean(TrafficTagResolver.class))
                            .isInstanceOf(TrafficGatewayTagResolverBridge.class);
                });
    }
}
