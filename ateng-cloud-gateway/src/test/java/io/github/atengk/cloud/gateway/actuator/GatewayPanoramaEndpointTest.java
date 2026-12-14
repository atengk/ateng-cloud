package io.github.atengk.cloud.gateway.actuator;

import io.github.atengk.cloud.gateway.model.GatewayCorsPolicy;
import io.github.atengk.cloud.gateway.properties.AtengGatewayCorsProperties.CorsRuleProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewayProperties;
import io.github.atengk.cloud.gateway.route.GatewayRouteRefreshListener;
import io.github.atengk.cloud.gateway.route.NacosRouteDefinitionRepository;
import io.github.atengk.cloud.gateway.spi.ReactiveCorsOriginProvider;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.cloud.gateway.config.GatewayProperties;
import org.springframework.cloud.gateway.route.RouteDefinition;
import org.springframework.mock.env.MockEnvironment;

import java.net.URI;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 网关全景健康与动态路由诊断端点单元测试
 *
 * @author Ateng
 * @since 2026-10-31
 */
public class GatewayPanoramaEndpointTest {

    @SuppressWarnings("unchecked")
    private <T> ObjectProvider<T> providerOf(T instance) {
        return new ObjectProvider<>() {
            @Override
            public T getObject(Object... args) {
                return instance;
            }

            @Override
            public T getIfAvailable() {
                return instance;
            }

            @Override
            public T getIfUnique() {
                return instance;
            }

            @Override
            public T getObject() {
                return instance;
            }
        };
    }

    private RouteDefinition createRoute(String id, String uri) {
        RouteDefinition route = new RouteDefinition();
        route.setId(id);
        route.setUri(URI.create(uri));
        return route;
    }

    @Test
    @DisplayName("测试五维聚合诊断报告全量输出与统计脱敏")
    void testReportWithAllComponentsAvailable() {
        AtengGatewayProperties props = new AtengGatewayProperties();
        props.getDynamicRoute().setEnabled(true);
        props.getDynamicRoute().setDataId("gateway-routes.json");
        props.getDynamicRoute().setGroup("DEFAULT_GROUP");
        props.getTraffic().setEnabled(true);
        props.getTraffic().setFallbackToDefault(true);
        props.getTraffic().setZone("zone-bj-1");
        props.getSecurity().setIpBlacklist(Arrays.asList("192.168.1.100", "10.0.0.0/8"));
        props.getSecurity().setIpWhitelist(Collections.singletonList("127.0.0.1"));
        props.getSecurity().setDefaultLoginType("member");
        props.getSecurity().setLoginTypeMappings(java.util.Map.of(
                "admin", Collections.singletonList("/admin/**"),
                "member", Collections.singletonList("/app/**")
        ));
        props.getSecurity().getWsTicket().setEnabled(true);
        props.getSecurity().setStripSubprotocolBearer(true);
        props.getWebsocket().setMaxFramePayloadLength(org.springframework.util.unit.DataSize.ofMegabytes(1));
        props.getSign().setEnabled(true);
        props.getSign().setBodyEnabled(true);
        props.getSign().setIncludePaths(Collections.singletonList("/api/open/**"));
        props.getCrypto().setEnabled(true);
        props.getCrypto().setActiveKeyId("v2");
        props.getCrypto().setBindAad(true);
        props.getCrypto().getKeys().put("v1", new io.github.atengk.cloud.gateway.properties.AtengGatewayCryptoProperties.CryptoKeyVersionProperties());
        props.getCrypto().getKeys().put("v2", new io.github.atengk.cloud.gateway.properties.AtengGatewayCryptoProperties.CryptoKeyVersionProperties());
        props.getCrypto().setIncludePaths(Collections.singletonList("/api/crypto/**"));

        // Nacos 动态路由仓库 (包含 2 条路由)
        NacosRouteDefinitionRepository nacosRepo = new NacosRouteDefinitionRepository(
                null, props.getDynamicRoute(), null, null);
        String nacosJson = """
                [
                    {"id": "nacos-route-1", "uri": "lb://user-service", "predicates": [{"name": "Path", "args": {"_genkey_0": "/api/user/**"}}]},
                    {"id": "nacos-route-2", "uri": "lb://order-service", "predicates": [{"name": "Path", "args": {"_genkey_0": "/api/order/**"}}]}
                ]
                """;
        assertTrue(nacosRepo.publishRoutes(nacosJson, false));

        // 主配置动态路由监听器 (包含 1 条基线路由)
        GatewayProperties gatewayProperties = new GatewayProperties();
        gatewayProperties.setRoutes(Collections.singletonList(
                createRoute("main-route-1", "forward:/mock/hello")));
        MockEnvironment env = new MockEnvironment();
        env.setProperty("spring.application.name", "my-test-gateway");
        GatewayRouteRefreshListener listener = new GatewayRouteRefreshListener(
                gatewayProperties, env, null, props.getDynamicRoute());
        listener.afterPropertiesSet();

        GatewayPanoramaEndpoint endpoint = new GatewayPanoramaEndpoint(
                providerOf(props),
                providerOf(nacosRepo),
                providerOf(listener),
                env
        );

        GatewayPanoramaReport report = endpoint.report();

        assertNotNull(report);
        assertEquals("UP", report.status());
        assertEquals("my-test-gateway", report.gatewayId());
        assertTrue(report.timestamp() > 0);

        // 1. 动态双轨路由检验
        GatewayPanoramaReport.DynamicRouteReport dynamicRoute = report.dynamicRoute();
        assertTrue(dynamicRoute.enabled());
        assertTrue(dynamicRoute.dualTrackEnabled());
        assertEquals(3, dynamicRoute.totalRouteCount(), "总路由数应为 Nacos(2) + 主配置(1) = 3");

        assertEquals(2, dynamicRoute.nacosRoute().routeCount());
        assertEquals("gateway-routes.json", dynamicRoute.nacosRoute().dataId());
        assertEquals("DEFAULT_GROUP", dynamicRoute.nacosRoute().group());
        assertTrue(dynamicRoute.nacosRoute().snapshotHealthy());
        assertTrue(dynamicRoute.nacosRoute().lastRefreshSuccess());
        assertNull(dynamicRoute.nacosRoute().lastRefreshError());

        assertEquals(1, dynamicRoute.mainConfigRoute().routeCount());
        assertTrue(dynamicRoute.mainConfigRoute().snapshotHealthy());
        assertTrue(dynamicRoute.mainConfigRoute().lastRefreshSuccess());
        assertNull(dynamicRoute.mainConfigRoute().lastRefreshError());

        // 2. 金丝雀灰度检验
        GatewayPanoramaReport.GrayLoadBalancerReport gray = report.grayLoadBalancer();
        assertTrue(gray.enabled());
        assertTrue(gray.fallbackToDefault());
        assertEquals("3s", gray.cacheTtl());
        assertEquals("zone-bj-1", gray.zone());

        // 3. 零信任边缘安全检验 (仅统计计数，零内网 IP 泄密)
        GatewayPanoramaReport.EdgeSecurityReport sec = report.edgeSecurity();
        assertTrue(sec.enabled());
        assertTrue(sec.saTokenEnabled());
        assertTrue(sec.pathValidationEnabled());
        assertEquals(2, sec.ipBlacklistCount(), "IP 黑名单应准确计数为 2 条");
        assertEquals(1, sec.ipWhitelistCount(), "IP 白名单应准确计数为 1 条");
        assertEquals("member", sec.defaultLoginType());
        assertEquals(2, sec.loginTypeMappingCount());
        assertTrue(sec.wsTicketEnabled());
        assertTrue(sec.stripSubprotocolBearer());
        assertEquals(1024L * 1024L, sec.wsMaxFramePayloadBytes());

        // 4. 开放接口签名检验
        GatewayPanoramaReport.SignGuardReport sign = report.signGuard();
        assertTrue(sign.enabled());
        assertTrue(sign.bodyEnabled());
        assertEquals("5m", sign.timestampThreshold());
        assertEquals(1, sign.includePathsCount());
        assertEquals("LEGACY", sign.canonicalMode());
        assertEquals("HMAC_SHA256", sign.algorithm());
        assertFalse(sign.signResponse());
        assertEquals("IN_MEMORY", sign.reactiveNonceMode());

        // 5. 边缘混合加解密诊断检验（仅输出版本计数，零密钥泄密）
        GatewayPanoramaReport.CryptoGuardReport crypto = report.cryptoGuard();
        assertNotNull(crypto);
        assertTrue(crypto.enabled());
        assertEquals("RSA_AES_GCM", crypto.algorithm());
        assertEquals("CLIENT_PUBLIC_KEY", crypto.responseKeyMode());
        assertEquals("v2", crypto.activeKeyId());
        assertEquals(2, crypto.keyVersionCount());
        assertTrue(crypto.bindAad());
        assertTrue(crypto.required());
        assertEquals(1, crypto.includePathsCount());
        assertEquals(0, crypto.excludePathsCount());
    }

    @Test
    @DisplayName("测试当动态路由快照校验失败时状态降级为 DEGRADED 并输出因果异常")
    void testReportWithDegradedStatusWhenSnapshotFails() {
        AtengGatewayProperties props = new AtengGatewayProperties();
        NacosRouteDefinitionRepository nacosRepo = new NacosRouteDefinitionRepository(
                null, props.getDynamicRoute(), null, null);
        // 推送破损配置，触发快照守卫回退
        assertFalse(nacosRepo.publishRoutes("{ malformed json }", false));

        GatewayPanoramaEndpoint endpoint = new GatewayPanoramaEndpoint(
                providerOf(props),
                providerOf(nacosRepo),
                providerOf(null),
                new MockEnvironment()
        );

        GatewayPanoramaReport report = endpoint.report();
        assertNotNull(report);
        assertEquals("DEGRADED", report.status(), "快照回退或存在异常时状态应降级为 DEGRADED");
        assertFalse(report.dynamicRoute().nacosRoute().snapshotHealthy());
        assertFalse(report.dynamicRoute().nacosRoute().lastRefreshSuccess());
        assertNotNull(report.dynamicRoute().nacosRoute().lastRefreshError());
    }

    @Test
    @DisplayName("测试所有依赖 Provider 为空时安全保底返回默认 UP 报告")
    void testReportWithMissingProvidersGracefullyFallsBack() {
        GatewayPanoramaEndpoint endpoint = new GatewayPanoramaEndpoint(
                providerOf(null),
                providerOf(null),
                providerOf(null),
                null
        );

        GatewayPanoramaReport report = endpoint.report();
        assertNotNull(report);
        assertEquals("UP", report.status());
        assertEquals("ateng-gateway", report.gatewayId());
        assertEquals(0, report.dynamicRoute().totalRouteCount());
        assertFalse(report.dynamicRoute().dualTrackEnabled());
    }

    @Test
    @DisplayName("测试无锁内存快照微秒级极速响应")
    void testMicrosecondExecutionSpeed() {
        AtengGatewayProperties props = new AtengGatewayProperties();
        GatewayPanoramaEndpoint endpoint = new GatewayPanoramaEndpoint(
                providerOf(props),
                providerOf(null),
                providerOf(null),
                new MockEnvironment()
        );

        // 预热 JIT
        for (int i = 0; i < 500; i++) {
            endpoint.report();
        }

        long start = System.nanoTime();
        int iterations = 10_000;
        for (int i = 0; i < iterations; i++) {
            endpoint.report();
        }
        long elapsedNanos = System.nanoTime() - start;
        double avgMicros = (double) elapsedNanos / (iterations * 1_000);

        assertTrue(avgMicros < 100.0, "单次内存诊断报告耗时应在微秒级 (<100us), 实际为: " + avgMicros + "us");
    }

    @Test
    @DisplayName("测试双轨路由存在同名冲突时总有效路由数准确去重")
    void testDualTrackRouteConflictDeduplication() {
        AtengGatewayProperties props = new AtengGatewayProperties();
        props.getDynamicRoute().setEnabled(true);

        // Nacos 动态路由包含 route-common 与 nacos-only (共 2 条)
        NacosRouteDefinitionRepository nacosRepo = new NacosRouteDefinitionRepository(
                null, props.getDynamicRoute(), null, null);
        String nacosJson = """
                [
                    {"id": "route-common", "uri": "lb://nacos-service", "predicates": [{"name": "Path", "args": {"_genkey_0": "/common/**"}}]},
                    {"id": "nacos-only", "uri": "lb://nacos-service-2", "predicates": [{"name": "Path", "args": {"_genkey_0": "/nacos/**"}}]}
                ]
                """;
        assertTrue(nacosRepo.publishRoutes(nacosJson, false));

        // 主配置路由包含同名的 route-common 与 main-only (共 2 条)
        GatewayProperties gatewayProperties = new GatewayProperties();
        gatewayProperties.setRoutes(Arrays.asList(
                createRoute("route-common", "forward:/mock/common"),
                createRoute("main-only", "forward:/mock/main")
        ));
        MockEnvironment env = new MockEnvironment();
        GatewayRouteRefreshListener listener = new GatewayRouteRefreshListener(
                gatewayProperties, env, null, props.getDynamicRoute());
        listener.afterPropertiesSet();

        GatewayPanoramaEndpoint endpoint = new GatewayPanoramaEndpoint(
                providerOf(props),
                providerOf(nacosRepo),
                providerOf(listener),
                env
        );

        GatewayPanoramaReport report = endpoint.report();
        assertNotNull(report);
        assertEquals(2, report.dynamicRoute().nacosRoute().routeCount());
        assertEquals(2, report.dynamicRoute().mainConfigRoute().routeCount());
        // 验证去重：route-common 发生碰撞，总有效路由数应为 3 而不是 4
        assertEquals(3, report.dynamicRoute().totalRouteCount(), "总路由数在同名冲突时应准确去重为 3");
    }

    @Test
    @DisplayName("7参向后兼容构造器自动填充默认关闭态 CryptoGuardReport")
    void testBackwardCompatibleSevenArgReportConstructor() {
        GatewayPanoramaReport legacyReport = new GatewayPanoramaReport(
                "UP",
                "legacy-gw",
                1700000000000L,
                null,
                null,
                null,
                new GatewayPanoramaReport.SignGuardReport(false, false, "5m", 0, 0)
        );
        assertNotNull(legacyReport.cryptoGuard());
        assertFalse(legacyReport.cryptoGuard().enabled());
        assertEquals("RSA_AES_GCM", legacyReport.cryptoGuard().algorithm());
        assertEquals("CLIENT_PUBLIC_KEY", legacyReport.cryptoGuard().responseKeyMode());
        assertEquals("v1", legacyReport.cryptoGuard().activeKeyId());

        GatewayPanoramaReport.EdgeSecurityReport legacy11Arg = new GatewayPanoramaReport.EdgeSecurityReport(
                true, true, true, true, true, true, 0, 0, 9, "login", 0);
        assertFalse(legacy11Arg.wsTicketEnabled());
        assertFalse(legacy11Arg.stripSubprotocolBearer());
        assertEquals(512L * 1024L, legacy11Arg.wsMaxFramePayloadBytes());

        GatewayPanoramaReport.EdgeSecurityReport legacy14Arg = new GatewayPanoramaReport.EdgeSecurityReport(
                true, true, true, true, true, true, 0, 0, 9, "login", 0, true, false, 1024L);
        assertEquals(0, legacy14Arg.excludePathsCount());
        assertEquals(0, legacy14Arg.anonymousOnlyPathsCount());
        assertEquals(0, legacy14Arg.overlappingExcludeAndAnonymousCount());
        assertFalse(legacy14Arg.dynamicCorsEnabled());
        assertEquals(0, legacy14Arg.dynamicCorsProviderCount());
        assertTrue(legacy14Arg.protocolBoundaryWarnings().isEmpty());
    }

    @Test
    @DisplayName("开放协议通道与动态 CORS 全景诊断计数与零路径泄密安全告警验证")
    void testProtocolBoundaryDiagnosticsAndZeroPathLeakageWarnings() {
        AtengGatewayProperties props = new AtengGatewayProperties();
        props.getSecurity().setExcludePaths(List.of("/actuator/**", "/oauth2/token"));
        props.getSecurity().setAnonymousOnlyPaths(List.of("/oauth2/token", "/.well-known/**"));
        // 开启全局 sign 且不配置 includePaths / excludePaths
        props.getSign().setEnabled(true);

        CorsRuleProperties emptyOriginRule = new CorsRuleProperties();
        emptyOriginRule.setPathPatterns(List.of("/empty/**"));
        CorsRuleProperties wellKnownRule = new CorsRuleProperties();
        wellKnownRule.setPathPatterns(List.of("/.well-known/**"));
        wellKnownRule.setPublicReadOnly(true);
        props.getCors().setRules(List.of(emptyOriginRule, wellKnownRule));

        ReactiveCorsOriginProvider customProvider = exchange -> reactor.core.publisher.Mono.just(
                GatewayCorsPolicy.allowOrigin("https://spa.example.com"));
        ObjectProvider<ReactiveCorsOriginProvider> corsProviders = new ObjectProvider<>() {
            @Override
            public ReactiveCorsOriginProvider getObject(Object... args) {
                return customProvider;
            }

            @Override
            public ReactiveCorsOriginProvider getIfAvailable() {
                return customProvider;
            }

            @Override
            public ReactiveCorsOriginProvider getIfUnique() {
                return customProvider;
            }

            @Override
            public ReactiveCorsOriginProvider getObject() {
                return customProvider;
            }

            @Override
            public java.util.stream.Stream<ReactiveCorsOriginProvider> orderedStream() {
                return java.util.stream.Stream.of(customProvider);
            }

            @Override
            public java.util.Iterator<ReactiveCorsOriginProvider> iterator() {
                return List.of(customProvider).iterator();
            }
        };

        GatewayPanoramaEndpoint endpoint = new GatewayPanoramaEndpoint(
                providerOf(props),
                providerOf(null),
                providerOf(null),
                new MockEnvironment(),
                null,
                corsProviders
        );

        GatewayPanoramaReport.EdgeSecurityReport sec = endpoint.report().edgeSecurity();
        assertEquals(2, sec.excludePathsCount());
        assertEquals(2, sec.anonymousOnlyPathsCount());
        assertEquals(1, sec.overlappingExcludeAndAnonymousCount());
        assertTrue(sec.dynamicCorsEnabled());
        assertEquals(2, sec.dynamicCorsProviderCount());
        assertEquals(3, sec.protocolBoundaryWarnings().size());

        String joinedWarnings = String.join("\n", sec.protocolBoundaryWarnings());
        assertFalse(joinedWarnings.contains("/oauth2/token"));
        assertFalse(joinedWarnings.contains("/actuator/**"));
        assertFalse(joinedWarnings.contains("/empty/**"));
        assertFalse(joinedWarnings.contains("/.well-known/**"));
    }
}
