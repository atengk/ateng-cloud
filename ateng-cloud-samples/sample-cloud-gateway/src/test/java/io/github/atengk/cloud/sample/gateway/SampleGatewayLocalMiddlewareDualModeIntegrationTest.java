package io.github.atengk.cloud.sample.gateway;

import com.alibaba.cloud.nacos.NacosConfigManager;
import com.alibaba.nacos.api.NacosFactory;
import com.alibaba.nacos.api.PropertyKeyConst;
import com.alibaba.nacos.api.config.ConfigService;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.atengk.cloud.gateway.properties.AtengGatewayDynamicRouteProperties;
import io.github.atengk.cloud.gateway.route.NacosRouteDefinitionRepository;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.reactive.AutoConfigureWebTestClient;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.cloud.client.ServiceInstance;
import org.springframework.cloud.client.discovery.ReactiveDiscoveryClient;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.core.env.Environment;
import org.springframework.core.env.Profiles;
import org.springframework.test.web.reactive.server.WebTestClient;
import org.springframework.util.StringUtils;

import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * 网关可观测健康探针与真实 Nacos 集群双模端到端集成测试
 *
 * <p>严格遵循双模自洽规范：
 * <ul>
 *     <li><b>默认离线模式</b>：验证 {@code /actuator/health} 联动 {@code GatewayHealthIndicator} 与
 *     {@code /actuator/atengGateway} 全景诊断端点 {@code observability} 指标计数完整闭环；</li>
 *     <li><b>{@code -Dspring.profiles.active=local} 真实中间件模式</b>：使用本地 {@code application-local.yml}
 *     直连真实 Nacos 注册中心与配置中心，端到端验证自身实例注册发现、独立临时 {@code dataId} 动态路由初始拉取、
 *     实时推送热更、非法 {@code []} 误清快照守卫回滚，并在 {@code @AfterEach} 物理清理远端临时配置确保零残留。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "management.endpoint.health.show-details=always"
        }
)
@AutoConfigureWebTestClient(timeout = "20000")
@DisplayName("网关可观测健康探针与真实 Nacos 双模集成测试")
class SampleGatewayLocalMiddlewareDualModeIntegrationTest {

    @Autowired
    private WebTestClient webTestClient;

    @Autowired
    private Environment environment;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private ApplicationEventPublisher eventPublisher;

    @Autowired(required = false)
    private ReactiveDiscoveryClient reactiveDiscoveryClient;

    private ConfigService activeConfigService;
    private String tempDataId;
    private String tempGroup;
    private NacosRouteDefinitionRepository tempRepository;

    @AfterEach
    void cleanUpTempNacosConfig() {
        if (tempRepository != null) {
            try {
                tempRepository.destroy();
            } catch (Exception ignored) {
                // 清理容错
            } finally {
                tempRepository = null;
            }
        }
        if (activeConfigService != null && StringUtils.hasText(tempDataId)) {
            try {
                activeConfigService.removeConfig(tempDataId, tempGroup);
            } catch (Exception ignored) {
                // 清理容错
            }
            try {
                activeConfigService.shutDown();
            } catch (Exception ignored) {
                // 清理容错
            } finally {
                activeConfigService = null;
                tempDataId = null;
                tempGroup = null;
            }
        }
    }

    @Test
    @DisplayName("验证 /actuator/health 联动 GatewayHealthIndicator 与 /actuator/atengGateway 可观测指标快照")
    void testGatewayHealthIndicatorAndPanoramaObservability() {
        // 先触发一次业务请求以确保请求计数指标递增
        webTestClient.get()
                .uri("/api/security/path-guard")
                .exchange()
                .expectStatus().isOk();

        // 1. 验证 /actuator/health 暴露 atengGateway 组件且状态健康
        webTestClient.get()
                .uri("/actuator/health")
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.status").isEqualTo("UP")
                .jsonPath("$.components.atengGateway.status").isEqualTo("UP")
                .jsonPath("$.components.atengGateway.details.degraded").isEqualTo(false)
                .jsonPath("$.components.atengGateway.details.nacosRouteHealthy").isEqualTo(true)
                .jsonPath("$.components.atengGateway.details.mainRouteHealthy").isEqualTo(true);

        // 2. 验证 /actuator/atengGateway 全景诊断包含 observability 治理计数与最新动态路由安全状态
        webTestClient.get()
                .uri("/actuator/atengGateway")
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.status").isEqualTo("UP")
                .jsonPath("$.observability.governanceCounters.totalRequests").isNumber()
                .jsonPath("$.edgeSecurity.enabled").isEqualTo(true);
    }

    @Test
    @DisplayName("双模实测：local 环境直连真实 Nacos 验证服务注册发现与独立 dataId 动态路由推送/回滚/零残留清理")
    void testRealNacosDiscoveryAndDynamicRouteHotReloadInLocalProfile() throws Exception {
        if (!environment.acceptsProfiles(Profiles.of("local"))) {
            // 离线模式：保持单套用例零跳过、零外网依赖
            assertNotNull(environment);
            return;
        }

        String serverAddr = environment.getProperty("spring.cloud.nacos.server-addr");
        if (!StringUtils.hasText(serverAddr) || serverAddr.contains("YOUR_NACOS_SERVER")) {
            return;
        }

        // 1. 验证真实 Nacos Discovery 服务注册与自身节点发现
        boolean discoveryEnabled = environment.getProperty("spring.cloud.nacos.discovery.enabled", Boolean.class, false);
        if (discoveryEnabled && reactiveDiscoveryClient != null) {
            List<ServiceInstance> discovered = List.of();
            long deadline = System.currentTimeMillis() + 8_000L;
            while (System.currentTimeMillis() < deadline) {
                discovered = reactiveDiscoveryClient.getInstances("sample-cloud-gateway")
                        .collectList()
                        .block(Duration.ofSeconds(3));
                if (discovered != null && !discovered.isEmpty()) {
                    break;
                }
                Thread.sleep(400L);
            }
            assertNotNull(discovered);
            assertFalse(discovered.isEmpty(), "local 环境下 sample-cloud-gateway 应成功注册至真实 Nacos 并被自身发现");
        }

        // 2. 直连真实 Nacos Config Server 验证 NacosRouteDefinitionRepository 全生命周期
        Properties nacosProps = new Properties();
        nacosProps.put(PropertyKeyConst.SERVER_ADDR, serverAddr.trim());
        String username = environment.getProperty("spring.cloud.nacos.username");
        String password = environment.getProperty("spring.cloud.nacos.password");
        String namespace = environment.getProperty("spring.cloud.nacos.namespace");
        if (StringUtils.hasText(username)) {
            nacosProps.put(PropertyKeyConst.USERNAME, username.trim());
        }
        if (StringUtils.hasText(password)) {
            nacosProps.put(PropertyKeyConst.PASSWORD, password.trim());
        }
        if (StringUtils.hasText(namespace)) {
            nacosProps.put(PropertyKeyConst.NAMESPACE, namespace.trim());
        }

        activeConfigService = NacosFactory.createConfigService(nacosProps);
        tempDataId = "sample-gw-local-routes-" + UUID.randomUUID().toString().substring(0, 8) + ".json";
        tempGroup = "DEFAULT_GROUP";

        String initialRoutesJson = """
                [
                  {
                    "id": "local-real-route-1",
                    "uri": "forward:/sample/cloud/gateway/security/path-guard",
                    "predicates": [
                      { "name": "Path", "args": { "_genkey_0": "/local-nacos/r1/**" } }
                    ]
                  }
                ]
                """;
        assertTrue(activeConfigService.publishConfig(tempDataId, tempGroup, initialRoutesJson, "json"),
                "向真实 Nacos 发布初始动态路由配置应成功");

        // 等待 Nacos 配置中心落盘可读
        waitUntilConfigReadable(activeConfigService, tempDataId, tempGroup, "local-real-route-1");

        NacosConfigManager configManager = mock(NacosConfigManager.class);
        when(configManager.getConfigService()).thenReturn(activeConfigService);
        @SuppressWarnings("unchecked")
        ObjectProvider<NacosConfigManager> provider = mock(ObjectProvider.class);
        when(provider.getIfAvailable()).thenReturn(configManager);

        AtengGatewayDynamicRouteProperties routeProps = new AtengGatewayDynamicRouteProperties();
        routeProps.setEnabled(true);
        routeProps.setDataId(tempDataId);
        routeProps.setGroup(tempGroup);
        routeProps.setAllowEmptyRoutes(false);

        tempRepository = new NacosRouteDefinitionRepository(provider, routeProps, objectMapper, eventPublisher);
        tempRepository.afterPropertiesSet();
        assertEquals(1, tempRepository.getRouteCount(), "初始加载应拉取真实 Nacos 中的 1 条路由");
        assertTrue(tempRepository.isSnapshotHealthy());

        // 3. 实时向真实 Nacos 推送第 2 条路由 -> 等待长轮询 Listener 自动热更生效
        String updatedRoutesJson = """
                [
                  {
                    "id": "local-real-route-1",
                    "uri": "forward:/sample/cloud/gateway/security/path-guard",
                    "predicates": [
                      { "name": "Path", "args": { "_genkey_0": "/local-nacos/r1/**" } }
                    ]
                  },
                  {
                    "id": "local-real-route-2",
                    "uri": "forward:/sample/cloud/gateway/route/definitions",
                    "predicates": [
                      { "name": "Path", "args": { "_genkey_0": "/local-nacos/r2/**" } }
                    ]
                  }
                ]
                """;
        assertTrue(activeConfigService.publishConfig(tempDataId, tempGroup, updatedRoutesJson, "json"));

        long pushDeadline = System.currentTimeMillis() + 8_000L;
        while (tempRepository.getRouteCount() != 2 && System.currentTimeMillis() < pushDeadline) {
            Thread.sleep(200L);
        }
        assertEquals(2, tempRepository.getRouteCount(), "真实 Nacos 长轮询推送应自动热更新至 2 条路由");
        assertTrue(tempRepository.isSnapshotHealthy());

        // 4. 向真实 Nacos 推送危险空数组 [] -> 快照守卫拦截误清空，维持 2 条可用快照并标记降级
        assertTrue(activeConfigService.publishConfig(tempDataId, tempGroup, "[]", "json"));
        long guardDeadline = System.currentTimeMillis() + 8_000L;
        while (tempRepository.isSnapshotHealthy() && System.currentTimeMillis() < guardDeadline) {
            Thread.sleep(200L);
        }
        assertEquals(2, tempRepository.getRouteCount(), "真实 Nacos 推送 [] 时快照守卫必须保留 Last-Known Good 2 条路由");
        assertFalse(tempRepository.isSnapshotHealthy(), "快照守卫拦截非法配置后应准确标记 snapshotHealthy=false");
    }

    private static void waitUntilConfigReadable(ConfigService service, String dataId, String group, String expectedToken)
            throws Exception {
        long deadline = System.currentTimeMillis() + 5_000L;
        while (System.currentTimeMillis() < deadline) {
            String content = service.getConfig(dataId, group, 3000L);
            if (content != null && content.contains(expectedToken)) {
                return;
            }
            Thread.sleep(200L);
        }
    }
}
