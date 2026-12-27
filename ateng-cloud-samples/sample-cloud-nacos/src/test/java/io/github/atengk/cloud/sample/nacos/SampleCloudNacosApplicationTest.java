package io.github.atengk.cloud.sample.nacos;

import io.github.atengk.cloud.nacos.event.NacosConnectionEvent;
import io.github.atengk.cloud.nacos.template.ConfigSnapshot;
import io.github.atengk.cloud.nacos.template.NacosTemplate;
import io.github.atengk.cloud.sample.nacos.model.TradeRuleConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.cloud.client.DefaultServiceInstance;
import org.springframework.cloud.client.ServiceInstance;
import org.springframework.cloud.client.discovery.DiscoveryClient;
import org.springframework.cloud.client.discovery.ReactiveDiscoveryClient;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Profile;
import org.springframework.core.env.Profiles;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import reactor.core.publisher.Flux;

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.emptyOrNullString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Nacos 样例工程端到端实测（支持离线 Mock 与本地真实双模自适应）
 *
 * @author Ateng
 * @since 2026-10-27
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "ateng.boot.encrypt.password=ateng-encrypt-pwd-123456"
})
@AutoConfigureMockMvc
@Import(SampleCloudNacosApplicationTest.OfflineMockConfig.class)
@DisplayName("Nacos 场景端到端双模自适应集成实测")
class SampleCloudNacosApplicationTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired(required = false)
    private NacosTemplate nacosTemplate;

    @Autowired
    private ApplicationEventPublisher eventPublisher;

    @Autowired(required = false)
    private io.micrometer.core.instrument.MeterRegistry meterRegistry;

    @Autowired(required = false)
    private io.github.atengk.cloud.nacos.health.NacosHealthChecker healthChecker;

    @Autowired(required = false)
    private io.github.atengk.cloud.sample.nacos.event.DemoConfigRefreshFailureEventListener failureEventListener;

    @Autowired
    private org.springframework.core.env.ConfigurableEnvironment environment;

    /**
     * 登记本次测试在真实 Nacos 配置中心创建的临时 Data ID，供 @AfterEach 兜底清理，确保零残留
     */
    private final Set<String> createdTempDataIds = ConcurrentHashMap.newKeySet();

    /**
     * 离线 Mock/环境守卫测试配置
     * 关键守卫：标配 @Profile("!local")。当激活 local 时本配置自动失效，完全让位给真实中间件自动装配
     */
    @TestConfiguration
    @Profile("!local")
    static class OfflineMockConfig {
        @Bean
        public DiscoveryClient discoveryClient() {
            return new DiscoveryClient() {
                @Override
                public String description() {
                    return "OfflineMockDiscoveryClient";
                }

                @Override
                public List<ServiceInstance> getInstances(String serviceId) {
                    if ("order-service".equalsIgnoreCase(serviceId) || "sample-cloud-nacos".equalsIgnoreCase(serviceId)) {
                        // 1. 同机房可用区实例（与 sample-cloud-nacos 同在 beijing-az1，预热中：已启动 10s，预热 60s）
                        DefaultServiceInstance inst1 = new DefaultServiceInstance(
                                serviceId + "-1", serviceId, "10.0.1.10", 8080, false
                        );
                        inst1.getMetadata().put("zone", "beijing-az1");
                        inst1.getMetadata().put("startup-time", String.valueOf(System.currentTimeMillis() - 10_000L));
                        inst1.getMetadata().put("warmup-duration", "60s");

                        // 2. 同机房可用区实例（与 sample-cloud-nacos 同在 beijing-az1，已完全预热：已启动 90s）
                        DefaultServiceInstance inst2 = new DefaultServiceInstance(
                                serviceId + "-2", serviceId, "10.0.1.11", 8080, false
                        );
                        inst2.getMetadata().put("zone", "beijing-az1");
                        inst2.getMetadata().put("startup-time", String.valueOf(System.currentTimeMillis() - 90_000L));
                        inst2.getMetadata().put("warmup-duration", "60s");

                        // 3. 跨机房可用区实例（shanghai-az2）
                        DefaultServiceInstance inst3 = new DefaultServiceInstance(
                                serviceId + "-3", serviceId, "10.0.2.20", 8080, false
                        );
                        inst3.getMetadata().put("zone", "shanghai-az2");
                        inst3.getMetadata().put("startup-time", String.valueOf(System.currentTimeMillis() - 70_000L));
                        inst3.getMetadata().put("warmup-duration", "60s");

                        return List.of(inst1, inst2, inst3);
                    }
                    return Collections.emptyList();
                }

                @Override
                public List<String> getServices() {
                    return List.of("order-service", "sample-cloud-nacos");
                }
            };
        }

        @Bean
        public ReactiveDiscoveryClient reactiveDiscoveryClient(DiscoveryClient discoveryClient) {
            return new ReactiveDiscoveryClient() {
                @Override
                public String description() {
                    return "OfflineMockReactiveDiscoveryClient";
                }

                @Override
                public Flux<ServiceInstance> getInstances(String serviceId) {
                    return Flux.fromIterable(discoveryClient.getInstances(serviceId));
                }

                @Override
                public Flux<String> getServices() {
                    return Flux.fromIterable(discoveryClient.getServices());
                }
            };
        }
    }

    @AfterEach
    void tearDown() {
        // 确定性清理测试残留状态，确保实例恢复为上线状态、移除临时元数据并删除真实集群临时测试配置
        if (nacosTemplate != null) {
            try {
                nacosTemplate.removeMetadata(List.of("canary-group", "batch-k1", "batch-k2"));
                nacosTemplate.markOnline();
            } catch (Exception ignored) {
                // 离线环境或网络抖动保护
            }
            for (String dataId : createdTempDataIds) {
                try {
                    nacosTemplate.removeConfig(dataId);
                } catch (Exception ignored) {
                    // 清理容错
                }
            }
            createdTempDataIds.clear();
        }
    }

    @Test
    @DisplayName("测试元数据感知接口端到端正常返回规范化元数据与 SPI 定制标签")
    void testGetMetadataEndpoint() throws Exception {
        mockMvc.perform(get("/sample/cloud/nacos/discovery/metadata")
                        .contentType(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code", is(200)))
                .andExpect(jsonPath("$.data['version']", is("1.0.0")))
                .andExpect(jsonPath("$.data['warmup-duration']", is("60s")))
                .andExpect(jsonPath("$.data['zone']", is("beijing-az1")))
                .andExpect(jsonPath("$.data['team']", is("core-platform")))
                .andExpect(jsonPath("$.data['framework']", is("ateng-cloud")))
                .andExpect(jsonPath("$.data['demo-module']", is("sample-cloud-nacos")))
                .andExpect(jsonPath("$.data['maintainer']", is("Ateng")))
                .andExpect(jsonPath("$.data['startup-time']", notNullValue()));
    }

    @Test
    @DisplayName("测试 Actuator nacosService 专属端点状态读取")
    void testGetActuatorNacosServiceEndpoint() throws Exception {
        mockMvc.perform(get("/actuator/nacosService")
                        .accept(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status", is("UP")))
                .andExpect(jsonPath("$.serviceName", is("sample-cloud-nacos")))
                .andExpect(jsonPath("$.zone", is("beijing-az1")))
                .andExpect(jsonPath("$.metadata['version']", is("1.0.0")))
                .andExpect(jsonPath("$.warmupDuration", is("60s")))
                .andExpect(jsonPath("$.warmupUptimeSeconds", notNullValue()))
                .andExpect(jsonPath("$.warmupRemainingSeconds", notNullValue()))
                .andExpect(jsonPath("$.warmupCompleted", notNullValue()))
                .andExpect(jsonPath("$.config.enforceBeanImmutability", is(true)))
                .andExpect(jsonPath("$.config.listeners").isArray());
    }

    @Test
    @DisplayName("测试 Actuator 端点主动发起 offline 排空摘牌与 online 恢复上线流转")
    void testActuatorNacosServiceOfflineAndOnlineActions() throws Exception {
        // 1. 发起 offline 主动摘牌排空
        mockMvc.perform(post("/actuator/nacosService")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"action\": \"offline\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success", is(true)))
                .andExpect(jsonPath("$.action", is("offline")))
                .andExpect(jsonPath("$.state", is("OUT_OF_SERVICE")));

        // 2. 验证 Spring Boot 就绪探针感知下线状态切换为 OUT_OF_SERVICE (REFUSING_TRAFFIC)
        mockMvc.perform(get("/actuator/health/readiness")
                        .accept(MediaType.APPLICATION_JSON))
                .andExpect(status().is(503))
                .andExpect(jsonPath("$.status", is("OUT_OF_SERVICE")));

        // 3. 发起 online 恢复挂牌上线
        mockMvc.perform(post("/actuator/nacosService")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"action\": \"online\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success", is(true)))
                .andExpect(jsonPath("$.action", is("online")))
                .andExpect(jsonPath("$.state", is("UP")));

        // 4. 验证就绪探针恢复为 UP (ACCEPTING_TRAFFIC)
        mockMvc.perform(get("/actuator/health/readiness")
                        .accept(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status", is("UP")));
    }

    @Test
    @DisplayName("测试 NacosTemplate 运维接口查询与平滑自适应契约")
    void testNacosTemplateOpsEndpoints() throws Exception {
        // 1. 测试健康实例列表查询（双模自适应：离线空集合，在线实例列表）
        mockMvc.perform(get("/sample/cloud/nacos/discovery/instances?serviceName=sample-cloud-nacos")
                        .accept(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code", is(200)))
                .andExpect(jsonPath("$.data").isArray());

        // 2. 测试机房亲和筛选（双模自适应：离线空集合，在线机房列表）
        mockMvc.perform(get("/sample/cloud/nacos/discovery/same-zone?serviceName=sample-cloud-nacos")
                        .accept(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code", is(200)))
                .andExpect(jsonPath("$.data").isArray());

        // 2.1 测试三维寻址坐标：带 groupName 与 clusters 参数的实例与同机房查询接口
        mockMvc.perform(get("/sample/cloud/nacos/discovery/instances?serviceName=sample-cloud-nacos&groupName=DEFAULT_GROUP&clusters=cluster-a,cluster-b")
                        .accept(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code", is(200)))
                .andExpect(jsonPath("$.data").isArray());

        mockMvc.perform(get("/sample/cloud/nacos/discovery/same-zone?serviceName=sample-cloud-nacos&groupName=DEFAULT_GROUP&clusters=cluster-a&clusters=cluster-b")
                        .accept(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code", is(200)))
                .andExpect(jsonPath("$.data").isArray());

        // 3. 测试获取自身实例（双模自适应：离线为 null，在线返回自身节点）
        mockMvc.perform(get("/sample/cloud/nacos/discovery/me")
                        .accept(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code", is(200)));

        // 4. 测试保护阈值探测
        mockMvc.perform(get("/sample/cloud/nacos/discovery/protection?serviceName=sample-cloud-nacos")
                        .accept(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code", is(200)))
                .andExpect(jsonPath("$.data", is(false)));

        // 5. 测试动态元数据注册与移除
        mockMvc.perform(post("/sample/cloud/nacos/discovery/metadata?key=canary-group&value=canary-a")
                        .accept(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code", is(200)));

        mockMvc.perform(delete("/sample/cloud/nacos/discovery/metadata?key=canary-group")
                        .accept(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code", is(200)));

        // 6. 测试实例启用/禁用状态与权重调节（双模自适应：优先获取自身已注册实例节点）
        String opIp = "127.0.0.1";
        int opPort = 8080;
        if (nacosTemplate != null) {
            java.util.Optional<com.alibaba.nacos.api.naming.pojo.Instance> myInst = nacosTemplate.getMyInstance();
            if (myInst.isPresent()) {
                opIp = myInst.get().getIp();
                opPort = myInst.get().getPort();
            }
        }
        mockMvc.perform(post("/sample/cloud/nacos/discovery/instance/status")
                        .param("serviceName", "sample-cloud-nacos")
                        .param("ip", opIp)
                        .param("port", String.valueOf(opPort))
                        .param("enabled", "true")
                        .accept(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code", is(200)));

        mockMvc.perform(post("/sample/cloud/nacos/discovery/instance/weight")
                        .param("serviceName", "sample-cloud-nacos")
                        .param("ip", opIp)
                        .param("port", String.valueOf(opPort))
                        .param("weight", "1.0")
                        .accept(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code", is(200)));

        // 7. 测试动态上下线接口
        mockMvc.perform(post("/sample/cloud/nacos/discovery/offline")
                        .accept(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code", is(200)));

        mockMvc.perform(post("/sample/cloud/nacos/discovery/online")
                        .accept(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code", is(200)));
    }

    @Test
    @DisplayName("测试 ateng-boot-encrypt 密文透明解密与内存真明文/展示脱敏契约")
    void testConfigTransparentDecryptionAndInMemoryPlaintext() throws Exception {
        // 1. 读取展示视图：验证敏感字段已实施星号掩码脱敏
        mockMvc.perform(get("/sample/cloud/nacos/config/current")
                        .accept(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code", is(200)))
                .andExpect(jsonPath("$.data.freightRate", is(10.0)))
                .andExpect(jsonPath("$.data.freeFreightThreshold", is(99.0)))
                .andExpect(jsonPath("$.data.maskedPayChannelSecretKey", is("******")))
                .andExpect(jsonPath("$.data.maxItemsPerOrder", is(50)));

        // 2. 读取业务真实字段：验证 ENC(...) 密文已由 ateng-boot-encrypt 透明解密且内存中为真实明文
        mockMvc.perform(get("/sample/cloud/nacos/config/secret")
                        .accept(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code", is(200)))
                .andExpect(jsonPath("$.data", is("MyNacosSuperSecretPassword")));
    }

    @Test
    @DisplayName("测试模拟安全配置热更并触发 NacosConfigChangeListener SPI 与 Spring @EventListener")
    void testSimulateRefreshAndSpiAndEventListenerPropagation() throws Exception {
        // 1. 发起模拟热更
        mockMvc.perform(post("/sample/cloud/nacos/config/simulate-refresh")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"keys\": [\"sample.order.config.freight-rate\", \"sample.order.config.pay-channel-secret-key\"]}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code", is(200)))
                .andExpect(jsonPath("$.data.success", is(true)))
                .andExpect(jsonPath("$.data.changedKeysCount", is(2)))
                .andExpect(jsonPath("$.data.traceId", notNullValue()));

        // 2. 验证 SPI 与 Spring EventListener 均成功感知并处理
        mockMvc.perform(get("/sample/cloud/nacos/config/listener-status")
                        .accept(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code", is(200)))
                .andExpect(jsonPath("$.data.spiChangeCount", org.hamcrest.Matchers.greaterThanOrEqualTo(1)))
                .andExpect(jsonPath("$.data.eventListenerCount", org.hamcrest.Matchers.greaterThanOrEqualTo(1)))
                .andExpect(jsonPath("$.data.lastSpiTraceId", notNullValue()))
                .andExpect(jsonPath("$.data.lastEventTraceId", notNullValue()));
    }

    @Test
    @DisplayName("测试参数校验防卫：热更变更键名列表为空时 Fail-Fast 阻断")
    void testSimulateRefreshValidationError() throws Exception {
        mockMvc.perform(post("/sample/cloud/nacos/config/simulate-refresh")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"keys\": []}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code", is(400)))
                .andExpect(jsonPath("$.success", is(false)))
                .andExpect(jsonPath("$.msg", org.hamcrest.Matchers.containsString("变更键名集合不可为空")));
    }

    @Test
    @DisplayName("测试编程式动态配置泛型强类型订阅、回调触发与 MDC 链路追踪传递")
    void testTypedConfigSubscriptionAndMdcTracing() throws Exception {
        // 1. 读取初始风控规则
        mockMvc.perform(get("/sample/cloud/nacos/config/trade-rule")
                        .accept(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code", is(200)))
                .andExpect(jsonPath("$.data.ruleName", notNullValue()))
                .andExpect(jsonPath("$.data.updateCount", is(0)));

        // 2. 模拟推送 TradeRuleConfig 泛型强类型配置（全真反序列化与 MDC traceId 穿透）
        String ruleJson = "{\"ruleName\": \"AntiFraud-HighRisk-Block\", \"maxLimit\": 200000, \"enabled\": true}";
        mockMvc.perform(post("/sample/cloud/nacos/config/trade-rule/simulate")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(ruleJson))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code", is(200)))
                .andExpect(jsonPath("$.data.ruleName", is("AntiFraud-HighRisk-Block")))
                .andExpect(jsonPath("$.data.maxLimit", is(200000)))
                .andExpect(jsonPath("$.data.enabled", is(true)))
                .andExpect(jsonPath("$.data.updateCount", is(1)))
                .andExpect(jsonPath("$.data.traceId", notNullValue()))
                .andExpect(jsonPath("$.data.traceId", not(emptyOrNullString())));

        // 3. JSR-303 参数校验防卫：非法入参应被 Fail-Fast 拦截返回业务 400
        String invalidJson = "{\"ruleName\": \"\", \"maxLimit\": -100, \"enabled\": true}";
        mockMvc.perform(post("/sample/cloud/nacos/config/trade-rule/simulate")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(invalidJson))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code", is(400)))
                .andExpect(jsonPath("$.success", is(false)));

        // 4. 复杂泛型 TypeReference<List<TradeRuleConfig>> 多级规则列表端到端订阅、推送与校验
        mockMvc.perform(get("/sample/cloud/nacos/config/trade-rules")
                        .accept(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code", is(200)))
                .andExpect(jsonPath("$.data.rules").isArray())
                .andExpect(jsonPath("$.data.count", is(0)))
                .andExpect(jsonPath("$.data.updateCount", is(0)));

        String rulesJson = """
                [
                  {"ruleName": "VIP-FastPass", "maxLimit": 500000, "enabled": true},
                  {"ruleName": "Normal-DailyLimit", "maxLimit": 20000, "enabled": false}
                ]
                """;
        mockMvc.perform(post("/sample/cloud/nacos/config/trade-rules/simulate")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(rulesJson))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code", is(200)))
                .andExpect(jsonPath("$.data.count", is(2)))
                .andExpect(jsonPath("$.data.rules[0].ruleName", is("VIP-FastPass")))
                .andExpect(jsonPath("$.data.rules[0].maxLimit", is(500000)))
                .andExpect(jsonPath("$.data.rules[1].ruleName", is("Normal-DailyLimit")))
                .andExpect(jsonPath("$.data.rules[1].enabled", is(false)))
                .andExpect(jsonPath("$.data.updateCount", is(1)))
                .andExpect(jsonPath("$.data.traceId", not(emptyOrNullString())));

        // 二次 GET 验证多级规则列表状态生效
        mockMvc.perform(get("/sample/cloud/nacos/config/trade-rules")
                        .accept(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code", is(200)))
                .andExpect(jsonPath("$.data.count", is(2)))
                .andExpect(jsonPath("$.data.rules[1].maxLimit", is(20000)));

        // 5. ValidList 元素级 JSR-303 校验防卫：列表内含非法规则应被拦截返回 400
        String invalidRulesJson = "[{\"ruleName\": \"\", \"maxLimit\": -5, \"enabled\": true}]";
        mockMvc.perform(post("/sample/cloud/nacos/config/trade-rules/simulate")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(invalidRulesJson))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code", is(400)))
                .andExpect(jsonPath("$.success", is(false)));
    }

    @Test
    @DisplayName("测试 Nacos gRPC 长连接生命周期领域事件感知与状态透出")
    void testConnectionEventListening() throws Exception {
        // 发布模拟长连接断开领域事件
        eventPublisher.publishEvent(new NacosConnectionEvent(
                this,
                NacosConnectionEvent.ModuleType.CONFIG,
                NacosConnectionEvent.ConnectionStatus.DISCONNECTED,
                "127.0.0.1:8848",
                "sample-cloud-nacos"
        ));

        mockMvc.perform(get("/sample/cloud/nacos/discovery/connection-event")
                        .accept(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code", is(200)))
                .andExpect(jsonPath("$.data.eventCount", org.hamcrest.Matchers.greaterThanOrEqualTo(1)))
                .andExpect(jsonPath("$.data.moduleType", is("CONFIG")))
                .andExpect(jsonPath("$.data.status", is("DISCONNECTED")))
                .andExpect(jsonPath("$.data.serverAddress", is("127.0.0.1:8848")));
    }

    @Test
    @DisplayName("测试客户端负载均衡同机房亲和优先路由与加权平滑预热真实调度")
    void testLoadBalancerZoneAffinity() throws Exception {
        // 1. 弹性等待 Nacos 服务注册缓存收敛并断言同机房 Zone 亲和
        long deadline = System.currentTimeMillis() + 5000L;
        while (true) {
            try {
                mockMvc.perform(get("/sample/cloud/nacos/loadbalancer/choose?serviceName=sample-cloud-nacos")
                                .accept(MediaType.APPLICATION_JSON))
                        .andExpect(status().isOk())
                        .andExpect(jsonPath("$.code", is(200)))
                        .andExpect(jsonPath("$.data.serviceName", is("sample-cloud-nacos")))
                        .andExpect(jsonPath("$.data.metadata.zone", is("beijing-az1")));
                break;
            } catch (AssertionError ex) {
                if (System.currentTimeMillis() >= deadline) {
                    throw ex;
                }
                Thread.sleep(300L);
            }
        }

        // 2. 离线模拟集群模式下连续多次负载均衡调用，验证加权预热平滑调度 (已预热实例权重 > 预热中实例)
        if (!environment.acceptsProfiles(Profiles.of("local"))) {
            java.util.Map<String, Integer> ipCounts = new java.util.HashMap<>();
            for (int i = 0; i < 20; i++) {
                String content = mockMvc.perform(get("/sample/cloud/nacos/loadbalancer/choose?serviceName=order-service")
                                .accept(MediaType.APPLICATION_JSON))
                        .andExpect(status().isOk())
                        .andReturn().getResponse().getContentAsString(java.nio.charset.StandardCharsets.UTF_8);
                if (content.contains("10.0.1.10")) {
                    ipCounts.merge("10.0.1.10", 1, Integer::sum);
                } else if (content.contains("10.0.1.11")) {
                    ipCounts.merge("10.0.1.11", 1, Integer::sum);
                }
            }
            if (ipCounts.containsKey("10.0.1.11") && ipCounts.containsKey("10.0.1.10")) {
                org.junit.jupiter.api.Assertions.assertTrue(
                        ipCounts.get("10.0.1.11") >= ipCounts.get("10.0.1.10"),
                        "已预热完毕实例调度次数应高于或等于冷启动预热中实例"
                );
            }
        }
    }

    @Test
    @DisplayName("测试 NacosMetricsManager 指标导出与 NacosHealthChecker 全景自检防御")
    void testNacosMetricsAndHealthDiagnostics() {
        // 1. 验证 Micrometer 度量标尺注册与数值有效性
        if (meterRegistry != null) {
            org.junit.jupiter.api.Assertions.assertNotNull(
                    meterRegistry.find("nacos.grpc.connection.status").gauge(),
                    "nacos.grpc.connection.status 指标标尺应注册"
            );
            org.junit.jupiter.api.Assertions.assertNotNull(
                    meterRegistry.find("nacos.instance.warmup.remaining.seconds").gauge(),
                    "nacos.instance.warmup.remaining.seconds 指标标尺应注册"
            );
        }

        // 2. 验证 NacosHealthChecker 核心深水区自检防御逻辑（K8s 停机排空安全预警与快照可写性探针）
        if (healthChecker != null) {
            org.junit.jupiter.api.Assertions.assertDoesNotThrow(() -> healthChecker.afterSingletonsInstantiated());
        }
    }

    @Test
    @DisplayName("测试基于节点系统负载指标的自适应动态加权端点演练与阻尼防抖")
    void testAdaptiveWeightCalculationEndpoint() throws Exception {
        // 1. 模拟健康负载节点 (8080 端口，CPU 40%)，权重无折损，保持 1.0
        mockMvc.perform(get("/sample/cloud/nacos/loadbalancer/calculate-weight?currentWeight=1.0&cpuUsage=0.40&port=8080")
                        .accept(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code", is(200)))
                .andExpect(jsonPath("$.data", is(1.0)));

        // 2. 模拟高负载过载节点 (8081 端口，CPU 95%)，权重被显著降权 (降至约 0.23)
        String respContent = mockMvc.perform(get("/sample/cloud/nacos/loadbalancer/calculate-weight?currentWeight=1.0&cpuUsage=0.95&port=8081")
                        .accept(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code", is(200)))
                .andReturn().getResponse().getContentAsString(StandardCharsets.UTF_8);

        Number weightNumber = com.jayway.jsonpath.JsonPath.read(respContent, "$.data");
        double weight = weightNumber.doubleValue();
        org.junit.jupiter.api.Assertions.assertTrue(
                weight < 0.35 && weight >= 0.10,
                "高负载实例有效权重应被平滑降权至 0.10~0.35 之间，实际: " + weight
        );

        // 3. 验证阻尼防抖：对已评估为健康的 8080 节点在 5 秒采样窗口内突发指标变动，依然平稳复用缓存权重 1.0
        mockMvc.perform(get("/sample/cloud/nacos/loadbalancer/calculate-weight?currentWeight=1.0&cpuUsage=0.95&port=8080")
                        .accept(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code", is(200)))
                .andExpect(jsonPath("$.data", is(1.0)));
    }

    @Test
    @DisplayName("实例编程式订阅端到端：首帧快照即时派发、MDC 链路感知与离线自洽保底")
    void testInstanceSubscriptionEndToEnd() throws Exception {
        mockMvc.perform(get("/sample/cloud/nacos/discovery/instance-subscription")
                        .accept(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code", is(200)))
                .andExpect(jsonPath("$.data.count", notNullValue()))
                .andExpect(jsonPath("$.data.instances", notNullValue()));
    }

    @Test
    @DisplayName("配置热更异常端到端：异常隔离屏障、SafeConfigRefreshFailureEvent 广播与 Actuator 状态联动")
    void testSafeConfigRefreshFailureEventAndActuatorLinkage() throws Exception {
        // 1. 触发模拟热更失败（携带 sample.order.config.simulate-failure 键名）
        // 验证框架异常隔离屏障生效：未击穿 Spring 容器抛出 500，依然受控响应 200
        mockMvc.perform(post("/sample/cloud/nacos/config/simulate-refresh-failure")
                        .accept(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code", is(200)))
                .andExpect(jsonPath("$.data.success", is(false)))
                .andExpect(jsonPath("$.data.changedKeysCount", is(1)))
                .andExpect(jsonPath("$.data.traceId", notNullValue()));

        // 2. 验证业务侧 DemoConfigRefreshFailureEventListener 成功捕获失败领域事件并完成告警联动
        mockMvc.perform(get("/sample/cloud/nacos/config/refresh-failure-status")
                        .accept(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code", is(200)))
                .andExpect(jsonPath("$.data.failureCount", org.hamcrest.Matchers.greaterThanOrEqualTo(1)))
                .andExpect(jsonPath("$.data.lastDataId", is("order-service-failure.yml")))
                .andExpect(jsonPath("$.data.lastGroup", is("DEFAULT_GROUP")))
                .andExpect(jsonPath("$.data.lastChangedKeys[0]", is("sample.order.config.simulate-failure")))
                .andExpect(jsonPath("$.data.lastErrorMessage", org.hamcrest.Matchers.containsString("One or more NacosConfigChangeListener failed")))
                .andExpect(jsonPath("$.data.lastTraceId", notNullValue()));

        if (failureEventListener != null && failureEventListener.getLastEvent() != null) {
            org.junit.jupiter.api.Assertions.assertNotNull(
                    failureEventListener.getLastEvent().getCause(),
                    "SafeConfigRefreshFailureEvent 必须携带原始 cause 根因链"
            );
        }

        // 3. 验证 Actuator /actuator/nacosService 运维端点联动呈现失败详情
        mockMvc.perform(get("/actuator/nacosService")
                        .accept(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.lastRefresh.success", is(false)))
                .andExpect(jsonPath("$.lastRefresh.errorMessage", org.hamcrest.Matchers.containsString("One or more NacosConfigChangeListener failed")))
                .andExpect(jsonPath("$.lastRefresh.traceId", notNullValue()))
                .andExpect(jsonPath("$.lastRefresh.changedKeys[0]", is("sample.order.config.simulate-failure")))
                .andExpect(jsonPath("$.config.lastRefresh.success", is(false)))
                .andExpect(jsonPath("$.config.lastRefresh.errorMessage", org.hamcrest.Matchers.containsString("One or more NacosConfigChangeListener failed")));
    }

    @Test
    @DisplayName("全景健康就绪诊断器端到端：网卡侦测、元数据快照一致性与安全时限自检")
    void testNacosHealthCheckerReportAndNetworkDetection() {
        org.junit.jupiter.api.Assertions.assertNotNull(healthChecker, "NacosHealthChecker 必须成功被 Spring 容器受管装配");

        // 1. 验证网卡绑定探测
        io.github.atengk.cloud.nacos.network.NetworkAddressResult netResult = healthChecker.detectNetworkAddress();
        org.junit.jupiter.api.Assertions.assertNotNull(netResult);
        org.junit.jupiter.api.Assertions.assertTrue(org.springframework.util.StringUtils.hasText(netResult.getIp()));
        org.junit.jupiter.api.Assertions.assertTrue(org.springframework.util.StringUtils.hasText(netResult.getNetworkInterface()));

        // 2. 验证注入注册中心元数据快照一致性
        Map<String, String> metaSnapshot = healthChecker.resolveMetadataSnapshot();
        org.junit.jupiter.api.Assertions.assertNotNull(metaSnapshot);
        org.junit.jupiter.api.Assertions.assertEquals("1.0.0", metaSnapshot.get("version"));
        org.junit.jupiter.api.Assertions.assertEquals("beijing-az1", metaSnapshot.get("zone"));
        org.junit.jupiter.api.Assertions.assertEquals("60s", metaSnapshot.get("warmup-duration"));
        org.junit.jupiter.api.Assertions.assertEquals("default-cluster", metaSnapshot.get("cluster"));
        org.junit.jupiter.api.Assertions.assertEquals("core-platform", metaSnapshot.get("team"));

        // 3. 验证排空安全时限与快照目录可写性
        org.junit.jupiter.api.Assertions.assertTrue(healthChecker.checkDrainTimeout());
        org.junit.jupiter.api.Assertions.assertTrue(healthChecker.checkSnapshotDirectoryWritable());

        // 4. 执行全景自检输出
        healthChecker.checkAndLogStatus();
    }

    @Test
    @DisplayName("Safe Hot-Reload 端到端 JSR-303 兜底校验：非法运费与件数上限被拦截并联动 FailureEvent、Actuator 与 Micrometer")
    void testOrderConfigJsr303ValidationFailureAndMetricsLinkage() throws Exception {
        String tempSourceName = "testInvalidOrderConfigSource";
        double initialFailureCount = (meterRegistry != null && meterRegistry.find("nacos.config.refresh.failure").counter() != null)
                ? meterRegistry.find("nacos.config.refresh.failure").counter().count()
                : 0.0;

        try {
            environment.getPropertySources().addFirst(new org.springframework.core.env.MapPropertySource(
                    tempSourceName,
                    Map.of(
                            "sample.order.config.freight-rate", "-5.0",
                            "sample.order.config.max-items-per-order", "0"
                    )
            ));

            mockMvc.perform(post("/sample/cloud/nacos/config/simulate-refresh")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"keys\":[\"sample.order.config.freight-rate\",\"sample.order.config.max-items-per-order\"]}"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.code", is(200)))
                    .andExpect(jsonPath("$.data.traceId", notNullValue()));

            // 1. 验证 Micrometer 失败计数器同步递增
            if (meterRegistry != null && meterRegistry.find("nacos.config.refresh.failure").counter() != null) {
                double afterFailureCount = meterRegistry.find("nacos.config.refresh.failure").counter().count();
                org.junit.jupiter.api.Assertions.assertTrue(
                        afterFailureCount > initialFailureCount,
                        "nacos.config.refresh.failure 失败计数器应递增"
                );
            }

            // 2. 验证 SafeConfigRefreshFailureEvent 携带 JSR-303 校验失败描述与 cause 因果链
            if (failureEventListener != null && failureEventListener.getLastEvent() != null) {
                org.junit.jupiter.api.Assertions.assertTrue(
                        failureEventListener.getLastEvent().getErrorMessage().contains("JSR-303 validation failed"),
                        "失败事件应包含 JSR-303 validation failed 描述"
                );
                org.junit.jupiter.api.Assertions.assertNotNull(failureEventListener.getLastEvent().getCause());
            }

            // 3. 验证 /actuator/nacosService 运维端点联动反映校验失败记录
            mockMvc.perform(get("/actuator/nacosService")
                            .accept(MediaType.APPLICATION_JSON))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.lastRefresh.success", is(false)))
                    .andExpect(jsonPath("$.lastRefresh.errorMessage",
                            org.hamcrest.Matchers.containsString("JSR-303 validation failed")));

            // 4. 验证 Last-Known Good 原子回滚：OrderConfigProperties 单例未被非法值污染，仍保留合法基线值
            mockMvc.perform(get("/sample/cloud/nacos/config/current")
                            .accept(MediaType.APPLICATION_JSON))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.data.freightRate", is(10.0)))
                    .andExpect(jsonPath("$.data.maxItemsPerOrder", is(50)));
        } finally {
            // 确定性清除临时属性源并重绑恢复 OrderConfigProperties 合法值
            environment.getPropertySources().remove(tempSourceName);
            if (nacosTemplate != null) {
                nacosTemplate.refreshConfig(
                        java.util.Set.of("sample.order.config.freight-rate", "sample.order.config.max-items-per-order"),
                        "order-service.yml",
                        "DEFAULT_GROUP"
                );
            }
        }
    }

    @Test
    @DisplayName("双模端到端：批量元数据、NacosHealthIndicator 探针、增强诊断端点与对称实例注册注销")
    void testBatchMetadataHealthIndicatorAndDiagnosticEndpoint() throws Exception {
        // 1. 批量元数据注册与移除端到端
        mockMvc.perform(post("/sample/cloud/nacos/discovery/metadata/batch")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"batch-k1\":\"v1\",\"batch-k2\":\"v2\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code", is(200)));

        mockMvc.perform(delete("/sample/cloud/nacos/discovery/metadata/batch")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("[\"batch-k1\",\"batch-k2\"]"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code", is(200)));

        // 2. 验证 /actuator/health 暴露 NacosHealthIndicator 且不误报 DOWN
        mockMvc.perform(get("/actuator/health")
                        .accept(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.components.nacos.status", is("UP")))
                .andExpect(jsonPath("$.components.nacos.details.lifecycleState", is("UP")));

        // 3. 验证 /actuator/nacosService 增强诊断字段（serverStatus / snapshotWritable / network / grpc / activeSubscriptions）
        mockMvc.perform(get("/actuator/nacosService")
                        .accept(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.serverStatus", notNullValue()))
                .andExpect(jsonPath("$.snapshotWritable", is(true)))
                .andExpect(jsonPath("$.network.ip", not(emptyOrNullString())))
                .andExpect(jsonPath("$.grpc", notNullValue()))
                .andExpect(jsonPath("$.activeSubscriptions", notNullValue()));

        // 4. 验证新增 Micrometer 指标标尺已注册
        if (meterRegistry != null) {
            org.junit.jupiter.api.Assertions.assertNotNull(
                    meterRegistry.find("nacos.subscriptions.active").gauge(),
                    "nacos.subscriptions.active 指标标尺应注册"
            );
            org.junit.jupiter.api.Assertions.assertNotNull(
                    meterRegistry.find("nacos.config.refresh.duration").timer(),
                    "nacos.config.refresh.duration 耗时计时器应注册"
            );
        }

        // 5. 对称编程式注册与注销边缘临时实例（离线安全空转，在线真实注册并在 finally 立即注销）
        String ephemeralService = "sample-nacos-ephemeral-" + UUID.randomUUID().toString().substring(0, 8);
        try {
            mockMvc.perform(post("/sample/cloud/nacos/discovery/instance/register")
                            .param("serviceName", ephemeralService)
                            .param("ip", "127.0.0.1")
                            .param("port", "18089")
                            .accept(MediaType.APPLICATION_JSON))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.code", is(200)));
        } finally {
            mockMvc.perform(delete("/sample/cloud/nacos/discovery/instance/register")
                            .param("serviceName", ephemeralService)
                            .param("ip", "127.0.0.1")
                            .param("port", "18089")
                            .accept(MediaType.APPLICATION_JSON))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.code", is(200)));
        }
    }

    @Test
    @DisplayName("双模端到端：ConfigSnapshot 原子快照、CAS 乐观锁、getConfigOrDefault 与 subscribeConfigOptional 删除感知")
    void testConfigSnapshotCasAndOptionalSubscriptionEndToEnd() throws Exception {
        String tempDataId = "sample-nacos-e2e-" + UUID.randomUUID().toString().substring(0, 8) + ".json";

        // 1. 缺省兜底查询：不存在或离线时安全返回缺省值
        mockMvc.perform(get("/sample/cloud/nacos/config/or-default")
                        .param("dataId", tempDataId)
                        .param("defaultValue", "fallback-val")
                        .accept(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code", is(200)))
                .andExpect(jsonPath("$.data", is("fallback-val")));

        // 2. CAS 参数校验防卫：casMd5 为空时 Fail-Fast 拦截返回 400
        mockMvc.perform(post("/sample/cloud/nacos/config/cas")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"dataId\":\"" + tempDataId + "\",\"content\":\"{}\",\"casMd5\":\"\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code", is(400)))
                .andExpect(jsonPath("$.success", is(false)));

        // 3. 离线模式快照与 CAS 降级验证；若真实 Nacos 配置中心已启用，则跑完整集群真机闭环
        if (nacosTemplate == null || !nacosTemplate.isConfigAvailable()) {
            mockMvc.perform(get("/sample/cloud/nacos/config/snapshot")
                            .param("dataId", tempDataId)
                            .accept(MediaType.APPLICATION_JSON))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.code", is(200)))
                    .andExpect(jsonPath("$.data.present", is(false)))
                    .andExpect(jsonPath("$.data.md5", is("")));

            mockMvc.perform(post("/sample/cloud/nacos/config/cas")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"dataId\":\"" + tempDataId + "\",\"content\":\"{\\\"ruleName\\\":\\\"offline\\\",\\\"maxLimit\\\":10,\\\"enabled\\\":true}\",\"casMd5\":\"00000000000000000000000000000000\",\"type\":\"json\"}"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.code", is(200)))
                    .andExpect(jsonPath("$.data", is(false)));
            return;
        }

        // === 本地真实 Nacos 配置中心全链路闭环（创建 -> 快照 -> CAS 冲突/成功 -> subscribeConfigOptional 变更与删除 -> 清理） ===
        createdTempDataIds.add(tempDataId);
        AutoCloseable optionalSub = null;
        try {
            String initialJson = "{\"ruleName\":\"e2e-v1\",\"maxLimit\":1000,\"enabled\":true}";
            org.junit.jupiter.api.Assertions.assertTrue(
                    nacosTemplate.publishConfig(tempDataId, initialJson),
                    "真实 Nacos 配置中心发布临时测试配置应成功"
            );

            // 等待远端快照可见（应对服务端异步刷盘/同步）
            ConfigSnapshot snapshot = null;
            long deadline = System.currentTimeMillis() + 5000L;
            while (System.currentTimeMillis() < deadline) {
                snapshot = nacosTemplate.getConfigSnapshot(tempDataId);
                if (snapshot.isPresent()) {
                    break;
                }
                Thread.sleep(200L);
            }
            org.junit.jupiter.api.Assertions.assertNotNull(snapshot);
            org.junit.jupiter.api.Assertions.assertTrue(snapshot.isPresent(), "发布的临时配置应立即可查询");
            String expectedMd5 = nacosTemplate.computeConfigMd5(snapshot.content());

            // 3.1 通过 Controller 查询快照并校验 MD5 一致性
            mockMvc.perform(get("/sample/cloud/nacos/config/snapshot")
                            .param("dataId", tempDataId)
                            .accept(MediaType.APPLICATION_JSON))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.code", is(200)))
                    .andExpect(jsonPath("$.data.present", is(true)))
                    .andExpect(jsonPath("$.data.md5", is(expectedMd5)));

            // 3.2 携带过期/错误 MD5 执行 CAS -> 乐观锁必须拒绝并返回 false
            String v2Json = "{\"ruleName\":\"e2e-v2\",\"maxLimit\":2000,\"enabled\":true}";
            String staleCasBody = io.github.atengk.boot.core.util.JsonUtil.toJsonString(Map.of(
                    "dataId", tempDataId,
                    "content", v2Json,
                    "casMd5", "00000000000000000000000000000000",
                    "type", "json"
            ));
            mockMvc.perform(post("/sample/cloud/nacos/config/cas")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(staleCasBody))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.code", is(200)))
                    .andExpect(jsonPath("$.data", is(false)));

            // 3.3 携带准确快照 MD5 执行 CAS -> 必须更新成功
            String validCasBody = io.github.atengk.boot.core.util.JsonUtil.toJsonString(Map.of(
                    "dataId", tempDataId,
                    "content", v2Json,
                    "casMd5", expectedMd5,
                    "type", "json"
            ));
            mockMvc.perform(post("/sample/cloud/nacos/config/cas")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(validCasBody))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.code", is(200)))
                    .andExpect(jsonPath("$.data", is(true)));

            // 3.4 订阅 subscribeConfigOptional 并验证首帧命中、增量推送与删除清空感知 Optional.empty()
            CountDownLatch initialLatch = new CountDownLatch(1);
            CountDownLatch v3Latch = new CountDownLatch(1);
            CountDownLatch deletedLatch = new CountDownLatch(1);
            AtomicReference<TradeRuleConfig> latestRule = new AtomicReference<>();

            optionalSub = nacosTemplate.subscribeConfigOptional(tempDataId, TradeRuleConfig.class, opt -> {
                if (opt.isPresent()) {
                    latestRule.set(opt.get());
                    if ("e2e-v2".equals(opt.get().getRuleName())) {
                        initialLatch.countDown();
                    } else if ("e2e-v3".equals(opt.get().getRuleName())) {
                        v3Latch.countDown();
                    }
                } else if (v3Latch.getCount() == 0) {
                    deletedLatch.countDown();
                }
            });

            org.junit.jupiter.api.Assertions.assertTrue(
                    initialLatch.await(5, TimeUnit.SECONDS),
                    "subscribeConfigOptional 首帧应收到 e2e-v2"
            );

            // 推送 v3 并验证增量通知
            String v3Json = "{\"ruleName\":\"e2e-v3\",\"maxLimit\":3000,\"enabled\":false}";
            org.junit.jupiter.api.Assertions.assertTrue(nacosTemplate.publishConfig(tempDataId, v3Json));
            org.junit.jupiter.api.Assertions.assertTrue(
                    v3Latch.await(10, TimeUnit.SECONDS),
                    "subscribeConfigOptional 应实时收到 v3 变更推送"
            );
            org.junit.jupiter.api.Assertions.assertEquals(3000, latestRule.get().getMaxLimit());

            // 删除远端配置并验证 Optional.empty() 回调
            org.junit.jupiter.api.Assertions.assertTrue(nacosTemplate.removeConfig(tempDataId));
            org.junit.jupiter.api.Assertions.assertTrue(
                    deletedLatch.await(10, TimeUnit.SECONDS),
                    "远端配置删除后 subscribeConfigOptional 应回调 Optional.empty()"
            );
            createdTempDataIds.remove(tempDataId);
        } finally {
            if (optionalSub != null) {
                optionalSub.close();
            }
            nacosTemplate.removeConfig(tempDataId);
            createdTempDataIds.remove(tempDataId);
        }
    }
}
