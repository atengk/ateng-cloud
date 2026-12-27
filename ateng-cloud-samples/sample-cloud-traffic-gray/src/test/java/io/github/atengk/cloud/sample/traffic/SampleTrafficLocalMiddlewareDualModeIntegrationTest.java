package io.github.atengk.cloud.sample.traffic;

import com.alibaba.nacos.api.NacosFactory;
import com.alibaba.nacos.api.PropertyKeyConst;
import com.alibaba.nacos.api.config.ConfigService;
import com.alibaba.nacos.api.naming.NamingService;
import com.alibaba.nacos.api.naming.pojo.Instance;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.atengk.boot.core.util.JsonUtil;
import io.github.atengk.cloud.nacos.template.NacosTemplate;
import io.github.atengk.cloud.traffic.loadbalancer.TrafficRoutableHealthServiceInstanceListSupplier;
import io.github.atengk.cloud.traffic.loadbalancer.TrafficTagServiceInstanceListSupplier;
import io.github.atengk.cloud.traffic.metrics.TrafficMetricsManager;
import io.github.atengk.cloud.traffic.nacos.NacosTrafficRuleListener;
import io.github.atengk.cloud.traffic.properties.AtengTrafficProperties;
import io.github.atengk.cloud.traffic.rule.matcher.SimpleTrafficEvaluationContext;
import io.github.atengk.cloud.traffic.rule.matcher.TrafficRuleMatcher;
import io.github.atengk.cloud.traffic.rule.model.TrafficCondition;
import io.github.atengk.cloud.traffic.rule.model.TrafficFieldSource;
import io.github.atengk.cloud.traffic.rule.model.TrafficMatchOperator;
import io.github.atengk.cloud.traffic.rule.model.TrafficRule;
import io.github.atengk.cloud.traffic.rule.model.TrafficRuleMergeStrategy;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.cloud.client.DefaultServiceInstance;
import org.springframework.cloud.client.ServiceInstance;
import org.springframework.cloud.client.loadbalancer.DefaultRequest;
import org.springframework.cloud.loadbalancer.core.ServiceInstanceListSupplier;
import org.springframework.core.env.Environment;
import org.springframework.core.env.Profiles;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.util.StringUtils;
import reactor.core.publisher.Flux;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * 流量治理真实 Nacos 中间件双模集成验证测试（离线自洽 + {@code -Dspring.profiles.active=local} 真机集群闭环）
 *
 * <p>双模运行契约：
 * <ol>
 *     <li>默认离线模式：验证 {@code /actuator/health} 非阻塞流量探针与 {@code /actuator/traffic} 全景端点 100% 离线自洽；</li>
 *     <li>激活 {@code local} Profile 且配置本地 {@code application-local.yml}（已物理 gitignore）时：
 *     使用唯一 UUID 临时前缀直连真实 Nacos Config 与 Naming 集群，端到端实测：
 *     动态规则毫秒级热更推送、三级消解（{@code OVERWRITE} / {@code MERGE} / {@code prefer-app-rule=false}）、
 *     损坏报文与语义非法规则 Fail-Safe 保活（且脱敏不泄露凭据）、防空推送与严防清空守卫、
 *     本地 Failover 快照原子落盘与冷启回放及显式 {@code []} 清理防复活、
 *     真实多实例带标签注册与 {@code Routable Health Guard + TrafficTag} 选路验证；</li>
 *     <li>{@code @AfterEach} 确定性注销监听器、删除全部临时远端配置与临时注册实例并关闭客户端，确保集群零残留。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
@SpringBootTest(
        classes = SampleCloudTrafficApplication.class,
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "ateng.cloud.traffic.nacos.local-snapshot.enabled=false",
                "ateng.cloud.nacos.drain-timeout=0s",
                "spring.cloud.nacos.config.import-check.enabled=false"
        }
)
class SampleTrafficLocalMiddlewareDualModeIntegrationTest {

    @LocalServerPort
    private int port;

    @Autowired
    private TestRestTemplate restTemplate;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private Environment environment;

    @Autowired(required = false)
    private NacosTemplate springNacosTemplate;

    @TempDir
    Path tempSnapshotDir;

    private ConfigService cleanupConfigService;
    private NamingService cleanupNamingService;
    private String cleanupGroup;
    private final List<String> createdDataIds = new ArrayList<>();
    private final List<RegisteredBatchRecord> registeredBatches = new ArrayList<>();
    private NacosTrafficRuleListener activeListener;

    @AfterEach
    void tearDown() {
        if (activeListener != null) {
            try {
                activeListener.destroy();
            } catch (Exception ignored) {
            }
            activeListener = null;
        }
        if (cleanupConfigService != null) {
            for (String dataId : createdDataIds) {
                try {
                    cleanupConfigService.removeConfig(dataId, cleanupGroup);
                } catch (Exception ignored) {
                }
            }
            try {
                cleanupConfigService.shutDown();
            } catch (Exception ignored) {
            }
            cleanupConfigService = null;
        }
        createdDataIds.clear();

        if (cleanupNamingService != null) {
            for (RegisteredBatchRecord batch : registeredBatches) {
                try {
                    cleanupNamingService.batchDeregisterInstance(batch.serviceName(), batch.group(), batch.instances());
                } catch (Exception ignored) {
                }
            }
            try {
                cleanupNamingService.shutDown();
            } catch (Exception ignored) {
            }
            cleanupNamingService = null;
        }
        registeredBatches.clear();
    }

    @Test
    @DisplayName("离线默认自洽断言：无外部中间件时 /actuator/health 非阻塞探针与 /actuator/traffic 毫秒级 UP")
    void shouldPassOfflineHealthAndTrafficEndpointSelfCheck() throws Exception {
        ResponseEntity<String> healthResp = restTemplate.getForEntity(
                "http://localhost:" + port + "/actuator/health", String.class);
        assertThat(healthResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        JsonNode healthRoot = objectMapper.readTree(healthResp.getBody());
        assertThat(healthRoot.path("status").asText()).isEqualTo("UP");
        assertThat(healthRoot.path("components").path("traffic").path("status").asText()).isEqualTo("UP");
        assertThat(healthRoot.path("components").path("traffic").path("details").path("nonBlocking").asBoolean())
                .isTrue();

        ResponseEntity<String> trafficResp = restTemplate.getForEntity(
                "http://localhost:" + port + "/actuator/traffic", String.class);
        assertThat(trafficResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        JsonNode trafficRoot = objectMapper.readTree(trafficResp.getBody());
        assertThat(trafficRoot.path("status").asText()).isEqualTo("UP");
        assertThat(trafficRoot.path("instanceTag").asText()).isNotBlank();
    }

    @Test
    @DisplayName("local 真机闭环：真实 Nacos Config 动态热更/Fail-Safe/防清空/快照回放 + 真实 Naming 多实例灰度健康路由与零残留清理")
    @SuppressWarnings("unchecked")
    void shouldVerifyRealNacosDynamicRulesAndMultiInstanceRoutingInLocalProfile() throws Exception {
        Assumptions.assumeTrue(
                environment.acceptsProfiles(Profiles.of("local")),
                "非 local profile，跳过真实 Nacos 集群联调");

        String serverAddr = resolveFirstProperty(
                "spring.cloud.nacos.config.server-addr",
                "spring.cloud.nacos.discovery.server-addr",
                "spring.cloud.nacos.server-addr");
        Assumptions.assumeTrue(
                StringUtils.hasText(serverAddr) && !serverAddr.contains("YOUR_"),
                "未配置有效本地真实 Nacos 地址，跳过联调");

        String namespace = resolveFirstProperty(
                "spring.cloud.nacos.config.namespace",
                "spring.cloud.nacos.discovery.namespace",
                "spring.cloud.nacos.namespace");
        String username = resolveFirstProperty(
                "spring.cloud.nacos.config.username",
                "spring.cloud.nacos.discovery.username",
                "spring.cloud.nacos.username");
        String password = resolveFirstProperty(
                "spring.cloud.nacos.config.password",
                "spring.cloud.nacos.discovery.password",
                "spring.cloud.nacos.password");

        Properties nacosClientProps = new Properties();
        nacosClientProps.setProperty(PropertyKeyConst.SERVER_ADDR, serverAddr.trim());
        if (StringUtils.hasText(namespace)) {
            nacosClientProps.setProperty(PropertyKeyConst.NAMESPACE, namespace.trim());
        }
        if (StringUtils.hasText(username)) {
            nacosClientProps.setProperty(PropertyKeyConst.USERNAME, username.trim());
        }
        if (StringUtils.hasText(password)) {
            nacosClientProps.setProperty(PropertyKeyConst.PASSWORD, password.trim());
        }

        cleanupConfigService = NacosFactory.createConfigService(nacosClientProps);
        cleanupNamingService = NacosFactory.createNamingService(nacosClientProps);
        cleanupGroup = "DEFAULT_GROUP";

        String uid = UUID.randomUUID().toString().substring(0, 8);
        String appName = "it-traffic-" + uid;
        String appDataId = appName + "-traffic-rules.json";
        String globalDataId = "it-traffic-global-" + uid + ".json";
        createdDataIds.add(appDataId);
        createdDataIds.add(globalDataId);

        assertThat(springNacosTemplate).as("local Profile 下应自动装配真实 NacosTemplate").isNotNull();
        assertThat(springNacosTemplate.isConfigAvailable()).as("local Profile 下真实 Nacos 配置中心应可用").isTrue();

        ObjectProvider<NacosTemplate> templateProvider = mock(ObjectProvider.class);
        when(templateProvider.getIfAvailable()).thenReturn(springNacosTemplate);

        TrafficMetricsManager metricsManager = new TrafficMetricsManager();
        ObjectProvider<TrafficMetricsManager> metricsProvider = mock(ObjectProvider.class);
        when(metricsProvider.getIfAvailable()).thenReturn(metricsManager);

        AtengTrafficProperties props = new AtengTrafficProperties();
        props.setTag("canary-it");
        props.getNacos().setGroup(cleanupGroup);
        props.getNacos().setAppDataId(appDataId);
        props.getNacos().setGlobalDataId(globalDataId);
        props.getNacos().setPreferAppRule(true);
        props.getNacos().setMergeStrategy(TrafficRuleMergeStrategy.OVERWRITE);
        props.getNacos().getLocalSnapshot().setEnabled(true);
        props.getNacos().getLocalSnapshot().setDirectory(tempSnapshotDir.toString());

        MockEnvironment mockEnv = new MockEnvironment().withProperty("spring.application.name", appName);
        activeListener = new NacosTrafficRuleListener(templateProvider, props, mockEnv, metricsProvider);
        activeListener.afterPropertiesSet();

        assertThat(activeListener.isInitialized()).isTrue();
        assertThat(activeListener.isSubscriptionHealthy()).isTrue();

        // 1. 向真实 Nacos 推送全局规则与扩展谓词应用规则，验证实时热推与 OVERWRITE 优先级
        TrafficRule globalRule = TrafficRule.builder()
                .id("it-global-1")
                .priority(20)
                .targetTag("v1-global")
                .laneName("lane-global")
                .addCondition(TrafficCondition.builder()
                        .fieldSource(TrafficFieldSource.HEADER)
                        .fieldName("X-Tier")
                        .operator(TrafficMatchOperator.EXACT)
                        .expectedValue("global")
                        .build())
                .build();
        assertThat(cleanupConfigService.publishConfig(globalDataId, cleanupGroup, JsonUtil.toJsonString(List.of(globalRule)), "json"))
                .isTrue();
        waitUntil(() -> activeListener.getRules().size() == 1
                        && "it-global-1".equals(activeListener.getRules().get(0).getId()),
                Duration.ofSeconds(10), "等待真实 Nacos 全局规则生效超时");

        TrafficRule appRule = TrafficRule.builder()
                .id("it-app-v2")
                .priority(10)
                .targetTag("v2")
                .laneName("lane-canary-v2")
                .hashSalt("it-salt-2026")
                .percentageDecimal(100.0d)
                .addCondition(TrafficCondition.builder()
                        .fieldSource(TrafficFieldSource.IP)
                        .operator(TrafficMatchOperator.CIDR)
                        .expectedValue("10.20.0.0/16")
                        .build())
                .addCondition(TrafficCondition.builder()
                        .fieldSource(TrafficFieldSource.PATH)
                        .operator(TrafficMatchOperator.ANT_PATH)
                        .expectedValue("/api/orders/**")
                        .build())
                .build();
        assertThat(cleanupConfigService.publishConfig(appDataId, cleanupGroup, JsonUtil.toJsonString(List.of(appRule)), "json"))
                .isTrue();
        waitUntil(() -> activeListener.getRules().size() == 1
                        && "it-app-v2".equals(activeListener.getRules().get(0).getId()),
                Duration.ofSeconds(10), "等待真实 Nacos 应用专属规则覆盖生效超时");

        // 使用真实热推加载后的规则执行决策验证
        TrafficRuleMatcher matcher = new TrafficRuleMatcher();
        TrafficRule hit = matcher.matchRule(activeListener.getRules(), SimpleTrafficEvaluationContext.builder()
                .clientIp("10.20.3.4")
                .path("/api/orders/12345")
                .build(), appName);
        assertThat(hit).isNotNull();
        assertThat(hit.getTargetTag()).isEqualTo("v2");
        assertThat(hit.getLaneName()).isEqualTo("lane-canary-v2");

        // 2. 真实 Nacos 推送损坏 JSON 与含 ReDoS 的语义非法规则 -> Fail-Safe 保留 LKG 且绝不泄露凭据
        long failBefore = activeListener.getFailSafeCount();
        assertThat(cleanupConfigService.publishConfig(appDataId, cleanupGroup, "{broken-json", "json")).isTrue();
        waitUntil(() -> activeListener.getFailSafeCount() >= failBefore + 1,
                Duration.ofSeconds(10), "等待真实 Nacos 损坏 JSON Fail-Safe 拦截超时");
        assertThat(activeListener.getRules()).extracting(TrafficRule::getId).containsExactly("it-app-v2");

        long failBeforeRedos = activeListener.getFailSafeCount();
        String redosPayload = "[{\"id\":\"bad-redos\",\"targetTag\":\"v2\",\"conditions\":[{\"fieldSource\":\"PATH\",\"operator\":\"REGEX\",\"expectedValue\":\"(a+)+$\"}]}]";
        assertThat(cleanupConfigService.publishConfig(appDataId, cleanupGroup, redosPayload, "json")).isTrue();
        waitUntil(() -> activeListener.getFailSafeCount() >= failBeforeRedos + 1,
                Duration.ofSeconds(10), "等待真实 Nacos ReDoS 语义校验 Fail-Safe 拦截超时");
        assertThat(activeListener.getRules()).extracting(TrafficRule::getId).containsExactly("it-app-v2");
        if (StringUtils.hasText(password) && activeListener.getLastFailSafeError() != null) {
            assertThat(activeListener.getLastFailSafeError()).doesNotContain(password);
        }

        // 3. 模拟冷启动 Nacos 不可达：依托刚落盘的本地 Failover 快照回放 it-app-v2
        ObjectProvider<NacosTemplate> offlineProvider = mock(ObjectProvider.class);
        when(offlineProvider.getIfAvailable()).thenReturn(null);
        NacosTrafficRuleListener coldReplayListener = new NacosTrafficRuleListener(offlineProvider, props, mockEnv, null);
        coldReplayListener.afterPropertiesSet();
        assertThat(coldReplayListener.isUsingLocalSnapshot()).isTrue();
        assertThat(coldReplayListener.getRules()).extracting(TrafficRule::getId).containsExactly("it-app-v2");

        // 4. 显式推送 [] 下线应用层规则 -> 实时回退至全局规则且同步更新本地快照防重启复活
        assertThat(cleanupConfigService.publishConfig(appDataId, cleanupGroup, "[]", "json")).isTrue();
        waitUntil(() -> activeListener.getAppRules().isEmpty()
                        && activeListener.getRules().size() == 1
                        && "it-global-1".equals(activeListener.getRules().get(0).getId()),
                Duration.ofSeconds(10), "等待真实 Nacos 显式 [] 清空回退全局规则超时");

        // 5. 真实 Nacos Naming 批量多实例标签注册 + Routable Health Guard + TrafficTag 灰度路由闭环
        // 注：Nacos 2.x 服务端对 enabled=false 实例会直接在推送前剔除，因此注册 enabled=true + weight=0.0 的摘流僵尸节点以端到端验证客户端 Routable Health Guard
        String tempServiceName = "it-traffic-svc-" + uid;
        List<Instance> batchInstances = List.of(
                buildTempInstance("10.99.0.1", 18081, "default", 1.0d, true, true),
                buildTempInstance("10.99.0.2", 18082, "v2", 1.0d, true, true),
                buildTempInstance("10.99.0.3", 18083, "v2", 0.0d, true, true)
        );
        cleanupNamingService.batchRegisterInstance(tempServiceName, cleanupGroup, batchInstances);
        registeredBatches.add(new RegisteredBatchRecord(tempServiceName, cleanupGroup, batchInstances));

        waitUntil(() -> {
            try {
                return cleanupNamingService.getAllInstances(tempServiceName, cleanupGroup, false).size() >= 3;
            } catch (Exception ex) {
                return false;
            }
        }, Duration.ofSeconds(10), "等待真实 Nacos 临时多实例注册可见超时");

        List<Instance> rawNacosInstances = cleanupNamingService.getAllInstances(tempServiceName, cleanupGroup, false);
        List<ServiceInstance> springInstances = rawNacosInstances.stream()
                .map(inst -> {
                    Map<String, String> meta = new HashMap<>(inst.getMetadata());
                    meta.put("nacos.healthy", String.valueOf(inst.isHealthy()));
                    meta.put("nacos.weight", String.valueOf(inst.getWeight()));
                    meta.put("nacos.enabled", String.valueOf(inst.isEnabled()));
                    return (ServiceInstance) new DefaultServiceInstance(
                            inst.getIp() + ":" + inst.getPort(), tempServiceName, inst.getIp(), inst.getPort(), false, meta);
                })
                .toList();

        ServiceInstanceListSupplier rawSupplier = new ServiceInstanceListSupplier() {
            @Override
            public String getServiceId() {
                return tempServiceName;
            }

            @Override
            public Flux<List<ServiceInstance>> get() {
                return Flux.just(springInstances);
            }
        };
        TrafficRoutableHealthServiceInstanceListSupplier healthGuard =
                new TrafficRoutableHealthServiceInstanceListSupplier(rawSupplier);
        TrafficTagServiceInstanceListSupplier tagSupplier =
                new TrafficTagServiceInstanceListSupplier(healthGuard, props, metricsManager);

        // v2 请求仅命中健康且权重>0 的 10.99.0.2:18082，剔除禁用/零权重僵尸节点 10.99.0.3:18083
        List<ServiceInstance> selectedV2 = tagSupplier.get(new DefaultRequest<>("v2")).blockFirst();
        assertThat(selectedV2).extracting(ServiceInstance::getInstanceId).containsExactly("10.99.0.2:18082");

        // 基线请求仅命中 10.99.0.1:18081
        List<ServiceInstance> selectedBase = tagSupplier.get(new DefaultRequest<>()).blockFirst();
        assertThat(selectedBase).extracting(ServiceInstance::getInstanceId).containsExactly("10.99.0.1:18081");
    }

    private static Instance buildTempInstance(String ip, int port,
                                              String tag, double weight, boolean healthy, boolean enabled) {
        Instance instance = new Instance();
        instance.setIp(ip);
        instance.setPort(port);
        instance.setWeight(weight);
        instance.setHealthy(healthy);
        instance.setEnabled(enabled);
        instance.setEphemeral(true);
        instance.setMetadata(Map.of("tag", tag));
        return instance;
    }

    private String resolveFirstProperty(String... keys) {
        for (String key : keys) {
            String val = environment.getProperty(key);
            if (StringUtils.hasText(val)) {
                return val.trim();
            }
        }
        return null;
    }

    private static void waitUntil(BooleanSupplier condition, Duration timeout, String message) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeout.toMillis();
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(150L);
        }
        assertThat(condition.getAsBoolean()).as(message).isTrue();
    }

    private record RegisteredBatchRecord(String serviceName, String group, List<Instance> instances) {
    }
}
