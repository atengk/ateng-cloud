package io.github.atengk.cloud.sample.sentinel;

import com.alibaba.csp.sentinel.command.CommandRequest;
import com.alibaba.csp.sentinel.command.CommandResponse;
import com.alibaba.csp.sentinel.command.handler.ModifyParamFlowRulesCommandHandler;
import com.alibaba.csp.sentinel.command.handler.ModifyRulesCommandHandler;
import com.alibaba.csp.sentinel.property.DynamicSentinelProperty;
import com.alibaba.csp.sentinel.slots.block.authority.AuthorityRuleManager;
import com.alibaba.csp.sentinel.slots.block.degrade.DegradeRuleManager;
import com.alibaba.csp.sentinel.slots.block.flow.FlowRule;
import com.alibaba.csp.sentinel.slots.block.flow.FlowRuleManager;
import com.alibaba.csp.sentinel.slots.block.flow.param.ParamFlowRuleManager;
import com.alibaba.csp.sentinel.slots.system.SystemRuleManager;
import com.alibaba.csp.sentinel.transport.util.WritableDataSourceRegistry;
import com.alibaba.nacos.api.NacosFactory;
import com.alibaba.nacos.api.config.ConfigService;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.atengk.cloud.sentinel.datasource.DefaultNacosDataSourceFactory;
import io.github.atengk.cloud.sentinel.datasource.ManagedNacosRuleDataSource;
import io.github.atengk.cloud.sentinel.datasource.SentinelLocalSnapshotStore;
import io.github.atengk.cloud.sentinel.datasource.SentinelNacosRuleSubscriber;
import io.github.atengk.cloud.sentinel.properties.AtengSentinelNacosRuleProperties;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.core.env.Environment;
import org.springframework.core.env.Profiles;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.util.StringUtils;

import java.net.HttpURLConnection;
import java.net.URI;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Sentinel 真实中间件（真实 Nacos + 可选本地 Sentinel Dashboard）双模集成验证测试
 *
 * <p>默认离线模式验证无阻塞健康探针与全景诊断端点 100% 离线自洽；
 * 激活 {@code -Dspring.profiles.active=local} 并配置 {@code application-local.yml} 时，自动使用独立 UUID 临时前缀
 * 直连真实 Nacos 集群端到端实测：5 大规则动态热推、语法/语义（含 SystemRule 瘫痪缺陷）Fail-Safe 保活、
 * 空推送防误清空守卫、本地 Failover 快照冷启动回放、Dashboard 指令双向回写 Nacos 及可选 Dashboard HTTP 探活，
 * 并在 {@code @AfterEach} 彻底删除全部远端临时 DataId，确保零环境残留。</p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
@SpringBootTest(classes = SampleSentinelApplication.class)
@AutoConfigureMockMvc
class SampleSentinelLocalMiddlewareDualModeIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private Environment environment;

    @TempDir
    Path tempSnapshotDir;

    private ConfigService cleanupConfigService;
    private String cleanupGroupId;
    private final List<String> createdDataIds = new ArrayList<>();
    private SentinelNacosRuleSubscriber activeSubscriber;

    @AfterEach
    void tearDown() {
        if (activeSubscriber != null) {
            try {
                activeSubscriber.destroy();
            } catch (Exception ignored) {
                // 忽略清理期异常
            }
            activeSubscriber = null;
        }
        if (cleanupConfigService != null) {
            for (String dataId : createdDataIds) {
                try {
                    cleanupConfigService.removeConfig(dataId, cleanupGroupId);
                } catch (Exception ignored) {
                    // 忽略删除异常
                }
            }
            try {
                cleanupConfigService.shutDown();
            } catch (Exception ignored) {
                // 忽略关闭异常
            }
            cleanupConfigService = null;
        }
        createdDataIds.clear();

        // 恢复 Sentinel 静态全局状态与可写数据源注册表
        FlowRuleManager.register2Property(new DynamicSentinelProperty<>());
        DegradeRuleManager.register2Property(new DynamicSentinelProperty<>());
        ParamFlowRuleManager.register2Property(new DynamicSentinelProperty<>());
        SystemRuleManager.register2Property(new DynamicSentinelProperty<>());
        AuthorityRuleManager.register2Property(new DynamicSentinelProperty<>());
        FlowRuleManager.loadRules(Collections.emptyList());
        DegradeRuleManager.loadRules(Collections.emptyList());
        ParamFlowRuleManager.loadRules(Collections.emptyList());
        SystemRuleManager.loadRules(Collections.emptyList());
        AuthorityRuleManager.loadRules(Collections.emptyList());
        WritableDataSourceRegistry.registerFlowDataSource(null);
        WritableDataSourceRegistry.registerDegradeDataSource(null);
        WritableDataSourceRegistry.registerSystemDataSource(null);
        WritableDataSourceRegistry.registerAuthorityDataSource(null);
        ModifyParamFlowRulesCommandHandler.setWritableDataSource(null);
    }

    @Test
    @DisplayName("离线默认自洽断言：无外部中间件时 /actuator/health 与 /actuator/sentinel-panorama 毫秒级 UP")
    void shouldPassOfflineHealthAndPanoramaSelfCheck() throws Exception {
        MvcResult healthRes = mockMvc.perform(get("/actuator/health"))
                .andExpect(status().isOk())
                .andReturn();
        JsonNode healthRoot = objectMapper.readTree(healthRes.getResponse().getContentAsString());
        assertThat(healthRoot.path("status").asText()).isEqualTo("UP");
        assertThat(healthRoot.path("components").path("sentinel").path("details").path("nonBlocking").asBoolean())
                .isTrue();

        MvcResult panoramaRes = mockMvc.perform(get("/actuator/sentinel-panorama"))
                .andExpect(status().isOk())
                .andReturn();
        JsonNode panoramaRoot = objectMapper.readTree(panoramaRes.getResponse().getContentAsString());
        assertThat(panoramaRoot.path("sentinelSwitchOn").asBoolean()).isTrue();
        assertThat(panoramaRoot.path("capacity").path("maxResourceCount").asInt()).isEqualTo(6000);
    }

    @Test
    @DisplayName("local 真机闭环：真实 Nacos 5 规则推送、Fail-Safe、防误清空、本地快照冷启回放、Dashboard 回写与零残留清理")
    void shouldVerifyRealNacosFiveRulesFailSafeSnapshotAndDashboardWriteBackInLocalProfile() throws Exception {
        Assumptions.assumeTrue(
                environment.acceptsProfiles(Profiles.of("local")),
                "非 local profile，跳过真实 Nacos / Sentinel Dashboard 远端联调");

        AtengSentinelNacosRuleProperties nacosProps = buildLocalNacosProperties();
        String serverAddr = nacosProps.resolveServerAddr(environment);
        Assumptions.assumeTrue(
                StringUtils.hasText(serverAddr) && !serverAddr.contains("YOUR_"),
                "未配置有效本地真实 Nacos 地址，跳过联调");

        String prefix = "it-sentinel-" + UUID.randomUUID().toString().substring(0, 8);
        String groupId = "SENTINEL_GROUP";
        nacosProps.setEnabled(true);
        nacosProps.setDataIdPrefix(prefix);
        nacosProps.setGroupId(groupId);
        nacosProps.setAllowEmptyRules(false);
        nacosProps.setWritableEnabled(true);
        nacosProps.setReuseSpringNacosConfigService(false);
        nacosProps.getLocalSnapshot().setEnabled(true);
        nacosProps.getLocalSnapshot().setDirectory(tempSnapshotDir.toString());

        Properties rawProps = nacosProps.toNacosProperties(environment);
        cleanupConfigService = NacosFactory.createConfigService(rawProps);
        cleanupGroupId = groupId;

        String flowId = prefix + "-flow.json";
        String degradeId = prefix + "-degrade.json";
        String paramFlowId = prefix + "-param-flow.json";
        String systemId = prefix + "-system.json";
        String authorityId = prefix + "-authority.json";
        Collections.addAll(createdDataIds, flowId, degradeId, paramFlowId, systemId, authorityId);

        // 1. 启动受管订阅器直连真实 Nacos（5 规则共享单一 ConfigService + 注册 5 类 Dashboard WritableDataSource）
        DefaultNacosDataSourceFactory factory = new DefaultNacosDataSourceFactory(nacosProps, environment, null);
        StaticListableBeanFactory bf = new StaticListableBeanFactory(Map.of("objectMapper", objectMapper));
        activeSubscriber = new SentinelNacosRuleSubscriber(
                nacosProps, factory, bf.getBeanProvider(ObjectMapper.class), prefix, environment);
        activeSubscriber.afterPropertiesSet();

        assertThat(activeSubscriber.getDataSources()).hasSize(5);
        assertThat(activeSubscriber.isAllSubscriptionsHealthy()).isTrue();
        assertThat(activeSubscriber.isWritableRegistered()).isTrue();

        // 2. 向真实 Nacos 动态推送全部 5 大规则，等待实时回调热加载生效
        String flowJson = "[{\"resource\":\"/local/it/flow\",\"grade\":1,\"count\":15.0,\"limitApp\":\"default\"}]";
        String degradeJson = "[{\"resource\":\"/local/it/degrade\",\"grade\":2,\"count\":5.0,\"timeWindow\":10,\"minRequestAmount\":5,\"statIntervalMs\":1000}]";
        String paramFlowJson = "[{\"resource\":\"local-it-hot\",\"grade\":1,\"paramIdx\":0,\"count\":8.0,\"durationInSec\":1}]";
        String systemJson = "[{\"highestSystemLoad\":6.5}]";
        String authorityJson = "[{\"resource\":\"/local/it/admin\",\"limitApp\":\"trusted-app\",\"strategy\":0}]";

        assertThat(cleanupConfigService.publishConfig(flowId, groupId, flowJson, "json")).isTrue();
        assertThat(cleanupConfigService.publishConfig(degradeId, groupId, degradeJson, "json")).isTrue();
        assertThat(cleanupConfigService.publishConfig(paramFlowId, groupId, paramFlowJson, "json")).isTrue();
        assertThat(cleanupConfigService.publishConfig(systemId, groupId, systemJson, "json")).isTrue();
        assertThat(cleanupConfigService.publishConfig(authorityId, groupId, authorityJson, "json")).isTrue();

        waitUntil(() -> FlowRuleManager.getRules().size() == 1
                        && DegradeRuleManager.getRules().size() == 1
                        && ParamFlowRuleManager.getRules().size() == 1
                        && SystemRuleManager.getRules().size() == 1
                        && AuthorityRuleManager.getRules().size() == 1,
                Duration.ofSeconds(12),
                "等待真实 Nacos 5 大规则动态同步超时");

        assertThat(FlowRuleManager.getRules().get(0).getResource()).isEqualTo("/local/it/flow");
        assertThat(SystemRuleManager.getRules().get(0).getHighestSystemLoad()).isEqualTo(6.5);

        // 3. 验证本地 Failover 快照已原子落盘
        SentinelLocalSnapshotStore snapshotStore = activeSubscriber.getLocalSnapshotStore();
        assertThat(snapshotStore).isNotNull();
        assertThat(snapshotStore.load(groupId, flowId)).contains("/local/it/flow");

        // 4. Fail-Safe 与防误清空真实推送验证：推送非法 JSON、畸形 SystemRule(cpu=2.5) 与空数组 []，保留 Last-Known-Good
        long failBefore = activeSubscriber.getFailSafeCount();
        assertThat(cleanupConfigService.publishConfig(flowId, groupId, "{malformed-json", "json")).isTrue();
        assertThat(cleanupConfigService.publishConfig(systemId, groupId, "[{\"highestCpuUsage\":2.5}]", "json")).isTrue();
        waitUntil(() -> activeSubscriber.getFailSafeCount() >= failBefore + 2,
                Duration.ofSeconds(10),
                "等待真实 Nacos Fail-Safe 拦截计数更新超时");

        assertThat(FlowRuleManager.getRules()).hasSize(1);
        assertThat(SystemRuleManager.getRules()).hasSize(1);
        String resolvedPwd = nacosProps.resolvePassword(environment);
        if (StringUtils.hasText(resolvedPwd) && activeSubscriber.getLastFailSafeError() != null) {
            assertThat(activeSubscriber.getLastFailSafeError()).doesNotContain(resolvedPwd);
        }

        long failBeforeEmpty = activeSubscriber.getFailSafeCount();
        assertThat(cleanupConfigService.publishConfig(flowId, groupId, "[]", "json")).isTrue();
        waitUntil(() -> activeSubscriber.getFailSafeCount() >= failBeforeEmpty + 1,
                Duration.ofSeconds(10),
                "等待真实 Nacos 空报文防误清空拦截超时");
        assertThat(FlowRuleManager.getRules()).hasSize(1);

        // 5. 模拟冷启动 Nacos 不可达：依托本地 Failover 快照回放 Last-Known-Good
        SentinelNacosRuleSubscriber.RuleListConverter<FlowRule> coldConverter =
                new SentinelNacosRuleSubscriber.RuleListConverter<>(objectMapper, new TypeReference<>() {}, "FlowRule");
        ManagedNacosRuleDataSource<List<FlowRule>> coldDs = new ManagedNacosRuleDataSource<>(
                null, Runnable::run, groupId, flowId, "FlowRule", Duration.ofSeconds(1), coldConverter, snapshotStore);
        assertThat(coldDs.getSubscriptionStatus().usingLocalSnapshot()).isTrue();
        assertThat(coldDs.getSubscriptionStatus().activeRuleCount()).isEqualTo(1);
        coldDs.close();

        // 6. 验证 Sentinel Dashboard 指令双向回写 Nacos（ModifyRulesCommandHandler + ModifyParamFlowRulesCommandHandler）
        String updatedFlowRuleJson = "[{\"resource\":\"/local/it/flow-from-dashboard\",\"grade\":1,\"count\":99.0,\"limitApp\":\"default\"}]";
        CommandRequest flowSetReq = new CommandRequest()
                .addParam("type", "flow")
                .addParam("data", URLEncoder.encode(updatedFlowRuleJson, StandardCharsets.UTF_8));
        CommandResponse<String> flowWriteResp = new ModifyRulesCommandHandler().handle(flowSetReq);
        assertThat(flowWriteResp.isSuccess()).isTrue();
        assertThat(flowWriteResp.getResult()).isEqualTo("success");

        // Nacos 2.x 服务端落盘存在毫秒级读写可见延迟，轮询等待远端真实生效
        java.util.concurrent.atomic.AtomicReference<String> persistedFlowRef = new java.util.concurrent.atomic.AtomicReference<>();
        waitUntil(() -> {
            try {
                String content = cleanupConfigService.getConfig(flowId, groupId, 5000L);
                persistedFlowRef.set(content);
                return content != null && content.contains("/local/it/flow-from-dashboard");
            } catch (Exception ex) {
                return false;
            }
        }, Duration.ofSeconds(8), "等待 Dashboard 回写 FlowRule 在 Nacos 持久化可见超时，实际内容=" + persistedFlowRef.get());
        assertThat(persistedFlowRef.get()).contains("/local/it/flow-from-dashboard").contains("99.0");

        String updatedParamRuleJson = "[{\"resource\":\"local-it-hot-dashboard\",\"grade\":1,\"paramIdx\":0,\"count\":66.0,\"durationInSec\":1}]";
        CommandRequest paramSetReq = new CommandRequest()
                .addParam("data", URLEncoder.encode(updatedParamRuleJson, StandardCharsets.UTF_8));
        CommandResponse<String> paramWriteResp = new ModifyParamFlowRulesCommandHandler().handle(paramSetReq);
        assertThat(paramWriteResp.isSuccess()).isTrue();
        assertThat(paramWriteResp.getResult()).isEqualTo("success");

        java.util.concurrent.atomic.AtomicReference<String> persistedParamRef = new java.util.concurrent.atomic.AtomicReference<>();
        waitUntil(() -> {
            try {
                String content = cleanupConfigService.getConfig(paramFlowId, groupId, 5000L);
                persistedParamRef.set(content);
                return content != null && content.contains("local-it-hot-dashboard");
            } catch (Exception ex) {
                return false;
            }
        }, Duration.ofSeconds(8), "等待 Dashboard 回写 ParamFlowRule 在 Nacos 持久化可见超时，实际内容=" + persistedParamRef.get());
        assertThat(persistedParamRef.get()).contains("local-it-hot-dashboard").contains("66.0");

        // 7. 若本地启动了临时 Sentinel Dashboard，顺带验证 Dashboard HTTP 服务连通性
        String dashboardAddr = environment.getProperty("spring.cloud.sentinel.transport.dashboard");
        if (StringUtils.hasText(dashboardAddr) && !dashboardAddr.contains("YOUR_")) {
            String normalizedUrl = dashboardAddr.startsWith("http") ? dashboardAddr : "http://" + dashboardAddr;
            HttpURLConnection conn = (HttpURLConnection) URI.create(normalizedUrl + "/").toURL().openConnection();
            conn.setConnectTimeout(3000);
            conn.setReadTimeout(3000);
            int code = conn.getResponseCode();
            conn.disconnect();
            assertThat(code).isBetween(200, 405);
        }
    }

    private AtengSentinelNacosRuleProperties buildLocalNacosProperties() {
        AtengSentinelNacosRuleProperties props = new AtengSentinelNacosRuleProperties();
        String explicitServer = environment.getProperty("ateng.cloud.sentinel.nacos-rules.server-addr");
        if (StringUtils.hasText(explicitServer)) {
            props.setServerAddr(explicitServer);
        }
        String explicitNs = environment.getProperty("ateng.cloud.sentinel.nacos-rules.namespace");
        if (StringUtils.hasText(explicitNs)) {
            props.setNamespace(explicitNs);
        }
        String explicitUser = environment.getProperty("ateng.cloud.sentinel.nacos-rules.username");
        if (StringUtils.hasText(explicitUser)) {
            props.setUsername(explicitUser);
        }
        String explicitPwd = environment.getProperty("ateng.cloud.sentinel.nacos-rules.password");
        if (StringUtils.hasText(explicitPwd)) {
            props.setPassword(explicitPwd);
        }
        return props;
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
}
