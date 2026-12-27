package io.github.atengk.cloud.sample.sentinel;

import com.alibaba.cloud.sentinel.endpoint.SentinelHealthIndicator;
import com.alibaba.csp.sentinel.adapter.spring.webmvc_v6x.SentinelWebInterceptor;
import com.alibaba.csp.sentinel.slots.block.RuleConstant;
import com.alibaba.csp.sentinel.slots.block.degrade.DegradeRule;
import com.alibaba.csp.sentinel.slots.block.degrade.DegradeRuleManager;
import com.alibaba.csp.sentinel.slots.block.flow.FlowRule;
import com.alibaba.csp.sentinel.slots.block.flow.FlowRuleManager;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.atengk.cloud.sentinel.code.SentinelResultCode;
import io.github.atengk.cloud.sentinel.endpoint.SentinelBlockCounter;
import io.github.atengk.cloud.sentinel.event.SentinelCircuitBreakerObserver;
import io.github.atengk.cloud.sentinel.health.AtengSentinelHealthIndicator;
import io.github.atengk.cloud.sentinel.interceptor.AtengSentinelWebInterceptor;
import io.github.atengk.cloud.sentinel.metrics.SentinelMetricsManager;
import io.micrometer.core.instrument.MeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Sentinel 工业级加固与全场景增强端到端集成测试（离线自洽）
 *
 * @author Ateng
 * @since 2026-12-27
 */
@SpringBootTest(classes = SampleSentinelApplication.class)
@AutoConfigureMockMvc
class SentinelHardeningEndToEndTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private SentinelWebInterceptor sentinelWebInterceptor;

    @Autowired
    private SentinelHealthIndicator sentinelHealthIndicator;

    @Autowired
    private SentinelBlockCounter blockCounter;

    @Autowired
    private SentinelCircuitBreakerObserver circuitBreakerObserver;

    @Autowired
    private SentinelMetricsManager metricsManager;

    @Autowired
    private ObjectProvider<MeterRegistry> meterRegistryProvider;

    @AfterEach
    void tearDown() {
        FlowRuleManager.loadRules(Collections.emptyList());
        DegradeRuleManager.loadRules(Collections.emptyList());
        blockCounter.reset();
        circuitBreakerObserver.reset();
    }

    @Test
    @DisplayName("验证拦截器自动升级为 AtengSentinelWebInterceptor，且 /actuator/health 接入纯内存无阻塞探针")
    void shouldUpgradeWebInterceptorAndExposeNonBlockingHealthIndicator() throws Exception {
        assertThat(sentinelWebInterceptor).isInstanceOf(AtengSentinelWebInterceptor.class);
        assertThat(sentinelHealthIndicator).isInstanceOf(AtengSentinelHealthIndicator.class);

        MvcResult healthResult = mockMvc.perform(get("/actuator/health"))
                .andExpect(status().isOk())
                .andReturn();
        JsonNode root = objectMapper.readTree(healthResult.getResponse().getContentAsString());
        assertThat(root.get("status").asText()).isEqualTo("UP");
        JsonNode sentinelHealth = root.path("components").path("sentinel");
        assertThat(sentinelHealth.path("status").asText()).isEqualTo("UP");
        assertThat(sentinelHealth.path("details").path("nonBlocking").asBoolean()).isTrue();
        assertThat(sentinelHealth.path("details").path("degraded").asBoolean()).isFalse();
        assertThat(sentinelHealth.path("details").path("sentinelSwitchOn").asBoolean()).isTrue();
    }

    @Test
    @DisplayName("编程式同步/异步门面与 @SentinelResource 对称豁免普通 BusinessException 不误熔断")
    void shouldProtectProgrammaticAndAspectWithSymmetricBusinessExemption() throws Exception {
        // 1. 编程式同步流控：被阻断转 429 + 4201
        FlowRuleManager.loadRules(List.of(
                new FlowRule("sample-programmatic-sync").setGrade(RuleConstant.FLOW_GRADE_QPS).setCount(0)));
        MvcResult blockedSync = mockMvc.perform(get("/sample/cloud/sentinel/governance/programmatic/sync"))
                .andExpect(status().isTooManyRequests())
                .andReturn();
        JsonNode blockedSyncJson = objectMapper.readTree(blockedSync.getResponse().getContentAsString());
        assertThat(blockedSyncJson.get("code").asInt()).isEqualTo(SentinelResultCode.FLOW_LIMIT.getCode());

        // 2. 编程式异步正常返回
        FlowRuleManager.loadRules(Collections.emptyList());
        MvcResult asyncOk = mockMvc.perform(get("/sample/cloud/sentinel/governance/programmatic/async"))
                .andExpect(status().isOk())
                .andReturn();
        assertThat(objectMapper.readTree(asyncOk.getResponse().getContentAsString()).get("data").asText())
                .isEqualTo("programmatic-async-ok");

        // 3. @SentinelResource 连续抛出普通 BusinessException 豁免不走 fallback 且绝不触发 DegradeRule
        DegradeRule aspectDegrade = new DegradeRule("sample-aspect-biz-exempt")
                .setGrade(RuleConstant.DEGRADE_GRADE_EXCEPTION_COUNT)
                .setCount(0)
                .setMinRequestAmount(1)
                .setStatIntervalMs(60_000)
                .setTimeWindow(10);
        DegradeRuleManager.loadRules(List.of(aspectDegrade));

        for (int i = 0; i < 3; i++) {
            MvcResult bizErr = mockMvc.perform(get("/sample/cloud/sentinel/governance/aspect/business-error")
                            .param("bizError", "true"))
                    .andExpect(status().isOk())
                    .andReturn();
            JsonNode bizJson = objectMapper.readTree(bizErr.getResponse().getContentAsString(StandardCharsets.UTF_8));
            assertThat(bizJson.get("code").asInt()).isEqualTo(10002);
            assertThat(bizJson.get("msg").asText()).contains("优惠券已过期");
        }
        // 确认未熔断
        MvcResult healthyRes = mockMvc.perform(get("/sample/cloud/sentinel/governance/aspect/business-error"))
                .andExpect(status().isOk())
                .andReturn();
        assertThat(objectMapper.readTree(healthyRes.getResponse().getContentAsString()).get("data").asText())
                .isEqualTo("aspect-ok");

        // 系统异常触发熔断并进入 fallback + 熔断器状态跃迁被 Observer 捕获
        mockMvc.perform(get("/sample/cloud/sentinel/governance/aspect/business-error")
                        .param("sysError", "true"))
                .andExpect(status().isOk());
        MvcResult degradedRes = mockMvc.perform(get("/sample/cloud/sentinel/governance/aspect/business-error"))
                .andExpect(status().isOk())
                .andReturn();
        assertThat(objectMapper.readTree(degradedRes.getResponse().getContentAsString()).get("data").asText())
                .isEqualTo("aspect-fallback:DegradeException");
        assertThat(circuitBreakerObserver.getOpenCount()).isGreaterThanOrEqualTo(1);
    }

    @Test
    @DisplayName("验证 HTTP 客户端路径归一化、遥测接口与全景端点增强维度")
    void shouldExposeHttpClientNormalizationTelemetryAndEnrichedPanorama() throws Exception {
        MvcResult previewRes = mockMvc.perform(get("/sample/cloud/sentinel/governance/http-client/preview/987654"))
                .andExpect(status().isOk())
                .andReturn();
        assertThat(objectMapper.readTree(previewRes.getResponse().getContentAsString()).get("data").asText())
                .isEqualTo("GET:http://order-service/api/orders/{id}");

        MvcResult telemetryRes = mockMvc.perform(get("/sample/cloud/sentinel/governance/telemetry"))
                .andExpect(status().isOk())
                .andReturn();
        JsonNode telemetryData = objectMapper.readTree(telemetryRes.getResponse().getContentAsString()).path("data");
        assertThat(telemetryData.path("telemetryCounters").path("passTotal").asLong()).isGreaterThan(0L);
        assertThat(metricsManager.getPassTotal()).isGreaterThan(0L);

        MvcResult panoramaRes = mockMvc.perform(get("/actuator/sentinel-panorama"))
                .andExpect(status().isOk())
                .andReturn();
        JsonNode panorama = objectMapper.readTree(panoramaRes.getResponse().getContentAsString());
        assertThat(panorama.path("sentinelSwitchOn").asBoolean()).isTrue();
        assertThat(panorama.path("capacity").path("maxResourceCount").asInt()).isEqualTo(6000);
        assertThat(panorama.path("capacity").path("maxContextCount").asInt()).isEqualTo(2000);
        assertThat(panorama.path("traceConfig").path("traceBusinessException").asBoolean()).isFalse();
        assertThat(panorama.path("traceConfig").path("aspectEnabled").asBoolean()).isTrue();
        assertThat(panorama.path("traceConfig").path("feignEnabled").asBoolean()).isTrue();
        assertThat(panorama.path("webMvcConfig").path("blockHandler").path("codeMode").asText()).isEqualTo("SENTINEL_CODE");

        // 验证 Micrometer 低基数指标真实写入 MeterRegistry
        MeterRegistry registry = meterRegistryProvider.getIfAvailable();
        if (registry != null) {
            assertThat(metricsManager.isMicrometerBound()).isTrue();
            assertThat(registry.find("ateng.sentinel.capacity.resources").gauge()).isNotNull();
            assertThat(registry.find("ateng.sentinel.requests.total").counters()).isNotEmpty();
        }
    }

    @Test
    @DisplayName("真实 RestClient 经 AtengSentinelHttpRequestInterceptor 限流阻断，以及 Seata 活跃事务拦截柔性降级")
    void shouldProtectRealRestClientAndGuardSeataSoftFallback() throws Exception {
        // 1. 真实 RestClient 放行调用
        MvcResult okCall = mockMvc.perform(get("/sample/cloud/sentinel/governance/http-client/call/7788"))
                .andExpect(status().isOk())
                .andReturn();
        assertThat(objectMapper.readTree(okCall.getResponse().getContentAsString(StandardCharsets.UTF_8))
                .get("data").asText()).contains("/api/orders/7788");

        // 2. 加载归一化出站流控规则后，真实 RestClient 被阻断转 429 + 4201
        FlowRuleManager.loadRules(List.of(
                new FlowRule("GET:http://order-service/api/orders/{id}")
                        .setGrade(RuleConstant.FLOW_GRADE_QPS)
                        .setCount(0)));
        MvcResult blockedCall = mockMvc.perform(get("/sample/cloud/sentinel/governance/http-client/call/9900"))
                .andExpect(status().isTooManyRequests())
                .andReturn();
        assertThat(objectMapper.readTree(blockedCall.getResponse().getContentAsString(StandardCharsets.UTF_8))
                .get("code").asInt()).isEqualTo(SentinelResultCode.FLOW_LIMIT.getCode());
        FlowRuleManager.loadRules(Collections.emptyList());

        // 3. 无活跃 Seata XID 时，PaymentFallbackFactory#queryPaymentStatus 返回柔性保底数据
        MvcResult softOk = mockMvc.perform(get("/sample/cloud/sentinel/governance/seata-guard/demo"))
                .andExpect(status().isOk())
                .andReturn();
        assertThat(objectMapper.readTree(softOk.getResponse().getContentAsString(StandardCharsets.UTF_8))
                .path("data").path("fallback").asBoolean()).isTrue();

        // 4. 存在活跃 Seata XID 时，SeataTransactionGuard 自动拦截柔性返回并转为 503 + 4202 强制驱动全局回滚（对外脱敏不泄露内部 XID）
        MvcResult seataBlocked = mockMvc.perform(get("/sample/cloud/sentinel/governance/seata-guard/demo")
                        .param("activeXid", "192.168.1.10:8091:998877"))
                .andExpect(status().isServiceUnavailable())
                .andReturn();
        assertThat(seataBlocked.getResponse().getHeader("X-Sentinel-Block-Rule")).isEqualTo("DEGRADE");
        JsonNode seataJson = objectMapper.readTree(seataBlocked.getResponse().getContentAsString(StandardCharsets.UTF_8));
        assertThat(seataJson.get("code").asInt()).isEqualTo(SentinelResultCode.DEGRADE.getCode());
        assertThat(seataJson.get("msg").asText()).isEqualTo(SentinelResultCode.DEGRADE.getMsg());
        assertThat(seataJson.get("msg").asText()).doesNotContain("192.168.1.10");
    }
}
