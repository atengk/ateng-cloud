package io.github.atengk.cloud.sentinel.datasource;

import com.alibaba.csp.sentinel.command.handler.ModifyParamFlowRulesCommandHandler;
import com.alibaba.csp.sentinel.slots.block.RuleConstant;
import com.alibaba.csp.sentinel.slots.block.authority.AuthorityRule;
import com.alibaba.csp.sentinel.slots.block.degrade.DegradeRule;
import com.alibaba.csp.sentinel.slots.block.flow.FlowRule;
import com.alibaba.csp.sentinel.slots.block.flow.FlowRuleManager;
import com.alibaba.csp.sentinel.slots.block.flow.param.ParamFlowItem;
import com.alibaba.csp.sentinel.slots.block.flow.param.ParamFlowRule;
import com.alibaba.csp.sentinel.slots.system.SystemRule;
import com.alibaba.csp.sentinel.transport.util.WritableDataSourceRegistry;
import com.alibaba.nacos.api.config.ConfigService;
import com.alibaba.nacos.api.config.listener.Listener;
import com.alibaba.nacos.api.exception.NacosException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;

import java.nio.file.Path;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 受管 Nacos 规则引擎全链路单元测试（覆盖 5 规则全量校验、防误清空、本地快照、Anti-Echo 与 Dashboard 回写）
 *
 * @author Ateng
 * @since 2026-12-27
 */
class ManagedNacosRuleEngineTest {

    @TempDir
    Path tempDir;

    @AfterEach
    void tearDown() {
        FlowRuleManager.loadRules(Collections.emptyList());
        WritableDataSourceRegistry.registerFlowDataSource(null);
        WritableDataSourceRegistry.registerDegradeDataSource(null);
        WritableDataSourceRegistry.registerSystemDataSource(null);
        WritableDataSourceRegistry.registerAuthorityDataSource(null);
        ModifyParamFlowRulesCommandHandler.setWritableDataSource(null);
    }

    @Test
    @DisplayName("SentinelRuleValidator 封堵 SystemRule 全量瘫痪缺陷与其余 4 类规则语义越界")
    void shouldValidateAllFiveRuleTypesStrictly() {
        // 1. SystemRule 全未设置(-1) 与 highestCpuUsage > 1.0 必须被拦截（封堵 Sentinel 1.8.8 SystemRuleManager Bug）
        SystemRule emptySys = new SystemRule();
        assertThatThrownBy(() -> SentinelRuleValidator.validate(List.of(emptySys), "SystemRule"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("at least one SystemRule threshold");

        SystemRule badCpu = new SystemRule();
        badCpu.setHighestCpuUsage(1.5d);
        assertThatThrownBy(() -> SentinelRuleValidator.validate(List.of(badCpu), "SystemRule"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("highestCpuUsage");

        SystemRule badNegLoad = new SystemRule();
        badNegLoad.setHighestSystemLoad(-5.0d);
        assertThatThrownBy(() -> SentinelRuleValidator.validate(List.of(badNegLoad), "SystemRule"))
                .isInstanceOf(IllegalArgumentException.class);

        // 2. FlowRule RELATE 缺 refResource / WARM_UP 缺 warmUpPeriodSec / RATE_LIMITER 缺 maxQueueingTimeMs
        FlowRule badRelate = new FlowRule("/api/a").setStrategy(RuleConstant.STRATEGY_RELATE).setCount(10);
        assertThatThrownBy(() -> SentinelRuleValidator.validate(List.of(badRelate), "FlowRule"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("refResource");

        FlowRule badWarmUp = new FlowRule("/api/a").setControlBehavior(RuleConstant.CONTROL_BEHAVIOR_WARM_UP)
                .setWarmUpPeriodSec(0).setCount(10);
        assertThatThrownBy(() -> SentinelRuleValidator.validate(List.of(badWarmUp), "FlowRule"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("warmUpPeriodSec");

        FlowRule badRateLimiter = new FlowRule("/api/a").setControlBehavior(RuleConstant.CONTROL_BEHAVIOR_RATE_LIMITER)
                .setMaxQueueingTimeMs(0).setCount(10);
        assertThatThrownBy(() -> SentinelRuleValidator.validate(List.of(badRateLimiter), "FlowRule"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("maxQueueingTimeMs");

        // 3. DegradeRule timeWindow=0 / exceptionRatio > 1.0 / slowRatioThreshold > 1.0
        DegradeRule badWindow = new DegradeRule("/api/b").setGrade(RuleConstant.DEGRADE_GRADE_EXCEPTION_COUNT)
                .setCount(5).setTimeWindow(0);
        assertThatThrownBy(() -> SentinelRuleValidator.validate(List.of(badWindow), "DegradeRule"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("timeWindow");

        DegradeRule badRatio = new DegradeRule("/api/b").setGrade(RuleConstant.DEGRADE_GRADE_EXCEPTION_RATIO)
                .setCount(1.2d).setTimeWindow(10);
        assertThatThrownBy(() -> SentinelRuleValidator.validate(List.of(badRatio), "DegradeRule"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("exception ratio");

        DegradeRule badSlowRatio = new DegradeRule("/api/b").setGrade(RuleConstant.DEGRADE_GRADE_RT)
                .setCount(200).setSlowRatioThreshold(1.5d).setTimeWindow(10);
        assertThatThrownBy(() -> SentinelRuleValidator.validate(List.of(badSlowRatio), "DegradeRule"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("slowRatioThreshold");

        // 4. ParamFlowRule paramIdx < 0 / 非法 item
        ParamFlowRule badParamIdx = new ParamFlowRule("hot").setParamIdx(-1).setCount(5);
        assertThatThrownBy(() -> SentinelRuleValidator.validate(List.of(badParamIdx), "ParamFlowRule"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("paramIdx");

        ParamFlowRule badItem = new ParamFlowRule("hot").setParamIdx(0).setCount(5);
        ParamFlowItem invalidItem = new ParamFlowItem().setObject("v1").setCount(-1);
        badItem.setParamFlowItemList(List.of(invalidItem));
        assertThatThrownBy(() -> SentinelRuleValidator.validate(List.of(badItem), "ParamFlowRule"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("paramFlowItemList");

        // 5. AuthorityRule 空 limitApp 与非法 strategy
        AuthorityRule badAuth = new AuthorityRule();
        badAuth.setResource("/admin");
        badAuth.setLimitApp("   ");
        badAuth.setStrategy(RuleConstant.AUTHORITY_WHITE);
        assertThatThrownBy(() -> SentinelRuleValidator.validate(List.of(badAuth), "AuthorityRule"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("limitApp");

        badAuth.setLimitApp("app-a");
        badAuth.setStrategy(9);
        assertThatThrownBy(() -> SentinelRuleValidator.validate(List.of(badAuth), "AuthorityRule"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("strategy");
    }

    @Test
    @DisplayName("ManagedNacosRuleDataSource 支持本地快照原子落盘/冷启动回放、空推送守卫与 SHA-256 Anti-Echo")
    void shouldSupportLocalSnapshotReplayEmptyGuardAndAntiEcho() throws Exception {
        SentinelLocalSnapshotStore snapshotStore = new SentinelLocalSnapshotStore(tempDir.toString(), "demo-app");
        ObjectMapper mapper = new ObjectMapper();
        String initialJson = "[{\"resource\":\"/api/orders\",\"grade\":1,\"count\":25.0}]";

        ConfigService mockConfigService = mock(ConfigService.class);
        when(mockConfigService.getConfig("demo-app-flow.json", "SENTINEL_GROUP", 3000L))
                .thenReturn(initialJson);

        AtomicInteger failSafeHits = new AtomicInteger(0);
        SentinelNacosRuleSubscriber.RuleListConverter<FlowRule> converter =
                new SentinelNacosRuleSubscriber.RuleListConverter<>(
                        mapper, new TypeReference<>() {}, "FlowRule",
                        (r, d) -> failSafeHits.incrementAndGet(), false);

        ManagedNacosRuleDataSource<List<FlowRule>> ds = new ManagedNacosRuleDataSource<>(
                mockConfigService, Runnable::run, "SENTINEL_GROUP", "demo-app-flow.json",
                "FlowRule", Duration.ofSeconds(3), converter, snapshotStore);
        FlowRuleManager.register2Property(ds.getProperty());

        ArgumentCaptor<Listener> listenerCaptor = ArgumentCaptor.forClass(Listener.class);
        verify(mockConfigService).addListener(eq("demo-app-flow.json"), eq("SENTINEL_GROUP"), listenerCaptor.capture());

        // 1. 初始加载成功、状态健康且已原子落盘本地快照
        assertThat(FlowRuleManager.getRules()).hasSize(1);
        assertThat(ds.getSubscriptionStatus().healthy()).isTrue();
        assertThat(ds.getSubscriptionStatus().usingLocalSnapshot()).isFalse();
        assertThat(snapshotStore.load("SENTINEL_GROUP", "demo-app-flow.json")).isEqualTo(initialJson);

        // 2. 推送空报文 "[]" 被 allowEmptyRules=false 拦截，保留 Last-Known-Good 且不杀线程
        listenerCaptor.getValue().receiveConfigInfo("[]");
        assertThat(FlowRuleManager.getRules()).hasSize(1);
        assertThat(failSafeHits.get()).isEqualTo(1);
        assertThat(ds.getSubscriptionStatus().healthy()).isFalse();

        // 3. 再次推送相同有效报文 -> SHA-256 Anti-Echo 短路恢复健康
        listenerCaptor.getValue().receiveConfigInfo(initialJson);
        assertThat(ds.getSubscriptionStatus().healthy()).isTrue();

        ds.close();
        verify(mockConfigService).removeListener(eq("demo-app-flow.json"), eq("SENTINEL_GROUP"), eq(listenerCaptor.getValue()));

        // 4. 模拟冷启动时 Nacos 不可达抛异常 -> 自动从本地磁盘快照回放 Last-Known-Good 规则
        FlowRuleManager.loadRules(Collections.emptyList());
        ConfigService failingConfigService = mock(ConfigService.class);
        when(failingConfigService.getConfig(anyString(), anyString(), anyLong()))
                .thenThrow(new NacosException(500, "connect failed password=rawSecret999"));

        SentinelNacosRuleSubscriber.RuleListConverter<FlowRule> coldConverter =
                new SentinelNacosRuleSubscriber.RuleListConverter<>(mapper, new TypeReference<>() {}, "FlowRule", null, false);
        ManagedNacosRuleDataSource<List<FlowRule>> coldDs = new ManagedNacosRuleDataSource<>(
                failingConfigService, Runnable::run, "SENTINEL_GROUP", "demo-app-flow.json",
                "FlowRule", Duration.ofSeconds(3), coldConverter, snapshotStore);
        FlowRuleManager.register2Property(coldDs.getProperty());

        assertThat(FlowRuleManager.getRules()).hasSize(1);
        assertThat(FlowRuleManager.getRules().get(0).getResource()).isEqualTo("/api/orders");
        assertThat(coldDs.getSubscriptionStatus().usingLocalSnapshot()).isTrue();
        assertThat(coldDs.getSubscriptionStatus().lastError()).doesNotContain("rawSecret999");
        coldDs.close();
    }

    @Test
    @DisplayName("NacosWritableRuleDataSource 回写前校验语义与空守卫，成功后发布 JSON 并联动 Anti-Echo")
    void shouldValidateAndPublishWritableRulesToNacos() throws Exception {
        ConfigService mockConfigService = mock(ConfigService.class);
        when(mockConfigService.publishConfig(eq("app-flow.json"), eq("SENTINEL_GROUP"), anyString(), eq("json")))
                .thenReturn(true);

        NacosWritableRuleDataSource<FlowRule> writable = new NacosWritableRuleDataSource<>(
                mockConfigService, "SENTINEL_GROUP", "app-flow.json", "FlowRule",
                new ObjectMapper(), false, null);

        // 1. 拒绝空列表回写清空（allowEmptyRules=false）
        assertThatThrownBy(() -> writable.write(Collections.emptyList()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("empty");

        // 2. 拒绝非法语义规则回写
        FlowRule invalid = new FlowRule("/api/bad").setCount(-5);
        assertThatThrownBy(() -> writable.write(List.of(invalid)))
                .isInstanceOf(IllegalArgumentException.class);

        // 3. 合法规则回写成功
        FlowRule valid = new FlowRule("/api/orders").setGrade(RuleConstant.FLOW_GRADE_QPS).setCount(30);
        writable.write(List.of(valid));
        verify(mockConfigService, times(1))
                .publishConfig(eq("app-flow.json"), eq("SENTINEL_GROUP"), anyString(), eq("json"));

        // 4. 初始远端为空 -> Dashboard 首次回写非空规则 -> Anti-Echo 跳过回推 -> 后续空报文 "[]" 仍受 allowEmptyRules=false 保护
        ConfigService initiallyEmptyCs = mock(ConfigService.class);
        when(initiallyEmptyCs.getConfig("empty-flow.json", "SENTINEL_GROUP", 3000L)).thenReturn("");
        when(initiallyEmptyCs.publishConfig(eq("empty-flow.json"), eq("SENTINEL_GROUP"), anyString(), eq("json")))
                .thenReturn(true);
        AtomicInteger emptyGuardHits = new AtomicInteger(0);
        SentinelNacosRuleSubscriber.RuleListConverter<FlowRule> guardedConverter =
                new SentinelNacosRuleSubscriber.RuleListConverter<>(
                        new ObjectMapper(), new TypeReference<>() {}, "FlowRule",
                        (r, d) -> emptyGuardHits.incrementAndGet(), false);
        ManagedNacosRuleDataSource<List<FlowRule>> emptyStartDs = new ManagedNacosRuleDataSource<>(
                initiallyEmptyCs, Runnable::run, "SENTINEL_GROUP", "empty-flow.json",
                "FlowRule", Duration.ofSeconds(3), guardedConverter, null);
        ArgumentCaptor<Listener> emptyListenerCaptor = ArgumentCaptor.forClass(Listener.class);
        verify(initiallyEmptyCs).addListener(eq("empty-flow.json"), eq("SENTINEL_GROUP"), emptyListenerCaptor.capture());

        NacosWritableRuleDataSource<FlowRule> pairedWritable = new NacosWritableRuleDataSource<>(
                initiallyEmptyCs, "SENTINEL_GROUP", "empty-flow.json", "FlowRule",
                new ObjectMapper(), false, emptyStartDs);
        pairedWritable.write(List.of(valid));

        // 后续误推空数组 "[]" 必须被防误清空守卫拦截
        emptyListenerCaptor.getValue().receiveConfigInfo("[]");
        assertThat(emptyGuardHits.get()).isEqualTo(1);
        emptyStartDs.close();
    }
}
