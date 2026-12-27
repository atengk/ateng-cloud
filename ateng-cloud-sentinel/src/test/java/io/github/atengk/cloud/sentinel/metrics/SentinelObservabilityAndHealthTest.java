package io.github.atengk.cloud.sentinel.metrics;

import com.alibaba.csp.sentinel.Constants;
import com.alibaba.csp.sentinel.Entry;
import com.alibaba.csp.sentinel.EntryType;
import com.alibaba.csp.sentinel.SphU;
import com.alibaba.csp.sentinel.Tracer;
import com.alibaba.csp.sentinel.slots.block.BlockException;
import com.alibaba.csp.sentinel.slots.block.RuleConstant;
import com.alibaba.csp.sentinel.slots.block.degrade.DegradeRule;
import com.alibaba.csp.sentinel.slots.block.degrade.DegradeRuleManager;
import com.alibaba.csp.sentinel.slots.block.degrade.circuitbreaker.CircuitBreaker;
import com.alibaba.csp.sentinel.slots.block.flow.FlowRule;
import com.alibaba.csp.sentinel.slots.block.flow.FlowRuleManager;
import com.alibaba.csp.sentinel.transport.CommandCenter;
import io.github.atengk.cloud.sentinel.endpoint.SentinelBlockCounter;
import io.github.atengk.cloud.sentinel.endpoint.SentinelPanoramaEndpoint;
import io.github.atengk.cloud.sentinel.endpoint.SentinelPanoramaReport;
import io.github.atengk.cloud.sentinel.event.SentinelCircuitBreakerObserver;
import io.github.atengk.cloud.sentinel.event.SentinelCircuitBreakerStateChangeEvent;
import io.github.atengk.cloud.sentinel.health.AtengSentinelHealthIndicator;
import io.github.atengk.cloud.sentinel.lifecycle.AtengSentinelLifecycleManager;
import io.github.atengk.cloud.sentinel.parser.AtengRequestOriginParser;
import io.github.atengk.cloud.sentinel.properties.AtengSentinelProperties;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.Status;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.mock.web.MockHttpServletRequest;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

/**
 * Sentinel 低基数 Micrometer 指标、熔断跃迁事件、无阻塞健康探针、全景自省与优雅停机单元测试
 *
 * @author Ateng
 * @since 2026-12-27
 */
class SentinelObservabilityAndHealthTest {

    @AfterEach
    void tearDown() {
        Constants.ON = true;
        FlowRuleManager.loadRules(Collections.emptyList());
        DegradeRuleManager.loadRules(Collections.emptyList());
    }

    @Test
    @DisplayName("SentinelMetricsManager 绑定 Micrometer 上报低基数 ateng.sentinel.* 指标且严禁出现高基数 resource/origin Tag")
    void shouldExportLowCardinalityMicrometerMetricsAndCleanUpCallbacks() {
        AtengSentinelProperties props = new AtengSentinelProperties();
        AtengRequestOriginParser originParser = new AtengRequestOriginParser(props);

        StaticListableBeanFactory bf = new StaticListableBeanFactory(Map.of("originParser", originParser));
        SentinelMetricsManager metricsManager = new SentinelMetricsManager(
                bf.getBeanProvider(AtengRequestOriginParser.class), null, null);
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        metricsManager.bindRegistry(registry);

        SentinelSlotMetricsCallback callback = new SentinelSlotMetricsCallback(metricsManager, props);
        List<SentinelCircuitBreakerStateChangeEvent> cbEvents = new ArrayList<>();
        SentinelCircuitBreakerObserver cbObserver = new SentinelCircuitBreakerObserver(
                props,
                event -> {
                    if (event instanceof SentinelCircuitBreakerStateChangeEvent e) {
                        cbEvents.add(e);
                    }
                },
                metricsManager);

        try {
            // 1. 正常放行 + 流控阻断
            FlowRuleManager.loadRules(List.of(
                    new FlowRule("obs:flow").setGrade(RuleConstant.FLOW_GRADE_QPS).setCount(1)));
            try (Entry ignored = SphU.entry("obs:flow", EntryType.IN)) {
                // pass
            } catch (BlockException ignored) {
                // not expected
            }
            try (Entry ignored = SphU.entry("obs:flow", EntryType.IN)) {
                // should be blocked
            } catch (BlockException ignored) {
                // expected
            }

            // 2. 触发熔断器 CLOSED -> OPEN 状态跃迁
            DegradeRule degradeRule = new DegradeRule("obs:degrade")
                    .setGrade(RuleConstant.DEGRADE_GRADE_EXCEPTION_COUNT)
                    .setCount(0)
                    .setMinRequestAmount(1)
                    .setStatIntervalMs(60_000)
                    .setTimeWindow(10);
            DegradeRuleManager.loadRules(List.of(degradeRule));
            try (Entry entry = SphU.entry("obs:degrade", EntryType.OUT)) {
                Tracer.traceEntry(new IllegalStateException("boom"), entry);
            } catch (BlockException ignored) {
                // not expected before threshold exceeded
            }

            assertThat(metricsManager.getPassTotal()).isGreaterThanOrEqualTo(2L);
            assertThat(metricsManager.getBlockedTotal()).isGreaterThanOrEqualTo(1L);
            assertThat(metricsManager.getExceptionTotal()).isGreaterThanOrEqualTo(1L);
            assertThat(cbObserver.getOpenCount()).isGreaterThanOrEqualTo(1);
            assertThat(cbEvents).isNotEmpty();
            assertThat(cbEvents.get(0).getNewState()).isEqualTo(CircuitBreaker.State.OPEN);

            // 验证 Micrometer 指标名与低基数 Tag 契约（严禁出现 resource 或 origin Tag）
            assertThat(registry.find("ateng.sentinel.requests.total").tag("outcome", "pass").counter()).isNotNull();
            assertThat(registry.find("ateng.sentinel.blocks.total").tag("block_type", "flow").counter()).isNotNull();
            assertThat(registry.find("ateng.sentinel.capacity.resources").gauge()).isNotNull();
            assertThat(registry.find("ateng.sentinel.capacity.contexts").gauge()).isNotNull();
            assertThat(registry.find("ateng.sentinel.rules.active").tag("rule_type", "flow").gauge()).isNotNull();

            for (Meter meter : registry.getMeters()) {
                assertThat(meter.getId().getTag("resource")).isNull();
                assertThat(meter.getId().getTag("origin")).isNull();
            }
        } finally {
            callback.destroy();
            cbObserver.destroy();
        }
        assertThat(callback.isRegistered()).isFalse();
        assertThat(cbObserver.isRegistered()).isFalse();
    }

    @Test
    @DisplayName("AtengSentinelHealthIndicator 与 SentinelPanoramaEndpoint 精准识别降级保活、开关关闭与来源水位预警")
    void shouldReportNonBlockingHealthDegradedAndPanoramaDiagnostics() {
        AtengSentinelProperties props = new AtengSentinelProperties();
        props.getOriginParser().setMaxDistinctOrigins(2);
        props.getHealth().setOriginCapacityWarningRatio(0.5d);

        AtengRequestOriginParser parser = new AtengRequestOriginParser(props);
        MockHttpServletRequest req = new MockHttpServletRequest("GET", "/api/x");
        req.addHeader("X-Origin-Service", "svc-alpha");
        parser.parseOrigin(req); // 1/2 = 0.5 >= 0.5 触发来源水位预警

        SentinelBlockCounter counter = new SentinelBlockCounter(8);
        SentinelMetricsManager metricsManager = new SentinelMetricsManager();
        SentinelCircuitBreakerObserver cbObserver = new SentinelCircuitBreakerObserver(props, null, metricsManager);

        try {
            StaticListableBeanFactory bf = new StaticListableBeanFactory(Map.of(
                    "props", props,
                    "parser", parser,
                    "counter", counter,
                    "cbObserver", cbObserver,
                    "metricsManager", metricsManager
            ));

            AtengSentinelHealthIndicator indicator = new AtengSentinelHealthIndicator(
                    bf.getBeanProvider(AtengSentinelProperties.class),
                    null,
                    bf.getBeanProvider(AtengRequestOriginParser.class),
                    bf.getBeanProvider(SentinelCircuitBreakerObserver.class));

            // 1. 默认 downOnDegraded=false -> 返回 UP + degraded=true + warnings（K8s 防雪崩保活）
            Health degradedUp = indicator.health();
            assertThat(degradedUp.getStatus()).isEqualTo(Status.UP);
            assertThat(degradedUp.getDetails().get("degraded")).isEqualTo(true);
            assertThat(degradedUp.getDetails().get("nonBlocking")).isEqualTo(true);

            // 2. 开启 downOnDegraded=true -> 返回 DOWN
            props.getHealth().setDownOnDegraded(true);
            assertThat(indicator.health().getStatus()).isEqualTo(Status.DOWN);

            // 3. Panorama 端点动态计算 DEGRADED 与 DISABLED
            SentinelPanoramaEndpoint endpoint = new SentinelPanoramaEndpoint(
                    bf.getBeanProvider(AtengSentinelProperties.class),
                    null,
                    bf.getBeanProvider(SentinelBlockCounter.class),
                    new MockEnvironment().withProperty("spring.application.name", "obs-app"),
                    bf.getBeanProvider(AtengRequestOriginParser.class),
                    bf.getBeanProvider(SentinelCircuitBreakerObserver.class),
                    bf.getBeanProvider(SentinelMetricsManager.class));

            SentinelPanoramaReport degradedReport = endpoint.report();
            assertThat(degradedReport.status()).isEqualTo("DEGRADED");
            assertThat(degradedReport.capacity().trackedOriginCount()).isEqualTo(1);
            assertThat(degradedReport.warnings()).isNotEmpty();

            Constants.ON = false;
            SentinelPanoramaReport disabledReport = endpoint.report();
            assertThat(disabledReport.status()).isEqualTo("DISABLED");
            assertThat(disabledReport.sentinelSwitchOn()).isFalse();
        } finally {
            cbObserver.destroy();
        }
    }

    @Test
    @DisplayName("AtengSentinelLifecycleManager 应安全执行 CommandCenter 优雅停机并隔离停机异常")
    void shouldStopCommandCenterSafely() throws Exception {
        CommandCenter okCenter = mock(CommandCenter.class);
        assertThat(AtengSentinelLifecycleManager.stopCommandCenterSafely(okCenter)).isTrue();
        verify(okCenter).stop();

        CommandCenter failingCenter = mock(CommandCenter.class);
        doThrow(new RuntimeException("socket close error")).when(failingCenter).stop();
        assertThat(AtengSentinelLifecycleManager.stopCommandCenterSafely(failingCenter)).isFalse();
        assertThat(AtengSentinelLifecycleManager.stopCommandCenterSafely(null)).isFalse();
    }
}
