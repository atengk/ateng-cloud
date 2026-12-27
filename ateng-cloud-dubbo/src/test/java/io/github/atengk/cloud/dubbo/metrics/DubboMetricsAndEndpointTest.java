package io.github.atengk.cloud.dubbo.metrics;

import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.cloud.dubbo.actuator.DubboServicesEndpoint;
import io.github.atengk.cloud.dubbo.autoconfigure.AtengDubboActuatorAutoConfiguration;
import io.github.atengk.cloud.dubbo.autoconfigure.AtengDubboAutoConfiguration;
import io.github.atengk.cloud.dubbo.autoconfigure.AtengDubboPropertiesSyncConfiguration;
import io.github.atengk.cloud.dubbo.handler.DubboBusinessExceptionHandler;
import io.github.atengk.cloud.dubbo.handler.DubboOverloadExceptionHandler;
import io.github.atengk.cloud.dubbo.handler.DubboValidationExceptionHandler;
import io.github.atengk.cloud.dubbo.overload.DubboOverloadListener;
import io.github.atengk.cloud.dubbo.properties.AtengDubboProperties;
import io.github.atengk.cloud.dubbo.support.DubboNacosCoexistenceDiagnostics;
import io.github.atengk.cloud.dubbo.support.DubboPropertiesHolder;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import jakarta.validation.ConstraintViolationException;
import org.apache.dubbo.remoting.http12.HttpHeaders;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.mock.env.MockEnvironment;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

/**
 * Dubbo 统一指标中心 ({@link DubboMetricsManager})、Actuator 端点 ({@link DubboServicesEndpoint})
 * 与 Triple 异常处理器门控综合单元测试
 *
 * @author Ateng
 * @since 2026-12-27
 */
class DubboMetricsAndEndpointTest {

    @BeforeEach
    void setUp() {
        DubboMetricsManager.resetGlobalState();
        DubboOverloadListener.reset();
        DubboPropertiesHolder.reset();
    }

    @AfterEach
    void tearDown() {
        DubboMetricsManager.resetGlobalState();
        DubboOverloadListener.reset();
        DubboPropertiesHolder.reset();
    }

    @Test
    @DisplayName("DubboMetricsManager: 导出低基数 dubbo.rpc.calls Timer 与 6 大治理事件计数器及线程池内存快照")
    void testMetricsManagerFullCoverage() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        AtengDubboProperties props = new AtengDubboProperties();
        DubboMetricsManager manager = new DubboMetricsManager(props, registry);

        manager.recordRpcCall("provider", "io.github.atengk.DemoService", "query", "success", 42L);
        manager.recordSlowCall("provider", "io.github.atengk.DemoService", "query", "success");
        manager.recordSameTokenRejected("invalid");
        manager.recordValidationRejected("provider", "io.github.atengk.DemoService", "create");
        manager.recordContractAssertFailure("io.github.atengk.DemoService", "get", "non_200");
        manager.recordExceptionTranslated("provider", "sentinel_block");

        Timer rpcTimer = registry.find(DubboMetricsManager.METRIC_RPC_CALLS)
                .tag("side", "provider")
                .tag("outcome", "success")
                .timer();
        assertThat(rpcTimer).isNotNull();
        assertThat(rpcTimer.count()).isEqualTo(1L);

        Counter sameTokenCounter = registry.find(DubboMetricsManager.METRIC_SAME_TOKEN_REJECTED)
                .tag("reason", "invalid")
                .counter();
        assertThat(sameTokenCounter).isNotNull();
        assertThat(sameTokenCounter.count()).isEqualTo(1.0);

        assertThat(manager.getGovernanceCountersSnapshot())
                .containsEntry("slowCalls", 1L)
                .containsEntry("sameTokenRejected", 1L)
                .containsEntry("validationRejected", 1L)
                .containsEntry("contractAssertFailures", 1L)
                .containsEntry("exceptionTranslated", 1L);

        ThreadPoolExecutor exec = new ThreadPoolExecutor(2, 4, 30, TimeUnit.SECONDS, new ArrayBlockingQueue<>(10));
        try {
            manager.registerCustomExecutor(registry, "endpoint-pool", exec);
            assertThat(manager.getThreadPoolsSnapshot())
                    .anySatisfy(item -> {
                        assertThat(item.get("pool")).isEqualTo("endpoint-pool");
                        assertThat(item.get("max")).isEqualTo(4);
                    });
        } finally {
            exec.shutdown();
        }
    }

    @Test
    @DisplayName("DubboServicesEndpoint: 条件装配生效且输出只读全景诊断且 100% 脱敏注册中心密码")
    void testDubboServicesEndpointAndZeroSecretExposure() {
        MockEnvironment env = new MockEnvironment()
                .withProperty("spring.application.name", "demo-app")
                .withProperty("dubbo.registry.address", "nacos://admin:TopSecretPass@127.0.0.1:8848?namespace=dev&password=leak");
        AtengDubboProperties props = new AtengDubboProperties();
        DubboMetricsManager manager = new DubboMetricsManager(props);
        DubboNacosCoexistenceDiagnostics diagnostics = new DubboNacosCoexistenceDiagnostics(props, env, null, null);

        DubboServicesEndpoint endpoint = new DubboServicesEndpoint(props, manager, diagnostics);
        Map<String, Object> view = endpoint.dubboServices();

        assertThat(view).containsKeys(
                "summary", "exportedServices", "referredServices",
                "threadPools", "serializeSecurity", "nacosCoexistence", "governanceCounters");
        assertThat(view.toString()).doesNotContain("TopSecretPass").doesNotContain("leak");

        // 通过 ApplicationContextRunner 验证 @ConditionalOnAvailableEndpoint 装配
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(
                        AtengDubboPropertiesSyncConfiguration.class,
                        AtengDubboAutoConfiguration.class,
                        AtengDubboActuatorAutoConfiguration.class
                ))
                .withPropertyValues("management.endpoints.web.exposure.include=dubboServices")
                .run(context -> {
                    assertThat(context).hasSingleBean(DubboServicesEndpoint.class);
                    assertThat(context.getBean(DubboServicesEndpoint.class).dubboServices()).containsKey("summary");
                });
    }

    @Test
    @DisplayName("Triple 3 个 ExceptionHandler 严格受 ateng.cloud.dubbo.enabled 总开关与各子开关门控，关闭时退让返回 false/null")
    void testTripleHandlersRespectGlobalAndFeatureToggles() {
        DubboBusinessExceptionHandler bizHandler = new DubboBusinessExceptionHandler();
        DubboOverloadExceptionHandler overloadHandler = new DubboOverloadExceptionHandler();
        DubboValidationExceptionHandler validationHandler = new DubboValidationExceptionHandler();
        HttpHeaders headers = mock(HttpHeaders.class);

        // 1. 总开关关闭 -> 三者全部退让返回 false / null
        DubboPropertiesHolder.setDisabled();
        assertThat(bizHandler.resolveGrpcStatus(new BusinessException(400, "err"), headers, null, null)).isFalse();
        assertThat(bizHandler.handleGrpc(new BusinessException(400, "err"), null, null)).isNull();
        assertThat(overloadHandler.resolveGrpcStatus(new RejectedExecutionException("full"), headers, null, null)).isFalse();
        assertThat(overloadHandler.handleGrpc(new RejectedExecutionException("full"), null, null)).isNull();
        assertThat(validationHandler.resolveGrpcStatus(new ConstraintViolationException(Set.of()), headers, null, null)).isFalse();
        assertThat(validationHandler.handleGrpc(new ConstraintViolationException(Set.of()), null, null)).isNull();

        // 2. 总开关开启但子开关单独关闭
        AtengDubboProperties subDisabled = new AtengDubboProperties();
        subDisabled.getOverload().setEnabled(false);
        subDisabled.getValidation().setEnabled(false);
        DubboPropertiesHolder.set(subDisabled);

        assertThat(bizHandler.resolveGrpcStatus(new BusinessException(400, "err"), headers, null, null)).isTrue();
        assertThat(overloadHandler.resolveGrpcStatus(new RejectedExecutionException("full"), headers, null, null)).isFalse();
        assertThat(validationHandler.resolveGrpcStatus(new ConstraintViolationException(Set.of()), headers, null, null)).isFalse();
    }
}
