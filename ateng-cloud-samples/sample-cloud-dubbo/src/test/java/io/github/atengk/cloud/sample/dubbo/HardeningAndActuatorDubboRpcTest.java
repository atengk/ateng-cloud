package io.github.atengk.cloud.sample.dubbo;

import io.github.atengk.boot.core.code.CommonResultCode;
import io.github.atengk.boot.core.constant.MessageHeaderConstants;
import io.github.atengk.boot.core.context.TenantContextHolder;
import io.github.atengk.boot.core.context.UserContextHolder;
import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.cloud.dubbo.metrics.DubboMetricsManager;
import io.github.atengk.cloud.dubbo.properties.AtengDubboProperties;
import io.github.atengk.cloud.sample.dubbo.api.UserRpcService;
import io.github.atengk.cloud.sample.dubbo.model.UserVO;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.apache.dubbo.config.annotation.DubboReference;
import org.apache.dubbo.rpc.RpcContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.util.TestSocketUtils;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Dubbo 加固特性（Optional 归一化、X-Origin-Service、入站租户防卫、全量 RPC Timer、/actuator/dubboServices）端到端测试
 *
 * @author Ateng
 * @since 2026-12-27
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
public class HardeningAndActuatorDubboRpcTest {

    @DynamicPropertySource
    static void configureProperties(DynamicPropertyRegistry registry) {
        int dubboPort = TestSocketUtils.findAvailableTcpPort();
        registry.add("dubbo.protocol.port", () -> dubboPort);
        registry.add("test.hardening.dubbo.port", () -> dubboPort);
        registry.add("dubbo.consumer.direct-url", () -> "tri://127.0.0.1:" + dubboPort);
        registry.add("ateng.cloud.dubbo.metrics.enabled", () -> "true");
        registry.add("ateng.cloud.dubbo.metrics.record-rpc-timer", () -> "true");
        registry.add("ateng.cloud.dubbo.logging.mode", () -> "ON_ERROR_OR_SLOW");
        registry.add("ateng.cloud.dubbo.context.propagate-origin-service", () -> "true");
    }

    @DubboReference(url = "tri://127.0.0.1:${test.hardening.dubbo.port}", check = false)
    private UserRpcService userRpcService;

    @Autowired
    private TestRestTemplate restTemplate;

    @Autowired(required = false)
    private MeterRegistry meterRegistry;

    @Autowired(required = false)
    private DubboMetricsManager metricsManager;

    @Autowired
    private AtengDubboProperties dubboProperties;

    @AfterEach
    void tearDown() {
        dubboProperties.getContext().setAllowInboundIgnoreTenant(null);
        UserContextHolder.clear();
        TenantContextHolder.clear();
        MDC.clear();
        RpcContext.removeClientAttachment();
    }

    @Test
    @DisplayName("Optional<T> 返回 null 自动归一化为 Optional.empty()，彻底杜绝消费端空指针")
    void testOptionalNullNormalizationEndToEnd() {
        // 注：java.util.Optional 非 Serializable，Dubbo 3 严格模式默认禁止传输 Optional.of(...)；
        // normalize-null-optional 专用于对存量 Optional 契约返回 null 时在消费端兜底归一化为 Optional.empty()
        Optional<UserVO> emptyOpt = userRpcService.findOptionalUser(0L);
        assertThat(emptyOpt).isNotNull().isEmpty();
    }

    @Test
    @DisplayName("X-Origin-Service 跨进程透传至 Provider MDC，且非法 X-Tenant-Id 在入站立即 400 Fail-Fast")
    void testOriginServicePropagationAndInvalidTenantRejection() {
        Map<String, String> ctx = userRpcService.getProviderContext();
        assertThat(ctx.get("originService")).isEqualTo("sample-cloud-dubbo");

        // 模拟携带非法路径穿越租户 ID，Provider 入口立即 400 阻断
        TenantContextHolder.setTenantId("../illegal-tenant");
        BusinessException ex = assertThrows(BusinessException.class, () -> userRpcService.getProviderContext());
        assertEquals(CommonResultCode.BAD_REQUEST.getCode(), ex.getCode());
        assertThat(ex.getMessage()).contains("X-Tenant-Id");
    }

    @Test
    @DisplayName("端到端真实采集 dubbo.rpc.calls Timer 并通过 /actuator/dubboServices 暴露真实运行期线程池与零凭据诊断")
    @SuppressWarnings("unchecked")
    void testMetricsTimerAndActuatorDubboServicesSnapshot() {
        assertEquals("pong: metrics-check", userRpcService.ping("metrics-check"));

        if (meterRegistry != null) {
            Timer rpcTimer = meterRegistry.find(DubboMetricsManager.METRIC_RPC_CALLS)
                    .tag("service", UserRpcService.class.getName())
                    .tag("method", "ping")
                    .timer();
            assertThat(rpcTimer).isNotNull();
            assertThat(rpcTimer.count()).isGreaterThanOrEqualTo(1L);
        }

        ResponseEntity<Map> resp = restTemplate.getForEntity("/actuator/dubboServices", Map.class);
        assertThat(resp.getStatusCode().is2xxSuccessful()).isTrue();
        Map<String, Object> body = resp.getBody();
        assertThat(body).isNotNull();
        assertThat(body).containsKeys(
                "summary", "exportedServices", "referredServices",
                "threadPools", "serializeSecurity", "nacosCoexistence", "governanceCounters");

        List<Map<String, Object>> pools = (List<Map<String, Object>>) body.get("threadPools");
        assertThat(pools).isNotEmpty();

        List<Map<String, Object>> exported = (List<Map<String, Object>>) body.get("exportedServices");
        assertThat(exported).isNotEmpty();
        assertThat(exported)
                .anySatisfy(item -> assertThat(String.valueOf(item.get("interfaceName"))).contains("UserRpcService"));

        if (metricsManager != null) {
            assertThat(metricsManager.getThreadPoolsSnapshot()).isNotEmpty();
        }
    }

    @Test
    @DisplayName("三态 allow-inbound-ignore-tenant 门控与 ON_ERROR_OR_SLOW 脱敏访问日志端到端验证")
    void testThreeStateIgnoreTenantAndOnErrorOrSlowAccessLog() {
        // 1. 默认态 (null) + 合法 Same-Token 验真通过 -> 允许入站 X-Ignore-Tenant=true
        dubboProperties.getContext().setAllowInboundIgnoreTenant(null);
        TenantContextHolder.setIgnoreTenant(true);
        Map<String, String> verifiedCtx = userRpcService.getProviderContext();
        assertThat(verifiedCtx.get("ignoreTenant")).isEqualTo("true");

        // 2. 强拒态 (false) -> 即使携带合法 Same-Token 也严禁跳过多租户隔离
        dubboProperties.getContext().setAllowInboundIgnoreTenant(Boolean.FALSE);
        Map<String, String> deniedCtx = userRpcService.getProviderContext();
        assertThat(deniedCtx.get("ignoreTenant")).isEqualTo("false");

        // 3. ON_ERROR_OR_SLOW 模式：正常快速调用零访问日志噪音，异常调用准确输出脱敏诊断日志
        Logger accessLogger = (Logger) LoggerFactory.getLogger("io.github.atengk.cloud.dubbo.filter.DubboAccessLogFilter");
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        accessLogger.addAppender(appender);
        try {
            assertEquals("pong: quiet-fast", userRpcService.ping("quiet-fast"));
            long fastLogs = appender.list.stream()
                    .filter(e -> e.getFormattedMessage().contains("method=ping"))
                    .count();
            assertThat(fastLogs).isZero();

            assertThrows(BusinessException.class, () -> userRpcService.throwBusinessException());
            boolean hasErrorLog = appender.list.stream()
                    .anyMatch(e -> e.getFormattedMessage().contains("[DUBBO-ACCESS]")
                            && e.getFormattedMessage().contains("method=throwBusinessException")
                            && e.getFormattedMessage().contains("outcome=error"));
            assertThat(hasErrorLog).isTrue();
        } finally {
            accessLogger.detachAppender(appender);
            appender.stop();
        }
    }
}
