package io.github.atengk.cloud.feign.metrics;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import feign.Feign;
import feign.RequestLine;
import feign.Response;
import feign.Retryer;
import io.github.atengk.cloud.feign.actuator.FeignClientsEndpoint;
import io.github.atengk.cloud.feign.logger.AtengFeignLogger;
import io.github.atengk.cloud.feign.preheat.AtengFeignPreheatListener;
import io.github.atengk.cloud.feign.properties.AtengFeignProperties;
import io.github.atengk.cloud.feign.support.FeignTargetSupport;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManager;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManagerBuilder;
import org.apache.hc.core5.pool.PoolConcurrencyPolicy;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.http.HttpMessageConvertersAutoConfiguration;
import org.springframework.boot.autoconfigure.jackson.JacksonAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.cloud.openfeign.EnableFeignClients;
import org.springframework.cloud.openfeign.FeignAutoConfiguration;
import org.springframework.cloud.openfeign.FeignClient;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.bind.annotation.GetMapping;

import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Collections;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Feign 可观测指标、独立慢调用能力、预热明细与诊断端点单元测试
 *
 * @author Ateng
 * @since 2026-12-27
 */
@DisplayName("Feign 可观测指标、独立慢调用与诊断端点单元测试")
class FeignMetricsAndDiagnosticsTest {

    @org.junit.jupiter.api.AfterEach
    void tearDown() {
        FeignTargetSupport.clearRegisteredClients();
    }

    @FeignClient(name = "metrics-demo-service", contextId = "metricsDemoClient")
    interface MetricsDemoApi {
        @RequestLine("GET /demo/slow")
        String slow();
    }

    @Test
    @DisplayName("1. 验证 FeignMetricsManager 注册 HC5 连接池四项 Gauge 与全部治理低基数计数器")
    void testMetricsManagerRegistersPoolGaugesAndCounters() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        PoolingHttpClientConnectionManager pcm = PoolingHttpClientConnectionManagerBuilder.create()
                .setPoolConcurrencyPolicy(PoolConcurrencyPolicy.STRICT)
                .setMaxConnTotal(120)
                .setMaxConnPerRoute(30)
                .build();

        try {
            FeignMetricsManager manager = new FeignMetricsManager(registry, pcm);
            assertThat(manager.isMeterRegistryAvailable()).isTrue();
            assertThat(registry.get(FeignMetricsManager.METRIC_HC5_POOL_LEASED).gauge().value()).isEqualTo(0.0);
            assertThat(registry.get(FeignMetricsManager.METRIC_HC5_POOL_AVAILABLE).gauge().value()).isEqualTo(0.0);
            assertThat(registry.get(FeignMetricsManager.METRIC_HC5_POOL_PENDING).gauge().value()).isEqualTo(0.0);
            assertThat(registry.get(FeignMetricsManager.METRIC_HC5_POOL_MAX).gauge().value()).isEqualTo(120.0);

            manager.recordSlowCall("orderClient", "OrderClient#get(Long)", "success");
            manager.recordRetry("orderClient", "GET", "scheduled");
            manager.recordUnwrapError("orderClient", 4221);
            manager.recordPayloadGuardRejected("orderClient", "stream_body");
            manager.recordSameTokenRejected("invalid");

            Map<String, Long> counters = manager.getGovernanceCountersSnapshot();
            assertThat(counters)
                    .containsEntry("slowCalls", 1L)
                    .containsEntry("retries", 1L)
                    .containsEntry("unwrapErrors", 1L)
                    .containsEntry("payloadGuardRejected", 1L)
                    .containsEntry("sameTokenRejected", 1L);

            Map<String, Object> poolSnapshot = manager.getConnectionPoolSnapshot();
            assertThat(poolSnapshot)
                    .containsEntry("enabled", true)
                    .containsEntry("concurrencyPolicy", "STRICT")
                    .containsEntry("maxTotal", 120)
                    .containsEntry("defaultMaxPerRoute", 30);
        } finally {
            pcm.close();
        }
    }

    @Test
    @DisplayName("2. 验证 AtengFeignMetricsCapability 在 logger-level=NONE 与 IOException 场景稳定告警，且与 AtengFeignLogger 严格去重仅触发 1 次")
    void testMetricsCapabilitySlowCallAtLoggerNoneIoErrorAndDeduplication() {
        AtengFeignProperties props = new AtengFeignProperties();
        props.setSlowCallThreshold(Duration.ofMillis(25));
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        FeignMetricsManager metricsManager = new FeignMetricsManager(registry, null);
        AtengFeignMetricsCapability capability = new AtengFeignMetricsCapability(props, metricsManager);

        Logger targetLogger = (Logger) LoggerFactory.getLogger(MetricsDemoApi.class);
        Level originalLevel = targetLogger.getLevel();
        targetLogger.setLevel(Level.WARN);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        targetLogger.addAppender(appender);

        try {
            // 2.1 logger-level=NONE 场景：依然独立触发慢调用 WARN 与 Micrometer 计数
            MetricsDemoApi noneLevelApi = Feign.builder()
                    .logLevel(feign.Logger.Level.NONE)
                    .retryer(Retryer.NEVER_RETRY)
                    .addCapability(capability)
                    .client((request, options) -> {
                        try {
                            Thread.sleep(40);
                        } catch (InterruptedException ie) {
                            Thread.currentThread().interrupt();
                        }
                        return Response.builder()
                                .status(200).reason("OK").request(request).headers(Collections.emptyMap())
                                .body("ok", StandardCharsets.UTF_8)
                                .build();
                    })
                    .target(MetricsDemoApi.class, "http://metrics-demo-service");

            assertThat(noneLevelApi.slow()).isEqualTo("ok");
            assertThat(appender.list).hasSize(1);
            assertThat(appender.list.get(0).getFormattedMessage()).contains("metricsDemoClient");
            assertThat(registry.get(FeignMetricsManager.METRIC_SLOW_CALLS_TOTAL)
                    .tag("client", "metricsDemoClient").tag("outcome", "success").counter().count()).isEqualTo(1.0);

            // 2.2 同时启用 AtengFeignMetricsCapability 与 AtengFeignLogger (BASIC) -> 严格去重，只打印 1 条 WARN 且只计 1 次
            appender.list.clear();
            MetricsDemoApi dedupApi = Feign.builder()
                    .logger(new AtengFeignLogger(targetLogger, MetricsDemoApi.class, props, metricsManager, false))
                    .logLevel(feign.Logger.Level.BASIC)
                    .retryer(Retryer.NEVER_RETRY)
                    .addCapability(capability)
                    .client((request, options) -> {
                        try {
                            Thread.sleep(40);
                        } catch (InterruptedException ie) {
                            Thread.currentThread().interrupt();
                        }
                        return Response.builder()
                                .status(200).reason("OK").request(request).headers(Collections.emptyMap())
                                .body("ok-dedup", StandardCharsets.UTF_8)
                                .build();
                    })
                    .target(MetricsDemoApi.class, "http://metrics-demo-service");

            assertThat(dedupApi.slow()).isEqualTo("ok-dedup");
            assertThat(appender.list).hasSize(1);
            assertThat(registry.get(FeignMetricsManager.METRIC_SLOW_CALLS_TOTAL)
                    .tag("client", "metricsDemoClient").tag("outcome", "success").counter().count()).isEqualTo(2.0);

            // 2.3 IOException 读超时超过阈值 -> 输出 WARN 并记录 outcome=io_error
            appender.list.clear();
            MetricsDemoApi ioErrApi = Feign.builder()
                    .logger(new AtengFeignLogger(targetLogger, MetricsDemoApi.class, props, metricsManager, false))
                    .logLevel(feign.Logger.Level.NONE)
                    .retryer(Retryer.NEVER_RETRY)
                    .addCapability(capability)
                    .client((request, options) -> {
                        try {
                            Thread.sleep(40);
                        } catch (InterruptedException ie) {
                            Thread.currentThread().interrupt();
                        }
                        throw new SocketTimeoutException("Read timed out");
                    })
                    .target(MetricsDemoApi.class, "http://metrics-demo-service");

            assertThrows(feign.RetryableException.class, ioErrApi::slow);
            assertThat(appender.list).hasSize(1);
            assertThat(appender.list.get(0).getFormattedMessage()).contains("SocketTimeoutException");
            assertThat(registry.get(FeignMetricsManager.METRIC_SLOW_CALLS_TOTAL)
                    .tag("client", "metricsDemoClient").tag("outcome", "io_error").counter().count()).isEqualTo(1.0);
        } finally {
            targetLogger.detachAppender(appender);
            targetLogger.setLevel(originalLevel);
        }
    }

    @FeignClient(name = "preheat-demo-svc", contextId = "preheatDemoClient", url = "http://admin:secretPass@127.0.0.1:19999/base?token=abc")
    interface PreheatDemoClient {
        @GetMapping("/ping")
        String ping();
    }

    @Configuration(proxyBeanMethods = false)
    @EnableFeignClients(clients = PreheatDemoClient.class)
    static class PreheatTestConfig {
    }

    @Test
    @DisplayName("3. 验证 AtengFeignPreheatListener 显式预热客户端记录明细，且 FeignClientsEndpoint 脱敏暴露全量诊断快照")
    void testPreheatRecordsAndDiagnosticsEndpointSanitization() {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(
                        JacksonAutoConfiguration.class,
                        HttpMessageConvertersAutoConfiguration.class,
                        FeignAutoConfiguration.class,
                        io.github.atengk.cloud.feign.autoconfigure.AtengFeignAutoConfiguration.class
                ))
                .withUserConfiguration(PreheatTestConfig.class)
                .withPropertyValues(
                        "ateng.cloud.feign.preheat.enabled=true",
                        "ateng.cloud.feign.preheat.clients[0]=preheatDemoClient",
                        "ateng.cloud.feign.clients.preheatDemoClient.propagate-same-token=false"
                )
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    AtengFeignPreheatListener preheat = context.getBean(AtengFeignPreheatListener.class);
                    assertThat(preheat.isPreheated()).isTrue();
                    assertThat(preheat.getPreheatedCount()).isEqualTo(1);
                    assertThat(preheat.getRecords()).hasSize(1);
                    assertThat(preheat.getRecords().get(0).clientName()).isEqualTo("preheatDemoClient");
                    assertThat(preheat.getRecords().get(0).success()).isTrue();

                    // 验证 FeignClientsEndpoint 脱敏掉 URL 中的明文账号密码与查询串，且完整覆盖全局治理段
                    FeignClientsEndpoint endpoint = context.getBean(FeignClientsEndpoint.class);
                    Map<String, Object> diagnostics = endpoint.diagnostics();
                    assertThat(diagnostics).containsKeys(
                            "httpclient", "adaptiveUnwrap", "retry", "context", "payload",
                            "compression", "logging", "codec", "connectionPool", "governanceCounters", "preheat", "clients");
                    String serialized = diagnostics.toString();
                    assertThat(serialized)
                            .contains("preheatDemoClient")
                            .contains("propagateSameToken=false")
                            .contains("strictEnvelopeMatch=true")
                            .doesNotContain("secretPass")
                            .doesNotContain("token=abc");
                    assertThat(FeignTargetSupport.getRegisteredClientsSnapshot())
                            .containsKey(PreheatDemoClient.class);
                });
    }
}
