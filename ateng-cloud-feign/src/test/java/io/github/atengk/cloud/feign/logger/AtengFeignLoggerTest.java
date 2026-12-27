package io.github.atengk.cloud.feign.logger;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import feign.Request;
import feign.RequestTemplate;
import feign.Response;
import feign.Target;
import io.github.atengk.cloud.feign.properties.AtengFeignClientProperties;
import io.github.atengk.cloud.feign.properties.AtengFeignProperties;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.cloud.openfeign.FeignClient;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Feign 安全脱敏日志门面单元测试
 *
 * @author Ateng
 * @since 2026-10-28
 */
@DisplayName("Feign 安全脱敏日志门面单元测试")
class AtengFeignLoggerTest {

    private final AtengFeignLogger logger = new AtengFeignLogger();

    @Test
    @DisplayName("测试敏感标头识别规则 (不区分大小写)")
    void testIsSensitiveHeader() {
        assertThat(logger.isSensitiveHeader("Same-Token")).isTrue();
        assertThat(logger.isSensitiveHeader("same-token")).isTrue();
        assertThat(logger.isSensitiveHeader("SAME-TOKEN")).isTrue();
        assertThat(logger.isSensitiveHeader("SA-SAME-TOKEN")).isTrue();
        assertThat(logger.isSensitiveHeader("sa-same-token")).isTrue();
        assertThat(logger.isSensitiveHeader("same_token")).isTrue();
        assertThat(logger.isSensitiveHeader("Authorization")).isTrue();
        assertThat(logger.isSensitiveHeader("Proxy-Authorization")).isTrue();
        assertThat(logger.isSensitiveHeader("Cookie")).isTrue();
        assertThat(logger.isSensitiveHeader("Set-Cookie")).isTrue();
        assertThat(logger.isSensitiveHeader("token")).isTrue();
        assertThat(logger.isSensitiveHeader("satoken")).isTrue();
        assertThat(logger.isSensitiveHeader("X-Token")).isTrue();
        assertThat(logger.isSensitiveHeader("X-Auth-Token")).isTrue();

        // 非敏感标头
        assertThat(logger.isSensitiveHeader("Content-Type")).isFalse();
        assertThat(logger.isSensitiveHeader("X-Trace-Id")).isFalse();
        assertThat(logger.isSensitiveHeader("X-User-Id")).isFalse();
        assertThat(logger.isSensitiveHeader("X-Tenant-Id")).isFalse();
        assertThat(logger.isSensitiveHeader(null)).isFalse();
        assertThat(logger.isSensitiveHeader("")).isFalse();
    }

    @Test
    @DisplayName("测试敏感标头掩码脱敏效果")
    void testMaskHeader() {
        // 长敏感字符串
        String maskedToken = logger.maskHeader("Same-Token", "satoken-secret-token-abcdef123456");
        assertThat(maskedToken)
                .startsWith("sa")
                .endsWith("56")
                .contains("******")
                .doesNotContain("secret-token-abcdef");

        // 短敏感字符串 (<= 6)
        assertThat(logger.maskHeader("Authorization", "123456")).isEqualTo("******");
        assertThat(logger.maskHeader("Authorization", "123")).isEqualTo("******");

        // 空值或空白字符
        assertThat(logger.maskHeader("Cookie", null)).isEqualTo("******");
        assertThat(logger.maskHeader("Cookie", "   ")).isEqualTo("******");
    }

    @Test
    @DisplayName("测试键值对标头日志参数脱敏")
    void testSanitizeArgs() {
        Object[] args = new Object[]{"Same-Token", "my-super-secret-key-123456"};
        Object[] sanitized = logger.sanitizeArgs("%s: %s", args);

        assertThat(sanitized[0]).isEqualTo("Same-Token");
        assertThat(sanitized[1].toString())
                .startsWith("my")
                .endsWith("56")
                .contains("******")
                .doesNotContain("super-secret-key");

        // 非标头格式保持原样
        Object[] nonHeaderArgs = new Object[]{"POST", "http://example.com", "HTTP/1.1"};
        Object[] nonHeaderSanitized = logger.sanitizeArgs("---> %s %s %s", nonHeaderArgs);
        assertThat(nonHeaderSanitized).containsExactly("POST", "http://example.com", "HTTP/1.1");
    }

    @FeignClient(name = "shared-slow-service", contextId = "fastOrderClient")
    interface FastOrderClient {
    }

    @FeignClient(name = "shared-slow-service", contextId = "batchExportClient")
    interface BatchExportClient {
    }

    private Response createResponse(Class<?> targetType, String targetName, int status, Map<String, Collection<String>> headers) {
        RequestTemplate template = new RequestTemplate();
        if (targetType != null) {
            template.feignTarget(new Target.HardCodedTarget<>(targetType, targetName, "http://" + targetName));
        }
        Request request = Request.create(Request.HttpMethod.GET, "/api/slow", Collections.emptyMap(), null, StandardCharsets.UTF_8, template);
        return Response.builder()
                .status(status)
                .reason("OK")
                .request(request)
                .headers(headers != null ? headers : Collections.emptyMap())
                .body("{\"code\":200}", StandardCharsets.UTF_8)
                .build();
    }

    @Test
    @DisplayName("测试默认 2s 慢调用告警无视 INFO/WARN 级别主动触发且临界值严格生效")
    void testGlobalSlowCallAlertIgnoresDebugRequirement() throws Exception {
        Logger logbackLogger = (Logger) LoggerFactory.getLogger("test.slow.global." + System.nanoTime());
        Level originalLevel = logbackLogger.getLevel();
        logbackLogger.setLevel(Level.INFO);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logbackLogger.addAppender(appender);

        try {
            AtengFeignProperties properties = new AtengFeignProperties();
            assertThat(properties.getSlowCallThreshold()).isEqualTo(Duration.ofSeconds(2));
            AtengFeignLogger feignLogger = new AtengFeignLogger(logbackLogger, properties);

            Response response = createResponse(null, "order-service", 200, Collections.emptyMap());

            // 1999ms 未达 2s 阈值，且处于 INFO 级别，不产生任何 WARN 或 DEBUG 日志
            Response fastResult = feignLogger.logAndRebufferResponse("OrderClient#get(Long)", feign.Logger.Level.BASIC, response, 1999L);
            assertThat(fastResult).isSameAs(response);
            assertThat(appender.list).isEmpty();

            // 2000ms 恰好达到默认 2s 阈值，即便处于 WARN 级别也要输出包含方法标识、状态码、耗时与阈值的 WARN 告警
            logbackLogger.setLevel(Level.WARN);
            Response slowResult = feignLogger.logAndRebufferResponse("OrderClient#get(Long)", feign.Logger.Level.BASIC, response, 2000L);
            assertThat(slowResult).isSameAs(response);
            assertThat(appender.list).hasSize(1);

            ILoggingEvent warnEvent = appender.list.get(0);
            assertThat(warnEvent.getLevel()).isEqualTo(Level.WARN);
            assertThat(warnEvent.getFormattedMessage())
                    .contains("OrderClient#get(Long)")
                    .contains("200")
                    .contains("2000ms");
        } finally {
            logbackLogger.detachAppender(appender);
            logbackLogger.setLevel(originalLevel);
        }
    }

    @Test
    @DisplayName("测试单客户端 contextId 优先与服务名回退覆盖 slow-call-threshold，支持 0/负值关闭")
    void testPerClientSlowCallThresholdAndDisable() throws Exception {
        Logger logbackLogger = (Logger) LoggerFactory.getLogger("test.slow.client." + System.nanoTime());
        Level originalLevel = logbackLogger.getLevel();
        logbackLogger.setLevel(Level.INFO);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logbackLogger.addAppender(appender);

        try {
            AtengFeignProperties properties = new AtengFeignProperties();
            properties.setSlowCallThreshold(Duration.ofSeconds(5));

            AtengFeignClientProperties serviceProps = new AtengFeignClientProperties();
            serviceProps.setSlowCallThreshold(Duration.ofMillis(800));
            properties.getClients().put("shared-slow-service", serviceProps);

            AtengFeignClientProperties fastProps = new AtengFeignClientProperties();
            fastProps.setSlowCallThreshold(Duration.ofMillis(200));
            properties.getClients().put("fastOrderClient", fastProps);

            AtengFeignLogger feignLogger = new AtengFeignLogger(logbackLogger, properties);

            // 1. fastOrderClient 命中 contextId 覆盖阈值 200ms：250ms 触发 WARN
            Response fastClientResp = createResponse(FastOrderClient.class, "shared-slow-service", 200, Collections.emptyMap());
            feignLogger.logAndRebufferResponse("FastOrderClient#query()", feign.Logger.Level.BASIC, fastClientResp, 199L);
            assertThat(appender.list).isEmpty();
            feignLogger.logAndRebufferResponse("FastOrderClient#query()", feign.Logger.Level.BASIC, fastClientResp, 250L);
            assertThat(appender.list).hasSize(1);
            assertThat(appender.list.get(0).getFormattedMessage())
                    .contains("fastOrderClient")
                    .contains("FastOrderClient#query()")
                    .contains("250ms")
                    .contains("200ms");

            // 2. batchExportClient 未配 contextId，回退服务名 800ms：500ms 不告警，850ms 告警
            appender.list.clear();
            Response batchClientResp = createResponse(BatchExportClient.class, "shared-slow-service", 503, Collections.emptyMap());
            feignLogger.logAndRebufferResponse("BatchExportClient#export()", feign.Logger.Level.BASIC, batchClientResp, 500L);
            assertThat(appender.list).isEmpty();
            feignLogger.logAndRebufferResponse("BatchExportClient#export()", feign.Logger.Level.BASIC, batchClientResp, 850L);
            assertThat(appender.list).hasSize(1);
            assertThat(appender.list.get(0).getFormattedMessage())
                    .contains("503")
                    .contains("850ms")
                    .contains("800ms");

            // 3. 设单客户端为 0ms 与全局设为负数时，均彻底关闭告警
            appender.list.clear();
            fastProps.setSlowCallThreshold(Duration.ZERO);
            feignLogger.logAndRebufferResponse("FastOrderClient#query()", feign.Logger.Level.BASIC, fastClientResp, 9999L);
            assertThat(appender.list).isEmpty();

            properties.setSlowCallThreshold(Duration.ofSeconds(-1));
            serviceProps.setSlowCallThreshold(null);
            feignLogger.logAndRebufferResponse("BatchExportClient#export()", feign.Logger.Level.BASIC, batchClientResp, 9999L);
            assertThat(appender.list).isEmpty();
        } finally {
            logbackLogger.detachAppender(appender);
            logbackLogger.setLevel(originalLevel);
        }
    }

    @Test
    @DisplayName("测试开启 DEBUG 级别时慢调用 WARN 告警与安全脱敏通信日志协同输出，且 LoggerFactory 透传 clientType")
    void testSlowCallAlertAlongsideDebugMaskedLoggingAndFactory() throws Exception {
        AtengFeignProperties properties = new AtengFeignProperties();
        properties.setSlowCallThreshold(Duration.ofMillis(100));
        AtengFeignLoggerFactory factory = new AtengFeignLoggerFactory(properties);
        feign.Logger created = factory.create(FastOrderClient.class);
        assertThat(created).isInstanceOf(AtengFeignLogger.class);

        Logger classLogger = (Logger) LoggerFactory.getLogger(FastOrderClient.class);
        Level originalLevel = classLogger.getLevel();
        classLogger.setLevel(Level.DEBUG);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        classLogger.addAppender(appender);

        try {
            // 构造不含 RequestTemplate 的响应，验证 factory 传入的 FastOrderClient 类型同样可工作，且敏感标头仍被掩码
            Request request = Request.create(Request.HttpMethod.GET, "/api/headers", Collections.emptyMap(), null, StandardCharsets.UTF_8);
            Response response = Response.builder()
                    .status(200)
                    .reason("OK")
                    .request(request)
                    .headers(Map.of("Same-Token", List.of("satoken-secret-token-abcdef123456")))
                    .body("{}", StandardCharsets.UTF_8)
                    .build();

            ((AtengFeignLogger) created).logAndRebufferResponse("FastOrderClient#ping()", feign.Logger.Level.HEADERS, response, 150L);

            assertThat(appender.list).anyMatch(e -> e.getLevel() == Level.WARN
                    && e.getFormattedMessage().contains("fastOrderClient")
                    && e.getFormattedMessage().contains("150ms"));
            assertThat(appender.list).anyMatch(e -> e.getLevel() == Level.DEBUG
                    && e.getFormattedMessage().toLowerCase().contains("same-token:")
                    && e.getFormattedMessage().contains("sa******56")
                    && !e.getFormattedMessage().contains("secret-token-abcdef"));
        } finally {
            classLogger.detachAppender(appender);
            classLogger.setLevel(originalLevel);
        }
    }

    @Test
    @DisplayName("测试 Response 缺失 @FeignClient 注解类型元数据时，Factory 传入的 clientType contextId 仍优先于目标服务名")
    void testContextIdTakesPrecedenceOverTargetNameWhenResponseLacksAnnotatedType() throws Exception {
        AtengFeignProperties properties = new AtengFeignProperties();
        properties.setSlowCallThreshold(Duration.ofSeconds(5));

        AtengFeignClientProperties serviceProps = new AtengFeignClientProperties();
        serviceProps.setSlowCallThreshold(Duration.ofMillis(800));
        properties.getClients().put("shared-slow-service", serviceProps);

        AtengFeignClientProperties fastProps = new AtengFeignClientProperties();
        fastProps.setSlowCallThreshold(Duration.ofMillis(200));
        properties.getClients().put("fastOrderClient", fastProps);

        Logger classLogger = (Logger) LoggerFactory.getLogger("test.slow.precedence." + System.nanoTime());
        Level originalLevel = classLogger.getLevel();
        classLogger.setLevel(Level.INFO);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        classLogger.addAppender(appender);

        try {
            AtengFeignLogger feignLogger = new AtengFeignLogger(classLogger, FastOrderClient.class, properties);
            Response responseWithoutAnnotatedType = createResponse(Object.class, "shared-slow-service", 200, Collections.emptyMap());

            feignLogger.logAndRebufferResponse("FastOrderClient#query()", feign.Logger.Level.BASIC, responseWithoutAnnotatedType, 250L);
            assertThat(appender.list).hasSize(1);
            assertThat(appender.list.get(0).getLevel()).isEqualTo(Level.WARN);
            assertThat(appender.list.get(0).getFormattedMessage())
                    .contains("fastOrderClient")
                    .contains("250ms")
                    .contains("200ms");
        } finally {
            classLogger.detachAppender(appender);
            classLogger.setLevel(originalLevel);
        }
    }

    @Test
    @DisplayName("测试 DEBUG+FULL 下跳过二进制/压缩/超限响应防击穿 Payload Guard，且支持大文本截断、扩展敏感头、URL与JSON脱敏")
    void testDebugFullPayloadGuardTruncationAndDeepMasking() throws Exception {
        Logger classLogger = (Logger) LoggerFactory.getLogger("test.logger.guard." + System.nanoTime());
        Level originalLevel = classLogger.getLevel();
        classLogger.setLevel(Level.DEBUG);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        classLogger.addAppender(appender);

        try {
            AtengFeignProperties props = new AtengFeignProperties();
            props.getPayload().setMaxResponseSize(org.springframework.util.unit.DataSize.ofBytes(512));
            props.getLogging().setMaxBodyLength(org.springframework.util.unit.DataSize.ofBytes(80));
            props.getLogging().getSensitiveHeaders().add("X-Partner-Secret");

            io.github.atengk.cloud.feign.metrics.FeignMetricsManager metrics =
                    new io.github.atengk.cloud.feign.metrics.FeignMetricsManager(null, null);
            AtengFeignLogger feignLogger = new AtengFeignLogger(classLogger, FastOrderClient.class, props, metrics, false);

            // 1. 扩展敏感头识别
            assertThat(feignLogger.isSensitiveHeader("X-Partner-Secret")).isTrue();
            assertThat(feignLogger.isSensitiveHeader("x-partner-secret")).isTrue();

            // 2. URL 敏感查询参数脱敏（保留普通参数 page=1）
            String maskedUrl = feignLogger.maskUrlQueryParams(
                    "https://api.example.com/v1/orders?page=1&token=superSecretToken999&api_key=abc123456");
            assertThat(maskedUrl)
                    .contains("page=1")
                    .doesNotContain("superSecretToken999")
                    .doesNotContain("abc123456")
                    .contains("******");

            // 3. DEBUG + FULL 二进制流响应绝不消耗流（原样透传给下游 Decoder）
            java.util.concurrent.atomic.AtomicBoolean binaryStreamRead = new java.util.concurrent.atomic.AtomicBoolean(false);
            java.io.InputStream unreadBinary = new java.io.ByteArrayInputStream(new byte[]{1, 2, 3, 4}) {
                @Override
                public synchronized int read(byte[] b, int off, int len) {
                    binaryStreamRead.set(true);
                    return super.read(b, off, len);
                }
            };
            Request req = Request.create(Request.HttpMethod.GET, "http://svc/download?token=secret12345",
                    Collections.emptyMap(), null, StandardCharsets.UTF_8);
            Response binaryResp = Response.builder()
                    .status(200).reason("OK").request(req)
                    .headers(Map.of("Content-Type", List.of("application/octet-stream")))
                    .body(unreadBinary, 4)
                    .build();
            Response returnedBinary = feignLogger.logAndRebufferResponse("FastOrderClient#download()", feign.Logger.Level.FULL, binaryResp, 10L);
            assertThat(returnedBinary).isSameAs(binaryResp);
            assertThat(binaryStreamRead.get()).isFalse();

            // 4. DEBUG + FULL 超限 Content-Length 跳过日志缓冲且绝不触发流读取
            Response oversizedHeaderResp = Response.builder()
                    .status(200).reason("OK").request(req)
                    .headers(Map.of("Content-Type", List.of("application/json"), "Content-Length", List.of("4096")))
                    .body("{}", StandardCharsets.UTF_8)
                    .build();
            Response returnedOversized = feignLogger.logAndRebufferResponse("FastOrderClient#big()", feign.Logger.Level.FULL, oversizedHeaderResp, 10L);
            assertThat(returnedOversized).isSameAs(oversizedHeaderResp);
            assertThat(metrics.getGovernanceCountersSnapshot().get("payloadGuardRejected")).isGreaterThanOrEqualTo(1L);

            // 5. DEBUG + FULL 无 Content-Length 的 chunked 流超过 maxResponseSize -> 阻断抛 413 PAYLOAD_TOO_LARGE
            byte[] hugeChunked = ("{\"data\":\"" + "A".repeat(1024) + "\"}").getBytes(StandardCharsets.UTF_8);
            Response chunkedResp = Response.builder()
                    .status(200).reason("OK").request(req)
                    .headers(Map.of("Content-Type", List.of("application/json")))
                    .body(new java.io.ByteArrayInputStream(hugeChunked), null)
                    .build();
            io.github.atengk.boot.core.exception.BusinessException ex413 =
                    org.junit.jupiter.api.Assertions.assertThrows(
                            io.github.atengk.boot.core.exception.BusinessException.class,
                            () -> feignLogger.logAndRebufferResponse("FastOrderClient#chunked()", feign.Logger.Level.FULL, chunkedResp, 10L));
            assertThat(ex413.getCode()).isEqualTo(io.github.atengk.boot.core.code.CommonResultCode.PAYLOAD_TOO_LARGE.getCode());

            // 6. DEBUG + FULL 合规 JSON 体执行敏感字段脱敏 + maxBodyLength(80B) 截断，且返回可重复读的完整原始响应体
            appender.list.clear();
            String jsonBody = "{\"username\":\"ateng\",\"password\":\"MyPass123456\",\"mobile\":\"13800138000\",\"desc\":\""
                    + "x".repeat(120) + "\"}";
            Response jsonResp = Response.builder()
                    .status(200).reason("OK").request(req)
                    .headers(Map.of("Content-Type", List.of("application/json")))
                    .body(jsonBody, StandardCharsets.UTF_8)
                    .build();
            Response rebuffered = feignLogger.logAndRebufferResponse("FastOrderClient#json()", feign.Logger.Level.FULL, jsonResp, 10L);
            String bodyLog = appender.list.stream()
                    .map(ILoggingEvent::getFormattedMessage)
                    .collect(java.util.stream.Collectors.joining("\n"));
            assertThat(bodyLog)
                    .contains("ateng")
                    .doesNotContain("MyPass123456")
                    .contains("truncated");
            // 还原给下游 Decoder 的响应体必须保持 100% 原始完整未截断未脱敏
            String restoredPayload = new String(rebuffered.body().asInputStream().readAllBytes(), StandardCharsets.UTF_8);
            assertThat(restoredPayload).isEqualTo(jsonBody);

            // 7. DEBUG + FULL 下非 2xx（HTTP 500 超大 chunked 错误体与 HTTP 404）绝不抛出 413 掩盖真实故障码，原样透传给 ErrorDecoder/dismiss404
            byte[] hugeErrorChunked = ("<html>500 Fatal: " + "E".repeat(2048) + "</html>").getBytes(StandardCharsets.UTF_8);
            Response huge500Chunked = Response.builder()
                    .status(500).reason("Internal Server Error").request(req)
                    .headers(Map.of("Content-Type", List.of("text/html")))
                    .body(new java.io.ByteArrayInputStream(hugeErrorChunked), null)
                    .build();
            Response passthrough500 = feignLogger.logAndRebufferResponse("FastOrderClient#fail500()", feign.Logger.Level.FULL, huge500Chunked, 10L);
            assertThat(passthrough500).isSameAs(huge500Chunked);

            Response resp404Chunked = Response.builder()
                    .status(404).reason("Not Found").request(req)
                    .headers(Map.of("Content-Type", List.of("application/json")))
                    .body(new java.io.ByteArrayInputStream(hugeErrorChunked), null)
                    .build();
            Response passthrough404 = feignLogger.logAndRebufferResponse("FastOrderClient#dismiss404()", feign.Logger.Level.FULL, resp404Chunked, 10L);
            assertThat(passthrough404).isSameAs(resp404Chunked);

            // 8. logIOException 超过慢调用阈值时同样触发 WARN 与 io_error 指标
            appender.list.clear();
            props.setSlowCallThreshold(Duration.ofMillis(100));
            feignLogger.logIOException("FastOrderClient#timeout()", feign.Logger.Level.BASIC,
                    new java.net.SocketTimeoutException("Read timed out"), 250L);
            assertThat(appender.list).anyMatch(e -> e.getLevel() == Level.WARN
                    && e.getFormattedMessage().contains("SocketTimeoutException"));
            assertThat(metrics.getGovernanceCountersSnapshot().get("slowCalls")).isEqualTo(1L);
        } finally {
            classLogger.detachAppender(appender);
            classLogger.setLevel(originalLevel);
        }
    }
}
