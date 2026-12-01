package io.github.atengk.cloud.sample.gateway;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.reactive.AutoConfigureWebTestClient;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.web.reactive.server.WebTestClient;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.not;

/**
 * 网关全局统一异常与响应式路由端到端集成测试 (100% 离线自洽)
 *
 * <p>涵盖以下异常转译与边界治理：
 * <ul>
 *     <li>未匹配路由 404 规范转译为 Result JSON 并携带 traceId；</li>
 *     <li>业务受管异常 BusinessException 错误码与错误信息保真透传；</li>
 *     <li>未知系统异常 500 强制脱敏且严禁泄漏底层敏感堆栈；</li>
 *     <li>Sa-Token 鉴权异常转译为 401 (未登录) 与 403 (无权限)；</li>
 *     <li>下游网络中断异常 (PrematureClose / ClosedChannel) 转译为 502 Bad Gateway；</li>
 *     <li>Sentinel 流控、熔断降级、授权与系统保护异常转译。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureWebTestClient(timeout = "15000")
public class SampleGatewayExceptionIntegrationTest {

    @Autowired
    private WebTestClient webTestClient;

    @Test
    @DisplayName("测试未匹配路由 404 转译为规范 Result JSON 并绑定 traceId")
    void testNotFoundRoute() {
        webTestClient.get()
                .uri("/not-exists-endpoint")
                .exchange()
                .expectStatus().isNotFound()
                .expectHeader().exists("X-Trace-Id")
                .expectBody()
                .jsonPath("$.code").isEqualTo(404)
                .jsonPath("$.msg").value(containsString("未找到"))
                .jsonPath("$.traceId").isNotEmpty();
    }

    @Test
    @DisplayName("测试正常响应与统一契约")
    void testNormalRoute() {
        webTestClient.get()
                .uri("/api/security/ip-guard")
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.code").isEqualTo(200)
                .jsonPath("$.data.defenseStatus").isEqualTo("IP_ALLOWED");
    }

    @Test
    @DisplayName("测试业务受管 BusinessException 异常 100% 保真透传错误码与描述")
    void testBusinessException() {
        webTestClient.get()
                .uri("/api/resilience/business-error")
                .exchange()
                .expectHeader().exists("X-Trace-Id")
                .expectBody()
                .jsonPath("$.code").isEqualTo(1001)
                .jsonPath("$.msg").isEqualTo("业务断言异常触发")
                .jsonPath("$.traceId").isNotEmpty();
    }

    @Test
    @DisplayName("测试系统未知异常 500 强制脱敏且严禁向公网泄漏敏感堆栈")
    void testServerErrorMasking() {
        webTestClient.get()
                .uri("/api/resilience/server-error")
                .exchange()
                .expectStatus().is5xxServerError()
                .expectHeader().exists("X-Trace-Id")
                .expectBody()
                .jsonPath("$.code").isEqualTo(500)
                .jsonPath("$.msg").isEqualTo("系统服务繁忙，请稍后重试")
                .jsonPath("$.msg").value(not(containsString("数据库异常")))
                .jsonPath("$.traceId").isNotEmpty();
    }

    @Test
    @DisplayName("测试 Sa-Token 未登录异常统一转译为 HTTP 401 Result 契约")
    void testSaTokenNotLoginTranslation() {
        webTestClient.get()
                .uri("/api/resilience/satoken/not-login")
                .exchange()
                .expectStatus().isUnauthorized()
                .expectHeader().exists("X-Trace-Id")
                .expectHeader().values("X-Trace-Id", SampleGatewayExceptionIntegrationTest::assertSingleTraceIdHeader)
                .expectBody()
                .jsonPath("$.code").isEqualTo(401)
                .jsonPath("$.msg").value(containsString("未登录"))
                .jsonPath("$.traceId").isNotEmpty();
    }

    @Test
    @DisplayName("测试 Sa-Token 无权限异常统一转译为 HTTP 403 Result 契约")
    void testSaTokenNotPermissionTranslation() {
        webTestClient.get()
                .uri("/api/resilience/satoken/not-permission")
                .exchange()
                .expectStatus().isForbidden()
                .expectHeader().exists("X-Trace-Id")
                .expectHeader().values("X-Trace-Id", SampleGatewayExceptionIntegrationTest::assertSingleTraceIdHeader)
                .expectBody()
                .jsonPath("$.code").isEqualTo(403)
                .jsonPath("$.msg").value(containsString("无权限"))
                .jsonPath("$.traceId").isNotEmpty();
    }

    @Test
    @DisplayName("测试下游连接过早关闭 PrematureCloseException 转译为 HTTP 502 Bad Gateway")
    void testPrematureCloseTranslation() {
        webTestClient.get()
                .uri("/api/resilience/simulate-node-restart?type=premature")
                .exchange()
                .expectStatus().isEqualTo(502)
                .expectHeader().exists("X-Trace-Id")
                .expectBody()
                .jsonPath("$.code").isEqualTo(502)
                .jsonPath("$.msg").value(containsString("Bad Gateway"))
                .jsonPath("$.traceId").isNotEmpty();
    }

    @Test
    @DisplayName("测试信道关闭 ClosedChannelException 转译为 HTTP 502 Bad Gateway")
    void testClosedChannelTranslation() {
        webTestClient.get()
                .uri("/api/resilience/simulate-node-restart?type=closed")
                .exchange()
                .expectStatus().isEqualTo(502)
                .expectHeader().exists("X-Trace-Id")
                .expectBody()
                .jsonPath("$.code").isEqualTo(502)
                .jsonPath("$.msg").value(containsString("Bad Gateway"))
                .jsonPath("$.traceId").isNotEmpty();
    }

    @Test
    @DisplayName("测试 Sentinel FlowException 自适应转译为 HTTP 429 且附加 Retry-After 标头")
    void testSentinelFlowExceptionTranslation() {
        webTestClient.get()
                .uri("/mock/sentinel/flow")
                .exchange()
                .expectStatus().isEqualTo(429)
                .expectHeader().exists("X-Trace-Id")
                .expectHeader().values("X-Trace-Id", SampleGatewayExceptionIntegrationTest::assertSingleTraceIdHeader)
                .expectHeader().valueEquals("Retry-After", "1")
                .expectBody()
                .jsonPath("$.code").isEqualTo(429)
                .jsonPath("$.msg").value(containsString("流量控制"))
                .jsonPath("$.traceId").isNotEmpty();
    }

    @Test
    @DisplayName("测试 Sentinel DegradeException 自适应转译为 HTTP 503 Service Unavailable")
    void testSentinelDegradeExceptionTranslation() {
        webTestClient.get()
                .uri("/mock/sentinel/degrade")
                .exchange()
                .expectStatus().isEqualTo(503)
                .expectHeader().exists("X-Trace-Id")
                .expectBody()
                .jsonPath("$.code").isEqualTo(503)
                .jsonPath("$.msg").value(containsString("熔断降级"))
                .jsonPath("$.traceId").isNotEmpty();
    }

    @Test
    @DisplayName("测试 Sentinel AuthorityException 自适应转译为 HTTP 403 Forbidden")
    void testSentinelAuthorityExceptionTranslation() {
        webTestClient.get()
                .uri("/mock/sentinel/authority")
                .exchange()
                .expectStatus().isForbidden()
                .expectHeader().exists("X-Trace-Id")
                .expectHeader().values("X-Trace-Id", SampleGatewayExceptionIntegrationTest::assertSingleTraceIdHeader)
                .expectBody()
                .jsonPath("$.code").isEqualTo(403)
                .jsonPath("$.msg").value(containsString("授权拦截"))
                .jsonPath("$.traceId").isNotEmpty();
    }

    @Test
    @DisplayName("测试 Sentinel SystemBlockException 自适应转译为 HTTP 429 且附加 Retry-After 标头")
    void testSentinelSystemBlockExceptionTranslation() {
        webTestClient.get()
                .uri("/mock/sentinel/system")
                .exchange()
                .expectStatus().isEqualTo(429)
                .expectHeader().exists("X-Trace-Id")
                .expectHeader().values("X-Trace-Id", SampleGatewayExceptionIntegrationTest::assertSingleTraceIdHeader)
                .expectHeader().valueEquals("Retry-After", "1")
                .expectBody()
                .jsonPath("$.code").isEqualTo(429)
                .jsonPath("$.msg").value(containsString("流量控制"))
                .jsonPath("$.traceId").isNotEmpty();
    }

    private static void assertSingleTraceIdHeader(List<String> values) {
        assertThat(values).hasSize(1);
        assertThat(values.get(0)).isNotBlank().doesNotContain(",");
    }
}
