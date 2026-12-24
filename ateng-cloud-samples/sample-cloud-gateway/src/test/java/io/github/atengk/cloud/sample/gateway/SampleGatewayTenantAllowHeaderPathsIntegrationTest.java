package io.github.atengk.cloud.sample.gateway;

import cn.dev33.satoken.reactor.context.SaReactorSyncHolder;
import cn.dev33.satoken.same.SaSameUtil;
import cn.dev33.satoken.stp.StpUtil;
import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.reactive.AutoConfigureWebTestClient;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.web.reactive.server.EntityExchangeResult;
import org.springframework.test.web.reactive.server.WebTestClient;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * 网关路径级匿名租户头放行（allowHeaderPaths）与格式校验端到端集成测试
 *
 * @author Ateng
 * @since 2026-12-24
 */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "ateng.cloud.gateway.tenant.allow-header=false",
                "ateng.cloud.gateway.tenant.allow-header-paths[0]=/api/auth/inspect-context",
                "ateng.cloud.gateway.tenant.allow-header-paths[1]=/api/auth/anonymous-screen"
        }
)
@AutoConfigureWebTestClient
class SampleGatewayTenantAllowHeaderPathsIntegrationTest {

    private static final Logger log = LoggerFactory.getLogger(SampleGatewayTenantAllowHeaderPathsIntegrationTest.class);

    @Autowired
    private WebTestClient webTestClient;

    @AfterEach
    void tearDown() {
        try {
            StpUtil.logout("user-allow-path-1");
        } catch (Exception e) {
            log.debug("测试会话清理跳过: {}", e.getMessage());
        }
        SaReactorSyncHolder.clearContext();
    }

    @Test
    @DisplayName("完整过滤器链验证 allowHeaderPaths 命中透传、未命中剥离、格式与冲突拦截及登录态/纯匿名隔离")
    @SuppressWarnings("unchecked")
    void testPathScopedAnonymousTenantHeaderEndToEnd() {
        // 1. 未登录访问命中路径且携带合法租户头（含首尾空白）-> 经 HeaderSanitize -> SaToken -> Tenant 透传下游并 trim 回写
        EntityExchangeResult<Map> allowedResult = webTestClient.get()
                .uri("/api/auth/inspect-context")
                .header(GatewayConstants.X_TENANT_ID, " 1001 ")
                .exchange()
                .expectStatus().isOk()
                .expectBody(Map.class)
                .returnResult();
        Map<String, Object> allowedData = (Map<String, Object>) allowedResult.getResponseBody().get("data");
        assertNotNull(allowedData);
        assertEquals("1001", allowedData.get("tenantId"));
        Map<String, String> allowedHeaders = (Map<String, String>) allowedData.get("rawHeaders");
        assertNotNull(allowedHeaders);
        assertDoesNotThrow(() -> SaSameUtil.checkToken(allowedHeaders.get("sa-same-token")));

        // 2. 未登录访问未命中路径 -> 边缘彻底剥离 X-Tenant-Id
        webTestClient.get()
                .uri("/api/admin/public/notice")
                .header(GatewayConstants.X_TENANT_ID, "1001")
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.data.tenantId").isEmpty();

        // 3. 命中路径携带纯空白 X-Tenant-Id -> 剥离且不报错
        webTestClient.get()
                .uri("/api/auth/inspect-context")
                .header(GatewayConstants.X_TENANT_ID, "   ")
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.data.tenantId").isEmpty();

        // 4. 命中路径携带非法格式（路径穿越 / 超长）-> 400 Fail-Fast
        webTestClient.get()
                .uri("/api/auth/inspect-context")
                .header(GatewayConstants.X_TENANT_ID, "../evil")
                .exchange()
                .expectStatus().isBadRequest()
                .expectBody()
                .jsonPath("$.code").isEqualTo(400);

        webTestClient.get()
                .uri("/api/auth/inspect-context")
                .header(GatewayConstants.X_TENANT_ID, "t".repeat(65))
                .exchange()
                .expectStatus().isBadRequest()
                .expectBody()
                .jsonPath("$.code").isEqualTo(400);

        // 5. 命中路径携带多值冲突 X-Tenant-Id -> 400 Fail-Fast；同值重复 -> 归一化单值透传
        webTestClient.get()
                .uri("/api/auth/inspect-context")
                .headers(headers -> {
                    headers.add(GatewayConstants.X_TENANT_ID, "1001");
                    headers.add(GatewayConstants.X_TENANT_ID, "2002");
                })
                .exchange()
                .expectStatus().isBadRequest()
                .expectBody()
                .jsonPath("$.code").isEqualTo(400);

        webTestClient.get()
                .uri("/api/auth/inspect-context")
                .headers(headers -> {
                    headers.add(GatewayConstants.X_TENANT_ID, " 1001 ");
                    headers.add(GatewayConstants.X_TENANT_ID, "1001");
                })
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.data.tenantId").isEqualTo("1001");

        // 6. 已登录普通用户访问命中 allowHeaderPaths 的路径且伪造 X-Tenant-Id -> 强制锁定会话真实租户
        EntityExchangeResult<Map> loginResult = webTestClient.get()
                .uri("/api/auth/login?userId=user-allow-path-1&tenantId=tenant-888")
                .exchange()
                .expectStatus().isOk()
                .expectBody(Map.class)
                .returnResult();
        Map<String, Object> loginData = (Map<String, Object>) loginResult.getResponseBody().get("data");
        String tokenName = (String) loginData.get("tokenName");
        String tokenValue = (String) loginData.get("tokenValue");

        webTestClient.get()
                .uri("/api/auth/inspect-context")
                .header(tokenName, tokenValue)
                .header(GatewayConstants.X_TENANT_ID, "9999")
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.data.userId").isEqualTo("user-allow-path-1")
                .jsonPath("$.data.tenantId").isEqualTo("tenant-888");

        // 7. 纯匿名通道 + allowHeaderPaths 并行生效：顺带携带登录态仍忽略主会话身份，合法匿名租户头正常透传
        webTestClient.get()
                .uri("/api/auth/anonymous-screen")
                .header(tokenName, tokenValue)
                .header(GatewayConstants.X_TENANT_ID, "1001")
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.data.userId").isEmpty()
                .jsonPath("$.data.tenantId").isEqualTo("1001");
    }
}
