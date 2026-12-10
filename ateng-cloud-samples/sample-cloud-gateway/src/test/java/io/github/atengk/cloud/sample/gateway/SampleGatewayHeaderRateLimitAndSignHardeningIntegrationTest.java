package io.github.atengk.cloud.sample.gateway;

import cn.dev33.satoken.reactor.context.SaReactorSyncHolder;
import cn.dev33.satoken.same.SaSameUtil;
import cn.dev33.satoken.stp.StpUtil;
import io.github.atengk.boot.core.util.DigestUtil;
import io.github.atengk.boot.core.util.HmacUtil;
import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import io.github.atengk.cloud.gateway.ratelimit.HeaderKeyResolver;
import io.github.atengk.cloud.gateway.ratelimit.IpKeyResolver;
import io.github.atengk.cloud.gateway.spi.GatewaySignContextPropagator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.autoconfigure.web.reactive.AutoConfigureWebTestClient;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.cloud.gateway.filter.ratelimit.KeyResolver;
import org.springframework.context.annotation.Bean;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.web.reactive.server.EntityExchangeResult;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Mono;

import java.util.Map;

import static org.hamcrest.Matchers.containsString;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * 通用请求头限流 {@link HeaderKeyResolver} 与 {@code GatewaySignGuardFilter} 严格模式、
 * 401/403 分级拒止及先洗后注动态上下文透传端到端集成测试
 *
 * @author Ateng
 * @since 2026-12-10
 */
@DisplayName("请求头限流与签名加固端到端集成测试")
class SampleGatewayHeaderRateLimitAndSignHardeningIntegrationTest {

    @Nested
    @SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
    @DisplayName("默认装配保留 IpKeyResolver 主默认策略并激活 HeaderKeyResolver")
    class DefaultRateLimiterKeyResolverTests {

        @Autowired
        private KeyResolver primaryKeyResolver;

        @Autowired
        @Qualifier("headerKeyResolver")
        private HeaderKeyResolver headerKeyResolver;

        @AfterEach
        void cleanupSession() {
            try {
                StpUtil.logout("open-leak-admin-99");
            } catch (Exception ignored) {
            }
            SaReactorSyncHolder.clearContext();
        }

        @Test
        @DisplayName("默认主 KeyResolver 保持 IpKeyResolver，headerKeyResolver 支持按 X-App-Key 分桶与 IP 回退")
        void testDefaultHeaderKeyResolverAndPrimaryIpResolver() {
            assertInstanceOf(IpKeyResolver.class, primaryKeyResolver);

            MockServerWebExchange appOneEx = MockServerWebExchange.from(
                    MockServerHttpRequest.get("/api/open/merchant/query-order")
                            .header(GatewayConstants.X_APP_KEY, "tenant-app-01")
                            .build()
            );
            MockServerWebExchange appTwoEx = MockServerWebExchange.from(
                    MockServerHttpRequest.get("/api/open/merchant/query-order")
                            .header(GatewayConstants.X_APP_KEY, "tenant-app-02")
                            .build()
            );
            MockServerWebExchange missingEx = MockServerWebExchange.from(
                    MockServerHttpRequest.get("/api/open/merchant/query-order").build()
            );
            missingEx.getAttributes().put(GatewayConstants.ATTR_CLIENT_IP, "203.0.113.66");

            String key1 = headerKeyResolver.resolve(appOneEx).block();
            String key2 = headerKeyResolver.resolve(appTwoEx).block();
            String fallbackKey = headerKeyResolver.resolve(missingEx).block();

            assertEquals("tenant-app-01", key1);
            assertEquals("tenant-app-02", key2);
            assertNotEquals(key1, key2);
            assertEquals("203.0.113.66", fallbackKey);
        }
    }

    @Nested
    @SpringBootTest(
            webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
            properties = {
                    "ateng.cloud.gateway.rate-limiter.header-name=X-App-Key",
                    "ateng.cloud.gateway.rate-limiter.header-include-path=true",
                    "ateng.cloud.gateway.sign.enabled=true",
                    "ateng.cloud.gateway.sign.canonical-mode=STANDARD",
                    "ateng.cloud.gateway.sign.algorithm=HMAC_SHA256",
                    "ateng.cloud.gateway.sign.app-id=legacy-default-app",
                    "ateng.cloud.gateway.sign.allow-default-app-id-fallback=false",
                    "ateng.cloud.gateway.sign.header-app-id=X-Open-App",
                    "ateng.cloud.gateway.sign.header-timestamp=X-Open-Ts",
                    "ateng.cloud.gateway.sign.header-nonce=X-Open-Nonce",
                    "ateng.cloud.gateway.sign.header-signature=X-Open-Sig",
                    "ateng.cloud.gateway.sign.trusted-app-id-header=X-Sign-App-Id",
                    "ateng.cloud.gateway.sign.trusted-tenant-id-header=X-Tenant-Id",
                    "ateng.cloud.gateway.sign.trusted-headers[0]=X-Partner-Tier",
                    "ateng.cloud.gateway.sign.sign-response=true",
                    "ateng.cloud.gateway.sign.apps.open-active.enabled=true",
                    "ateng.cloud.gateway.sign.apps.open-active.secret-key=active-open-secret-001",
                    "ateng.cloud.gateway.sign.apps.open-active.tenant-id=tenant-open-88",
                    "ateng.cloud.gateway.sign.apps.open-active.ip-whitelist[0]=203.0.113.0/24",
                    "ateng.cloud.gateway.sign.apps.open-active.allowed-paths[0]=/api/open/merchant/inspect-context",
                    "ateng.cloud.gateway.sign.apps.open-disabled.enabled=false",
                    "ateng.cloud.gateway.sign.apps.open-disabled.secret-key=disabled-open-secret-002",
                    "ateng.cloud.gateway.security.anonymous-only-paths[0]=/api/open/**",
                    "spring.cloud.nacos.discovery.enabled=false",
                    "spring.cloud.nacos.config.enabled=false"
            }
    )
    @AutoConfigureWebTestClient(timeout = "15000")
    @DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
    @DisplayName("严格签名模式：禁静态回退、自定义四头、401/403 分级拒止与先洗后注上下文透传")
    class StrictSignHardeningAndPropagationTests {

        @TestConfiguration(proxyBeanMethods = false)
        static class PropagatorTestConfig {
            @Bean
            public GatewaySignContextPropagator sampleSignContextPropagator() {
                return (exchange, app) -> Mono.just(Map.of("X-Partner-Tier", "GOLD"));
            }
        }

        @Autowired
        private WebTestClient webTestClient;

        @Autowired
        @Qualifier("headerKeyResolver")
        private HeaderKeyResolver headerKeyResolver;

        @AfterEach
        void cleanupSession() {
            try {
                StpUtil.logout("open-leak-admin-99");
            } catch (Exception ignored) {
            }
            SaReactorSyncHolder.clearContext();
        }

        @Test
        @DisplayName("HeaderKeyResolver 组合模式产出 Header + ':' + Path 且缺头回退 IP")
        void testHeaderPlusPathRateLimitKey() {
            MockServerWebExchange exWithHeader = MockServerWebExchange.from(
                    MockServerHttpRequest.get("/api/open/merchant/inspect-context")
                            .header(GatewayConstants.X_APP_KEY, "open-active")
                            .build()
            );
            assertEquals("open-active:/api/open/merchant/inspect-context",
                    headerKeyResolver.resolve(exWithHeader).block());

            MockServerWebExchange exMissing = MockServerWebExchange.from(
                    MockServerHttpRequest.get("/api/open/merchant/inspect-context").build()
            );
            exMissing.getAttributes().put(GatewayConstants.ATTR_CLIENT_IP, "203.0.113.88");
            assertEquals("203.0.113.88", headerKeyResolver.resolve(exMissing).block());
        }

        @Test
        @DisplayName("缺失自定义应用标识头在 allow-default-app-id-fallback=false 下返回 JSON 401")
        void testMissingAppIdHeaderWithFallbackDisabledReturns401() {
            String ts = String.valueOf(System.currentTimeMillis());
            webTestClient.get()
                    .uri("/api/open/merchant/inspect-context")
                    .header("X-Open-Ts", ts)
                    .header("X-Open-Nonce", "e2e-strict-missing-" + System.nanoTime())
                    .header("X-Open-Sig", "dummy")
                    .exchange()
                    .expectStatus().isUnauthorized()
                    .expectBody()
                    .jsonPath("$.code").isEqualTo(401)
                    .jsonPath("$.msg").value(containsString("X-Open-App"));
        }

        @Test
        @DisplayName("应用不存在返回 JSON 401；应用停用、IP 非白名单与路径未授权返回 JSON 403")
        void test401Vs403DifferentiationEndToEnd() {
            String ts = String.valueOf(System.currentTimeMillis());

            // 1. 不存在的应用 -> 401
            webTestClient.get()
                    .uri("/api/open/merchant/inspect-context")
                    .header("X-Open-App", "non-existent-app")
                    .header("X-Open-Ts", ts)
                    .header("X-Open-Nonce", "e2e-unk-" + System.nanoTime())
                    .header("X-Open-Sig", "sig")
                    .exchange()
                    .expectStatus().isUnauthorized()
                    .expectBody()
                    .jsonPath("$.code").isEqualTo(401);

            // 2. 应用已停用 -> 403
            String disabledNonce = "e2e-dis-" + System.nanoTime();
            String disabledCanonical = "GET\n/api/open/merchant/inspect-context\n" + ts + "\n"
                    + disabledNonce + "\n\n" + DigestUtil.sha256Hex("");
            String disabledSig = HmacUtil.hmacSha256Base64(disabledCanonical, "disabled-open-secret-002");
            webTestClient.get()
                    .uri("/api/open/merchant/inspect-context")
                    .header("X-Open-App", "open-disabled")
                    .header("X-Open-Ts", ts)
                    .header("X-Open-Nonce", disabledNonce)
                    .header("X-Open-Sig", disabledSig)
                    .exchange()
                    .expectStatus().isForbidden()
                    .expectBody()
                    .jsonPath("$.code").isEqualTo(403);

            // 3. IP 不在白名单 -> 403
            String badIpNonce = "e2e-badip-" + System.nanoTime();
            String badIpCanonical = "GET\n/api/open/merchant/inspect-context\n" + ts + "\n"
                    + badIpNonce + "\n\n" + DigestUtil.sha256Hex("");
            String badIpSig = HmacUtil.hmacSha256Base64(badIpCanonical, "active-open-secret-001");
            webTestClient.get()
                    .uri("/api/open/merchant/inspect-context")
                    .header("X-Forwarded-For", "198.51.100.10")
                    .header("X-Open-App", "open-active")
                    .header("X-Open-Ts", ts)
                    .header("X-Open-Nonce", badIpNonce)
                    .header("X-Open-Sig", badIpSig)
                    .exchange()
                    .expectStatus().isForbidden()
                    .expectBody()
                    .jsonPath("$.code").isEqualTo(403);

            // 4. IP 命中白名单但路径未授权 -> 403
            String badPathNonce = "e2e-badpath-" + System.nanoTime();
            String badPathCanonical = "GET\n/api/open/merchant/query-order\n" + ts + "\n"
                    + badPathNonce + "\n\n" + DigestUtil.sha256Hex("");
            String badPathSig = HmacUtil.hmacSha256Base64(badPathCanonical, "active-open-secret-001");
            webTestClient.get()
                    .uri("/api/open/merchant/query-order")
                    .header("X-Forwarded-For", "203.0.113.88")
                    .header("X-Open-App", "open-active")
                    .header("X-Open-Ts", ts)
                    .header("X-Open-Nonce", badPathNonce)
                    .header("X-Open-Sig", badPathSig)
                    .exchange()
                    .expectStatus().isForbidden()
                    .expectBody()
                    .jsonPath("$.code").isEqualTo(403);
        }

        @Test
        @DisplayName("先洗后注闭环：伪造头在非签名接口被剥离，验签通过后安全注入受信应用、租户与扩展头并回写自定义响应签名头")
        void testSanitizeBeforeSignAndTrustedPropagationEndToEnd() {
            // 1. 非签名路由尝试伪造受信头 -> 必须被 GatewayHeaderSanitizeFilter 剥离干净
            webTestClient.get()
                    .uri("/api/security/inspect-edge-headers")
                    .header("X-Sign-App-Id", "forged-app")
                    .header("X-Tenant-Id", "forged-tenant")
                    .header("X-Partner-Tier", "FORGED_PLATINUM")
                    .exchange()
                    .expectStatus().isOk()
                    .expectBody()
                    .jsonPath("$.code").isEqualTo(200)
                    .jsonPath("$.data['x-sign-app-id']").doesNotExist()
                    .jsonPath("$.data['x-tenant-id']").doesNotExist()
                    .jsonPath("$.data['x-partner-tier']").doesNotExist();

            // 2. 携带伪造受信头 + 合法自定义签名访问授权开放接口 -> 覆盖为受信应用、租户与钩子值，且响应回写自定义签名头
            String ts = String.valueOf(System.currentTimeMillis());
            String nonce = "e2e-ok-prop-" + System.nanoTime();
            String body = "{\"action\":\"sync\"}";
            String canonical = "POST\n/api/open/merchant/inspect-context\n" + ts + "\n"
                    + nonce + "\n\n" + DigestUtil.sha256Hex(body);
            String sig = HmacUtil.hmacSha256Base64(canonical, "active-open-secret-001");

            webTestClient.post()
                    .uri("/api/open/merchant/inspect-context")
                    .header("X-Forwarded-For", "203.0.113.88")
                    .header("X-Open-App", "open-active")
                    .header("X-Open-Ts", ts)
                    .header("X-Open-Nonce", nonce)
                    .header("X-Open-Sig", sig)
                    .header("X-Sign-App-Id", "evil-forged-app")
                    .header("X-Tenant-Id", "evil-forged-tenant")
                    .header("X-Partner-Tier", "EVIL_TIER")
                    .contentType(MediaType.APPLICATION_JSON)
                    .bodyValue(body)
                    .exchange()
                    .expectStatus().isEqualTo(HttpStatus.OK)
                    .expectHeader().exists("X-Open-Sig")
                    .expectHeader().valueEquals("X-Open-Ts", ts)
                    .expectHeader().valueEquals("X-Open-Nonce", nonce)
                    .expectBody()
                    .jsonPath("$.code").isEqualTo(200)
                    .jsonPath("$.data['x-sign-app-id']").isEqualTo("open-active")
                    .jsonPath("$.data['x-tenant-id']").isEqualTo("tenant-open-88")
                    .jsonPath("$.data['x-partner-tier']").isEqualTo("GOLD");
        }

        @Test
        @DisplayName("开放平台与 anonymous-only-paths 协同：顺带携带管理员 Cookie/Token 访问签名接口时绝不覆盖伙伴租户与泄漏操作员 X-User-Id")
        @SuppressWarnings("unchecked")
        void testSignedOpenApiWithAdminCookieDoesNotLeakSessionIdentity() {
            EntityExchangeResult<Map> loginResult = webTestClient.get()
                    .uri("/api/auth/login?userId=open-leak-admin-99&tenantId=session-tenant-leak")
                    .exchange()
                    .expectStatus().isOk()
                    .expectBody(Map.class)
                    .returnResult();
            Map<String, Object> loginData = (Map<String, Object>) loginResult.getResponseBody().get("data");
            assertNotNull(loginData);
            String tokenName = (String) loginData.get("tokenName");
            String tokenValue = (String) loginData.get("tokenValue");

            String ts = String.valueOf(System.currentTimeMillis());
            String nonce = "e2e-anon-open-" + System.nanoTime();
            String body = "{\"action\":\"sync\"}";
            String canonical = "POST\n/api/open/merchant/inspect-context\n" + ts + "\n"
                    + nonce + "\n\n" + DigestUtil.sha256Hex(body);
            String sig = HmacUtil.hmacSha256Base64(canonical, "active-open-secret-001");

            EntityExchangeResult<Map> result = webTestClient.post()
                    .uri("/api/open/merchant/inspect-context")
                    .header("X-Forwarded-For", "203.0.113.88")
                    .header("X-Open-App", "open-active")
                    .header("X-Open-Ts", ts)
                    .header("X-Open-Nonce", nonce)
                    .header("X-Open-Sig", sig)
                    .header(tokenName, tokenValue)
                    .cookie(tokenName, tokenValue)
                    .contentType(MediaType.APPLICATION_JSON)
                    .bodyValue(body)
                    .exchange()
                    .expectStatus().isOk()
                    .expectBody(Map.class)
                    .returnResult();

            Map<String, Object> respBody = result.getResponseBody();
            assertNotNull(respBody);
            assertEquals(200, ((Number) respBody.get("code")).intValue());
            Map<String, String> data = (Map<String, String>) respBody.get("data");
            assertNotNull(data);
            assertEquals("open-active", data.get("x-sign-app-id"));
            assertEquals("tenant-open-88", data.get("x-tenant-id"));
            assertEquals("GOLD", data.get("x-partner-tier"));
            assertFalse(data.containsKey("x-user-id"));
            String sameToken = data.get("same-token");
            assertNotNull(sameToken);
            assertDoesNotThrow(() -> SaSameUtil.checkToken(sameToken));
        }
    }
}
