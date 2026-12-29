package io.github.atengk.cloud.sample.gateway;

import io.github.atengk.boot.core.util.RsaUtil;
import io.github.atengk.cloud.gateway.model.GatewayCorsPolicy;
import io.github.atengk.cloud.gateway.spi.ReactiveCorsOriginProvider;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.core.annotation.Order;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.EntityExchangeResult;
import org.springframework.test.web.reactive.server.WebTestClient;
import org.springframework.web.reactive.function.BodyInserters;
import reactor.core.publisher.Mono;

import java.security.KeyPair;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link SampleGatewayApplication} 动态路径级 CORS、开放标准协议透传与诊断端点端到端集成测试
 *
 * @author Ateng
 * @since 2026-12-14
 */
@DisplayName("网关动态路径级 CORS 与开放标准协议端到端集成测试")
class SampleGatewayDynamicCorsAndProtocolIntegrationTest {

    static class DynamicCorsBeanConfig {

        @Bean
        @Order(1)
        public ReactiveCorsOriginProvider oauth2DynamicCorsProvider() {
            return exchange -> {
                String path = exchange.getRequest().getPath().value();
                if (path.startsWith("/oauth2/")) {
                    return Mono.just(GatewayCorsPolicy.builder()
                            .allowedOrigin("https://oauth-partner.example.com")
                            .allowedMethods(List.of("GET", "POST", "OPTIONS"))
                            .allowedHeaders(List.of("Authorization", "Content-Type"))
                            .exposedHeaders(List.of("X-Custom-OAuth"))
                            .allowCredentials(true)
                            .build());
                }
                return Mono.empty();
            };
        }
    }

    @Nested
    @SpringBootTest(
            webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
            properties = {
                    "ateng.cloud.gateway.sign.enabled=true",
                    "ateng.cloud.gateway.sign.exclude-paths[0]=/oauth2/**",
                    "ateng.cloud.gateway.sign.exclude-paths[1]=/.well-known/**",
                    "ateng.cloud.gateway.sign.exclude-paths[2]=/sample/cloud/gateway/protocol/**",
                    "ateng.cloud.gateway.sign.exclude-paths[3]=/actuator/**",
                    "ateng.cloud.gateway.sign.exclude-paths[4]=/api/auth/**",
                    "ateng.cloud.gateway.sign.exclude-paths[5]=/sample/cloud/gateway/auth/**",
                    "ateng.cloud.gateway.crypto.enabled=true",
                    "ateng.cloud.gateway.crypto.exclude-paths[0]=/oauth2/**",
                    "ateng.cloud.gateway.crypto.exclude-paths[1]=/.well-known/**",
                    "ateng.cloud.gateway.crypto.exclude-paths[2]=/sample/cloud/gateway/protocol/**",
                    "ateng.cloud.gateway.crypto.exclude-paths[3]=/actuator/**",
                    "ateng.cloud.gateway.crypto.exclude-paths[4]=/api/auth/**",
                    "ateng.cloud.gateway.crypto.exclude-paths[5]=/sample/cloud/gateway/auth/**",
                    "ateng.cloud.gateway.cors.enabled=true",
                    "ateng.cloud.gateway.cors.rules[0].path-patterns[0]=/.well-known/**",
                    "ateng.cloud.gateway.cors.rules[0].public-read-only=true",
                    "spring.cloud.gateway.globalcors.cors-configurations[/**].allowed-origin-patterns[0]=https://legacy-global.example.com",
                    "spring.cloud.gateway.globalcors.cors-configurations[/**].allowed-methods[0]=*",
                    "spring.cloud.gateway.globalcors.cors-configurations[/**].allowed-headers[0]=*",
                    "spring.cloud.nacos.discovery.enabled=false",
                    "spring.cloud.nacos.config.enabled=false"
            }
    )
    @Import(DynamicCorsBeanConfig.class)
    @DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
    @DisplayName("动态 CORS + OIDC/OAuth2 协议透传 + 公开只读无凭证 + 诊断校验")
    class DynamicCorsAndOpenProtocolTests {

        private static final KeyPair SERVER_KP = RsaUtil.generateKeyPair(2048);
        private static final KeyPair CLIENT_KP = RsaUtil.generateKeyPair(2048);

        @DynamicPropertySource
        static void registerKeys(DynamicPropertyRegistry registry) {
            registry.add("ateng.cloud.gateway.crypto.rsa-server-private-key",
                    () -> RsaUtil.encodePrivateKeyBase64(SERVER_KP.getPrivate()));
            registry.add("ateng.cloud.gateway.crypto.rsa-client-public-key",
                    () -> RsaUtil.encodePublicKeyBase64(CLIENT_KP.getPublic()));
        }

        @LocalServerPort
        private int port;

        private WebTestClient client() {
            return WebTestClient.bindToServer()
                    .baseUrl("http://localhost:" + port)
                    .build();
        }

        @Test
        @DisplayName("注册 Origin 预检与 form-urlencoded Token 请求全绿且零会话泄漏、未注册 Origin 403")
        @SuppressWarnings("unchecked")
        void shouldAllowRegisteredOriginAndRejectUnregisteredForOAuth2() {
            WebTestClient nettyClient = client();

            // 1. OPTIONS 预检放行合法注册来源
            nettyClient.options()
                    .uri("/oauth2/token")
                    .header(HttpHeaders.ORIGIN, "HTTPS://oauth-partner.example.com:443")
                    .header(HttpHeaders.ACCESS_CONTROL_REQUEST_METHOD, "POST")
                    .header(HttpHeaders.ACCESS_CONTROL_REQUEST_HEADERS, "Authorization, Content-Type")
                    .exchange()
                    .expectStatus().isOk()
                    .expectHeader().valueEquals(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN, "https://oauth-partner.example.com")
                    .expectHeader().valueEquals(HttpHeaders.ACCESS_CONTROL_ALLOW_CREDENTIALS, "true")
                    .expectHeader().exists(HttpHeaders.VARY);

            // 2. 先获取真实 Sa-Token 会话 Cookie，验证携带该 Cookie 访问 /oauth2/token 时绝不泄漏操作员身份
            EntityExchangeResult<Map> loginResult = nettyClient.get()
                    .uri("/api/auth/login?userId=10001&tenantId=tenant-888")
                    .exchange()
                    .expectStatus().isOk()
                    .expectBody(Map.class)
                    .returnResult();
            Map<String, Object> loginData = (Map<String, Object>) loginResult.getResponseBody().get("data");
            assertNotNull(loginData);
            String tokenName = (String) loginData.get("tokenName");
            String tokenValue = (String) loginData.get("tokenValue");

            // 3. 正式 POST /oauth2/token：form-urlencoded + Basic Auth + 真实管理员 Cookie
            EntityExchangeResult<Map> tokenResult = nettyClient.post()
                    .uri("/oauth2/token")
                    .header(HttpHeaders.ORIGIN, "https://oauth-partner.example.com")
                    .header(HttpHeaders.AUTHORIZATION, "Basic ZGVtbzpwYXNz")
                    .cookie(tokenName, tokenValue)
                    .contentType(MediaType.APPLICATION_FORM_URLENCODED)
                    .body(BodyInserters.fromFormData("grant_type", "authorization_code")
                            .with("client_id", "spa-client-1")
                            .with("code", "auth-code-999"))
                    .exchange()
                    .expectStatus().isOk()
                    .expectHeader().valueEquals(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN, "https://oauth-partner.example.com")
                    .expectHeader().valueEquals(HttpHeaders.ACCESS_CONTROL_ALLOW_CREDENTIALS, "true")
                    .expectBody(Map.class)
                    .returnResult();

            String exposeHeaders = tokenResult.getResponseHeaders().getFirst(HttpHeaders.ACCESS_CONTROL_EXPOSE_HEADERS);
            assertNotNull(exposeHeaders);
            assertTrue(exposeHeaders.contains("X-Custom-OAuth"));

            Map<String, Object> body = tokenResult.getResponseBody();
            assertEquals(200, body.get("code"));
            Map<String, Object> data = (Map<String, Object>) body.get("data");
            assertEquals("authorization_code", data.get("grantType"));
            assertEquals("spa-client-1", data.get("clientId"));
            assertEquals("auth-code-999", data.get("code"));
            assertEquals("Basic ZGVtbzpwYXNz", data.get("authorization"));
            assertEquals(Boolean.TRUE, data.get("sameTokenPresent"));
            assertEquals(null, data.get("userIdHeader"));
            assertEquals(null, data.get("tenantIdHeader"));

            // 4. 下游 RFC 6749 HTTP 400 错误 JSON 零污染透传
            nettyClient.post()
                    .uri("/oauth2/token")
                    .header(HttpHeaders.ORIGIN, "https://oauth-partner.example.com")
                    .contentType(MediaType.APPLICATION_FORM_URLENCODED)
                    .body(BodyInserters.fromFormData("grant_type", "invalid_grant"))
                    .exchange()
                    .expectStatus().isBadRequest()
                    .expectHeader().valueEquals(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN, "https://oauth-partner.example.com")
                    .expectBody()
                    .jsonPath("$.error").isEqualTo("invalid_grant")
                    .jsonPath("$.error_description").isEqualTo("authorization code expired");

            // 5. 未注册 Origin（含仅在 globalcors 中的 legacy Origin 与默认未 Opt-in 的 tauri://localhost）均被 403 精确拒止
            for (String rejectedOrigin : List.of(
                    "https://untrusted-spa.example.com",
                    "https://legacy-global.example.com",
                    "tauri://localhost")) {
                nettyClient.options()
                        .uri("/oauth2/token")
                        .header(HttpHeaders.ORIGIN, rejectedOrigin)
                        .header(HttpHeaders.ACCESS_CONTROL_REQUEST_METHOD, "POST")
                        .exchange()
                        .expectStatus().isForbidden()
                        .expectHeader().doesNotExist(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN);

                nettyClient.post()
                        .uri("/oauth2/token")
                        .header(HttpHeaders.ORIGIN, rejectedOrigin)
                        .contentType(MediaType.APPLICATION_FORM_URLENCODED)
                        .body(BodyInserters.fromFormData("grant_type", "authorization_code"))
                        .exchange()
                        .expectStatus().isForbidden()
                        .expectHeader().doesNotExist(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN);
            }
        }

        @Test
        @DisplayName("/.well-known/* 公开只读放行 GET 并剥离下游 Allow-Credentials、普通路径退让 globalcors、诊断准确报告")
        void shouldSupportWellKnownPublicReadOnlyGlobalCorsFallbackAndPanoramaDiagnostics() {
            WebTestClient nettyClient = client();

            // 1. /.well-known/openid-configuration 公开只读 GET 放行且剥离下游偷写的 Allow-Credentials: true
            nettyClient.get()
                    .uri("/.well-known/openid-configuration")
                    .header(HttpHeaders.ORIGIN, "https://any-third-party.example.com")
                    .exchange()
                    .expectStatus().isOk()
                    .expectHeader().valueEquals(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN, "*")
                    .expectHeader().doesNotExist(HttpHeaders.ACCESS_CONTROL_ALLOW_CREDENTIALS)
                    .expectBody()
                    .jsonPath("$.issuer").isEqualTo("https://auth.example.com");

            // 2. /.well-known/* 跨站 POST 被 403 阻断
            nettyClient.post()
                    .uri("/.well-known/openid-configuration")
                    .header(HttpHeaders.ORIGIN, "https://any-third-party.example.com")
                    .exchange()
                    .expectStatus().isForbidden();

            // 3. 普通路径未命中任何动态 Provider -> 平滑退让现网 globalcors 放行
            nettyClient.options()
                    .uri("/api/auth/login")
                    .header(HttpHeaders.ORIGIN, "https://legacy-global.example.com")
                    .header(HttpHeaders.ACCESS_CONTROL_REQUEST_METHOD, "GET")
                    .exchange()
                    .expectStatus().isOk()
                    .expectHeader().valueEquals(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN, "https://legacy-global.example.com");

            // 4. 全景诊断报告准确反映动态 CORS 与匿名通道统计
            nettyClient.get()
                    .uri("/actuator/atengGateway")
                    .exchange()
                    .expectStatus().isOk()
                    .expectBody()
                    .jsonPath("$.edgeSecurity.dynamicCorsEnabled").isEqualTo(true)
                    .jsonPath("$.edgeSecurity.dynamicCorsProviderCount").isEqualTo(2)
                    .jsonPath("$.edgeSecurity.overlappingExcludeAndAnonymousCount").isEqualTo(0)
                    .jsonPath("$.edgeSecurity.protocolBoundaryWarnings").isEmpty()
                    .jsonPath("$.edgeSecurity.anonymousOnlyPathsCount").value(count ->
                            assertTrue(((Number) count).intValue() >= 3));
        }
    }

    @Nested
    @SpringBootTest(
            webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
            properties = {
                    "ateng.cloud.gateway.sign.enabled=false",
                    "ateng.cloud.gateway.crypto.enabled=false",
                    "spring.cloud.gateway.globalcors.cors-configurations[/**].allowed-origin-patterns[0]=https://legacy-global.example.com",
                    "spring.cloud.gateway.globalcors.cors-configurations[/**].allowed-methods[0]=*",
                    "spring.cloud.gateway.globalcors.cors-configurations[/**].allowed-headers[0]=*",
                    "spring.cloud.nacos.discovery.enabled=false",
                    "spring.cloud.nacos.config.enabled=false"
            }
    )
    @DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
    @DisplayName("未配置动态 CORS Provider 与 rules 时 100% 向后兼容既有 globalcors")
    class BackwardCompatibleGlobalCorsTests {

        @LocalServerPort
        private int port;

        @Test
        @DisplayName("未注册动态 CORS 时由既有 globalcors 处理预检且全景诊断显示 dynamicCorsEnabled=false")
        void shouldPreserveExistingGlobalCorsWhenDynamicCorsNotConfigured() {
            WebTestClient nettyClient = WebTestClient.bindToServer()
                    .baseUrl("http://localhost:" + port)
                    .build();

            nettyClient.options()
                    .uri("/oauth2/token")
                    .header(HttpHeaders.ORIGIN, "https://legacy-global.example.com")
                    .header(HttpHeaders.ACCESS_CONTROL_REQUEST_METHOD, "POST")
                    .exchange()
                    .expectStatus().isOk()
                    .expectHeader().valueEquals(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN, "https://legacy-global.example.com");

            nettyClient.options()
                    .uri("/oauth2/token")
                    .header(HttpHeaders.ORIGIN, "https://untrusted.example.com")
                    .header(HttpHeaders.ACCESS_CONTROL_REQUEST_METHOD, "POST")
                    .exchange()
                    .expectStatus().isForbidden();

            nettyClient.get()
                    .uri("/actuator/atengGateway")
                    .exchange()
                    .expectStatus().isOk()
                    .expectBody()
                    .jsonPath("$.edgeSecurity.dynamicCorsEnabled").isEqualTo(false)
                    .jsonPath("$.edgeSecurity.dynamicCorsProviderCount").isEqualTo(0);
        }
    }

    @Nested
    @SpringBootTest(
            webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
            properties = {
                    "ateng.cloud.gateway.sign.enabled=false",
                    "ateng.cloud.gateway.crypto.enabled=false",
                    "ateng.cloud.gateway.cors.enabled=true",
                    "ateng.cloud.gateway.cors.allowed-custom-schemes[0]=tauri",
                    "ateng.cloud.gateway.cors.rules[0].path-patterns[0]=/oauth2/**",
                    "ateng.cloud.gateway.cors.rules[0].allowed-origins[0]=tauri://localhost",
                    "ateng.cloud.gateway.cors.rules[0].allowed-methods[0]=GET",
                    "ateng.cloud.gateway.cors.rules[0].allowed-methods[1]=POST",
                    "ateng.cloud.gateway.cors.rules[0].allowed-methods[2]=OPTIONS",
                    "ateng.cloud.gateway.cors.rules[0].allow-credentials=true",
                    "ateng.cloud.gateway.cors.rules[1].path-patterns[0]=/.well-known/**",
                    "ateng.cloud.gateway.cors.rules[1].public-read-only=true",
                    "spring.cloud.nacos.discovery.enabled=false",
                    "spring.cloud.nacos.config.enabled=false"
            }
    )
    @DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
    @DisplayName("Opt-in allowed-custom-schemes 放行桌面壳 tauri://localhost 并拦截未放行与危险协议")
    class CustomOriginSchemeOptInTests {

        @LocalServerPort
        private int port;

        private WebTestClient client() {
            return WebTestClient.bindToServer()
                    .baseUrl("http://localhost:" + port)
                    .build();
        }

        @Test
        @DisplayName("真实 Netty 端到端验证 tauri://localhost 预检/实际请求与公开只读发现放行，同时拦截未授权及危险协议")
        void shouldAllowOptInTauriOriginAndRejectUnlistedOrDangerousSchemes() {
            WebTestClient nettyClient = client();

            // 1. OPTIONS 预检放行 TAURI://LocalHost/ 并输出规范化 tauri://localhost
            nettyClient.options()
                    .uri("/oauth2/token")
                    .header(HttpHeaders.ORIGIN, "TAURI://LocalHost/")
                    .header(HttpHeaders.ACCESS_CONTROL_REQUEST_METHOD, "POST")
                    .header(HttpHeaders.ACCESS_CONTROL_REQUEST_HEADERS, "Authorization, Content-Type")
                    .exchange()
                    .expectStatus().isOk()
                    .expectHeader().valueEquals(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN, "tauri://localhost")
                    .expectHeader().valueEquals(HttpHeaders.ACCESS_CONTROL_ALLOW_CREDENTIALS, "true")
                    .expectHeader().exists(HttpHeaders.VARY);

            // 2. 实际 POST /oauth2/token 放行 tauri://localhost
            nettyClient.post()
                    .uri("/oauth2/token")
                    .header(HttpHeaders.ORIGIN, "tauri://localhost")
                    .contentType(MediaType.APPLICATION_FORM_URLENCODED)
                    .body(BodyInserters.fromFormData("grant_type", "authorization_code")
                            .with("client_id", "tauri-desktop-client")
                            .with("code", "desktop-code-1"))
                    .exchange()
                    .expectStatus().isOk()
                    .expectHeader().valueEquals(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN, "tauri://localhost")
                    .expectHeader().valueEquals(HttpHeaders.ACCESS_CONTROL_ALLOW_CREDENTIALS, "true")
                    .expectBody()
                    .jsonPath("$.code").isEqualTo(200)
                    .jsonPath("$.data.clientId").isEqualTo("tauri-desktop-client");

            // 3. 公开只读 /.well-known/openid-configuration 放行已 Opt-in 的 tauri://localhost（返回 * 且无凭证头）
            nettyClient.get()
                    .uri("/.well-known/openid-configuration")
                    .header(HttpHeaders.ORIGIN, "tauri://localhost")
                    .exchange()
                    .expectStatus().isOk()
                    .expectHeader().valueEquals(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN, "*")
                    .expectHeader().doesNotExist(HttpHeaders.ACCESS_CONTROL_ALLOW_CREDENTIALS);

            // 4. 未在 allowed-custom-schemes 声明的协议与永久危险协议均强制 403 且不回写 ACAO
            for (String rejectedOrigin : List.of("capacitor://localhost", "file://localhost", "javascript:alert(1)")) {
                nettyClient.options()
                        .uri("/oauth2/token")
                        .header(HttpHeaders.ORIGIN, rejectedOrigin)
                        .header(HttpHeaders.ACCESS_CONTROL_REQUEST_METHOD, "POST")
                        .exchange()
                        .expectStatus().isForbidden()
                        .expectHeader().doesNotExist(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN);
            }
        }
    }
}
