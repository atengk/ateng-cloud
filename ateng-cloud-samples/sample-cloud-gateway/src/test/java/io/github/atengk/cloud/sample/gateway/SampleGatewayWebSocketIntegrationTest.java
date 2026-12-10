package io.github.atengk.cloud.sample.gateway;

import cn.dev33.satoken.SaManager;
import cn.dev33.satoken.same.SaSameUtil;
import io.github.atengk.boot.core.util.RsaUtil;
import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.reactive.AutoConfigureWebTestClient;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.cloud.gateway.config.HttpClientProperties;
import org.springframework.cloud.gateway.route.RouteLocator;
import org.springframework.cloud.gateway.route.builder.RouteLocatorBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import reactor.netty.DisposableServer;
import reactor.netty.http.client.HttpClient;
import reactor.netty.http.client.WebsocketClientSpec;
import reactor.netty.http.server.HttpServer;
import reactor.netty.http.server.WebsocketServerSpec;

import java.security.KeyPair;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link SampleGatewayApplication} WebSocket 握手全链路安全加固与大帧代理端到端集成测试
 *
 * <p>基于真实 Reactor Netty 嵌入式下游 WebSocket 服务端验证：
 * <ul>
 *     <li>短票据换取受信身份头（{@code X-User-Id}/{@code X-Tenant-Id}/{@code SA-SAME-TOKEN}）及租户防切换锁定；</li>
 *     <li>URI 仅剥离命中的票据参数且完整保留业务 Query；</li>
 *     <li>{@code Sec-WebSocket-Protocol} Bearer 令牌多格式剥离并保留协商子协议；</li>
 *     <li>{@code GatewayCryptoFilter} 严禁阻断合法 {@code GET + Upgrade: websocket} 握手（非 WS 仍受强制加密护栏约束）；</li>
 *     <li>{@code ateng.cloud.gateway.websocket.max-frame-payload-length=1MB} 穿透代理 200KB（>64KB）大帧并支持 16 并发防重放。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-12-10
 */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "ateng.cloud.gateway.sign.enabled=false",
                "ateng.cloud.gateway.security.ws-ticket.enabled=true",
                "ateng.cloud.gateway.security.ws-ticket.strip-query-param=true",
                "ateng.cloud.gateway.security.strip-subprotocol-bearer=true",
                "ateng.cloud.gateway.tenant.allow-header=true",
                "ateng.cloud.gateway.tenant.allow-super-admin-switch=true",
                "ateng.cloud.gateway.tenant.platform-tenant-ids[0]=t-ws-locked",
                "ateng.cloud.gateway.crypto.enabled=true",
                "ateng.cloud.gateway.crypto.required=true",
                "ateng.cloud.gateway.crypto.algorithm=RSA_AES_GCM",
                "ateng.cloud.gateway.crypto.response-key-mode=REQUEST_SESSION_KEY",
                "ateng.cloud.gateway.crypto.active-key-id=v1",
                "ateng.cloud.gateway.websocket.max-frame-payload-length=1MB",
                "ateng.cloud.gateway.websocket.proxy-ping=true",
                "spring.cloud.nacos.discovery.enabled=false",
                "spring.cloud.nacos.config.enabled=false"
        }
)
@AutoConfigureWebTestClient(timeout = "15000")
@Import(SampleGatewayWebSocketIntegrationTest.WebSocketBackendRouteConfig.class)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@DisplayName("WebSocket 网关握手短票据、子协议脱敏、Crypto绕行与大帧代理端到端测试")
class SampleGatewayWebSocketIntegrationTest {

    private static final KeyPair SERVER_KP = RsaUtil.generateKeyPair(2048);

    private static final AtomicReference<String> CAPTURED_DOWNSTREAM_URI = new AtomicReference<>();
    private static final AtomicReference<String> CAPTURED_USER_ID = new AtomicReference<>();
    private static final AtomicReference<String> CAPTURED_TENANT_ID = new AtomicReference<>();
    private static final AtomicReference<String> CAPTURED_SAME_TOKEN = new AtomicReference<>();
    private static final AtomicReference<String> CAPTURED_SUBPROTOCOL = new AtomicReference<>();
    private static volatile DisposableServer mockWsBackend;

    @LocalServerPort
    private int gatewayPort;

    @Autowired
    private WebTestClient webTestClient;

    @Autowired
    private HttpClientProperties httpClientProperties;

    @DynamicPropertySource
    static void registerCryptoProperties(DynamicPropertyRegistry registry) {
        registry.add("ateng.cloud.gateway.crypto.rsa-server-private-key",
                () -> RsaUtil.encodePrivateKeyBase64(SERVER_KP.getPrivate()));
    }

    @AfterEach
    void cleanupTicketState() {
        CAPTURED_DOWNSTREAM_URI.set(null);
        CAPTURED_USER_ID.set(null);
        CAPTURED_TENANT_ID.set(null);
        CAPTURED_SAME_TOKEN.set(null);
        CAPTURED_SUBPROTOCOL.set(null);
        SaManager.getSaTokenDao().delete("satoken:temp-token:ws-tk-e2e-1");
        SaManager.getSaTokenDao().delete("satoken:temp-token:ws-tk-race-1");
    }

    @AfterAll
    static void shutdownMockBackend() {
        if (mockWsBackend != null && !mockWsBackend.isDisposed()) {
            mockWsBackend.disposeNow();
        }
    }

    @Test
    @DisplayName("环境后置处理器应将 ateng.cloud.gateway.websocket 映射至 Spring Gateway HttpClientProperties")
    void testWebSocketPropertiesMappedToGatewayHttpClient() {
        assertNotNull(httpClientProperties.getWebsocket());
        assertEquals(1024 * 1024, httpClientProperties.getWebsocket().getMaxFramePayloadLength());
        assertTrue(httpClientProperties.getWebsocket().isProxyPing());
    }

    @Test
    @DisplayName("全真 WS 握手还原身份锁租户、剥离票据与 Bearer、绕行 CryptoFilter 并稳定代理 200KB 大帧")
    void testFullWebSocketHandshakeHardeningAndLargeFrameProxy() {
        // 写入模拟 TempTokenHelper 外层双引号包装短票据（声明 superAdmin=true，但握手必须锁定 t-ws-locked）
        String wrappedPayload = "\"{\\\"userId\\\":\\\"ws-u-100\\\",\\\"tenantId\\\":\\\"t-ws-locked\\\",\\\"superAdmin\\\":true}\"";
        SaManager.getSaTokenDao().set("satoken:temp-token:ws-tk-e2e-1", wrappedPayload, 60);

        // 非 WS 普通请求在 crypto.required=true + REQUEST_SESSION_KEY 下必须因缺少加密信封而被拒 400
        webTestClient.get()
                .uri("/api/crypto/spa/profile")
                .exchange()
                .expectStatus().isBadRequest();

        // 构造 200KB 大屏快照载荷（远超 Netty 默认 64KB 限制）
        String largePayload = "W".repeat(200 * 1024);

        String echoed = HttpClient.create()
                .responseTimeout(Duration.ofSeconds(10))
                .headers(h -> h.add(GatewayConstants.X_TENANT_ID, "tenant-hacked-target"))
                .websocket(WebsocketClientSpec.builder()
                        .maxFramePayloadLength(1024 * 1024)
                        .protocols("bearer, eyJjwt.secret.token, realtime.v1")
                        .build())
                .uri("ws://127.0.0.1:" + gatewayPort + "/ws/echo?ticket=ws-tk-e2e-1&room=screen-a")
                .handle((inbound, outbound) -> outbound.sendString(Mono.just(largePayload))
                        .then()
                        .thenMany(inbound.aggregateFrames(1024 * 1024).receive().asString().take(1)))
                .blockFirst(Duration.ofSeconds(10));

        assertEquals("ECHO:" + largePayload, echoed);

        // 校验下游服务端真实收到的零信任穿透状态
        assertEquals("ws-u-100", CAPTURED_USER_ID.get());
        assertEquals("t-ws-locked", CAPTURED_TENANT_ID.get(), "短票据锁定租户时即使超管亦禁止请求头覆写");
        assertTrue(SaSameUtil.isValid(CAPTURED_SAME_TOKEN.get()), "网关签发下游 Same-Token 必须合法");
        assertEquals("/ws/echo?room=screen-a", CAPTURED_DOWNSTREAM_URI.get(), "必须仅剥离 ticket 并保留 room");
        String downstreamProtocol = CAPTURED_SUBPROTOCOL.get();
        assertNotNull(downstreamProtocol);
        assertFalse(downstreamProtocol.contains("eyJjwt.secret.token"), "Subprotocol Bearer 令牌必须被剥离");
        assertTrue(downstreamProtocol.contains("realtime.v1"), "业务 RFC 6455 子协议必须保留协商");

        // 重放同一短票据必须严格阻断 401
        webTestClient.get()
                .uri("/ws/echo?ticket=ws-tk-e2e-1&room=screen-a")
                .header("Upgrade", "websocket")
                .header("Connection", "Upgrade")
                .exchange()
                .expectStatus().isUnauthorized();
    }

    @Test
    @DisplayName("16 并发握手同时争抢同一短票据时严格仅 1 次成功且缺失或伪造票据拒签 401")
    void testConcurrentWsTicketRaceAndInvalidReject() {
        SaManager.getSaTokenDao().set("satoken:temp-token:ws-tk-race-1",
                "{\"userId\":\"ws-race-u1\",\"tenantId\":\"t-race\"}", 60);

        List<Boolean> results = new CopyOnWriteArrayList<>();
        Flux.range(0, 16)
                .flatMap(i -> HttpClient.create()
                                .responseTimeout(Duration.ofSeconds(10))
                                .websocket(WebsocketClientSpec.builder().maxFramePayloadLength(256 * 1024).build())
                                .uri("ws://127.0.0.1:" + gatewayPort + "/ws/echo?ticket=ws-tk-race-1")
                                .handle((in, out) -> out.sendString(Mono.just("ping-" + i))
                                        .then()
                                        .thenMany(in.aggregateFrames(256 * 1024).receive().asString().take(1)))
                                .next()
                                .map(msg -> msg.startsWith("ECHO:ping-"))
                                .onErrorReturn(false)
                                .subscribeOn(Schedulers.boundedElastic()),
                        16)
                .doOnNext(results::add)
                .blockLast(Duration.ofSeconds(10));

        long successCount = results.stream().filter(Boolean::booleanValue).count();
        assertEquals(1L, successCount, "并发抢占同一短票据必须严格只有 1 个客户端成功建立 WS 通道");

        // 无票据且无 Sa-Token 登录态直接拒绝 401
        webTestClient.get()
                .uri("/ws/echo")
                .header("Upgrade", "websocket")
                .header("Connection", "Upgrade")
                .exchange()
                .expectStatus().isUnauthorized();
    }

    @TestConfiguration(proxyBeanMethods = false)
    static class WebSocketBackendRouteConfig {

        @Bean
        RouteLocator wsEchoRouteLocator(RouteLocatorBuilder builder) {
            if (mockWsBackend == null || mockWsBackend.isDisposed()) {
                mockWsBackend = HttpServer.create()
                        .host("127.0.0.1")
                        .port(0)
                        .route(routes -> routes.get("/ws/echo", (req, res) -> {
                            CAPTURED_DOWNSTREAM_URI.set(req.uri());
                            CAPTURED_USER_ID.set(req.requestHeaders().get(GatewayConstants.X_USER_ID));
                            CAPTURED_TENANT_ID.set(req.requestHeaders().get(GatewayConstants.X_TENANT_ID));
                            CAPTURED_SAME_TOKEN.set(req.requestHeaders().get(GatewayConstants.SA_SAME_TOKEN));
                            String downstreamProto = req.requestHeaders().get(GatewayConstants.SEC_WEBSOCKET_PROTOCOL);
                            CAPTURED_SUBPROTOCOL.set(downstreamProto);
                            WebsocketServerSpec.Builder specBuilder = WebsocketServerSpec.builder()
                                    .maxFramePayloadLength(1024 * 1024);
                            if (downstreamProto != null && !downstreamProto.isBlank()) {
                                specBuilder.protocols("realtime.v1,bearer");
                            }
                            return res.sendWebsocket(
                                    (inbound, outbound) -> outbound.sendString(
                                            inbound.aggregateFrames(1024 * 1024).receive().asString().map(msg -> "ECHO:" + msg)),
                                    specBuilder.build());
                        }))
                        .bindNow();
            }
            return builder.routes()
                    .route("sample-ws-echo-route", r -> r.path("/ws/**")
                            .uri("ws://127.0.0.1:" + mockWsBackend.port()))
                    .build();
        }
    }
}
