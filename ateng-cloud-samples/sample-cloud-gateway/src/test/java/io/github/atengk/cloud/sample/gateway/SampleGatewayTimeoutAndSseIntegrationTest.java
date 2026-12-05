package io.github.atengk.cloud.sample.gateway;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.reactive.AutoConfigureWebTestClient;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.cloud.gateway.route.RouteLocator;
import org.springframework.cloud.gateway.route.builder.RouteLocatorBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.netty.DisposableServer;
import reactor.netty.http.server.HttpServer;

import java.nio.charset.StandardCharsets;
import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 真实 Netty 代理链路下路由级 response-timeout 放宽与 SSE 空闲心跳穿透集成测试
 *
 * @author Ateng
 * @since 2026-12-05
 */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "spring.cloud.nacos.discovery.enabled=false",
                "spring.cloud.nacos.config.enabled=false",
                "ateng.cloud.gateway.response-timeout=350ms",
                "ateng.cloud.gateway.security.sa-token-enabled=false",
                "ateng.cloud.gateway.security.ip-filter-enabled=false"
        }
)
@AutoConfigureWebTestClient(timeout = "15000")
@Import(SampleGatewayTimeoutAndSseIntegrationTest.TimeoutRouteTestConfig.class)
public class SampleGatewayTimeoutAndSseIntegrationTest {

    private static DisposableServer downstreamServer;

    @Autowired
    private WebTestClient webTestClient;

    @BeforeAll
    static void startDownstreamServer() {
        downstreamServer = HttpServer.create()
                .host("127.0.0.1")
                .port(0)
                .route(routes -> routes
                        .get("/slow-json", (req, res) -> Mono.delay(Duration.ofMillis(700))
                                .then(res.status(200)
                                        .header("Content-Type", MediaType.APPLICATION_JSON_VALUE)
                                        .sendString(Mono.just("{\"code\":200,\"data\":\"ok\"}"))
                                        .then()))
                        .get("/sse-idle", (req, res) -> res.status(200)
                                .header("Content-Type", MediaType.TEXT_EVENT_STREAM_VALUE)
                                .send(Flux.concat(
                                        Mono.just(":connected:1001\n\n"),
                                        Mono.delay(Duration.ofMillis(700))
                                                .map(tick -> "event: notice\ndata: {\"id\":1}\n\n")
                                ).map(chunk -> res.alloc().buffer().writeBytes(chunk.getBytes(StandardCharsets.UTF_8))))
                                .then()))
                .bindNow();
    }

    @AfterAll
    static void stopDownstreamServer() {
        if (downstreamServer != null) {
            downstreamServer.disposeNow();
        }
    }

    @Test
    @DisplayName("默认路由未放宽 response-timeout 时应在 350ms 触发 504 网关超时")
    void shouldTimeoutWith504OnDefaultRouteWhenDownstreamExceedsDefaultTimeout() {
        webTestClient.get()
                .uri("/proxy/default/slow-json")
                .exchange()
                .expectStatus().isEqualTo(504)
                .expectBody()
                .jsonPath("$.code").isEqualTo(504);
    }

    @Test
    @DisplayName("路由元数据放宽 metadata.response-timeout 后应穿透默认 350ms 上限并返回 200")
    void shouldRespectPerRouteMetadataResponseTimeoutRelaxation() {
        webTestClient.get()
                .uri("/proxy/relaxed/slow-json")
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.code").isEqualTo(200)
                .jsonPath("$.data").isEqualTo("ok");
    }

    @Test
    @DisplayName("SSE 长连接空闲等待超过默认 response-timeout 时不得触发 Netty ReadTimeoutException 断连")
    void shouldKeepSseStreamAliveAcrossIdleIntervalLongerThanDefaultResponseTimeout() {
        byte[] body = webTestClient.get()
                .uri("/proxy/sse/sse-idle")
                .accept(MediaType.TEXT_EVENT_STREAM)
                .exchange()
                .expectStatus().isOk()
                .expectHeader().contentTypeCompatibleWith(MediaType.TEXT_EVENT_STREAM)
                .expectBody()
                .returnResult()
                .getResponseBody();

        String text = new String(body == null ? new byte[0] : body, StandardCharsets.UTF_8);
        assertThat(text).contains(":connected:1001");
        assertThat(text).contains("event: notice");
        assertThat(text).contains("{\"id\":1}");
    }

    @TestConfiguration
    static class TimeoutRouteTestConfig {

        @Bean
        public RouteLocator timeoutTestRouteLocator(RouteLocatorBuilder builder) {
            String baseUri = "http://127.0.0.1:" + downstreamServer.port();
            return builder.routes()
                    .route("timeout-default-route", r -> r.path("/proxy/default/**")
                            .filters(f -> f.stripPrefix(2))
                            .uri(baseUri))
                    .route("timeout-relaxed-route", r -> r.path("/proxy/relaxed/**")
                            .filters(f -> f.stripPrefix(2))
                            .metadata("response-timeout", 2500)
                            .uri(baseUri))
                    .route("timeout-sse-route", r -> r.path("/proxy/sse/**")
                            .filters(f -> f.stripPrefix(2))
                            .metadata("response-timeout", 3000)
                            .uri(baseUri))
                    .build();
        }
    }
}
