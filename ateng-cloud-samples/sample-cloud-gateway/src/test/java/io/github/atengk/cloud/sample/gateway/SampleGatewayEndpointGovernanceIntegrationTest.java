package io.github.atengk.cloud.sample.gateway;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.reactive.AutoConfigureWebTestClient;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.web.reactive.server.WebTestClient;

/**
 * 网关全景诊断端点 PathMapper 短横线映射开关集成测试
 *
 * @author Ateng
 * @since 2026-11-28
 */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "ateng.cloud.gateway.endpoint.hyphenated-path=true",
                "spring.cloud.nacos.discovery.enabled=false",
                "spring.cloud.nacos.config.enabled=false"
        }
)
@AutoConfigureWebTestClient(timeout = "15000")
@DisplayName("网关全景诊断端点 hyphenated-path=true 映射测试")
class SampleGatewayEndpointGovernanceIntegrationTest {

    @Autowired
    private WebTestClient webTestClient;

    @Test
    @DisplayName("开启 ateng.cloud.gateway.endpoint.hyphenated-path=true 时经 Actuator PathMapper 映射至 /actuator/ateng-gateway")
    void testHyphenatedPathMapperRoutesToAtengGateway() {
        webTestClient.get()
                .uri("/actuator/ateng-gateway")
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.status").isEqualTo("UP")
                .jsonPath("$.gatewayId").isEqualTo("sample-cloud-gateway");

        webTestClient.get()
                .uri("/actuator/atengGateway")
                .exchange()
                .expectStatus().isNotFound();
    }
}
