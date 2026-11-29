package io.github.atengk.cloud.gateway.autoconfigure;

import io.github.atengk.cloud.gateway.actuator.GatewayPanoramaEndpoint;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.actuate.endpoint.EndpointId;
import org.springframework.boot.actuate.endpoint.web.PathMapper;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.context.runner.ReactiveWebApplicationContextRunner;
import org.springframework.boot.web.context.WebServerInitializedEvent;
import org.springframework.context.ApplicationListener;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * AtengGatewayActuatorAutoConfiguration 端点装配、PathMapper 开关与双端口隔离端到端测试
 *
 * @author Ateng
 * @since 2026-11-28
 */
@DisplayName("AtengGatewayActuatorAutoConfiguration 端点安全收敛测试")
class AtengGatewayActuatorAutoConfigurationTest {

    private static final HttpClient HTTP_CLIENT = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(3))
            .build();

    private final ReactiveWebApplicationContextRunner reactiveRunner = new ReactiveWebApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(AtengGatewayActuatorAutoConfiguration.class));

    @Test
    @DisplayName("默认装配 GatewayPanoramaEndpoint，移除主业务端口旁路 RouterFunction，PathMapper 默认不启用")
    void shouldRegisterEndpointWithoutHyphenatedBypassByDefault() {
        reactiveRunner.run(context -> {
            assertThat(context).hasSingleBean(GatewayPanoramaEndpoint.class);
            assertThat(context).doesNotHaveBean("atengGatewayHyphenatedRouter");
            assertThat(context).doesNotHaveBean("atengGatewayEndpointPathMapper");
        });
    }

    @Test
    @DisplayName("ateng.cloud.gateway.endpoint.enabled=false 时彻底跳过端点及 PathMapper 装配")
    void shouldDisableEndpointWhenPropertyFalse() {
        reactiveRunner
                .withPropertyValues(
                        "ateng.cloud.gateway.endpoint.enabled=false",
                        "ateng.cloud.gateway.endpoint.hyphenated-path=true"
                )
                .run(context -> {
                    assertThat(context).doesNotHaveBean(GatewayPanoramaEndpoint.class);
                    assertThat(context).doesNotHaveBean("atengGatewayEndpointPathMapper");
                });
    }

    @Test
    @DisplayName("开启 hyphenated-path=true 注册 Actuator PathMapper，且用户显式 path-mapping 覆盖时自动让位")
    void shouldRegisterPathMapperAndYieldToExplicitMapping() {
        reactiveRunner
                .withPropertyValues("ateng.cloud.gateway.endpoint.hyphenated-path=true")
                .run(context -> {
                    assertThat(context).hasBean("atengGatewayEndpointPathMapper");
                    PathMapper mapper = context.getBean("atengGatewayEndpointPathMapper", PathMapper.class);
                    assertThat(mapper.getRootPath(EndpointId.of("atengGateway"))).isEqualTo("ateng-gateway");
                    assertThat(mapper.getRootPath(EndpointId.of("health"))).isNull();
                });

        reactiveRunner
                .withPropertyValues(
                        "ateng.cloud.gateway.endpoint.hyphenated-path=true",
                        "management.endpoints.web.path-mapping.atengGateway=custom-gw"
                )
                .run(context -> {
                    PathMapper mapper = context.getBean("atengGatewayEndpointPathMapper", PathMapper.class);
                    assertThat(mapper.getRootPath(EndpointId.of("atengGateway"))).isNull();
                });
    }

    @Test
    @DisplayName("真实 Netty 双端口物理隔离验证：主业务端口彻底不可达 /actuator/ateng*，管理端口严格受 exposure.include 与 hyphenated-path 控制")
    void shouldIsolateEndpointOnManagementPortAndRespectExposureInclude() throws Exception {
        // 1. 默认 exposure.include=health,atengGateway & hyphenated-path=false：仅管理端口 /actuator/atengGateway 放行
        try (ConfigurableApplicationContext context = startReactiveGateway(
                "server.port=0",
                "management.server.port=0",
                "management.server.address=127.0.0.1",
                "management.endpoints.web.exposure.include=health,atengGateway"
        )) {
            PortCaptureListener ports = context.getBean(PortCaptureListener.class);
            int serverPort = ports.getServerPort();
            int managementPort = ports.getManagementPort();
            assertThat(serverPort).isPositive();
            assertThat(managementPort).isPositive().isNotEqualTo(serverPort);

            assertThat(get("http://127.0.0.1:" + serverPort + "/ping").statusCode()).isEqualTo(200);
            assertThat(get("http://127.0.0.1:" + serverPort + "/actuator/atengGateway").statusCode()).isEqualTo(404);
            assertThat(get("http://127.0.0.1:" + serverPort + "/actuator/ateng-gateway").statusCode()).isEqualTo(404);

            HttpResponse<String> mgmtDefault = get("http://127.0.0.1:" + managementPort + "/actuator/atengGateway");
            assertThat(mgmtDefault.statusCode()).isEqualTo(200);
            assertThat(mgmtDefault.body()).contains("\"status\":\"UP\"");
            assertThat(get("http://127.0.0.1:" + managementPort + "/actuator/ateng-gateway").statusCode()).isEqualTo(404);
        }

        // 2. 开启 hyphenated-path=true：管理端口通过 Actuator 原生 PathMapper 映射为 /actuator/ateng-gateway
        try (ConfigurableApplicationContext context = startReactiveGateway(
                "server.port=0",
                "management.server.port=0",
                "management.server.address=127.0.0.1",
                "ateng.cloud.gateway.endpoint.hyphenated-path=true",
                "management.endpoints.web.exposure.include=health,atengGateway"
        )) {
            PortCaptureListener ports = context.getBean(PortCaptureListener.class);
            assertThat(get("http://127.0.0.1:" + ports.getServerPort() + "/actuator/ateng-gateway").statusCode()).isEqualTo(404);
            HttpResponse<String> mgmtHyphen = get("http://127.0.0.1:" + ports.getManagementPort() + "/actuator/ateng-gateway");
            assertThat(mgmtHyphen.statusCode()).isEqualTo(200);
            assertThat(mgmtHyphen.body()).contains("\"status\":\"UP\"");
            assertThat(get("http://127.0.0.1:" + ports.getManagementPort() + "/actuator/atengGateway").statusCode()).isEqualTo(404);
        }

        // 3. exposure.include 仅保留 health 时，即便开启 hyphenated-path 也彻底不暴露
        try (ConfigurableApplicationContext context = startReactiveGateway(
                "server.port=0",
                "management.server.port=0",
                "management.server.address=127.0.0.1",
                "ateng.cloud.gateway.endpoint.hyphenated-path=true",
                "management.endpoints.web.exposure.include=health"
        )) {
            PortCaptureListener ports = context.getBean(PortCaptureListener.class);
            assertThat(get("http://127.0.0.1:" + ports.getManagementPort() + "/actuator/ateng-gateway").statusCode()).isEqualTo(404);
            assertThat(get("http://127.0.0.1:" + ports.getManagementPort() + "/actuator/atengGateway").statusCode()).isEqualTo(404);
        }
    }

    private static ConfigurableApplicationContext startReactiveGateway(String... extraProperties) {
        String[] base = {
                "spring.main.banner-mode=off",
                "spring.application.name=test-gateway-actuator-isolation",
                "spring.cloud.nacos.discovery.enabled=false",
                "spring.cloud.nacos.config.enabled=false"
        };
        String[] cliArgs = new String[base.length + extraProperties.length];
        for (int i = 0; i < base.length; i++) {
            cliArgs[i] = "--" + base[i];
        }
        for (int i = 0; i < extraProperties.length; i++) {
            cliArgs[base.length + i] = "--" + extraProperties[i];
        }
        return new SpringApplicationBuilder(DualPortGatewayApp.class)
                .web(WebApplicationType.REACTIVE)
                .run(cliArgs);
    }

    private static HttpResponse<String> get(String url) throws Exception {
        return HTTP_CLIENT.send(
                HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(3)).GET().build(),
                HttpResponse.BodyHandlers.ofString()
        );
    }

    @SpringBootConfiguration
    @EnableAutoConfiguration
    static class DualPortGatewayApp {

        @RestController
        static class DummyController {

            @GetMapping("/ping")
            Map<String, String> ping() {
                return Map.of("status", "ok");
            }
        }

        @Bean
        PortCaptureListener portCaptureListener() {
            return new PortCaptureListener();
        }
    }

    static class PortCaptureListener implements ApplicationListener<WebServerInitializedEvent> {

        private volatile int serverPort = -1;
        private volatile int managementPort = -1;

        @Override
        public void onApplicationEvent(WebServerInitializedEvent event) {
            String ns = event.getApplicationContext().getServerNamespace();
            int port = event.getWebServer().getPort();
            if ("management".equals(ns)) {
                this.managementPort = port;
            } else {
                this.serverPort = port;
            }
        }

        int getServerPort() {
            return serverPort;
        }

        int getManagementPort() {
            return managementPort;
        }
    }
}
