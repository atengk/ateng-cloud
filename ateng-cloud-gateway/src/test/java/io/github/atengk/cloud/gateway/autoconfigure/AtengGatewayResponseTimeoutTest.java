package io.github.atengk.cloud.gateway.autoconfigure;

import io.github.atengk.cloud.gateway.properties.AtengGatewayProperties;
import io.netty.channel.ChannelOption;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.jackson.JacksonAutoConfiguration;
import org.springframework.boot.test.context.runner.ReactiveWebApplicationContextRunner;
import org.springframework.cloud.gateway.config.HttpClientCustomizer;
import org.springframework.cloud.gateway.config.HttpClientProperties;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.mock.env.MockEnvironment;
import reactor.netty.http.client.HttpClient;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 网关超时基线与 Reactor Netty HttpClient 解耦契约测试
 *
 * @author Ateng
 * @since 2026-12-05
 */
class AtengGatewayResponseTimeoutTest {

    private final ReactiveWebApplicationContextRunner contextRunner = new ReactiveWebApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                    JacksonAutoConfiguration.class,
                    AtengGatewayAutoConfiguration.class
            ));

    @Test
    @DisplayName("EnvironmentPostProcessor：默认将 ateng.cloud.gateway.response-timeout 映射至 Spring Cloud Gateway response-timeout")
    void shouldPropagateDefaultResponseTimeoutToSpringCloudGateway() {
        ConfigurableEnvironment env = new MockEnvironment();
        new AtengGatewayEnvironmentPostProcessor().postProcessEnvironment(env, new SpringApplication(Object.class));

        assertThat(env.getProperty("spring.cloud.gateway.httpclient.response-timeout")).isEqualTo("10s");
    }

    @Test
    @DisplayName("EnvironmentPostProcessor：显式配置 spring.cloud.gateway.httpclient.response-timeout 时保持最高优先级不被覆盖")
    void shouldPreserveExplicitSpringCloudGatewayResponseTimeout() {
        MockEnvironment env = new MockEnvironment()
                .withProperty("ateng.cloud.gateway.response-timeout", "15s")
                .withProperty("spring.cloud.gateway.httpclient.response-timeout", "45s");
        new AtengGatewayEnvironmentPostProcessor().postProcessEnvironment(env, new SpringApplication(Object.class));

        assertThat(env.getProperty("spring.cloud.gateway.httpclient.response-timeout")).isEqualTo("45s");
    }

    @Test
    @DisplayName("EnvironmentPostProcessor：跟随自定义 ateng.cloud.gateway.response-timeout，且在 gateway 关闭时不注入默认值")
    void shouldMirrorCustomAtengResponseTimeoutAndSkipWhenDisabled() {
        MockEnvironment customEnv = new MockEnvironment()
                .withProperty("ateng.cloud.gateway.response-timeout", "25s");
        new AtengGatewayEnvironmentPostProcessor().postProcessEnvironment(customEnv, new SpringApplication(Object.class));
        assertThat(customEnv.getProperty("spring.cloud.gateway.httpclient.response-timeout")).isEqualTo("25s");

        MockEnvironment disabledEnv = new MockEnvironment()
                .withProperty("ateng.cloud.gateway.enabled", "false");
        new AtengGatewayEnvironmentPostProcessor().postProcessEnvironment(disabledEnv, new SpringApplication(Object.class));
        assertThat(disabledEnv.getProperty("spring.cloud.gateway.httpclient.response-timeout")).isNull();
    }

    @Test
    @DisplayName("gatewayHttpClientCustomizer：仅注入连接超时基线，不向全局 HttpClient 强写 Netty 级 responseTimeout")
    void shouldKeepConnectTimeoutOnlyAndAvoidGlobalNettyResponseTimeout() {
        contextRunner
                .withBean(HttpClientProperties.class, HttpClientProperties::new)
                .withPropertyValues(
                        "ateng.cloud.gateway.connect-timeout=4s",
                        "ateng.cloud.gateway.response-timeout=12s"
                )
                .run(context -> {
                    AtengGatewayProperties gatewayProps = context.getBean(AtengGatewayProperties.class);
                    HttpClientProperties scgProps = context.getBean(HttpClientProperties.class);
                    HttpClientCustomizer customizer = context.getBean(HttpClientCustomizer.class);

                    HttpClient customizedClient = customizer.customize(HttpClient.create());
                    assertThat(customizedClient.configuration().options().get(ChannelOption.CONNECT_TIMEOUT_MILLIS))
                            .isEqualTo(4000);
                    assertThat(customizedClient.configuration().responseTimeout())
                            .as("全局 HttpClient 不应硬写 Netty 级 responseTimeout，否则会绕过路由 metadata.response-timeout 并误杀 SSE 长连接")
                            .isNull();
                    assertThat(gatewayProps.getResponseTimeout()).isEqualTo(Duration.ofSeconds(12));
                    assertThat(scgProps.getResponseTimeout()).isEqualTo(Duration.ofSeconds(12));
                    assertThat(scgProps.getWebsocket().getMaxFramePayloadLength()).isEqualTo(512 * 1024);
                    assertThat(scgProps.getWebsocket().isProxyPing()).isTrue();
                });
    }

    @Test
    @DisplayName("EnvironmentPostProcessor：默认与自定义 WebSocket max-frame-payload-length 与 proxy-ping 对齐及显式原生配置优先")
    void shouldPropagateWebSocketPropertiesAndRespectExplicitOverrides() {
        MockEnvironment defaultEnv = new MockEnvironment();
        new AtengGatewayEnvironmentPostProcessor().postProcessEnvironment(defaultEnv, new SpringApplication(Object.class));
        assertThat(defaultEnv.getProperty("spring.cloud.gateway.httpclient.websocket.max-frame-payload-length"))
                .isEqualTo(String.valueOf(512 * 1024));
        assertThat(defaultEnv.getProperty("spring.cloud.gateway.httpclient.websocket.proxy-ping"))
                .isEqualTo("true");

        MockEnvironment customEnv = new MockEnvironment()
                .withProperty("ateng.cloud.gateway.websocket.max-frame-payload-length", "1MB")
                .withProperty("ateng.cloud.gateway.websocket.proxy-ping", "false");
        new AtengGatewayEnvironmentPostProcessor().postProcessEnvironment(customEnv, new SpringApplication(Object.class));
        assertThat(customEnv.getProperty("spring.cloud.gateway.httpclient.websocket.max-frame-payload-length"))
                .isEqualTo(String.valueOf(1024 * 1024));
        assertThat(customEnv.getProperty("spring.cloud.gateway.httpclient.websocket.proxy-ping"))
                .isEqualTo("false");

        MockEnvironment explicitNativeEnv = new MockEnvironment()
                .withProperty("ateng.cloud.gateway.websocket.max-frame-payload-length", "1MB")
                .withProperty("ateng.cloud.gateway.websocket.proxy-ping", "false")
                .withProperty("spring.cloud.gateway.httpclient.websocket.max-frame-payload-length", "262144")
                .withProperty("spring.cloud.gateway.httpclient.websocket.proxy-ping", "true");
        new AtengGatewayEnvironmentPostProcessor().postProcessEnvironment(explicitNativeEnv, new SpringApplication(Object.class));
        assertThat(explicitNativeEnv.getProperty("spring.cloud.gateway.httpclient.websocket.max-frame-payload-length"))
                .isEqualTo("262144");
        assertThat(explicitNativeEnv.getProperty("spring.cloud.gateway.httpclient.websocket.proxy-ping"))
                .isEqualTo("true");

        MockEnvironment disabledEnv = new MockEnvironment()
                .withProperty("ateng.cloud.gateway.enabled", "false");
        new AtengGatewayEnvironmentPostProcessor().postProcessEnvironment(disabledEnv, new SpringApplication(Object.class));
        assertThat(disabledEnv.getProperty("spring.cloud.gateway.httpclient.websocket.max-frame-payload-length")).isNull();

        MockEnvironment invalidSizeEnv = new MockEnvironment()
                .withProperty("ateng.cloud.gateway.websocket.max-frame-payload-length", "0B");
        assertThatThrownBy(() -> new AtengGatewayEnvironmentPostProcessor()
                .postProcessEnvironment(invalidSizeEnv, new SpringApplication(Object.class)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("gatewayHttpClientCustomizer：兜底同步 WebSocket 帧上限与 proxyPing 且不覆盖显式原生配置")
    void shouldFallbackAlignWebSocketHttpClientProperties() {
        contextRunner
                .withBean(HttpClientProperties.class, HttpClientProperties::new)
                .withPropertyValues(
                        "ateng.cloud.gateway.websocket.max-frame-payload-length=768KB",
                        "ateng.cloud.gateway.websocket.proxy-ping=false"
                )
                .run(context -> {
                    HttpClientProperties scgProps = context.getBean(HttpClientProperties.class);
                    assertThat(scgProps.getWebsocket().getMaxFramePayloadLength()).isEqualTo(768 * 1024);
                    assertThat(scgProps.getWebsocket().isProxyPing()).isFalse();
                });
    }
}
