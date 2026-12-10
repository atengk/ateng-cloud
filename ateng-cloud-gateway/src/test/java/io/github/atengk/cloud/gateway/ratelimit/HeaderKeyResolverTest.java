package io.github.atengk.cloud.gateway.ratelimit;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.atengk.cloud.gateway.autoconfigure.AtengGatewayAutoConfiguration;
import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import io.github.atengk.cloud.gateway.properties.AtengGatewayRateLimiterProperties;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ReactiveWebApplicationContextRunner;
import org.springframework.cloud.gateway.filter.ratelimit.KeyResolver;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import reactor.core.publisher.Mono;

import java.net.InetSocketAddress;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * 通用 HTTP 请求头维度限流键解析器 {@link HeaderKeyResolver} 单元测试
 *
 * @author Ateng
 * @since 2026-12-10
 */
@DisplayName("请求头限流键解析器单元测试")
class HeaderKeyResolverTest {

    @Test
    @DisplayName("默认读取 X-App-Key 请求头：不同 AppKey 获得独立限流桶并去除首尾空白")
    void testDifferentXAppKeyHeadersGetIsolatedBuckets() {
        HeaderKeyResolver resolver = new HeaderKeyResolver();

        MockServerWebExchange exA = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/open/orders")
                        .header(GatewayConstants.X_APP_KEY, "  app-alpha  ")
                        .build()
        );
        MockServerWebExchange exB = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/open/orders")
                        .header(GatewayConstants.X_APP_KEY, "app-beta")
                        .build()
        );

        String keyA = resolver.resolve(exA).block();
        String keyB = resolver.resolve(exB).block();

        assertEquals("app-alpha", keyA);
        assertEquals("app-beta", keyB);
        assertNotEquals(keyA, keyB);
    }

    @Test
    @DisplayName("缺少或空白 X-App-Key 请求头时安全回退客户端真实 IP 限流键")
    void testMissingOrBlankHeaderFallsBackToClientIp() {
        HeaderKeyResolver resolver = new HeaderKeyResolver();

        MockServerWebExchange exAttrIp = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/open/orders").build()
        );
        exAttrIp.getAttributes().put(GatewayConstants.ATTR_CLIENT_IP, "203.0.113.88");
        assertEquals("203.0.113.88", resolver.resolve(exAttrIp).block());

        MockServerWebExchange exBlankHeader = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/open/orders")
                        .header(GatewayConstants.X_APP_KEY, "   ")
                        .remoteAddress(new InetSocketAddress("198.51.100.12", 9000))
                        .build()
        );
        assertEquals("198.51.100.12", resolver.resolve(exBlankHeader).block());

        MockServerWebExchange exDefault = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/open/orders").build()
        );
        assertEquals("127.0.0.1", resolver.resolve(exDefault).block());
    }

    @Test
    @DisplayName("支持自定义请求头名称、备选候选头链与 Header + ':' + Path 组合模式")
    void testCustomHeaderFallbackChainAndPathCombination() {
        AtengGatewayRateLimiterProperties props = new AtengGatewayRateLimiterProperties();
        props.setHeaderName("X-App-Id");
        props.setHeaderFallbackNames(List.of("X-App-Key", "X-Client-Id"));
        props.setHeaderIncludePath(true);

        HeaderKeyResolver resolver = new HeaderKeyResolver(props);

        // 1. 主请求头存在 -> Header + ":" + Path
        MockServerWebExchange primaryEx = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/open/v1/create")
                        .header("X-App-Id", "mch-001")
                        .header("X-App-Key", "ignored-fallback")
                        .build()
        );
        assertEquals("mch-001:/api/open/v1/create", resolver.resolve(primaryEx).block());

        // 2. 主请求头缺失，命中备选候选头
        MockServerWebExchange fallbackHeaderEx = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/open/v1/query")
                        .header("X-App-Key", "key-002")
                        .build()
        );
        assertEquals("key-002:/api/open/v1/query", resolver.resolve(fallbackHeaderEx).block());

        // 3. 均缺失时仍回退至客户端 IP，避免恶意拼装随机路径绕过限流
        MockServerWebExchange missingEx = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/open/v1/random-path").build()
        );
        missingEx.getAttributes().put(GatewayConstants.ATTR_CLIENT_IP, "192.0.2.55");
        assertEquals("192.0.2.55", resolver.resolve(missingEx).block());
    }

    @Test
    @DisplayName("关闭 headerFallbackToIp=false 且缺失请求头时返回空 Mono 以触发网关拒绝空键语义")
    void testDisableIpFallbackReturnsEmptyMono() {
        HeaderKeyResolver strictResolver = new HeaderKeyResolver(GatewayConstants.X_APP_KEY, false, false);

        MockServerWebExchange exMissing = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/open/orders").build()
        );
        exMissing.getAttributes().put(GatewayConstants.ATTR_CLIENT_IP, "203.0.113.10");

        assertNull(strictResolver.resolve(exMissing).block());
        assertNull(strictResolver.resolve(null).block());
    }

    @Test
    @DisplayName("自动装配注册 headerKeyResolver 而不破坏 @Primary ipKeyResolver，并支持配置绑定与覆盖")
    void testAutoConfigurationRegistrationAndOverride() {
        ReactiveWebApplicationContextRunner runner = new ReactiveWebApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(AtengGatewayAutoConfiguration.class))
                .withBean(ObjectMapper.class, ObjectMapper::new)
                .withPropertyValues(
                        "ateng.cloud.gateway.security.enabled=false",
                        "ateng.cloud.gateway.dynamic-route.enabled=false",
                        "ateng.cloud.gateway.traffic.enabled=false",
                        "ateng.cloud.gateway.openapi.enabled=false",
                        "ateng.cloud.gateway.rate-limiter.header-name=X-Tenant-App",
                        "ateng.cloud.gateway.rate-limiter.header-include-path=true"
                );

        runner.run(context -> {
            assertThat(context).hasBean("headerKeyResolver");
            assertThat(context).hasBean("ipKeyResolver");
            // 既有默认 @Primary KeyResolver 必须保持 IpKeyResolver 不变
            assertThat(context.getBean(KeyResolver.class)).isInstanceOf(IpKeyResolver.class);

            HeaderKeyResolver resolver = context.getBean("headerKeyResolver", HeaderKeyResolver.class);
            MockServerWebExchange exchange = MockServerWebExchange.from(
                    MockServerHttpRequest.get("/api/open/pay")
                            .header("X-Tenant-App", "pay-app-9")
                            .build()
            );
            assertEquals("pay-app-9:/api/open/pay", resolver.resolve(exchange).block());
        });

        // 用户显式声明自定义 headerKeyResolver 时平滑让位
        runner.withUserConfiguration(CustomHeaderKeyResolverConfig.class)
                .run(context -> {
                    KeyResolver customBean = context.getBean("headerKeyResolver", KeyResolver.class);
                    assertEquals("custom-fixed-key", customBean.resolve(null).block());
                });

        // rate-limiter.enabled=false 时跳过装配
        runner.withPropertyValues("ateng.cloud.gateway.rate-limiter.enabled=false")
                .run(context -> assertThat(context).doesNotHaveBean("headerKeyResolver"));
    }

    @Configuration(proxyBeanMethods = false)
    static class CustomHeaderKeyResolverConfig {
        @Bean(name = "headerKeyResolver")
        public KeyResolver customHeaderKeyResolver() {
            return exchange -> Mono.just("custom-fixed-key");
        }
    }
}
