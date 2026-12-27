package io.github.atengk.cloud.gateway.filter;

import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import io.github.atengk.cloud.gateway.properties.AtengGatewaySecurityProperties;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.net.InetSocketAddress;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * {@link GatewayClientIpFilter} 真实公网 IP 解析、可信代理 CIDR 鉴权与 XFF 清洗单元测试
 *
 * @author Ateng
 * @since 2026-12-27
 */
@DisplayName("网关客户端真实 IP 解析与 XFF 清洗过滤器单元测试")
class GatewayClientIpFilterTest {

    @Test
    @DisplayName("来自可信代理 CIDR 时自右向左剥离代理跳并单值覆写 X-Real-IP 与 X-Forwarded-For")
    void testTrustedProxyCidrStripsProxyHopsAndSanitizesXff() {
        AtengGatewaySecurityProperties props = new AtengGatewaySecurityProperties();
        props.setTrustedProxyCidrs(List.of("10.0.0.0/8", "172.16.0.0/12"));
        props.setSanitizeForwardedFor(true);

        GatewayClientIpFilter filter = new GatewayClientIpFilter(props);

        // 客户端伪造最左侧 1.1.1.1，真实公网为 203.0.113.88，经两层内网反代到达网关
        MockServerWebExchange exchange = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/orders")
                        .remoteAddress(new InetSocketAddress("10.0.1.5", 45678))
                        .header(GatewayConstants.X_FORWARDED_FOR, "1.1.1.1, 203.0.113.88, 172.16.2.10")
                        .header(GatewayConstants.X_REAL_IP, "1.1.1.1")
                        .build());

        ServerWebExchange captured = executeAndCapture(filter, exchange);
        assertEquals("203.0.113.88", captured.getAttribute(GatewayConstants.ATTR_CLIENT_IP));
        assertEquals("203.0.113.88", captured.getRequest().getHeaders().getFirst(GatewayConstants.X_REAL_IP));
        assertEquals("203.0.113.88", captured.getRequest().getHeaders().getFirst(GatewayConstants.X_FORWARDED_FOR));
    }

    @Test
    @DisplayName("物理对端不在可信代理 CIDR 中时彻底忽略伪造 XFF/X-Real-IP，直接取物理远端 IP")
    void testUntrustedPeerIgnoresSpoofedForwardedHeaders() {
        AtengGatewaySecurityProperties props = new AtengGatewaySecurityProperties();
        props.setTrustedProxyCidrs(List.of("10.0.0.0/8"));
        props.setSanitizeForwardedFor(true);

        GatewayClientIpFilter filter = new GatewayClientIpFilter(props);

        MockServerWebExchange exchange = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/orders")
                        .remoteAddress(new InetSocketAddress("198.51.100.77", 54321))
                        .header(GatewayConstants.X_FORWARDED_FOR, "127.0.0.1, 10.0.0.2")
                        .header(GatewayConstants.X_REAL_IP, "127.0.0.1")
                        .build());

        ServerWebExchange captured = executeAndCapture(filter, exchange);
        assertEquals("198.51.100.77", captured.getAttribute(GatewayConstants.ATTR_CLIENT_IP));
        assertEquals("198.51.100.77", captured.getRequest().getHeaders().getFirst(GatewayConstants.X_REAL_IP));
        assertEquals("198.51.100.77", captured.getRequest().getHeaders().getFirst(GatewayConstants.X_FORWARDED_FOR));
    }

    @Test
    @DisplayName("关闭 sanitizeForwardedFor 时保留原 X-Forwarded-For 链但仍单值覆写 X-Real-IP")
    void testDisableSanitizeForwardedForPreservesOriginalXff() {
        AtengGatewaySecurityProperties props = new AtengGatewaySecurityProperties();
        props.setTrustedProxyCount(1);
        props.setSanitizeForwardedFor(false);

        GatewayClientIpFilter filter = new GatewayClientIpFilter(props);

        MockServerWebExchange exchange = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/orders")
                        .remoteAddress(new InetSocketAddress("10.0.1.5", 12345))
                        .header(GatewayConstants.X_FORWARDED_FOR, "1.1.1.1, 203.0.113.55")
                        .build());

        ServerWebExchange captured = executeAndCapture(filter, exchange);
        assertEquals("203.0.113.55", captured.getAttribute(GatewayConstants.ATTR_CLIENT_IP));
        assertEquals("203.0.113.55", captured.getRequest().getHeaders().getFirst(GatewayConstants.X_REAL_IP));
        assertEquals("1.1.1.1, 203.0.113.55",
                captured.getRequest().getHeaders().getFirst(GatewayConstants.X_FORWARDED_FOR));
    }

    private static ServerWebExchange executeAndCapture(GatewayClientIpFilter filter, MockServerWebExchange exchange) {
        AtomicReference<ServerWebExchange> ref = new AtomicReference<>();
        filter.filter(exchange, ex -> {
            ref.set(ex);
            return Mono.empty();
        }).block();
        assertNotNull(ref.get());
        return ref.get();
    }
}
