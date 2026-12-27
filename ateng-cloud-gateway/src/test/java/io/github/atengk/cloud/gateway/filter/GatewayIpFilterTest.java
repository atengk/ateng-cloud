package io.github.atengk.cloud.gateway.filter;

import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import io.github.atengk.cloud.gateway.metrics.GatewayMetricsManager;
import io.github.atengk.cloud.gateway.properties.AtengGatewayProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewaySecurityProperties;
import io.github.atengk.cloud.gateway.provider.PropertiesIpFilterProvider;
import io.github.atengk.cloud.gateway.spi.IpFilterProvider;
import io.github.atengk.cloud.gateway.spi.ReactiveIpFilterProvider;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import org.springframework.web.server.ResponseStatusException;
import reactor.core.publisher.Mono;

import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link GatewayIpFilter} 与 {@link PropertiesIpFilterProvider} / {@link ReactiveIpFilterProvider} 单元测试
 *
 * @author Ateng
 * @since 2026-12-27
 */
@DisplayName("网关边缘 IP 黑白名单与响应式 SPI 防卫单元测试")
class GatewayIpFilterTest {

    @Test
    @DisplayName("本地配置黑名单精确 IP / CIDR / IPv6 403 拦截，白名单精确放行与拒绝")
    void testPropertiesBlacklistAndWhitelist() {
        AtengGatewaySecurityProperties secProps = new AtengGatewaySecurityProperties();
        secProps.setIpBlacklist(List.of("192.168.100.1", "10.99.0.0/16", "2001:db8::/32"));
        secProps.setIpWhitelist(List.of("10.10.0.0/16", "203.0.113.5"));

        PropertiesIpFilterProvider provider = new PropertiesIpFilterProvider(secProps);
        assertEquals(3, provider.getBlacklist().size());
        assertEquals(2, provider.getWhitelist().size());

        GatewayMetricsManager metrics = new GatewayMetricsManager(new AtengGatewayProperties());
        GatewayIpFilter filter = new GatewayIpFilter(provider, null, secProps, metrics);

        // 1. 命中精确黑名单 -> 403
        MockServerWebExchange blackExact = exchangeWithClientIp("192.168.100.1");
        ResponseStatusException ex1 = assertThrows(ResponseStatusException.class,
                () -> filter.filter(blackExact, ex -> Mono.empty()).block());
        assertEquals(HttpStatus.FORBIDDEN, ex1.getStatusCode());

        // 2. 命中 CIDR 黑名单 -> 403
        MockServerWebExchange blackCidr = exchangeWithClientIp("10.99.23.45");
        ResponseStatusException ex2 = assertThrows(ResponseStatusException.class,
                () -> filter.filter(blackCidr, ex -> Mono.empty()).block());
        assertEquals(HttpStatus.FORBIDDEN, ex2.getStatusCode());

        // 3. 命中 IPv6 CIDR 黑名单 -> 403
        MockServerWebExchange blackV6 = exchangeWithClientIp("2001:db8::abcd");
        ResponseStatusException ex3 = assertThrows(ResponseStatusException.class,
                () -> filter.filter(blackV6, ex -> Mono.empty()).block());
        assertEquals(HttpStatus.FORBIDDEN, ex3.getStatusCode());

        // 4. 未命中非空白名单 -> 403
        MockServerWebExchange nonWhite = exchangeWithClientIp("198.51.100.8");
        ResponseStatusException ex4 = assertThrows(ResponseStatusException.class,
                () -> filter.filter(nonWhite, ex -> Mono.empty()).block());
        assertEquals(HttpStatus.FORBIDDEN, ex4.getStatusCode());

        // 5. 命中白名单且非黑名单 -> 正常放行
        MockServerWebExchange allowed = exchangeWithClientIp("10.10.8.8");
        AtomicBoolean passed = new AtomicBoolean(false);
        filter.filter(allowed, ex -> {
            passed.set(true);
            return Mono.empty();
        }).block();
        assertTrue(passed.get());
        assertEquals(4L, metrics.snapshotCounters().get("securityBlocked"));
    }

    @Test
    @DisplayName("ReactiveIpFilterProvider 优先级高于同步 Provider，支持异步判拒、超时 503 Fail-Closed 与 Fail-Open 降级")
    void testReactiveProviderDecisionTimeoutAndFailMode() {
        AtengGatewaySecurityProperties secProps = new AtengGatewaySecurityProperties();
        secProps.setIpFilterTimeout(Duration.ofMillis(60));
        secProps.setIpFilterFailClosed(true);

        // 1. 响应式 SPI 放行与拒绝
        ReactiveIpFilterProvider reactiveProvider = (ex, ip) -> Mono.just("203.0.113.10".equals(ip));
        GatewayIpFilter filter = new GatewayIpFilter(new PropertiesIpFilterProvider(secProps), reactiveProvider, secProps);

        AtomicBoolean passed = new AtomicBoolean(false);
        filter.filter(exchangeWithClientIp("203.0.113.10"), ex -> {
            passed.set(true);
            return Mono.empty();
        }).block();
        assertTrue(passed.get());

        ResponseStatusException forbidden = assertThrows(ResponseStatusException.class,
                () -> filter.filter(exchangeWithClientIp("203.0.113.99"), ex -> Mono.empty()).block());
        assertEquals(HttpStatus.FORBIDDEN, forbidden.getStatusCode());

        // 2. 响应式 SPI 超时 -> Fail-Closed 503 BusinessException
        ReactiveIpFilterProvider slowProvider = (ex, ip) -> Mono.delay(Duration.ofMillis(300)).thenReturn(true);
        GatewayIpFilter slowFilter = new GatewayIpFilter(null, slowProvider, secProps);
        BusinessException timeoutEx = assertThrows(BusinessException.class,
                () -> slowFilter.filter(exchangeWithClientIp("203.0.113.10"), ex -> Mono.empty()).block());
        assertEquals(503, timeoutEx.getCode());

        // 3. 关闭 Fail-Closed 时异常退让放行
        secProps.setIpFilterFailClosed(false);
        ReactiveIpFilterProvider errorProvider = (ex, ip) -> Mono.error(new IllegalStateException("redis timeout"));
        GatewayIpFilter failOpenFilter = new GatewayIpFilter(null, errorProvider, secProps);
        AtomicBoolean failOpenPassed = new AtomicBoolean(false);
        failOpenFilter.filter(exchangeWithClientIp("203.0.113.10"), ex -> {
            failOpenPassed.set(true);
            return Mono.empty();
        }).block();
        assertTrue(failOpenPassed.get());
    }

    @Test
    @DisplayName("自定义同步 IpFilterProvider 卸载至 boundedElastic 并尊重覆写的 isAllowed 契约与异常 Fail-Closed 503")
    void testCustomSyncProviderRespectsIsAllowedAndFailClosed() {
        AtengGatewaySecurityProperties secProps = new AtengGatewaySecurityProperties();
        secProps.setIpFilterTimeout(Duration.ofSeconds(1));
        secProps.setIpFilterFailClosed(true);

        IpFilterProvider customProvider = new IpFilterProvider() {
            @Override
            public List<String> getBlacklist() {
                return List.of();
            }

            @Override
            public List<String> getWhitelist() {
                return List.of();
            }

            @Override
            public boolean isAllowed(String clientIp) {
                if ("1.2.3.4".equals(clientIp)) {
                    throw new IllegalStateException("db unavailable");
                }
                return "8.8.8.8".equals(clientIp);
            }
        };

        GatewayIpFilter filter = new GatewayIpFilter(customProvider, null, secProps);

        AtomicBoolean passed = new AtomicBoolean(false);
        filter.filter(exchangeWithClientIp("8.8.8.8"), ex -> {
            passed.set(true);
            return Mono.empty();
        }).block();
        assertTrue(passed.get());

        ResponseStatusException blocked = assertThrows(ResponseStatusException.class,
                () -> filter.filter(exchangeWithClientIp("9.9.9.9"), ex -> Mono.empty()).block());
        assertEquals(HttpStatus.FORBIDDEN, blocked.getStatusCode());

        BusinessException failedClosed = assertThrows(BusinessException.class,
                () -> filter.filter(exchangeWithClientIp("1.2.3.4"), ex -> Mono.empty()).block());
        assertEquals(503, failedClosed.getCode());
    }

    @Test
    @DisplayName("未配置任何 Provider 或缺省属性对象时安全降级")
    void testNullProviderAndFallbackIpResolution() {
        PropertiesIpFilterProvider nullPropsProvider = new PropertiesIpFilterProvider(null);
        assertTrue(nullPropsProvider.getBlacklist().isEmpty());
        assertTrue(nullPropsProvider.getWhitelist().isEmpty());

        GatewayIpFilter noopFilter = new GatewayIpFilter(null);
        AtomicBoolean passed = new AtomicBoolean(false);
        MockServerWebExchange exWithoutAttr = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/test")
                        .remoteAddress(new InetSocketAddress("127.0.0.1", 12345))
                        .build());
        noopFilter.filter(exWithoutAttr, ex -> {
            passed.set(true);
            return Mono.empty();
        }).block();
        assertTrue(passed.get());
        assertFalse(exWithoutAttr.getAttributes().containsKey(GatewayConstants.ATTR_CLIENT_IP));
    }

    private static MockServerWebExchange exchangeWithClientIp(String ip) {
        MockServerWebExchange exchange = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/resource").build());
        exchange.getAttributes().put(GatewayConstants.ATTR_CLIENT_IP, ip);
        return exchange;
    }
}
