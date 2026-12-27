package io.github.atengk.cloud.gateway.filter;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import io.github.atengk.cloud.gateway.properties.AtengGatewayAccessLogProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewayCorsProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewayCryptoProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewayOpenApiProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewaySecurityHeadersProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewaySecurityProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewaySignProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewayTenantProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewayTrafficProperties;
import io.github.atengk.cloud.gateway.spi.GatewayCryptoKeyProvider;
import io.github.atengk.cloud.gateway.spi.IpFilterProvider;
import io.github.atengk.cloud.gateway.spi.SignSecretProvider;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.core.Ordered;
import org.springframework.web.server.WebFilter;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 网关两阶段管道（9 个边缘 WebFilter + 6 个路由后 GlobalFilter）执行顺序单调无碰撞校验单测
 *
 * @author Ateng
 * @since 2026-11-12
 */
@DisplayName("网关两阶段管道单调 Order 校验测试")
class GatewayFilterOrderTest {

    @Test
    @DisplayName("阶段 1（9 个边缘 WebFilter）与阶段 2（6 个路由后 GlobalFilter）各自严格单调递增且全局零碰撞")
    void testAllBuiltInFilterOrdersStrictlyMonotonic() {
        ObjectMapper objectMapper = new ObjectMapper();
        AtengGatewaySecurityProperties securityProperties = new AtengGatewaySecurityProperties();

        List<Ordered> webFilters = List.of(
                new GatewaySecurityHeadersFilter(new AtengGatewaySecurityHeadersProperties()),
                new GatewayTraceFilter(),
                new GatewayAccessLogFilter(new AtengGatewayAccessLogProperties()),
                new GatewayPathValidationFilter(),
                new GatewayClientIpFilter(securityProperties),
                new GatewayIpFilter(Mockito.mock(IpFilterProvider.class)),
                new GatewayHeaderSanitizeFilter(securityProperties),
                new GatewayDynamicCorsWebFilter(new AtengGatewayCorsProperties(), List.of(), objectMapper),
                new OpenApiGuardFilter(new AtengGatewayOpenApiProperties(), objectMapper)
        );

        GatewayRateLimitResponseFilter rateLimitResponseFilter = new GatewayRateLimitResponseFilter(objectMapper);
        List<Ordered> globalFilters = List.of(
                new GatewaySignGuardFilter(new AtengGatewaySignProperties(), Mockito.mock(SignSecretProvider.class), objectMapper),
                new SaTokenGatewayFilter(securityProperties),
                new GatewayCryptoFilter(new AtengGatewayCryptoProperties(), Mockito.mock(GatewayCryptoKeyProvider.class), objectMapper),
                new GatewayTenantFilter(new AtengGatewayTenantProperties()),
                new GatewayTrafficTagFilter(new AtengGatewayTrafficProperties()),
                rateLimitResponseFilter
        );

        assertEquals(9, webFilters.size());
        assertEquals(6, globalFilters.size());

        // 校验阶段 1 全部实现 WebFilter 且 Order 严格单调递增
        assertStrictlyMonotonic(webFilters, WebFilter.class);
        // 校验阶段 2 全部实现 GlobalFilter 且 Order 严格单调递增
        assertStrictlyMonotonic(globalFilters, GlobalFilter.class);

        // 校验全量 15 个过滤器全局 Order 互不碰撞，且 WebFilter 整体优先于 GlobalFilter
        List<Ordered> all = new ArrayList<>(15);
        all.addAll(webFilters);
        all.addAll(globalFilters);
        Set<Integer> distinctOrders = new HashSet<>();
        for (Ordered filter : all) {
            assertTrue(distinctOrders.add(filter.getOrder()),
                    "检测到过滤器 Order 全局碰撞: " + filter.getClass().getSimpleName() + " order=" + filter.getOrder());
        }
        assertTrue(webFilters.get(webFilters.size() - 1).getOrder() < globalFilters.get(0).getOrder(),
                "最末级边缘 WebFilter 的 Order 应严格小于首个路由后 GlobalFilter");

        assertEquals(GatewayConstants.ORDER_RATE_LIMIT_RESPONSE, rateLimitResponseFilter.getOrder(),
                "GatewayRateLimitResponseFilter 应收敛至 ORDER_RATE_LIMIT_RESPONSE (-20)");
    }

    private static void assertStrictlyMonotonic(List<Ordered> filters, Class<?> expectedType) {
        for (int i = 0; i < filters.size(); i++) {
            Ordered current = filters.get(i);
            assertInstanceOf(expectedType, current,
                    () -> current.getClass().getSimpleName() + " 应实现 " + expectedType.getSimpleName());
            if (i > 0) {
                Ordered previous = filters.get(i - 1);
                assertTrue(previous.getOrder() < current.getOrder(),
                        () -> String.format("过滤器顺序非严格单调递增: %s(%d) 应小于 %s(%d)",
                                previous.getClass().getSimpleName(), previous.getOrder(),
                                current.getClass().getSimpleName(), current.getOrder()));
            }
        }
    }
}
