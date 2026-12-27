package io.github.atengk.cloud.traffic.rule.matcher;

import io.github.atengk.boot.core.context.TenantContextHolder;
import io.github.atengk.boot.core.context.UserContextHolder;
import io.github.atengk.cloud.traffic.properties.AtengTrafficProperties;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpCookie;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;

import java.net.InetSocketAddress;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 响应式流量规则评估上下文适配器单元测试
 *
 * @author Ateng
 * @since 2026-11-13
 */
class ReactiveTrafficEvaluationContextTest {

    @BeforeEach
    void setUp() {
        UserContextHolder.clear();
        TenantContextHolder.clear();
    }

    @AfterEach
    void tearDown() {
        UserContextHolder.clear();
        TenantContextHolder.clear();
    }

    @Test
    @DisplayName("默认 Fail-Closed 安全基线与显式开启可信代理/Query 回退提取测试")
    void testBasicRequestExtraction() {
        MockServerHttpRequest request = MockServerHttpRequest
                .post("/api/v1/orders?channel=vip&userId=q-user-1&tenantId=q-tenant-1")
                .header("X-Env", "canary")
                .header("X-Forwarded-For", "203.0.113.9, 10.0.0.1")
                .cookie(new HttpCookie("RegionCookie", "shanghai"))
                .remoteAddress(new InetSocketAddress("127.0.0.1", 8080))
                .build();

        // 1. 默认 Fail-Closed：不信任未声明代理的 XFF，且阻断 URL Query userId/tenantId 越权回退
        ReactiveTrafficEvaluationContext defaultCtx = ReactiveTrafficEvaluationContext.from(request);
        assertThat(defaultCtx.getHeader("X-Env")).isEqualTo("canary");
        assertThat(defaultCtx.getQueryParam("channel")).isEqualTo("vip");
        assertThat(defaultCtx.getCookie("regioncookie")).isEqualTo("shanghai");
        assertThat(defaultCtx.getPath()).isEqualTo("/api/v1/orders");
        assertThat(defaultCtx.getMethod()).isEqualTo("POST");
        assertThat(defaultCtx.getUserId()).isNull();
        assertThat(defaultCtx.getTenantId()).isNull();
        assertThat(defaultCtx.getClientIp()).isEqualTo("127.0.0.1");

        // 2. 显式配置可信代理 CIDR 与 Query 身份回退开关后按策略提取
        AtengTrafficProperties configured = new AtengTrafficProperties();
        configured.setTrustedProxyCidrs(List.of("127.0.0.0/8", "10.0.0.0/8"));
        configured.setAllowQueryIdentityFallback(true);
        ReactiveTrafficEvaluationContext trustedCtx = ReactiveTrafficEvaluationContext.from(request, configured);
        assertThat(trustedCtx.getUserId()).isEqualTo("q-user-1");
        assertThat(trustedCtx.getTenantId()).isEqualTo("q-tenant-1");
        assertThat(trustedCtx.getClientIp()).isEqualTo("203.0.113.9");
    }

    @Test
    @DisplayName("User/Tenant 优先回退顺序 (上下文Holder > Header > 受控Query)、跳数模式与 null 安全防卫")
    void testUserTenantPrecedenceAndNullSafety() {
        MockServerHttpRequest request = MockServerHttpRequest
                .get("/api/items?userId=q-user&tenantId=q-tenant")
                .header("X-User-Id", "h-user")
                .header("X-Tenant-Id", "h-tenant")
                .header("X-Real-IP", "198.51.100.22")
                .build();

        AtengTrafficProperties hopProps = new AtengTrafficProperties();
        hopProps.setTrustedProxyCount(1);
        ReactiveTrafficEvaluationContext context = ReactiveTrafficEvaluationContext.from(request, hopProps);
        assertThat(context.getUserId()).isEqualTo("h-user");
        assertThat(context.getTenantId()).isEqualTo("h-tenant");
        assertThat(context.getClientIp()).isEqualTo("198.51.100.22");

        UserContextHolder.setUserId("ctx-user");
        TenantContextHolder.setTenantId("ctx-tenant");
        assertThat(context.getUserId()).isEqualTo("ctx-user");
        assertThat(context.getTenantId()).isEqualTo("ctx-tenant");

        UserContextHolder.clear();
        TenantContextHolder.clear();

        ReactiveTrafficEvaluationContext nullContext = ReactiveTrafficEvaluationContext.from(null);
        assertThat(nullContext.getHeader("X-Env")).isNull();
        assertThat(nullContext.getQueryParam("p")).isNull();
        assertThat(nullContext.getCookie("c")).isNull();
        assertThat(nullContext.getPath()).isNull();
        assertThat(nullContext.getMethod()).isNull();
        assertThat(nullContext.getUserId()).isNull();
        assertThat(nullContext.getTenantId()).isNull();
        assertThat(nullContext.getClientIp()).isNull();
    }
}
