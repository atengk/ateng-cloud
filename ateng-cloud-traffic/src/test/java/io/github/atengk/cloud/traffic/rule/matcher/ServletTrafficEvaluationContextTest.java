package io.github.atengk.cloud.traffic.rule.matcher;

import io.github.atengk.boot.core.context.TenantContextHolder;
import io.github.atengk.boot.core.context.UserContextHolder;
import io.github.atengk.cloud.traffic.properties.AtengTrafficProperties;
import jakarta.servlet.http.Cookie;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Servlet 请求评估上下文适配器单元测试
 *
 * @author Ateng
 * @since 2026-10-29
 */
class ServletTrafficEvaluationContextTest {

    @AfterEach
    void tearDown() {
        UserContextHolder.clear();
        TenantContextHolder.clear();
    }

    @Test
    @DisplayName("从 HttpServletRequest 正确提取各种属性测试")
    void testExtractFromRequest() {
        MockHttpServletRequest request = new MockHttpServletRequest("PUT", "/api/v1/users");
        request.addHeader("X-Custom-Tag", "v2-canary");
        request.addParameter("query_id", "12345");
        request.setCookies(new Cookie("session_id", "sess_abcdef"));
        request.setRemoteAddr("10.0.0.1");

        ServletTrafficEvaluationContext context = ServletTrafficEvaluationContext.from(request);

        assertThat(context.getHeader("X-Custom-Tag")).isEqualTo("v2-canary");
        assertThat(context.getHeader("Non-Existent")).isNull();

        assertThat(context.getQueryParam("query_id")).isEqualTo("12345");
        assertThat(context.getQueryParam("non_param")).isNull();

        assertThat(context.getCookie("session_id")).isEqualTo("sess_abcdef");
        assertThat(context.getCookie("SESSION_ID")).isEqualTo("sess_abcdef");
        assertThat(context.getCookie("other_cookie")).isNull();

        assertThat(context.getPath()).isEqualTo("/api/v1/users");
        assertThat(context.getMethod()).isEqualTo("PUT");
        assertThat(context.getClientIp()).isEqualTo("10.0.0.1");
    }

    @Test
    @DisplayName("客户端真实 IP 双模可信代理防伪解析测试（默认 Fail-Closed、CIDR 白名单与跳数倒推）")
    void testClientIpForwardedHeaders() {
        // 1. 默认 Fail-Closed：未配置可信代理时绝不信任伪造 X-Forwarded-For，返回物理直连 remoteAddr
        MockHttpServletRequest request1 = new MockHttpServletRequest();
        request1.addHeader("X-Forwarded-For", "1.1.1.1, 203.0.113.195, 10.0.0.2");
        request1.setRemoteAddr("10.0.0.1");
        assertThat(ServletTrafficEvaluationContext.from(request1).getClientIp()).isEqualTo("10.0.0.1");

        // 2. CIDR Fail-Closed 模式：物理对端命中 10.0.0.0/8，自右向左剥离可信代理跳后返回 203.0.113.195
        AtengTrafficProperties cidrProps = new AtengTrafficProperties();
        cidrProps.setTrustedProxyCidrs(List.of("10.0.0.0/8"));
        assertThat(ServletTrafficEvaluationContext.from(request1, cidrProps).getClientIp()).isEqualTo("203.0.113.195");

        // 3. CIDR Fail-Closed 模式防欺诈：物理对端为公网直连 IP 时忽略伪造 XFF
        MockHttpServletRequest forgedDirect = new MockHttpServletRequest();
        forgedDirect.addHeader("X-Forwarded-For", "192.168.1.99");
        forgedDirect.setRemoteAddr("203.0.113.88");
        assertThat(ServletTrafficEvaluationContext.from(forgedDirect, cidrProps).getClientIp()).isEqualTo("203.0.113.88");

        // 4. 跳数倒推模式与 X-Real-IP 回退
        AtengTrafficProperties hopProps = new AtengTrafficProperties();
        hopProps.setTrustedProxyCount(1);
        MockHttpServletRequest request2 = new MockHttpServletRequest();
        request2.addHeader("X-Real-IP", "198.51.100.1:44321");
        request2.setRemoteAddr("10.0.0.1");
        assertThat(ServletTrafficEvaluationContext.from(request2, hopProps).getClientIp()).isEqualTo("198.51.100.1");
    }

    @Test
    @DisplayName("UserContextHolder 与 TenantContextHolder 兜底透传及身份回退开关防伪测试")
    void testUserAndTenantContextFallback() {
        MockHttpServletRequest request = new MockHttpServletRequest();
        request.addParameter("userId", "query_spoofed_user");
        request.addParameter("tenantId", "query_spoofed_tenant");

        // 默认禁用 Query 身份回退，阻断 URL 参数越权
        ServletTrafficEvaluationContext defaultCtx = ServletTrafficEvaluationContext.from(request);
        assertThat(defaultCtx.getUserId()).isNull();
        assertThat(defaultCtx.getTenantId()).isNull();

        UserContextHolder.setUserId("user_mock_007");
        TenantContextHolder.setTenantId("tenant_mock_sh");
        assertThat(defaultCtx.getUserId()).isEqualTo("user_mock_007");
        assertThat(defaultCtx.getTenantId()).isEqualTo("tenant_mock_sh");
    }

    @Test
    @DisplayName("null 请求防御测试")
    void testNullRequest() {
        ServletTrafficEvaluationContext context = ServletTrafficEvaluationContext.from(null);
        assertThat(context.getHeader("any")).isNull();
        assertThat(context.getQueryParam("any")).isNull();
        assertThat(context.getCookie("any")).isNull();
        assertThat(context.getPath()).isNull();
        assertThat(context.getMethod()).isNull();
        assertThat(context.getClientIp()).isNull();
    }
}
