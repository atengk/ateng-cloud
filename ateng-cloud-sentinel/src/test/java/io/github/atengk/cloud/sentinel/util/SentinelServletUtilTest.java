package io.github.atengk.cloud.sentinel.util;

import com.alibaba.csp.sentinel.slots.block.authority.AuthorityException;
import com.alibaba.csp.sentinel.slots.block.degrade.DegradeException;
import com.alibaba.csp.sentinel.slots.block.flow.FlowException;
import com.alibaba.csp.sentinel.slots.block.flow.param.ParamFlowException;
import com.alibaba.csp.sentinel.slots.system.SystemBlockException;
import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.cloud.sentinel.code.SentinelResultCode;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.mock.web.MockHttpServletRequest;

import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.UndeclaredThrowableException;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Sentinel Servlet 请求工具类单元测试（含防伪造可信代理 IP 解析测试）
 *
 * @author Ateng
 * @since 2026-10-29
 */
class SentinelServletUtilTest {

    @Test
    @DisplayName("测试 null 请求对象保底返回 unknown")
    void shouldReturnUnknownForNullRequest() {
        assertThat(SentinelServletUtil.resolveClientIp(null)).isEqualTo("unknown");
    }

    @Test
    @DisplayName("测试默认跳数模式（trustedProxyCount=1）自右向左提取权威 IP，封堵左侧 XFF 欺诈")
    void shouldPeelXffFromRightToLeftWithDefaultTrustedProxyCount() {
        MockHttpServletRequest request = new MockHttpServletRequest();
        // 客户端伪造 203.0.113.195，经过单层反代后最右侧 150.172.238.178 才是权威真实 IP
        request.addHeader("X-Forwarded-For", "203.0.113.195, 70.41.3.18, 150.172.238.178");
        assertThat(SentinelServletUtil.resolveClientIp(request)).isEqualTo("150.172.238.178");

        // 两层可信代理（CDN + Nginx）时倒推 2 跳得到 70.41.3.18
        assertThat(SentinelServletUtil.resolveClientIp(request, List.of(), 2)).isEqualTo("70.41.3.18");

        // trustedProxyCount=0 时彻底忽略代理头只信物理对端 IP
        request.setRemoteAddr("192.168.10.25");
        assertThat(SentinelServletUtil.resolveClientIp(request, List.of(), 0)).isEqualTo("192.168.10.25");
    }

    @Test
    @DisplayName("测试可信代理 CIDR 白名单 Fail-Closed：直连来源未命中白名单直接忽略伪造代理头")
    void shouldEnforceTrustedProxyCidrFailClosedAndPeelTrustedHops() {
        // 1. 物理对端不在可信代理网段内 -> 坚决无视伪造 XFF 与 X-Real-IP
        MockHttpServletRequest untrusted = new MockHttpServletRequest();
        untrusted.setRemoteAddr("198.51.100.99");
        untrusted.addHeader("X-Forwarded-For", "1.1.1.1, 8.8.8.8");
        untrusted.addHeader("X-Real-IP", "9.9.9.9");
        assertThat(SentinelServletUtil.resolveClientIp(untrusted, List.of("10.0.0.0/8", "127.0.0.1"), 1))
                .isEqualTo("198.51.100.99");

        // 2. 物理对端命中可信网段 -> 自右向左剥离全部可信网段跳，首个非可信公网 IP 为真实客户端 IP
        MockHttpServletRequest trusted = new MockHttpServletRequest();
        trusted.setRemoteAddr("10.1.2.3");
        trusted.addHeader("X-Forwarded-For", "1.2.3.4, 203.0.113.88:54321, 10.2.3.4, 10.9.8.7");
        assertThat(SentinelServletUtil.resolveClientIp(trusted, List.of("10.0.0.0/8"), 1))
                .isEqualTo("203.0.113.88");
    }

    @Test
    @DisplayName("测试严格 IP 字面量校验：丢弃 unknown、域名、CRLF 控制字符并正确剥离 IPv6 端口与 ScopeID")
    void shouldRejectInvalidIpLiteralsAndNormalizeIpv6() {
        MockHttpServletRequest badXff = new MockHttpServletRequest();
        badXff.setRemoteAddr("192.168.1.50");
        badXff.addHeader("X-Forwarded-For", "unknown, evil.com, 1.2.3.4\r\nInjected, 198.51.100.12:8080");
        assertThat(SentinelServletUtil.resolveClientIp(badXff)).isEqualTo("198.51.100.12");

        MockHttpServletRequest ipv6Req = new MockHttpServletRequest();
        ipv6Req.addHeader("X-Original-Forwarded-For", "[2001:db8::1]:443");
        assertThat(SentinelServletUtil.resolveClientIp(ipv6Req)).isEqualTo("2001:db8::1");

        MockHttpServletRequest scopeReq = new MockHttpServletRequest();
        scopeReq.setRemoteAddr("fe80::1%eth0");
        assertThat(SentinelServletUtil.resolveClientIp(scopeReq, List.of(), 0)).isEqualTo("fe80::1");
    }

    @Test
    @DisplayName("测试 X-Real-IP 优先级低于 X-Forwarded-For 但高于 RemoteAddr")
    void shouldResolveFromRealIpWhenForwardedForMissing() {
        MockHttpServletRequest request = new MockHttpServletRequest();
        request.addHeader("X-Real-IP", "198.51.100.10");
        request.setRemoteAddr("10.0.0.1");
        assertThat(SentinelServletUtil.resolveClientIp(request)).isEqualTo("198.51.100.10");
    }

    @Test
    @DisplayName("测试缺失代理标头时平滑回退至 RemoteAddr")
    void shouldFallbackToRemoteAddr() {
        MockHttpServletRequest request = new MockHttpServletRequest();
        request.setRemoteAddr("192.168.1.50");
        assertThat(SentinelServletUtil.resolveClientIp(request)).isEqualTo("192.168.1.50");
    }

    @Test
    @DisplayName("测试 RemoteAddr 为空或空白时保底 unknown")
    void shouldReturnUnknownWhenRemoteAddrBlank() {
        MockHttpServletRequest request = new MockHttpServletRequest();
        request.setRemoteAddr("");
        assertThat(SentinelServletUtil.resolveClientIp(request)).isEqualTo("unknown");
    }

    @Test
    @DisplayName("测试工具类私有构造方法防御性反射调用")
    void shouldCoverPrivateConstructor() throws Exception {
        Constructor<SentinelServletUtil> constructor = SentinelServletUtil.class.getDeclaredConstructor();
        constructor.setAccessible(true);
        SentinelServletUtil instance = constructor.newInstance();
        assertThat(instance).isNotNull();
    }

    @Test
    @DisplayName("测试 SentinelResultCode 与规则类型、HTTP 状态码及等价阻断异常双向映射")
    void shouldMapResultCodeAndCreateSyntheticBlockExceptions() {
        assertThat(SentinelServletUtil.determineRuleType(SentinelResultCode.FLOW_LIMIT)).isEqualTo("FLOW");
        assertThat(SentinelServletUtil.determineRuleType(SentinelResultCode.DEGRADE)).isEqualTo("DEGRADE");
        assertThat(SentinelServletUtil.determineRuleType(SentinelResultCode.PARAM_FLOW_LIMIT)).isEqualTo("PARAM_FLOW");
        assertThat(SentinelServletUtil.determineRuleType(SentinelResultCode.SYSTEM_BLOCK)).isEqualTo("SYSTEM");
        assertThat(SentinelServletUtil.determineRuleType(SentinelResultCode.AUTHORITY_BLOCK)).isEqualTo("AUTHORITY");
        assertThat(SentinelServletUtil.determineRuleType((SentinelResultCode) null)).isEqualTo("UNKNOWN");

        assertThat(SentinelServletUtil.determineHttpStatus(SentinelResultCode.DEGRADE))
                .isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
        assertThat(SentinelServletUtil.determineHttpStatus(SentinelResultCode.FLOW_LIMIT))
                .isEqualTo(HttpStatus.TOO_MANY_REQUESTS);

        assertThat(SentinelServletUtil.createBlockExceptionForResultCode(SentinelResultCode.FLOW_LIMIT, "r", "m"))
                .isInstanceOf(FlowException.class);
        assertThat(SentinelServletUtil.createBlockExceptionForResultCode(SentinelResultCode.DEGRADE, "r", "m"))
                .isInstanceOf(DegradeException.class);
        assertThat(SentinelServletUtil.createBlockExceptionForResultCode(SentinelResultCode.PARAM_FLOW_LIMIT, "r", "m"))
                .isInstanceOf(ParamFlowException.class);
        assertThat(SentinelServletUtil.createBlockExceptionForResultCode(SentinelResultCode.SYSTEM_BLOCK, "r", "m"))
                .isInstanceOf(SystemBlockException.class);
        assertThat(SentinelServletUtil.createBlockExceptionForResultCode(SentinelResultCode.AUTHORITY_BLOCK, "r", "m"))
                .isInstanceOf(AuthorityException.class);
    }

    @Test
    @DisplayName("测试 BusinessException 提取 SentinelResultCode 与因果链循环防死锁解包")
    void shouldResolveSentinelResultCodeAndSafelyWalkCyclicChain() {
        assertThat(SentinelServletUtil.resolveSentinelResultCode(null)).isNull();
        assertThat(SentinelServletUtil.resolveSentinelResultCode(new BusinessException(10001, "biz"))).isNull();
        assertThat(SentinelServletUtil.resolveSentinelResultCode(
                new BusinessException(SentinelResultCode.PARAM_FLOW_LIMIT)))
                .isEqualTo(SentinelResultCode.PARAM_FLOW_LIMIT);
        assertThat(SentinelServletUtil.resolveSentinelResultCode(new BusinessException(4202, "manual degrade")))
                .isEqualTo(SentinelResultCode.DEGRADE);

        FlowException flow = new FlowException("nested-flow");
        InvocationTargetException wrapped = new InvocationTargetException(new UndeclaredThrowableException(flow));
        assertThat(SentinelServletUtil.extractBlockException(wrapped)).isSameAs(flow);

        // 构造带循环引用的异常链，验证 findInCausalChain 不陷入死循环
        RuntimeException nodeA = new RuntimeException("A");
        RuntimeException nodeB = new RuntimeException("B", nodeA);
        nodeA.initCause(nodeB);
        assertThat(SentinelServletUtil.extractBlockException(nodeA)).isNull();
    }
}
