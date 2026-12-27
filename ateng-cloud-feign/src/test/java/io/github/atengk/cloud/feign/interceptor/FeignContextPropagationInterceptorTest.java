package io.github.atengk.cloud.feign.interceptor;

import feign.Request;
import feign.RequestTemplate;
import io.github.atengk.boot.core.context.TenantContextHolder;
import io.github.atengk.boot.core.context.UserContextHolder;
import io.github.atengk.cloud.feign.constant.FeignHeaderConstants;
import io.github.atengk.cloud.feign.spi.SameTokenProvider;
import io.github.atengk.cloud.traffic.context.TrafficContext;
import io.github.atengk.cloud.traffic.context.TrafficContextHolder;
import org.apache.seata.core.context.RootContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;

import java.nio.charset.StandardCharsets;
import java.util.Collection;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Feign 出站全链路四维上下文透传拦截器单元测试
 *
 * @author Ateng
 * @since 2026-10-28
 */
@DisplayName("Feign 出站全链路四维上下文透传拦截器单元测试")
class FeignContextPropagationInterceptorTest {

    @AfterEach
    void tearDown() {
        // 铁律：测试结束后彻底清理上下文，防止线程污染
        if (RootContext.inGlobalTransaction()) {
            RootContext.unbind();
        }
        TrafficContextHolder.clear();
        MDC.clear();
        UserContextHolder.clear();
        TenantContextHolder.clear();
    }

    @Test
    @DisplayName("测试完整上下文与 Same-Token 正常注入")
    void testPropagateAllContext() {
        MDC.put("traceId", "trace-test-1001");
        MDC.put("X-Traffic-Tag", "gray-v2");
        UserContextHolder.setUserId("user-8888");
        TenantContextHolder.setTenantId("tenant-6666");
        TenantContextHolder.setIgnoreTenant(true);

        SameTokenProvider mockProvider = () -> "same-token-val-9999";
        FeignContextPropagationInterceptor interceptor = new FeignContextPropagationInterceptor(mockProvider);

        RequestTemplate template = new RequestTemplate();
        template.method(Request.HttpMethod.GET);
        template.target("http://demo-service/test");

        interceptor.apply(template);

        assertThat(getHeader(template, FeignHeaderConstants.TRACE_ID)).isEqualTo("trace-test-1001");
        assertThat(getHeader(template, FeignHeaderConstants.USER_ID)).isEqualTo("user-8888");
        assertThat(getHeader(template, FeignHeaderConstants.TENANT_ID)).isEqualTo("tenant-6666");
        assertThat(getHeader(template, FeignHeaderConstants.IGNORE_TENANT)).isEqualTo("true");
        assertThat(getHeader(template, FeignHeaderConstants.TRAFFIC_TAG)).isEqualTo("gray-v2");
        assertThat(getHeader(template, FeignHeaderConstants.SAME_TOKEN)).isEqualTo("same-token-val-9999");
        assertThat(getHeader(template, FeignHeaderConstants.SA_SAME_TOKEN)).isEqualTo("same-token-val-9999");
    }

    @Test
    @DisplayName("测试空上下文与空值防呆清洗 (绝不注入 null 字符串)")
    void testEmptyContextAndNullHygiene() {
        // 未设置任何上下文与 Provider
        FeignContextPropagationInterceptor interceptor = new FeignContextPropagationInterceptor(null);

        RequestTemplate template = new RequestTemplate();
        template.method(Request.HttpMethod.GET);
        template.target("http://demo-service/test");

        // 模拟受管标头含 "null" 脏字面量，以及非受管第三方自定义业务头也恰好为 "null"
        template.header(FeignHeaderConstants.USER_ID, "null");
        template.header(FeignHeaderConstants.TENANT_ID, "NULL");
        template.header("X-Custom-Biz-Null", "null");
        template.header("X-Valid-Header", "hello");

        interceptor.apply(template);

        // 验证未注入项与受管脏 "null" 标头均被清理移除
        assertThat(template.headers()).doesNotContainKey(FeignHeaderConstants.TRACE_ID);
        assertThat(template.headers()).doesNotContainKey(FeignHeaderConstants.USER_ID);
        assertThat(template.headers()).doesNotContainKey(FeignHeaderConstants.TENANT_ID);
        assertThat(template.headers()).doesNotContainKey(FeignHeaderConstants.IGNORE_TENANT);
        assertThat(template.headers()).doesNotContainKey(FeignHeaderConstants.TRAFFIC_TAG);
        assertThat(template.headers()).doesNotContainKey(FeignHeaderConstants.SAME_TOKEN);
        assertThat(template.headers()).doesNotContainKey(FeignHeaderConstants.SA_SAME_TOKEN);

        // 验证非受管业务自定义标头严禁被误删
        assertThat(getHeader(template, "X-Custom-Biz-Null")).isEqualTo("null");
        assertThat(getHeader(template, "X-Valid-Header")).isEqualTo("hello");
    }

    @Test
    @DisplayName("测试调用方显式设定的标头优先 (不被覆盖)")
    void testExistingHeadersNotOverwritten() {
        MDC.put("traceId", "trace-from-mdc");
        UserContextHolder.setUserId("user-from-context");

        FeignContextPropagationInterceptor interceptor = new FeignContextPropagationInterceptor(null);

        RequestTemplate template = new RequestTemplate();
        template.method(Request.HttpMethod.GET);
        template.target("http://demo-service/test");
        template.header(FeignHeaderConstants.TRACE_ID, "trace-explicit");
        template.header(FeignHeaderConstants.USER_ID, "user-explicit");

        interceptor.apply(template);

        assertThat(getHeader(template, FeignHeaderConstants.TRACE_ID)).isEqualTo("trace-explicit");
        assertThat(getHeader(template, FeignHeaderConstants.USER_ID)).isEqualTo("user-explicit");
    }

    @Test
    @DisplayName("测试拦截器实现 Ordered 接口且具有最高优先级 HIGHEST_PRECEDENCE")
    void testOrderedHighestPrecedence() {
        FeignContextPropagationInterceptor interceptor = new FeignContextPropagationInterceptor(null);
        assertThat(interceptor).isInstanceOf(org.springframework.core.Ordered.class);
        assertThat(((org.springframework.core.Ordered) interceptor).getOrder())
                .isEqualTo(org.springframework.core.Ordered.HIGHEST_PRECEDENCE);
    }

    @Test
    @DisplayName("测试通过零依赖反射桥接从 TrafficContextHolder 与 Seata RootContext 注入灰度泳道三元组与 TX_XID")
    void testPropagateTrafficContextHolderAndSeataXid() {
        TrafficContextHolder.setContext(TrafficContext.of("gray-v3", "payment-lane", "rule-999"));
        RootContext.bind("192.168.1.100:8091:123456789");

        FeignContextPropagationInterceptor interceptor = new FeignContextPropagationInterceptor(null);
        RequestTemplate template = new RequestTemplate();
        template.method(Request.HttpMethod.POST);
        template.target("http://payment-service/pay");

        interceptor.apply(template);

        assertThat(getHeader(template, FeignHeaderConstants.TRAFFIC_TAG)).isEqualTo("gray-v3");
        assertThat(getHeader(template, FeignHeaderConstants.TRAFFIC_LANE)).isEqualTo("payment-lane");
        assertThat(getHeader(template, FeignHeaderConstants.TRAFFIC_RULE)).isEqualTo("rule-999");
        assertThat(getHeader(template, FeignHeaderConstants.TX_XID)).isEqualTo("192.168.1.100:8091:123456789");
    }

    @Test
    @DisplayName("测试 TrafficContextHolder 与 RootContext 为空时平滑回退读取 MDC，且脏 null 清洗先于注入")
    void testMdcFallbackForLaneRuleXidAndSanitizeBeforeInject() {
        MDC.put(FeignHeaderConstants.TRAFFIC_TAG, "canary-mdc");
        MDC.put(FeignHeaderConstants.TRAFFIC_LANE, "lane-mdc");
        MDC.put(FeignHeaderConstants.TRAFFIC_RULE, "rule-mdc");
        MDC.put(FeignHeaderConstants.MDC_XID, "10.0.0.8:8091:998877");
        UserContextHolder.setUserId("user-recovered");

        FeignContextPropagationInterceptor interceptor = new FeignContextPropagationInterceptor(null);
        RequestTemplate template = new RequestTemplate();
        template.method(Request.HttpMethod.GET);
        template.target("http://demo-service/test");
        // 预先写入脏 "null" 应被清洗，随后再写入真实 userId；显式小写 tx_xid 有效值应被保留不被覆盖
        template.header(FeignHeaderConstants.USER_ID, "null");
        template.header("tx_xid", "explicit-xid");

        interceptor.apply(template);

        assertThat(getHeader(template, FeignHeaderConstants.TRAFFIC_TAG)).isEqualTo("canary-mdc");
        assertThat(getHeader(template, FeignHeaderConstants.TRAFFIC_LANE)).isEqualTo("lane-mdc");
        assertThat(getHeader(template, FeignHeaderConstants.TRAFFIC_RULE)).isEqualTo("rule-mdc");
        assertThat(getHeader(template, FeignHeaderConstants.USER_ID)).isEqualTo("user-recovered");
        assertThat(getHeader(template, "tx_xid")).isEqualTo("explicit-xid");
    }

    @Test
    @DisplayName("测试 apply(null) 安全空转且预置纯空白脏标头会被清洗后允许真实上下文注入")
    void testSanitizesWhitespaceHeadersAndHandlesNullTemplate() {
        UserContextHolder.setUserId("user-clean");
        TenantContextHolder.setTenantId("tenant-clean");

        FeignContextPropagationInterceptor interceptor = new FeignContextPropagationInterceptor(null);
        interceptor.apply(null);

        RequestTemplate template = new RequestTemplate();
        template.method(Request.HttpMethod.POST);
        template.target("http://demo-service/clean");
        template.header(FeignHeaderConstants.USER_ID, "   ");
        template.header(FeignHeaderConstants.TENANT_ID, "");

        interceptor.apply(template);

        assertThat(getHeader(template, FeignHeaderConstants.USER_ID)).isEqualTo("user-clean");
        assertThat(getHeader(template, FeignHeaderConstants.TENANT_ID)).isEqualTo("tenant-clean");
    }

    @Test
    @DisplayName("测试外部客户端隔离（exclude-clients / propagate-same-token=false / propagate-context=false）防 Same-Token 外泄")
    void testExternalClientIsolationBlocksSameTokenAndContextLeak() {
        UserContextHolder.setUserId("internal-user");
        TenantContextHolder.setTenantId("internal-tenant");
        MDC.put("traceId", "trace-leak-guard");

        io.github.atengk.cloud.feign.properties.AtengFeignProperties props =
                new io.github.atengk.cloud.feign.properties.AtengFeignProperties();
        props.getContext().getExcludeClients().add("external-partner-api");

        io.github.atengk.cloud.feign.properties.AtengFeignClientProperties noTokenClient =
                new io.github.atengk.cloud.feign.properties.AtengFeignClientProperties();
        noTokenClient.setPropagateSameToken(false);
        props.getClients().put("semi-trusted-api", noTokenClient);

        io.github.atengk.cloud.feign.properties.AtengFeignClientProperties noCtxClient =
                new io.github.atengk.cloud.feign.properties.AtengFeignClientProperties();
        noCtxClient.setPropagateContext(false);
        props.getClients().put("public-webhook", noCtxClient);

        FeignContextPropagationInterceptor interceptor = new FeignContextPropagationInterceptor(
                () -> "super-secret-same-token", props, new org.springframework.mock.env.MockEnvironment());

        // 1. 命中 context.exclude-clients -> 所有内部上下文与 Same-Token 全部阻断
        RequestTemplate externalTpl = new RequestTemplate();
        externalTpl.feignTarget(new feign.Target.HardCodedTarget<>(Object.class, "external-partner-api", "https://partner.example"));
        interceptor.apply(externalTpl);
        assertThat(externalTpl.headers()).isEmpty();

        // 2. propagate-same-token=false -> 不外泄 Same-Token，但可透传业务上下文
        RequestTemplate semiTpl = new RequestTemplate();
        semiTpl.feignTarget(new feign.Target.HardCodedTarget<>(Object.class, "semi-trusted-api", "https://semi.example"));
        interceptor.apply(semiTpl);
        assertThat(semiTpl.headers()).doesNotContainKey(FeignHeaderConstants.SAME_TOKEN);
        assertThat(semiTpl.headers()).doesNotContainKey(FeignHeaderConstants.SA_SAME_TOKEN);
        assertThat(semiTpl.headers()).doesNotContainKey(FeignHeaderConstants.SAME_TOKEN_UPPER);
        assertThat(getHeader(semiTpl, FeignHeaderConstants.TRACE_ID)).isEqualTo("trace-leak-guard");

        // 3. 仅设置 propagate-context=false 时默认联动阻断 Same-Token（Fail-Closed 防外泄）
        RequestTemplate noCtxTpl = new RequestTemplate();
        noCtxTpl.feignTarget(new feign.Target.HardCodedTarget<>(Object.class, "public-webhook", "http://internal-gw"));
        interceptor.apply(noCtxTpl);
        assertThat(noCtxTpl.headers()).doesNotContainKey(FeignHeaderConstants.USER_ID);
        assertThat(noCtxTpl.headers()).doesNotContainKey(FeignHeaderConstants.TENANT_ID);
        assertThat(noCtxTpl.headers()).doesNotContainKey(FeignHeaderConstants.SAME_TOKEN);

        // 4. 显式设置 propagate-context=false 且 propagate-same-token=true 时仅注入 Same-Token
        noCtxClient.setPropagateSameToken(true);
        RequestTemplate tokenOnlyTpl = new RequestTemplate();
        tokenOnlyTpl.feignTarget(new feign.Target.HardCodedTarget<>(Object.class, "public-webhook", "http://internal-gw"));
        interceptor.apply(tokenOnlyTpl);
        assertThat(tokenOnlyTpl.headers()).doesNotContainKey(FeignHeaderConstants.USER_ID);
        assertThat(getHeader(tokenOnlyTpl, FeignHeaderConstants.SAME_TOKEN)).isEqualTo("super-secret-same-token");

        // 5. 高优先级 contextId 命中 exclude-clients 时，绝不被低优先级服务名 propagate-same-token=true 反向覆写
        io.github.atengk.cloud.feign.properties.AtengFeignClientProperties serviceAllowToken =
                new io.github.atengk.cloud.feign.properties.AtengFeignClientProperties();
        serviceAllowToken.setPropagateSameToken(true);
        props.getClients().put("shared-partner-svc", serviceAllowToken);
        props.getContext().getExcludeClients().add("blockedPartnerCtx");
        assertThat(io.github.atengk.cloud.feign.support.FeignTargetSupport.resolveClientPropagateSameToken(
                props, java.util.List.of("blockedPartnerCtx", "shared-partner-svc"))).isFalse();
    }

    @Test
    @DisplayName("测试 Accept-Language、X-Origin-Service、白名单 passthrough-headers（含 Hop-by-Hop 硬黑名单）与 Traffic 配置对齐")
    void testLocaleOriginPassthroughAndTrafficConfigAlignment() {
        org.springframework.context.i18n.LocaleContext previousLocale =
                org.springframework.context.i18n.LocaleContextHolder.getLocaleContext();
        try {
            org.springframework.context.i18n.LocaleContextHolder.setLocale(java.util.Locale.SIMPLIFIED_CHINESE);
            TrafficContextHolder.setContext(TrafficContext.of("gray-v9", "lane-pay", "rule-9"));

            org.springframework.mock.web.MockHttpServletRequest servletReq =
                    new org.springframework.mock.web.MockHttpServletRequest("GET", "/orders");
            servletReq.addHeader("X-Biz-Channel", "mini-app");
            servletReq.addHeader("Host", "evil.host");
            servletReq.addHeader("Transfer-Encoding", "chunked");
            servletReq.addHeader("Connection", "keep-alive");
            org.springframework.web.context.request.RequestContextHolder.setRequestAttributes(
                    new org.springframework.web.context.request.ServletRequestAttributes(servletReq));

            io.github.atengk.cloud.feign.properties.AtengFeignProperties props =
                    new io.github.atengk.cloud.feign.properties.AtengFeignProperties();
            props.getContext().setPassthroughHeaders(java.util.List.of(
                    "X-Biz-Channel", "Host", "Transfer-Encoding", "Connection"));

            org.springframework.mock.env.MockEnvironment env = new org.springframework.mock.env.MockEnvironment()
                    .withProperty("spring.application.name", "order-service")
                    .withProperty("ateng.cloud.traffic.header-name", "X-Custom-Gray");

            FeignContextPropagationInterceptor interceptor =
                    new FeignContextPropagationInterceptor(null, props, env);
            RequestTemplate tpl = new RequestTemplate();
            tpl.target("http://product-service/api");
            interceptor.apply(tpl);

            assertThat(getHeader(tpl, FeignHeaderConstants.ACCEPT_LANGUAGE)).isEqualTo("zh-CN");
            assertThat(getHeader(tpl, FeignHeaderConstants.ORIGIN_SERVICE)).isEqualTo("order-service");
            assertThat(getHeader(tpl, "X-Biz-Channel")).isEqualTo("mini-app");
            // Hop-by-Hop 传输头硬黑名单绝不可透传
            assertThat(tpl.headers()).doesNotContainKeys("Host", "Transfer-Encoding", "Connection");
            // 对齐 ateng-cloud-traffic 动态自定义头名与泳道/规则
            assertThat(getHeader(tpl, "X-Custom-Gray")).isEqualTo("gray-v9");
            assertThat(getHeader(tpl, FeignHeaderConstants.TRAFFIC_LANE)).isEqualTo("lane-pay");
            assertThat(getHeader(tpl, FeignHeaderConstants.TRAFFIC_RULE)).isEqualTo("rule-9");
            assertThat(tpl.headers()).doesNotContainKey(FeignHeaderConstants.TRAFFIC_TAG);

            // 对齐 ateng-cloud-traffic: lane-continuity=false 或 enabled=false 时均静默跳过灰度传播
            org.springframework.mock.env.MockEnvironment noContinuityEnv = new org.springframework.mock.env.MockEnvironment()
                    .withProperty("ateng.cloud.traffic.lane-continuity", "false");
            RequestTemplate tplNoContinuity = new RequestTemplate();
            new FeignContextPropagationInterceptor(null, props, noContinuityEnv).apply(tplNoContinuity);
            assertThat(tplNoContinuity.headers()).doesNotContainKeys(
                    FeignHeaderConstants.TRAFFIC_TAG,
                    FeignHeaderConstants.TRAFFIC_LANE,
                    FeignHeaderConstants.TRAFFIC_RULE);

            org.springframework.mock.env.MockEnvironment disabledTrafficEnv = new org.springframework.mock.env.MockEnvironment()
                    .withProperty("ateng.cloud.traffic.enabled", "false");
            RequestTemplate tpl2 = new RequestTemplate();
            new FeignContextPropagationInterceptor(null, props, disabledTrafficEnv).apply(tpl2);
            assertThat(tpl2.headers()).doesNotContainKey(FeignHeaderConstants.TRAFFIC_TAG);
        } finally {
            org.springframework.web.context.request.RequestContextHolder.resetRequestAttributes();
            org.springframework.context.i18n.LocaleContextHolder.setLocaleContext(previousLocale);
        }
    }

    private String getHeader(RequestTemplate template, String headerName) {
        Collection<String> values = template.headers().get(headerName);
        if (values == null || values.isEmpty()) {
            return null;
        }
        return values.iterator().next();
    }
}
