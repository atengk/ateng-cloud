package io.github.atengk.cloud.sentinel.parser;

import io.github.atengk.boot.core.context.TenantContextHolder;
import io.github.atengk.cloud.sentinel.properties.AtengSentinelProperties;
import io.github.atengk.cloud.sentinel.properties.AtengSentinelProperties.OriginParserProperties.OriginHeadersOrder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link AtengRequestOriginParser} 单元测试（含全渠道清洗截断、可信代理防伪造与来源基数封顶守卫）
 *
 * @author Ateng
 * @since 2026-10-29
 */
class AtengRequestOriginParserTest {

    private AtengSentinelProperties properties;
    private AtengRequestOriginParser parser;

    @BeforeEach
    void setUp() {
        TenantContextHolder.clear();
        this.properties = new AtengSentinelProperties();
        this.parser = new AtengRequestOriginParser(properties);
    }

    @AfterEach
    void tearDown() {
        TenantContextHolder.clear();
    }

    @Test
    @DisplayName("微服务出站标头优先：存在 X-Origin-Service 时优先返回服务名")
    void testOriginServiceHeaderPriority() {
        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/api/data");
        request.addHeader("X-Origin-Service", "order-service");
        request.addHeader("X-Gateway-Caller", "api-gateway");
        request.addHeader("X-Forwarded-For", "192.168.1.100");

        assertThat(parser.parseOrigin(request)).isEqualTo("order-service");
    }

    @Test
    @DisplayName("自定义服务标头配置：修改 originHeader / headerName 时按自定义标头解析")
    void testCustomOriginHeader() {
        properties.getOriginParser().setOriginHeader("X-Custom-Client");
        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/api/data");
        request.addHeader("X-Custom-Client", "payment-service");
        request.addHeader("X-Origin-Service", "ignore-me");

        assertThat(parser.parseOrigin(request)).isEqualTo("payment-service");
        assertThat(properties.getOriginParser().getHeaderName()).isEqualTo("X-Custom-Client");
    }

    @Test
    @DisplayName("网关调用源回溯：无微服务标头时回退到 gatewayHeader (默认 X-Gateway-Caller)")
    void testGatewayCallerFallback() {
        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/api/data");
        request.addHeader("X-Gateway-Caller", "api-gateway");
        request.addHeader("X-Forwarded-For", "192.168.1.100");

        assertThat(parser.parseOrigin(request)).isEqualTo("api-gateway");
    }

    @Test
    @DisplayName("自定义网关标头：修改 gatewayHeader 时按自定义标头回溯")
    void testCustomGatewayHeader() {
        properties.getOriginParser().setGatewayHeader("X-My-Gateway");
        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/api/data");
        request.addHeader("X-My-Gateway", "edge-router");

        assertThat(parser.parseOrigin(request)).isEqualTo("edge-router");
    }

    @Test
    @DisplayName("客户端 IP 兜底：结合可信代理 CIDR 与自右向左跳数防伪造提取客户端真实 IP")
    void testClientIpFallbackEnabled() {
        // 默认 trustedProxyCount=1 自右向左取最右可信代理写入的真实 IP，防左侧伪造
        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/api/data");
        request.addHeader("X-Forwarded-For", "1.2.3.4, 203.0.113.195");
        assertThat(parser.parseOrigin(request)).isEqualTo("203.0.113.195");

        // 配置可信代理 CIDR 后自动剥离 10.0.0.0/8 代理跳
        properties.getOriginParser().setTrustedProxyCidrs(List.of("10.0.0.0/8", "127.0.0.1"));
        MockHttpServletRequest cidrReq = new MockHttpServletRequest("GET", "/api/data");
        cidrReq.setRemoteAddr("10.0.0.9");
        cidrReq.addHeader("X-Forwarded-For", "203.0.113.195, 10.0.0.1");
        assertThat(parser.parseOrigin(cidrReq)).isEqualTo("203.0.113.195");

        properties.getOriginParser().setTrustedProxyCidrs(List.of());
        MockHttpServletRequest requestRealIp = new MockHttpServletRequest("GET", "/api/data");
        requestRealIp.addHeader("X-Real-IP", "198.51.100.5");
        assertThat(parser.parseOrigin(requestRealIp)).isEqualTo("198.51.100.5");

        MockHttpServletRequest requestRemote = new MockHttpServletRequest("GET", "/api/data");
        requestRemote.setRemoteAddr("127.0.0.1");
        assertThat(parser.parseOrigin(requestRemote)).isEqualTo("127.0.0.1");
    }

    @Test
    @DisplayName("禁用客户端 IP 兜底：无服务标头且关闭 IP 回退时直接返回 defaultOrigin")
    void testClientIpFallbackDisabled() {
        properties.getOriginParser().setEnableClientIpFallback(false);
        properties.getOriginParser().setDefaultOrigin("anonymous");

        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/api/data");
        request.addHeader("X-Forwarded-For", "203.0.113.195");
        request.setRemoteAddr("10.0.0.1");

        assertThat(parser.parseOrigin(request)).isEqualTo("anonymous");
    }

    @Test
    @DisplayName("默认来源保底：空请求或全空标头且无远端地址时返回配置的 defaultOrigin")
    void testDefaultFallback() {
        MockHttpServletRequest emptyRequest = new MockHttpServletRequest("GET", "/api/data");
        emptyRequest.setRemoteAddr(null);
        assertThat(parser.parseOrigin(emptyRequest)).isEqualTo("default");
        assertThat(parser.parseOrigin(null)).isEqualTo("default");

        properties.getOriginParser().setDefaultOrigin("unknown-caller");
        assertThat(parser.parseOrigin(emptyRequest)).isEqualTo("unknown-caller");
    }

    @Test
    @DisplayName("多租户上下文回退溯源：默认关闭，开启后在标头缺失时优先提取 TenantContextHolder 并附加 tenantPrefix")
    void testTenantContextFallback() {
        TenantContextHolder.setTenantId("1001");

        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/api/data");
        request.addHeader("X-Forwarded-For", "203.0.113.195");

        assertThat(properties.getOriginParser().isEnableTenantFallback()).isFalse();
        assertThat(properties.getOriginParser().getTenantPrefix()).isEqualTo("tenant:");
        assertThat(parser.parseOrigin(request)).isEqualTo("203.0.113.195");

        properties.getOriginParser().setEnableTenantFallback(true);
        assertThat(parser.parseOrigin(request)).isEqualTo("tenant:1001");

        properties.getOriginParser().setTenantPrefix("org-");
        assertThat(parser.parseOrigin(request)).isEqualTo("org-1001");

        request.addHeader("X-Gateway-Caller", "edge-gateway");
        assertThat(parser.parseOrigin(request)).isEqualTo("edge-gateway");

        TenantContextHolder.clear();
        MockHttpServletRequest noHeaderRequest = new MockHttpServletRequest("GET", "/api/data");
        noHeaderRequest.addHeader("X-Forwarded-For", "203.0.113.195");
        assertThat(parser.parseOrigin(noHeaderRequest)).isEqualTo("203.0.113.195");
    }

    @Test
    @DisplayName("自定义有序 origin-headers：按顺序读取首个有效值且默认优先级高于内部服务与网关标头")
    void testOrderedCustomOriginHeadersDefaultBeforeInternal() {
        properties.getOriginParser().setOriginHeaders(List.of("X-App-Key", "X-Partner-Id"));

        MockHttpServletRequest reqPrimary = new MockHttpServletRequest("GET", "/api/open/orders");
        reqPrimary.addHeader("X-Origin-Service", "order-service");
        reqPrimary.addHeader("X-Gateway-Caller", "api-gateway");
        reqPrimary.addHeader("X-Partner-Id", "partner-02");
        reqPrimary.addHeader("X-App-Key", "  app-alpha-01  ");
        assertThat(parser.parseOrigin(reqPrimary)).isEqualTo("app-alpha-01");

        MockHttpServletRequest reqSecond = new MockHttpServletRequest("GET", "/api/open/orders");
        reqSecond.addHeader("X-App-Key", "   ");
        reqSecond.addHeader("X-Partner-Id", "partner-02");
        assertThat(parser.parseOrigin(reqSecond)).isEqualTo("partner-02");

        MockHttpServletRequest reqFallback = new MockHttpServletRequest("GET", "/api/open/orders");
        reqFallback.addHeader("X-Origin-Service", "order-service");
        assertThat(parser.parseOrigin(reqFallback)).isEqualTo("order-service");
    }

    @Test
    @DisplayName("可配置 originHeadersOrder=AFTER_INTERNAL：位于内部服务/网关头之后、租户上下文与客户端 IP 之前")
    void testOriginHeadersOrderAfterInternal() {
        TenantContextHolder.setTenantId("t-99");
        properties.getOriginParser().setEnableTenantFallback(true);
        properties.getOriginParser().setOriginHeaders(List.of("X-App-Key"));
        properties.getOriginParser().setOriginHeadersOrder(OriginHeadersOrder.AFTER_INTERNAL);

        MockHttpServletRequest reqInternal = new MockHttpServletRequest("GET", "/api/open/orders");
        reqInternal.addHeader("X-Origin-Service", "billing-service");
        reqInternal.addHeader("X-App-Key", "app-001");
        assertThat(parser.parseOrigin(reqInternal)).isEqualTo("billing-service");

        MockHttpServletRequest reqApp = new MockHttpServletRequest("GET", "/api/open/orders");
        reqApp.addHeader("X-App-Key", "app-001");
        reqApp.addHeader("X-Forwarded-For", "203.0.113.50");
        assertThat(parser.parseOrigin(reqApp)).isEqualTo("app-001");

        MockHttpServletRequest reqTenant = new MockHttpServletRequest("GET", "/api/open/orders");
        assertThat(parser.parseOrigin(reqTenant)).isEqualTo("tenant:t-99");
    }

    @Test
    @DisplayName("全渠道统一清洗非法字符与长度截断（覆盖自定义头、X-Origin-Service、X-Gateway-Caller 与租户）")
    void testAllChannelsSanitizationAndTruncation() {
        properties.getOriginParser().setOriginHeaders(List.of("X-App-Key", "X-Partner-Id", "X-Raw-Id"));
        properties.getOriginParser().setOriginHeaderPrefix("app:");
        properties.getOriginParser().setOriginHeaderPrefixes(Map.of(
                "x-partner-id", "partner:",
                "X-Raw-Id", ""
        ));
        properties.getOriginParser().setOriginMaxLength(20);

        MockHttpServletRequest reqApp = new MockHttpServletRequest("GET", "/api/open/orders");
        reqApp.addHeader("X-App-Key", "mch_01\r\n, injected");
        assertThat(parser.parseOrigin(reqApp)).isEqualTo("app:mch_01injected");

        MockHttpServletRequest reqPartner = new MockHttpServletRequest("GET", "/api/open/orders");
        reqPartner.addHeader("X-Partner-Id", "vip-88");
        assertThat(parser.parseOrigin(reqPartner)).isEqualTo("partner:vip-88");

        MockHttpServletRequest reqTruncated = new MockHttpServletRequest("GET", "/api/open/orders");
        reqTruncated.addHeader("X-Raw-Id", "abcdefghijklmnopqrstuvwxyz");
        assertThat(parser.parseOrigin(reqTruncated)).hasSize(20).isEqualTo("abcdefghijklmnopqrst");

        // 内部服务标头与网关标头同样强制清洗与 20 字符截断
        MockHttpServletRequest reqService = new MockHttpServletRequest("GET", "/api/data");
        reqService.addHeader("X-Origin-Service", "order\r\n,service-123456789012345");
        assertThat(parser.parseOrigin(reqService)).hasSize(20).isEqualTo("orderservice-1234567");

        MockHttpServletRequest reqGateway = new MockHttpServletRequest("GET", "/api/data");
        reqGateway.addHeader("X-Gateway-Caller", "gw\n#bad-gateway-name-99999");
        assertThat(parser.parseOrigin(reqGateway)).hasSize(20).isEqualTo("gwbad-gateway-name-9");

        // 仅包含非法/空白字符的头被清洗跳过，自动向后探测有效头
        MockHttpServletRequest reqAllIllegal = new MockHttpServletRequest("GET", "/api/open/orders");
        reqAllIllegal.addHeader("X-App-Key", " , \r\n *** ");
        reqAllIllegal.addHeader("X-Partner-Id", "valid-09");
        assertThat(parser.parseOrigin(reqAllIllegal)).isEqualTo("partner:valid-09");
    }

    @Test
    @DisplayName("来源基数上限守卫：超过 maxDistinctOrigins 归并至固定溢出桶，防止 Sentinel originCountMap OOM")
    void testOriginCardinalityGuardAndOverflowBucket() {
        properties.getOriginParser().setMaxDistinctOrigins(3);
        properties.getOriginParser().setOverflowOrigin("__overflow__");

        for (int i = 1; i <= 3; i++) {
            MockHttpServletRequest req = new MockHttpServletRequest("GET", "/api/data");
            req.addHeader("X-Origin-Service", "svc-" + i);
            assertThat(parser.parseOrigin(req)).isEqualTo("svc-" + i);
        }
        assertThat(parser.getTrackedOriginCount()).isEqualTo(3);
        assertThat(parser.getOverflowCount()).isZero();

        // 已追踪来源继续无损放行
        MockHttpServletRequest existing = new MockHttpServletRequest("GET", "/api/data");
        existing.addHeader("X-Origin-Service", "svc-2");
        assertThat(parser.parseOrigin(existing)).isEqualTo("svc-2");
        assertThat(parser.getOverflowCount()).isZero();

        // 第 4、5 个新来源触发基数上限，归并到固定溢出桶
        MockHttpServletRequest overflow1 = new MockHttpServletRequest("GET", "/api/data");
        overflow1.addHeader("X-Origin-Service", "svc-4");
        assertThat(parser.parseOrigin(overflow1)).isEqualTo("__overflow__");

        MockHttpServletRequest overflow2 = new MockHttpServletRequest("GET", "/api/data");
        overflow2.addHeader("X-Origin-Service", "svc-5");
        assertThat(parser.parseOrigin(overflow2)).isEqualTo("__overflow__");
        assertThat(parser.getTrackedOriginCount()).isEqualTo(3);
        assertThat(parser.getOverflowCount()).isEqualTo(2L);

        // 重置追踪状态后恢复放行
        parser.resetTrackedOrigins();
        assertThat(parser.getTrackedOriginCount()).isZero();
        assertThat(parser.getOverflowCount()).isZero();
        assertThat(parser.parseOrigin(overflow1)).isEqualTo("svc-4");
    }
}
