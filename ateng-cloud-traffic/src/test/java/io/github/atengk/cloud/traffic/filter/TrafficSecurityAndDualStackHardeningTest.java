package io.github.atengk.cloud.traffic.filter;

import feign.RequestTemplate;
import io.github.atengk.cloud.traffic.annotation.TrafficTag;
import io.github.atengk.cloud.traffic.aspect.TrafficTagAspect;
import io.github.atengk.cloud.traffic.constant.TrafficConstants;
import io.github.atengk.cloud.traffic.context.TrafficContext;
import io.github.atengk.cloud.traffic.context.TrafficContextHolder;
import io.github.atengk.cloud.traffic.context.TrafficContextSnapshotProvider;
import io.github.atengk.cloud.traffic.context.TrafficContextThreadLocalAccessor;
import io.github.atengk.cloud.traffic.interceptor.TrafficClientHttpRequestInterceptor;
import io.github.atengk.cloud.traffic.interceptor.TrafficFeignRequestInterceptor;
import io.github.atengk.cloud.traffic.properties.AtengTrafficProperties;
import io.github.atengk.cloud.traffic.properties.TrafficWhitelistAction;
import io.github.atengk.cloud.traffic.reactive.ReactiveTrafficContextWebFilter;
import io.github.atengk.cloud.traffic.reactive.TrafficExchangeFilterFunction;
import io.github.atengk.cloud.traffic.rule.matcher.TrafficRuleMatcher;
import io.github.atengk.cloud.traffic.rule.model.TrafficCondition;
import io.github.atengk.cloud.traffic.rule.model.TrafficFieldSource;
import io.github.atengk.cloud.traffic.rule.model.TrafficRule;
import io.micrometer.context.ContextRegistry;
import io.micrometer.context.ContextSnapshot;
import io.micrometer.context.ContextSnapshotFactory;
import jakarta.servlet.http.HttpServletRequest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;
import org.springframework.aop.aspectj.annotation.AspectJProxyFactory;
import org.springframework.core.Ordered;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.mock.http.client.MockClientHttpRequest;
import org.springframework.mock.http.client.MockClientHttpResponse;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.MockFilterChain;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.mock.web.server.MockServerWebExchange;
import org.springframework.web.reactive.function.client.ClientRequest;
import org.springframework.web.reactive.function.client.ClientResponse;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 泳道三元组上下文、入站零信任防卫、双栈对称清洗、响应回显、出站透传与响应式 @TrafficTag 切面对抗性单元测试
 *
 * @author Ateng
 * @since 2026-12-27
 */
class TrafficSecurityAndDualStackHardeningTest {

    @AfterEach
    void tearDown() {
        TrafficContextHolder.clear();
        MDC.clear();
    }

    @Test
    @DisplayName("TrafficContextHolder：三键 MDC 同步、MDC 读取零副作用回填、openScope 还原与非空快速失败")
    void testTrafficContextHolderHardening() {
        // 1. 仅写入 MDC 时，getContext() 不得产生副作用向 TTL 回填
        MDC.put(TrafficConstants.MDC_TRAFFIC_TAG, "mdc-only-v1");
        assertThat(TrafficContextHolder.getExplicitContext()).isNull();
        assertThat(TrafficContextHolder.getContext()).isNotNull();
        assertThat(TrafficContextHolder.getContext().getTag()).isEqualTo("mdc-only-v1");
        assertThat(TrafficContextHolder.getExplicitContext()).isNull();
        MDC.clear();

        // 2. 三元组设置与 openScope 嵌套无损还原
        TrafficContextHolder.setTriad("v1", "lane-outer", "rule-outer");
        assertThat(MDC.get(TrafficConstants.MDC_TRAFFIC_TAG)).isEqualTo("v1");
        assertThat(MDC.get(TrafficConstants.MDC_TRAFFIC_LANE)).isEqualTo("lane-outer");
        assertThat(MDC.get(TrafficConstants.MDC_TRAFFIC_RULE)).isEqualTo("rule-outer");

        try (TrafficContextHolder.TrafficScope ignored = TrafficContextHolder.openScope(
                TrafficContext.of("v2", "lane-inner", "rule-inner"))) {
            assertThat(TrafficContextHolder.getTag()).isEqualTo("v2");
            assertThat(TrafficContextHolder.getLaneName()).isEqualTo("lane-inner");
            assertThat(TrafficContextHolder.getMatchedRule()).isEqualTo("rule-inner");
            assertThat(MDC.get(TrafficConstants.MDC_TRAFFIC_LANE)).isEqualTo("lane-inner");
        }
        assertThat(TrafficContextHolder.getTag()).isEqualTo("v1");
        assertThat(TrafficContextHolder.getLaneName()).isEqualTo("lane-outer");
        assertThat(TrafficContextHolder.getMatchedRule()).isEqualTo("rule-outer");

        // 3. runWithTag / runWithContext 快速失败非空校验
        assertThatThrownBy(() -> TrafficContextHolder.runWithTag("v2", (Runnable) null))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> TrafficContextHolder.runWithContext(TrafficContext.of("v2"), (java.util.function.Supplier<String>) null))
                .isInstanceOf(NullPointerException.class);

        // 4. SnapshotProvider 去重 equals/hashCode 与无损恢复
        TrafficContextSnapshotProvider p1 = new TrafficContextSnapshotProvider();
        TrafficContextSnapshotProvider p2 = new TrafficContextSnapshotProvider();
        assertThat(p1).isEqualTo(p2).hasSameHashCodeAs(p2);
        Object captured = p1.capture();
        TrafficContextHolder.setTriad("other", "lane-x", "rule-x");
        Object prev = p1.capturePrevious();
        p1.apply(captured);
        assertThat(TrafficContextHolder.getTag()).isEqualTo("v1");
        p1.restore(prev);
        assertThat(TrafficContextHolder.getTag()).isEqualTo("other");
        assertThat(TrafficContextHolder.getLaneName()).isEqualTo("lane-x");

        // 5. Micrometer ContextRegistry ThreadLocalAccessor 往返透传
        ContextRegistry registry = new ContextRegistry();
        registry.registerThreadLocalAccessor(new TrafficContextThreadLocalAccessor());
        ContextSnapshotFactory factory = ContextSnapshotFactory.builder().contextRegistry(registry).build();
        TrafficContextHolder.setTriad("v9", "lane-cp", "rule-cp");
        ContextSnapshot snapshot = factory.captureAll();
        TrafficContextHolder.clear();
        assertThat(TrafficContextHolder.getTag()).isNull();
        try (ContextSnapshot.Scope ignored = snapshot.setThreadLocals()) {
            assertThat(TrafficContextHolder.getTag()).isEqualTo("v9");
            assertThat(TrafficContextHolder.getLaneName()).isEqualTo("lane-cp");
        }
        assertThat(TrafficContextHolder.getTag()).isNull();
    }

    @Test
    @DisplayName("入站零信任防卫：渠道禁入转规则评估、非法格式/CRLF 拦截、rejectHttpStatus=403、对称隐藏伪造头与按需响应回显")
    void testInboundSecurityTriadCleaningAndResponseEcho() throws Exception {
        TrafficRule vipRule = TrafficRule.builder()
                .id("rule-vip-lane")
                .targetTag("v2")
                .laneName("canary-vip")
                .addCondition(TrafficCondition.builder()
                        .fieldSource(TrafficFieldSource.HEADER)
                        .fieldName("X-Vip")
                        .expectedValue("true")
                        .build())
                .build();

        // 1. allow-inbound-tag=false 时，剥离外部伪造标头并继续走动态规则，用规则三元组覆写并按需回显
        AtengTrafficProperties props = new AtengTrafficProperties();
        props.setAllowInboundTag(false);
        props.getResponseEcho().setEnabled(true);
        props.getResponseEcho().setDebugHeaderName("X-Traffic-Debug");

        TrafficContextFilter filter = new TrafficContextFilter(props, new TrafficRuleMatcher(), () -> List.of(vipRule));
        MockHttpServletRequest req = new MockHttpServletRequest("GET", "/api/orders");
        req.addHeader(TrafficConstants.HEADER_TRAFFIC_TAG, "forged-external");
        req.addHeader(TrafficConstants.HEADER_TRAFFIC_LANE, "forged-lane");
        req.addHeader(TrafficConstants.HEADER_TRAFFIC_RULE, "forged-rule");
        req.addHeader("X-Vip", "true");
        req.addHeader("X-Traffic-Debug", "1");
        MockHttpServletResponse resp = new MockHttpServletResponse();

        AtomicReference<String> seenTagHeader = new AtomicReference<>();
        AtomicReference<String> seenLaneHeader = new AtomicReference<>();
        AtomicReference<String> seenRuleHeader = new AtomicReference<>();
        filter.doFilter(req, resp, new MockFilterChain() {
            @Override
            public void doFilter(jakarta.servlet.ServletRequest request, jakarta.servlet.ServletResponse response) {
                HttpServletRequest httpReq = (HttpServletRequest) request;
                seenTagHeader.set(httpReq.getHeader(TrafficConstants.HEADER_TRAFFIC_TAG));
                seenLaneHeader.set(httpReq.getHeader(TrafficConstants.HEADER_TRAFFIC_LANE));
                seenRuleHeader.set(httpReq.getHeader(TrafficConstants.HEADER_TRAFFIC_RULE));
            }
        });

        assertThat(seenTagHeader.get()).isEqualTo("v2");
        assertThat(seenLaneHeader.get()).isEqualTo("canary-vip");
        assertThat(seenRuleHeader.get()).isEqualTo("rule-vip-lane");
        assertThat(resp.getHeader(TrafficConstants.HEADER_TRAFFIC_TAG)).isEqualTo("v2");
        assertThat(resp.getHeader(TrafficConstants.HEADER_TRAFFIC_LANE)).isEqualTo("canary-vip");
        assertThat(resp.getHeader(TrafficConstants.HEADER_TRAFFIC_RULE)).isEqualTo("rule-vip-lane");

        // 2. STRIP 模式隐藏伪造标头且绝不二次回退 Query/规则
        AtengTrafficProperties stripProps = new AtengTrafficProperties();
        stripProps.setAllowedTags(Set.of("V2")); // 验证大小写不敏感匹配
        stripProps.setWhitelistAction(TrafficWhitelistAction.STRIP);
        TrafficContextFilter stripFilter = new TrafficContextFilter(stripProps, new TrafficRuleMatcher(), () -> List.of(vipRule));
        MockHttpServletRequest badReq = new MockHttpServletRequest("GET", "/api/orders");
        badReq.addHeader(TrafficConstants.HEADER_TRAFFIC_TAG, "rogue-tag");
        badReq.addHeader(TrafficConstants.HEADER_TRAFFIC_LANE, "rogue-lane");
        badReq.addHeader("X-Vip", "true");
        badReq.setParameter(TrafficConstants.PARAM_TRAFFIC_TAG, "v2");

        AtomicReference<String> strippedHeaderTag = new AtomicReference<>("init");
        AtomicReference<String> strippedHeaderLane = new AtomicReference<>("init");
        stripFilter.doFilter(badReq, new MockHttpServletResponse(), new MockFilterChain() {
            @Override
            public void doFilter(jakarta.servlet.ServletRequest request, jakarta.servlet.ServletResponse response) {
                HttpServletRequest httpReq = (HttpServletRequest) request;
                strippedHeaderTag.set(httpReq.getHeader(TrafficConstants.HEADER_TRAFFIC_TAG));
                strippedHeaderLane.set(httpReq.getHeader(TrafficConstants.HEADER_TRAFFIC_LANE));
                assertThat(TrafficContextHolder.getTag()).isNull();
            }
        });
        assertThat(strippedHeaderTag.get()).isNull();
        assertThat(strippedHeaderLane.get()).isNull();

        // 3. CRLF 恶意注入 + REJECT + reject-http-status=403（Servlet 与 WebFlux 双栈一致）
        AtengTrafficProperties rejectProps = new AtengTrafficProperties();
        rejectProps.setWhitelistAction(TrafficWhitelistAction.REJECT);
        rejectProps.setRejectHttpStatus(403);
        TrafficContextFilter rejectServletFilter = new TrafficContextFilter(rejectProps);
        MockHttpServletRequest crlfReq = new MockHttpServletRequest("GET", "/api/orders");
        crlfReq.addHeader(TrafficConstants.HEADER_TRAFFIC_TAG, "v2\r\nX-Injected: evil");
        MockHttpServletResponse crlfResp = new MockHttpServletResponse();
        rejectServletFilter.doFilter(crlfReq, crlfResp, new MockFilterChain());
        assertThat(crlfResp.getStatus()).isEqualTo(403);
        assertThat(crlfResp.getContentAsString()).contains("4212").doesNotContain("\r").doesNotContain("\n");

        ReactiveTrafficContextWebFilter reactiveFilter = new ReactiveTrafficContextWebFilter(rejectProps);
        MockServerWebExchange reactiveEx = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/orders")
                        .header(TrafficConstants.HEADER_TRAFFIC_TAG, "bad tag with spaces")
                        .build());
        reactiveFilter.filter(reactiveEx, ex -> Mono.empty()).block();
        assertThat(reactiveEx.getResponse().getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
    }

    @Test
    @DisplayName("出站三元组全协议透传：RestClient/Feign/WebClient（含网关上下文键与脏 null 清洗）")
    void testOutboundTriadPropagationAcrossClients() throws Exception {
        AtengTrafficProperties props = new AtengTrafficProperties();
        TrafficContextHolder.setTriad("v2", "lane-pay", "rule-pay-01");

        // 1. TrafficClientHttpRequestInterceptor 优先级与三元组透传 + 脏头清洗
        TrafficClientHttpRequestInterceptor httpInterceptor = new TrafficClientHttpRequestInterceptor(props);
        assertThat(httpInterceptor.getOrder()).isEqualTo(Ordered.HIGHEST_PRECEDENCE);
        MockClientHttpRequest clientReq = new MockClientHttpRequest(HttpMethod.GET, URI.create("http://order-service/api"));
        clientReq.getHeaders().add(TrafficConstants.HEADER_TRAFFIC_TAG, "null");
        httpInterceptor.intercept(clientReq, new byte[0],
                (request, body) -> new MockClientHttpResponse("ok".getBytes(StandardCharsets.UTF_8), HttpStatus.OK));
        assertThat(clientReq.getHeaders().getFirst(TrafficConstants.HEADER_TRAFFIC_TAG)).isEqualTo("v2");
        assertThat(clientReq.getHeaders().getFirst(TrafficConstants.HEADER_TRAFFIC_LANE)).isEqualTo("lane-pay");
        assertThat(clientReq.getHeaders().getFirst(TrafficConstants.HEADER_TRAFFIC_RULE)).isEqualTo("rule-pay-01");

        // 2. TrafficFeignRequestInterceptor 三元组透传
        TrafficFeignRequestInterceptor feignInterceptor = new TrafficFeignRequestInterceptor(props);
        RequestTemplate template = new RequestTemplate();
        feignInterceptor.apply(template);
        assertThat(template.headers().get(TrafficConstants.HEADER_TRAFFIC_TAG)).containsExactly("v2");
        assertThat(template.headers().get(TrafficConstants.HEADER_TRAFFIC_LANE)).containsExactly("lane-pay");
        assertThat(template.headers().get(TrafficConstants.HEADER_TRAFFIC_RULE)).containsExactly("rule-pay-01");

        // 3. TrafficExchangeFilterFunction：兼容 Reactor TrafficContext、网关键 ateng.gateway.trafficTag 与 Servlet ThreadLocal
        TrafficExchangeFilterFunction exchangeFilter = new TrafficExchangeFilterFunction(props);
        AtomicReference<HttpHeaders> capturedWebClientHeaders = new AtomicReference<>();
        ClientRequest req = ClientRequest.create(HttpMethod.GET, URI.create("http://order-service/api")).build();

        // 3a. 网关字符串键在 Reactor Context 中优先于 ThreadLocal
        exchangeFilter.filter(req, nextReq -> {
            capturedWebClientHeaders.set(nextReq.headers());
            return Mono.just(ClientResponse.create(HttpStatus.OK).build());
        }).contextWrite(ctx -> ctx.put(TrafficConstants.GATEWAY_TRAFFIC_TAG_CONTEXT_KEY, "gw-v3")).block();
        assertThat(capturedWebClientHeaders.get().getFirst(TrafficConstants.HEADER_TRAFFIC_TAG)).isEqualTo("gw-v3");

        // 3b. Servlet 中使用 WebClient（无 Reactor Context）回退 ThreadLocal 完整三元组
        capturedWebClientHeaders.set(null);
        exchangeFilter.filter(req, nextReq -> {
            capturedWebClientHeaders.set(nextReq.headers());
            return Mono.just(ClientResponse.create(HttpStatus.OK).build());
        }).block();
        assertThat(capturedWebClientHeaders.get().getFirst(TrafficConstants.HEADER_TRAFFIC_TAG)).isEqualTo("v2");
        assertThat(capturedWebClientHeaders.get().getFirst(TrafficConstants.HEADER_TRAFFIC_LANE)).isEqualTo("lane-pay");
        assertThat(capturedWebClientHeaders.get().getFirst(TrafficConstants.HEADER_TRAFFIC_RULE)).isEqualTo("rule-pay-01");

        // 4. 出站三元组字符集防伪与孤立 Lane/Rule 剥离：上下文为 baseline/无标时，清洗脏 Tag 并剥离非法或孤立 Lane/Rule
        TrafficContextHolder.setContext(TrafficContext.of("baseline"));
        MockClientHttpRequest orphanHttpReq = new MockClientHttpRequest(HttpMethod.GET, URI.create("http://order-service/api"));
        orphanHttpReq.getHeaders().add(TrafficConstants.HEADER_TRAFFIC_TAG, "null");
        orphanHttpReq.getHeaders().add(TrafficConstants.HEADER_TRAFFIC_LANE, "orphan-lane");
        orphanHttpReq.getHeaders().add(TrafficConstants.HEADER_TRAFFIC_RULE, "bad$rule");
        httpInterceptor.intercept(orphanHttpReq, new byte[0],
                (request, body) -> new MockClientHttpResponse("ok".getBytes(StandardCharsets.UTF_8), HttpStatus.OK));
        assertThat(orphanHttpReq.getHeaders().get(TrafficConstants.HEADER_TRAFFIC_TAG)).isNull();
        assertThat(orphanHttpReq.getHeaders().get(TrafficConstants.HEADER_TRAFFIC_LANE)).isNull();
        assertThat(orphanHttpReq.getHeaders().get(TrafficConstants.HEADER_TRAFFIC_RULE)).isNull();

        RequestTemplate orphanFeign = new RequestTemplate();
        orphanFeign.header(TrafficConstants.HEADER_TRAFFIC_TAG, "null");
        orphanFeign.header(TrafficConstants.HEADER_TRAFFIC_LANE, "orphan-lane");
        orphanFeign.header(TrafficConstants.HEADER_TRAFFIC_RULE, "orphan-rule");
        feignInterceptor.apply(orphanFeign);
        assertThat(orphanFeign.headers()).doesNotContainKeys(
                TrafficConstants.HEADER_TRAFFIC_TAG, TrafficConstants.HEADER_TRAFFIC_LANE, TrafficConstants.HEADER_TRAFFIC_RULE);

        ClientRequest dirtyWebClientReq = ClientRequest.create(HttpMethod.GET, URI.create("http://order-service/api"))
                .header(TrafficConstants.HEADER_TRAFFIC_TAG, "null")
                .header(TrafficConstants.HEADER_TRAFFIC_LANE, "orphan-lane")
                .header(TrafficConstants.HEADER_TRAFFIC_RULE, "bad$rule")
                .build();
        capturedWebClientHeaders.set(null);
        exchangeFilter.filter(dirtyWebClientReq, nextReq -> {
            capturedWebClientHeaders.set(nextReq.headers());
            return Mono.just(ClientResponse.create(HttpStatus.OK).build());
        }).block();
        assertThat(capturedWebClientHeaders.get().get(TrafficConstants.HEADER_TRAFFIC_TAG)).isNull();
        assertThat(capturedWebClientHeaders.get().get(TrafficConstants.HEADER_TRAFFIC_LANE)).isNull();
        assertThat(capturedWebClientHeaders.get().get(TrafficConstants.HEADER_TRAFFIC_RULE)).isNull();
    }

    @Test
    @DisplayName("Servlet 多值同名伪造标头收敛：首值合法次值伪造时强制包装收敛为唯一权威值")
    void testServletMultiValueForgedHeaderCollapsedToSingleAuthoritativeValue() throws Exception {
        AtengTrafficProperties props = new AtengTrafficProperties();
        TrafficContextFilter filter = new TrafficContextFilter(props);

        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/api/orders");
        request.addHeader(TrafficConstants.HEADER_TRAFFIC_TAG, "v2");
        request.addHeader(TrafficConstants.HEADER_TRAFFIC_TAG, "forged-evil");
        MockHttpServletResponse response = new MockHttpServletResponse();

        AtomicReference<List<String>> downstreamTags = new AtomicReference<>();
        filter.doFilter(request, response, (req, res) -> {
            HttpServletRequest httpReq = (HttpServletRequest) req;
            List<String> list = java.util.Collections.list(httpReq.getHeaders(TrafficConstants.HEADER_TRAFFIC_TAG));
            downstreamTags.set(list);
        });

        assertThat(downstreamTags.get()).containsExactly("v2");
    }

    @Test
    @DisplayName("声明式 @TrafficTag 升级测试：Mono/Flux 响应式 contextWrite、lane 属性与 baseline 临时清空还原")
    void testDeclarativeTrafficTagReactiveAndBaselineClear() {
        AspectJProxyFactory proxyFactory = new AspectJProxyFactory(new ReactiveTaggedService());
        proxyFactory.addAspect(new TrafficTagAspect());
        ReactiveTaggedService proxy = proxyFactory.getProxy();

        // 1. Mono 方法写入 TrafficContext（含 lane）
        String monoResult = proxy.reactiveMono().block();
        assertThat(monoResult).isEqualTo("v2|lane-rx");

        // 2. Flux 方法 override=false 继承外层 Reactor Context
        List<String> fluxInherited = proxy.reactiveFluxNoOverride()
                .contextWrite(ctx -> ctx.put(TrafficContext.class, TrafficContext.of("outer-v9", "outer-lane", null)))
                .collectList().block();
        assertThat(fluxInherited).containsExactly("outer-v9|outer-lane");

        // 3. 同步方法使用 baseline 别名临时清空外层染色，出口无损恢复
        TrafficContextHolder.setTriad("outer-gray", "outer-lane", "outer-rule");
        String insideBaseline = proxy.forceBaselineSync();
        assertThat(insideBaseline).isEqualTo("null");
        assertThat(TrafficContextHolder.getTag()).isEqualTo("outer-gray");
        assertThat(TrafficContextHolder.getLaneName()).isEqualTo("outer-lane");
        assertThat(TrafficContextHolder.getMatchedRule()).isEqualTo("outer-rule");
    }

    static class ReactiveTaggedService {

        @TrafficTag(tag = "v2", lane = "lane-rx")
        public Mono<String> reactiveMono() {
            return Mono.deferContextual(ctx -> {
                TrafficContext tc = ctx.getOrDefault(TrafficContext.class, null);
                return Mono.just((tc != null ? tc.getTag() : "none") + "|" + (tc != null ? tc.getLaneName() : "none"));
            });
        }

        @TrafficTag(tag = "fallback-v3", lane = "lane-rx3", override = false)
        public Flux<String> reactiveFluxNoOverride() {
            return Flux.deferContextual(ctx -> {
                TrafficContext tc = ctx.getOrDefault(TrafficContext.class, null);
                return Flux.just((tc != null ? tc.getTag() : "none") + "|" + (tc != null ? tc.getLaneName() : "none"));
            });
        }

        @TrafficTag(tag = "baseline")
        public String forceBaselineSync() {
            String t = TrafficContextHolder.getTag();
            return t != null ? t : "null";
        }
    }
}
