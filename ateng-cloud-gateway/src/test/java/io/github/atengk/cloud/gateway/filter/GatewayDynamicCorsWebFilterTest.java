package io.github.atengk.cloud.gateway.filter;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import io.github.atengk.cloud.gateway.model.GatewayCorsPolicy;
import io.github.atengk.cloud.gateway.properties.AtengGatewayCorsProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewayCorsProperties.CorsRuleProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewaySecurityHeadersProperties;
import io.github.atengk.cloud.gateway.spi.ReactiveCorsOriginProvider;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.core.OrderComparator;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link GatewayDynamicCorsWebFilter} 响应式动态路径级 CORS 边界与协同单元测试
 *
 * @author Ateng
 * @since 2026-12-14
 */
class GatewayDynamicCorsWebFilterTest {

    private final ObjectMapper objectMapper = new ObjectMapper();

    @Test
    @DisplayName("OPTIONS 预检放行合法动态 Origin 并对 *+凭证安全回显请求头、未授权头 403")
    void shouldHandlePreflightAllowAndRejectUnapprovedHeaders() {
        AtengGatewayCorsProperties props = new AtengGatewayCorsProperties();
        props.setDefaultMaxAge(Duration.ofMinutes(15));

        ReactiveCorsOriginProvider provider = exchange -> Mono.just(
                GatewayCorsPolicy.builder()
                        .allowedOrigin("https://SPA.Example.com:443/")
                        .allowedMethods(List.of("GET", "POST", "OPTIONS"))
                        .allowedHeaders(List.of("*"))
                        .allowCredentials(true)
                        .build());

        GatewayDynamicCorsWebFilter filter = new GatewayDynamicCorsWebFilter(props, List.of(provider), objectMapper);

        // 1. 合法预检携带混合大小写 Origin 与多请求头 -> 短路 200 OK 且回显规范 Origin 与清洗后请求头
        MockServerWebExchange validPreflight = MockServerWebExchange.from(
                MockServerHttpRequest.options("/oauth2/token")
                        .header(HttpHeaders.ORIGIN, "HTTPS://spa.example.com")
                        .header(HttpHeaders.ACCESS_CONTROL_REQUEST_METHOD, "POST")
                        .header(HttpHeaders.ACCESS_CONTROL_REQUEST_HEADERS, "Authorization, Content-Type, authorization")
                        .build());
        AtomicBoolean downstreamCalled = new AtomicBoolean(false);
        filter.filter(validPreflight, ex -> {
            downstreamCalled.set(true);
            return Mono.empty();
        }).block();

        assertFalse(downstreamCalled.get(), "预检请求应由动态 CORS 过滤器短路");
        assertEquals(HttpStatus.OK, validPreflight.getResponse().getStatusCode());
        assertEquals(0L, validPreflight.getResponse().getHeaders().getContentLength());
        assertEquals("https://spa.example.com",
                validPreflight.getResponse().getHeaders().getFirst(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN));
        assertEquals("true",
                validPreflight.getResponse().getHeaders().getFirst(HttpHeaders.ACCESS_CONTROL_ALLOW_CREDENTIALS));
        assertEquals("Authorization, Content-Type",
                validPreflight.getResponse().getHeaders().getFirst(HttpHeaders.ACCESS_CONTROL_ALLOW_HEADERS));
        assertEquals("900",
                validPreflight.getResponse().getHeaders().getFirst(HttpHeaders.ACCESS_CONTROL_MAX_AGE));
        assertTrue(validPreflight.getResponse().getHeaders().getFirst(HttpHeaders.VARY).contains("Origin"));
        assertTrue(validPreflight.getResponse().getHeaders().getFirst(HttpHeaders.VARY)
                .contains("Access-Control-Request-Method"));

        // 2. 显式头白名单模式下出现未授权请求头 -> 403
        ReactiveCorsOriginProvider strictHeaderProvider = exchange -> Mono.just(
                GatewayCorsPolicy.builder()
                        .allowedOrigin("https://spa.example.com")
                        .allowedMethods(List.of("POST"))
                        .allowedHeaders(List.of("Content-Type"))
                        .build());
        GatewayDynamicCorsWebFilter strictFilter = new GatewayDynamicCorsWebFilter(
                props, List.of(strictHeaderProvider), objectMapper);
        MockServerWebExchange badHeaderPreflight = MockServerWebExchange.from(
                MockServerHttpRequest.options("/oauth2/token")
                        .header(HttpHeaders.ORIGIN, "https://spa.example.com")
                        .header(HttpHeaders.ACCESS_CONTROL_REQUEST_METHOD, "POST")
                        .header(HttpHeaders.ACCESS_CONTROL_REQUEST_HEADERS, "X-Forbidden-Header")
                        .build());
        strictFilter.filter(badHeaderPreflight, ex -> Mono.empty()).block();
        assertEquals(HttpStatus.FORBIDDEN, badHeaderPreflight.getResponse().getStatusCode());
        assertNull(badHeaderPreflight.getResponse().getHeaders().getFirst(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN));
    }

    @Test
    @DisplayName("拒绝未注册 Origin、Origin: null 与含 CRLF 畸形来源，绝不回显非法值")
    void shouldRejectUnregisteredNullAndCrlfOrigins() throws Exception {
        AtengGatewayCorsProperties props = new AtengGatewayCorsProperties();
        ReactiveCorsOriginProvider provider = exchange -> Mono.just(
                GatewayCorsPolicy.allowOrigin("https://trusted.example.com"));
        GatewayDynamicCorsWebFilter filter = new GatewayDynamicCorsWebFilter(props, List.of(provider), objectMapper);

        for (String badOrigin : List.of("https://evil.example.com", "null", "https://trusted.example.com\r\nX-Evil: 1", "ftp://trusted.example.com")) {
            MockServerWebExchange ex = MockServerWebExchange.from(
                    MockServerHttpRequest.post("/oauth2/token")
                            .header(HttpHeaders.ORIGIN, badOrigin)
                            .build());
            AtomicBoolean called = new AtomicBoolean(false);
            filter.filter(ex, exchange -> {
                called.set(true);
                return Mono.empty();
            }).block();

            assertFalse(called.get());
            assertEquals(HttpStatus.FORBIDDEN, ex.getResponse().getStatusCode());
            assertNull(ex.getResponse().getHeaders().getFirst(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN));
            assertTrue(ex.getResponse().getHeaders().getFirst(HttpHeaders.VARY).contains("Origin"));
            JsonNode errJson = objectMapper.readTree(ex.getResponse().getBodyAsString().block());
            assertEquals(403, errJson.get("code").asInt());
        }
    }

    @Test
    @DisplayName("publicReadOnly 对 /.well-known/* 放行 GET 并剥离下游偷写的 Allow-Credentials，拒绝跨站 POST")
    void shouldAllowPublicReadOnlyGetAndStripDownstreamCredentials() {
        AtengGatewayCorsProperties props = new AtengGatewayCorsProperties();
        CorsRuleProperties wellKnownRule = new CorsRuleProperties();
        wellKnownRule.setPathPatterns(List.of("/.well-known/**"));
        wellKnownRule.setPublicReadOnly(true);
        props.setRules(List.of(wellKnownRule));

        GatewayDynamicCorsWebFilter filter = new GatewayDynamicCorsWebFilter(props, List.of(), objectMapper);

        // 1. GET /.well-known/openid-configuration 放行且剥离下游意外写入的 Allow-Credentials: true
        MockServerWebExchange getEx = MockServerWebExchange.from(
                MockServerHttpRequest.get("/.well-known/openid-configuration")
                        .header(HttpHeaders.ORIGIN, "https://any-spa.example.com")
                        .build());
        filter.filter(getEx, ex -> {
            ex.getResponse().getHeaders().set(HttpHeaders.ACCESS_CONTROL_ALLOW_CREDENTIALS, "true");
            ex.getResponse().setStatusCode(HttpStatus.OK);
            return ex.getResponse().writeWith(Mono.just(
                    ex.getResponse().bufferFactory().wrap("{\"issuer\":\"https://auth\"}".getBytes())));
        }).block();

        assertEquals(HttpStatus.OK, getEx.getResponse().getStatusCode());
        assertEquals("*", getEx.getResponse().getHeaders().getFirst(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN));
        assertNull(getEx.getResponse().getHeaders().getFirst(HttpHeaders.ACCESS_CONTROL_ALLOW_CREDENTIALS));

        // 2. 跨站 POST /.well-known/openid-configuration 被 Fail-Closed 403 阻断
        MockServerWebExchange postEx = MockServerWebExchange.from(
                MockServerHttpRequest.post("/.well-known/openid-configuration")
                        .header(HttpHeaders.ORIGIN, "https://any-spa.example.com")
                        .build());
        filter.filter(postEx, ex -> Mono.empty()).block();
        assertEquals(HttpStatus.FORBIDDEN, postEx.getResponse().getStatusCode());
    }

    @Test
    @DisplayName("豁免无 Origin 请求、同源请求与普通 OPTIONS 请求")
    void shouldBypassMissingOriginSameOriginAndPlainOptions() {
        AtengGatewayCorsProperties props = new AtengGatewayCorsProperties();
        ReactiveCorsOriginProvider denyAllProvider = exchange -> Mono.just(GatewayCorsPolicy.deny());
        GatewayDynamicCorsWebFilter filter = new GatewayDynamicCorsWebFilter(props, List.of(denyAllProvider), objectMapper);

        // 1. 无 Origin 请求
        MockServerWebExchange noOrigin = MockServerWebExchange.from(MockServerHttpRequest.post("/oauth2/token").build());
        AtomicBoolean noOriginPassed = new AtomicBoolean(false);
        filter.filter(noOrigin, ex -> {
            noOriginPassed.set(true);
            return Mono.empty();
        }).block();
        assertTrue(noOriginPassed.get());

        // 2. 同源请求（相同 scheme/host/port）
        MockServerWebExchange sameOrigin = MockServerWebExchange.from(
                MockServerHttpRequest.post("https://gw.example.com/oauth2/token")
                        .header(HttpHeaders.ORIGIN, "https://gw.example.com")
                        .build());
        AtomicBoolean sameOriginPassed = new AtomicBoolean(false);
        filter.filter(sameOrigin, ex -> {
            sameOriginPassed.set(true);
            return Mono.empty();
        }).block();
        assertTrue(sameOriginPassed.get());

        // 3. 普通 OPTIONS（无 Access-Control-Request-Method）
        MockServerWebExchange plainOptions = MockServerWebExchange.from(
                MockServerHttpRequest.method(HttpMethod.OPTIONS, "/oauth2/token")
                        .header(HttpHeaders.ORIGIN, "https://spa.example.com")
                        .build());
        AtomicBoolean plainOptionsPassed = new AtomicBoolean(false);
        filter.filter(plainOptions, ex -> {
            plainOptionsPassed.set(true);
            return Mono.empty();
        }).block();
        assertTrue(plainOptionsPassed.get());
    }

    @Test
    @DisplayName("多 Provider 优先级高于 YAML 规则，deny 不回落兜底而 Mono.empty 退让")
    void shouldEnforceProviderPriorityAndDenyWithoutFallback() {
        AtengGatewayCorsProperties props = new AtengGatewayCorsProperties();
        CorsRuleProperties fallbackRule = new CorsRuleProperties();
        fallbackRule.setPathPatterns(List.of("/**"));
        fallbackRule.setAllowedOrigins(List.of("https://yaml.example.com"));
        props.setRules(List.of(fallbackRule));

        ReactiveCorsOriginProvider highPriorityProvider = exchange -> {
            String path = exchange.getRequest().getPath().value();
            if (path.startsWith("/oauth2/")) {
                return Mono.just(GatewayCorsPolicy.allowOrigin("https://dynamic.example.com"));
            }
            if (path.startsWith("/locked/")) {
                return Mono.just(GatewayCorsPolicy.deny());
            }
            return Mono.empty();
        };

        GatewayDynamicCorsWebFilter filter = new GatewayDynamicCorsWebFilter(
                props, List.of(highPriorityProvider), objectMapper);

        // /oauth2/token 命中高优先级 Provider，即便带 YAML 中的 Origin 也必须 403 且不回落
        MockServerWebExchange oauthEx = MockServerWebExchange.from(
                MockServerHttpRequest.get("/oauth2/userinfo")
                        .header(HttpHeaders.ORIGIN, "https://yaml.example.com")
                        .build());
        filter.filter(oauthEx, ex -> Mono.empty()).block();
        assertEquals(HttpStatus.FORBIDDEN, oauthEx.getResponse().getStatusCode());

        // /locked/api 返回 deny()，同样不回落 YAML 兜底规则
        MockServerWebExchange lockedEx = MockServerWebExchange.from(
                MockServerHttpRequest.get("/locked/api")
                        .header(HttpHeaders.ORIGIN, "https://yaml.example.com")
                        .build());
        filter.filter(lockedEx, ex -> Mono.empty()).block();
        assertEquals(HttpStatus.FORBIDDEN, lockedEx.getResponse().getStatusCode());

        // /other/api 高优先级返回 Mono.empty() -> 平滑退让至 YAML 兜底规则放行
        MockServerWebExchange otherEx = MockServerWebExchange.from(
                MockServerHttpRequest.get("/other/api")
                        .header(HttpHeaders.ORIGIN, "https://yaml.example.com")
                        .build());
        AtomicBoolean otherPassed = new AtomicBoolean(false);
        filter.filter(otherEx, ex -> {
            otherPassed.set(true);
            return ex.getResponse().setComplete();
        }).block();
        assertTrue(otherPassed.get());
        assertEquals("https://yaml.example.com",
                otherEx.getResponse().getHeaders().getFirst(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN));
    }

    @Test
    @DisplayName("SPI 异常与超时按 fail-closed-on-error 默认 503，关闭时告警退让且不降级放通 *")
    void shouldReturn503OnProviderFailureOrTimeoutAndFallbackWhenFailOpen() {
        AtengGatewayCorsProperties props = new AtengGatewayCorsProperties();
        props.setResolveTimeout(Duration.ofMillis(40));
        props.setFailClosedOnError(true);

        ReactiveCorsOriginProvider timeoutProvider = exchange ->
                Mono.delay(Duration.ofMillis(200))
                        .thenReturn(GatewayCorsPolicy.allowOrigin("https://spa.example.com"));
        GatewayDynamicCorsWebFilter timeoutFilter = new GatewayDynamicCorsWebFilter(
                props, List.of(timeoutProvider), objectMapper);

        MockServerWebExchange timeoutEx = MockServerWebExchange.from(
                MockServerHttpRequest.get("/oauth2/userinfo")
                        .header(HttpHeaders.ORIGIN, "https://spa.example.com")
                        .build());
        timeoutFilter.filter(timeoutEx, ex -> Mono.empty()).block();
        assertEquals(HttpStatus.SERVICE_UNAVAILABLE, timeoutEx.getResponse().getStatusCode());
        assertNull(timeoutEx.getResponse().getHeaders().getFirst(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN));

        // failClosedOnError=false 时异常处理后平滑退让，绝不放通 *
        props.setFailClosedOnError(false);
        ReactiveCorsOriginProvider errorProvider = exchange -> Mono.error(new IllegalStateException("redis down"));
        GatewayDynamicCorsWebFilter failOpenFilter = new GatewayDynamicCorsWebFilter(
                props, List.of(errorProvider), objectMapper);

        MockServerWebExchange fallbackEx = MockServerWebExchange.from(
                MockServerHttpRequest.get("/oauth2/userinfo")
                        .header(HttpHeaders.ORIGIN, "https://spa.example.com")
                        .build());
        AtomicBoolean fellThrough = new AtomicBoolean(false);
        failOpenFilter.filter(fallbackEx, ex -> {
            fellThrough.set(true);
            return Mono.empty();
        }).block();
        assertTrue(fellThrough.get());
        assertNull(fallbackEx.getResponse().getHeaders().getFirst(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN));
    }

    @Test
    @DisplayName("与 GatewaySecurityHeadersFilter 协同增量合并 Vary 与 Access-Control-Expose-Headers")
    void shouldCooperateWithSecurityHeadersFilterForVaryAndExposeHeaders() {
        AtengGatewaySecurityHeadersProperties secHeadersProps = new AtengGatewaySecurityHeadersProperties();
        GatewaySecurityHeadersFilter secHeadersFilter = new GatewaySecurityHeadersFilter(secHeadersProps);

        AtengGatewayCorsProperties corsProps = new AtengGatewayCorsProperties();
        ReactiveCorsOriginProvider provider = exchange -> Mono.just(
                GatewayCorsPolicy.builder()
                        .allowedOrigin("https://spa.example.com")
                        .exposedHeaders(List.of("X-Custom-OAuth"))
                        .allowCredentials(true)
                        .build());
        GatewayDynamicCorsWebFilter corsFilter = new GatewayDynamicCorsWebFilter(
                corsProps, List.of(provider), objectMapper);

        List<WebFilter> orderedFilters = new ArrayList<>(List.of(corsFilter, secHeadersFilter));
        OrderComparator.sort(orderedFilters);
        assertEquals(GatewaySecurityHeadersFilter.class, orderedFilters.get(0).getClass());
        assertEquals(GatewayDynamicCorsWebFilter.class, orderedFilters.get(1).getClass());

        MockServerWebExchange exchange = MockServerWebExchange.from(
                MockServerHttpRequest.post("/oauth2/token")
                        .header(HttpHeaders.ORIGIN, "https://spa.example.com")
                        .build());

        executeWebFilterChain(orderedFilters, 0, exchange, ex -> {
            ex.getResponse().getHeaders().set(HttpHeaders.VARY, "Accept-Encoding");
            ex.getResponse().getHeaders().set(GatewayConstants.X_SIGNATURE, "sig-123");
            ex.getResponse().setStatusCode(HttpStatus.OK);
            return ex.getResponse().setComplete();
        }).block();

        HttpHeaders outHeaders = exchange.getResponse().getHeaders();
        assertEquals("https://spa.example.com", outHeaders.getFirst(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN));
        assertEquals("true", outHeaders.getFirst(HttpHeaders.ACCESS_CONTROL_ALLOW_CREDENTIALS));

        String vary = outHeaders.getFirst(HttpHeaders.VARY);
        assertNotNull(vary);
        assertTrue(vary.contains("Accept-Encoding"));
        assertTrue(vary.contains("Origin"));

        String expose = outHeaders.getFirst(HttpHeaders.ACCESS_CONTROL_EXPOSE_HEADERS);
        assertNotNull(expose);
        assertTrue(expose.contains("X-Custom-OAuth"));
        assertTrue(expose.contains(GatewayConstants.X_SIGNATURE));
    }

    @Test
    @DisplayName("Opt-in allowedCustomSchemes 默认拒止 tauri://localhost，开启后放行预检/实际请求与 publicReadOnly 并强守全局上限与黑名单")
    void shouldEnforceCustomSchemesOptInGlobalCeilingAndPermanentBlacklist() {
        // 1. 默认（未配置 allowedCustomSchemes）即使 publicReadOnly 也拒止 tauri://localhost
        AtengGatewayCorsProperties defaultProps = new AtengGatewayCorsProperties();
        CorsRuleProperties wellKnown = new CorsRuleProperties();
        wellKnown.setPathPatterns(List.of("/.well-known/**"));
        wellKnown.setPublicReadOnly(true);
        defaultProps.setRules(List.of(wellKnown));

        GatewayDynamicCorsWebFilter defaultFilter = new GatewayDynamicCorsWebFilter(defaultProps, List.of(), objectMapper);
        MockServerWebExchange defaultTauriEx = MockServerWebExchange.from(
                MockServerHttpRequest.get("/.well-known/openid-configuration")
                        .header(HttpHeaders.ORIGIN, "tauri://localhost")
                        .build());
        defaultFilter.filter(defaultTauriEx, ex -> Mono.empty()).block();
        assertEquals(HttpStatus.FORBIDDEN, defaultTauriEx.getResponse().getStatusCode());
        assertNull(defaultTauriEx.getResponse().getHeaders().getFirst(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN));

        // 2. 开启顶层 allowedCustomSchemes=[tauri]（混配黑名单 file/javascript 仍应被静默剔除拒止）
        AtengGatewayCorsProperties optInProps = new AtengGatewayCorsProperties();
        optInProps.setAllowedCustomSchemes(List.of("tauri", "file", "javascript", "jndi"));
        CorsRuleProperties desktopRule = new CorsRuleProperties();
        desktopRule.setPathPatterns(List.of("/api/desktop/**"));
        desktopRule.setAllowedOrigins(List.of("tauri://localhost"));
        desktopRule.setAllowCredentials(true);
        optInProps.setRules(List.of(wellKnown, desktopRule));

        // 自定义 Provider 试图额外放行未在全局放开的 app://desktop -> 必须受全局天花板拦截
        ReactiveCorsOriginProvider customProvider = exchange -> {
            if (exchange.getRequest().getPath().value().startsWith("/oauth2/")) {
                return Mono.just(GatewayCorsPolicy.builder()
                        .allowedCustomSchemes(List.of("tauri", "app"))
                        .allowedOrigin("tauri://localhost")
                        .allowedOrigin("app://desktop")
                        .allowCredentials(true)
                        .build());
            }
            return Mono.empty();
        };

        GatewayDynamicCorsWebFilter optInFilter = new GatewayDynamicCorsWebFilter(
                optInProps, List.of(customProvider), objectMapper);

        // 2a. 预检放行 TAURI://LocalHost/ -> 回显规范 tauri://localhost
        MockServerWebExchange tauriPreflight = MockServerWebExchange.from(
                MockServerHttpRequest.options("/api/desktop/profile")
                        .header(HttpHeaders.ORIGIN, "TAURI://LocalHost/")
                        .header(HttpHeaders.ACCESS_CONTROL_REQUEST_METHOD, "POST")
                        .header(HttpHeaders.ACCESS_CONTROL_REQUEST_HEADERS, "Authorization, Content-Type")
                        .build());
        optInFilter.filter(tauriPreflight, ex -> Mono.empty()).block();
        assertEquals(HttpStatus.OK, tauriPreflight.getResponse().getStatusCode());
        assertEquals("tauri://localhost",
                tauriPreflight.getResponse().getHeaders().getFirst(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN));
        assertEquals("true",
                tauriPreflight.getResponse().getHeaders().getFirst(HttpHeaders.ACCESS_CONTROL_ALLOW_CREDENTIALS));

        // 2b. publicReadOnly 同步服务已放行的 tauri://localhost（返回 * 且无凭证头）
        MockServerWebExchange tauriWellKnown = MockServerWebExchange.from(
                MockServerHttpRequest.get("/.well-known/openid-configuration")
                        .header(HttpHeaders.ORIGIN, "tauri://localhost")
                        .build());
        AtomicBoolean wellKnownPassed = new AtomicBoolean(false);
        optInFilter.filter(tauriWellKnown, ex -> {
            wellKnownPassed.set(true);
            return ex.getResponse().setComplete();
        }).block();
        assertTrue(wellKnownPassed.get());
        assertEquals("*", tauriWellKnown.getResponse().getHeaders().getFirst(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN));
        assertNull(tauriWellKnown.getResponse().getHeaders().getFirst(HttpHeaders.ACCESS_CONTROL_ALLOW_CREDENTIALS));

        // 2c. 全局天花板防线：Provider 放行 app://desktop 但顶层未配置 app -> 403 拦截
        MockServerWebExchange appBlocked = MockServerWebExchange.from(
                MockServerHttpRequest.post("/oauth2/token")
                        .header(HttpHeaders.ORIGIN, "app://desktop")
                        .build());
        optInFilter.filter(appBlocked, ex -> Mono.empty()).block();
        assertEquals(HttpStatus.FORBIDDEN, appBlocked.getResponse().getStatusCode());
        assertNull(appBlocked.getResponse().getHeaders().getFirst(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN));

        // 2d. 永久黑名单防线：即使误配 file/javascript/jndi 进顶层配置，入站依然强制 403
        for (String dangerousOrigin : List.of("file://localhost", "javascript:alert(1)", "jndi://evil")) {
            MockServerWebExchange dangerEx = MockServerWebExchange.from(
                    MockServerHttpRequest.get("/.well-known/openid-configuration")
                            .header(HttpHeaders.ORIGIN, dangerousOrigin)
                            .build());
            optInFilter.filter(dangerEx, ex -> Mono.empty()).block();
            assertEquals(HttpStatus.FORBIDDEN, dangerEx.getResponse().getStatusCode(),
                    "危险协议必须强制 403: " + dangerousOrigin);
            assertNull(dangerEx.getResponse().getHeaders().getFirst(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN));
        }
    }

    @Test
    @DisplayName("反代 X-Forwarded-Proto 伪造自定义协议绝不被误判同源，且热更移除协议残留非法规则时受控降级 503 防 500")
    void shouldKeepForwardedSameOriginHttpOnlyAndReturn503OnHotReloadMismatch() {
        AtengGatewayCorsProperties props = new AtengGatewayCorsProperties();
        props.setAllowedCustomSchemes(List.of("tauri"));
        props.setFailClosedOnError(true);

        CorsRuleProperties desktopRule = new CorsRuleProperties();
        desktopRule.setPathPatterns(List.of("/api/desktop/**"));
        desktopRule.setAllowedOrigins(List.of("tauri://localhost"));
        props.setRules(new ArrayList<>(List.of(desktopRule)));

        // 1. 构造始终拒绝的自定义 Provider 验证伪造 X-Forwarded-Proto: tauri 绝不会被判作同源绕过
        ReactiveCorsOriginProvider denyProvider = exchange -> Mono.just(GatewayCorsPolicy.deny());
        GatewayDynamicCorsWebFilter spoofFilter = new GatewayDynamicCorsWebFilter(
                props, List.of(denyProvider), objectMapper);
        MockServerWebExchange spoofEx = MockServerWebExchange.from(
                MockServerHttpRequest.post("http://127.0.0.1:8080/api/desktop/ping")
                        .remoteAddress(new java.net.InetSocketAddress("127.0.0.1", 54321))
                        .header("X-Forwarded-Proto", "tauri")
                        .header("X-Forwarded-Host", "localhost")
                        .header(HttpHeaders.ORIGIN, "tauri://localhost")
                        .build());
        spoofFilter.filter(spoofEx, ex -> Mono.empty()).block();
        assertEquals(HttpStatus.FORBIDDEN, spoofEx.getResponse().getStatusCode());

        // 2. 模拟 Nacos 运行期热更：移除顶层 allowedCustomSchemes 但 rules 仍残留 tauri://localhost -> 受控 Fail-Closed 503（绝非未捕获 500）
        GatewayDynamicCorsWebFilter hotReloadFilter = new GatewayDynamicCorsWebFilter(props, List.of(), objectMapper);
        props.setAllowedCustomSchemes(List.of());

        MockServerWebExchange mismatchEx = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/desktop/ping")
                        .header(HttpHeaders.ORIGIN, "https://any.example.com")
                        .build());
        hotReloadFilter.filter(mismatchEx, ex -> Mono.empty()).block();
        assertEquals(HttpStatus.SERVICE_UNAVAILABLE, mismatchEx.getResponse().getStatusCode());
        assertNull(mismatchEx.getResponse().getHeaders().getFirst(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN));
    }

    private static Mono<Void> executeWebFilterChain(List<WebFilter> filters,
                                                    int index,
                                                    org.springframework.web.server.ServerWebExchange exchange,
                                                    WebFilterChain terminal) {
        if (index >= filters.size()) {
            return terminal.filter(exchange);
        }
        return filters.get(index).filter(exchange, ex -> executeWebFilterChain(filters, index + 1, ex, terminal));
    }
}
