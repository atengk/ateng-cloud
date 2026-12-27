package io.github.atengk.cloud.gateway.filter;

import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import io.github.atengk.cloud.gateway.properties.AtengGatewayCryptoProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewaySecurityHeadersProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewaySignProperties;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 等保合规安全响应头强化与 CORS 去重过滤器单元测试
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class GatewaySecurityHeadersFilterTest {

    @Test
    @DisplayName("测试出站自动注入 OWASP 现代基线安全响应头：X-XSS-Protection: 0、按 HTTPS 条件注入 HSTS、剥离 Server 指纹")
    void testSecurityHeadersInjected() {
        AtengGatewaySecurityHeadersProperties props = new AtengGatewaySecurityHeadersProperties();
        props.setEnabled(true);
        props.setContentSecurityPolicy("default-src 'self'");
        props.setPermissionsPolicy("geolocation=()");
        props.setCrossOriginOpenerPolicy("same-origin");
        props.setCrossOriginResourcePolicy("same-origin");
        GatewaySecurityHeadersFilter filter = new GatewaySecurityHeadersFilter(props);

        // 1. 普通 HTTP 请求：不注入 HSTS（符合 RFC 6797 §7.2），剥离 Server / X-Powered-By
        MockServerHttpRequest httpRequest = MockServerHttpRequest.get("http://gw.example.com/api/test").build();
        MockServerWebExchange httpExchange = MockServerWebExchange.from(httpRequest);
        httpExchange.getResponse().getHeaders().set(HttpHeaders.SERVER, "Netty/4.1");
        httpExchange.getResponse().getHeaders().set("X-Powered-By", "Express");

        filter.filter(httpExchange, ex -> Mono.empty()).block();
        httpExchange.getResponse().setComplete().block();

        HttpHeaders httpHeaders = httpExchange.getResponse().getHeaders();
        assertEquals("nosniff", httpHeaders.getFirst("X-Content-Type-Options"));
        assertEquals("SAMEORIGIN", httpHeaders.getFirst("X-Frame-Options"));
        assertEquals("0", httpHeaders.getFirst("X-XSS-Protection"));
        assertNull(httpHeaders.getFirst("Strict-Transport-Security"), "纯 HTTP 连接默认不得下发 HSTS");
        assertEquals("strict-origin-when-cross-origin", httpHeaders.getFirst("Referrer-Policy"));
        assertEquals("default-src 'self'", httpHeaders.getFirst("Content-Security-Policy"));
        assertEquals("geolocation=()", httpHeaders.getFirst("Permissions-Policy"));
        assertEquals("same-origin", httpHeaders.getFirst("Cross-Origin-Opener-Policy"));
        assertEquals("same-origin", httpHeaders.getFirst("Cross-Origin-Resource-Policy"));
        assertNull(httpHeaders.getFirst(HttpHeaders.SERVER), "默认应剥离 Server 技术栈指纹头");
        assertNull(httpHeaders.getFirst("X-Powered-By"), "默认应剥离 X-Powered-By 技术栈指纹头");

        // 2. HTTPS 请求：正常下发 Strict-Transport-Security
        MockServerHttpRequest httpsRequest = MockServerHttpRequest.get("https://gw.example.com/api/test").build();
        MockServerWebExchange httpsExchange = MockServerWebExchange.from(httpsRequest);
        filter.filter(httpsExchange, ex -> Mono.empty()).block();
        httpsExchange.getResponse().setComplete().block();
        assertEquals("max-age=31536000; includeSubDomains",
                httpsExchange.getResponse().getHeaders().getFirst("Strict-Transport-Security"));

        // 3. 凭证模式 CORS 存在 Expose-Headers: * 时，应剥离 * 并显式展开密码信封响应头
        MockServerWebExchange credCorsExchange = MockServerWebExchange.from(
                MockServerHttpRequest.get("https://gw.example.com/api/crypto").build());
        HttpHeaders credHeaders = credCorsExchange.getResponse().getHeaders();
        credHeaders.set(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN, "https://spa.example.com");
        credHeaders.set(HttpHeaders.ACCESS_CONTROL_ALLOW_CREDENTIALS, "true");
        credHeaders.set(HttpHeaders.ACCESS_CONTROL_EXPOSE_HEADERS, "*");
        credHeaders.set(GatewayConstants.X_ENCRYPT_IV, "iv-secret");
        filter.filter(credCorsExchange, ex -> Mono.empty()).block();
        credCorsExchange.getResponse().setComplete().block();
        String credExpose = credHeaders.getFirst(HttpHeaders.ACCESS_CONTROL_EXPOSE_HEADERS);
        assertFalse(credExpose.contains("*"));
        assertTrue(credExpose.contains(GatewayConstants.X_ENCRYPT_IV));
    }

    @Test
    @DisplayName("测试出站 CORS 跨域标头去重（保留首项防止浏览器报冲突）")
    void testCorsHeadersDeduped() {
        AtengGatewaySecurityHeadersProperties props = new AtengGatewaySecurityHeadersProperties();
        props.setEnabled(true);
        GatewaySecurityHeadersFilter filter = new GatewaySecurityHeadersFilter(props);

        MockServerHttpRequest request = MockServerHttpRequest.get("/api/test").build();
        MockServerWebExchange exchange = MockServerWebExchange.from(request);

        // 模拟下游服务注入了重复跨域标头
        exchange.getResponse().getHeaders().addAll(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN, List.of("https://example.com", "https://another.com"));
        exchange.getResponse().getHeaders().addAll(HttpHeaders.ACCESS_CONTROL_ALLOW_CREDENTIALS, List.of("true", "true"));

        WebFilterChain chain = ex -> Mono.empty();
        filter.filter(exchange, chain).block();
        exchange.getResponse().setComplete().block();

        HttpHeaders headers = exchange.getResponse().getHeaders();
        assertEquals(1, headers.get(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN).size());
        assertEquals("https://example.com", headers.getFirst(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN));

        assertEquals(1, headers.get(HttpHeaders.ACCESS_CONTROL_ALLOW_CREDENTIALS).size());
        assertEquals("true", headers.getFirst(HttpHeaders.ACCESS_CONTROL_ALLOW_CREDENTIALS));
    }

    @Test
    @DisplayName("测试配置关闭时不出站注入安全标头")
    void testDisabledNoHeadersInjected() {
        AtengGatewaySecurityHeadersProperties props = new AtengGatewaySecurityHeadersProperties();
        props.setEnabled(false);
        GatewaySecurityHeadersFilter filter = new GatewaySecurityHeadersFilter(props);

        MockServerHttpRequest request = MockServerHttpRequest.get("/api/test").build();
        MockServerWebExchange exchange = MockServerWebExchange.from(request);

        WebFilterChain chain = ex -> Mono.empty();
        filter.filter(exchange, chain).block();
        exchange.getResponse().setComplete().block();

        HttpHeaders headers = exchange.getResponse().getHeaders();
        assertNull(headers.getFirst("X-Content-Type-Options"));
        assertNull(headers.getFirst("X-Frame-Options"));
    }

    @Test
    @DisplayName("跨域生效时将已写出的签名与加解密响应头合并至 Access-Control-Expose-Headers（大小写去重）")
    void testMergeSecurityExposeHeadersWhenCorsActive() {
        AtengGatewaySecurityHeadersProperties secProps = new AtengGatewaySecurityHeadersProperties();
        AtengGatewaySignProperties signProps = new AtengGatewaySignProperties();
        AtengGatewayCryptoProperties cryptoProps = new AtengGatewayCryptoProperties();
        GatewaySecurityHeadersFilter filter = new GatewaySecurityHeadersFilter(secProps, signProps, cryptoProps);

        MockServerHttpRequest request = MockServerHttpRequest.get("/api/crypto/test").build();
        MockServerWebExchange exchange = MockServerWebExchange.from(request);

        HttpHeaders respHeaders = exchange.getResponse().getHeaders();
        respHeaders.set(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN, "https://spa.example.com");
        respHeaders.set(HttpHeaders.ACCESS_CONTROL_EXPOSE_HEADERS, "x-signature, X-Custom-Id");
        respHeaders.set(GatewayConstants.X_SIGNATURE, "sig-val");
        respHeaders.set(GatewayConstants.X_TIMESTAMP, "1700000000000");
        respHeaders.set(GatewayConstants.X_ENCRYPT_IV, "iv-val");
        respHeaders.set(GatewayConstants.X_KEY_ID, "v1");

        filter.filter(exchange, ex -> Mono.empty()).block();
        exchange.getResponse().setComplete().block();

        String exposed = respHeaders.getFirst(HttpHeaders.ACCESS_CONTROL_EXPOSE_HEADERS);
        assertTrue(exposed.contains("x-signature"));
        assertTrue(exposed.contains("X-Custom-Id"));
        assertTrue(exposed.contains(GatewayConstants.X_TIMESTAMP));
        assertTrue(exposed.contains(GatewayConstants.X_ENCRYPT_IV));
        assertTrue(exposed.contains(GatewayConstants.X_KEY_ID));
        assertFalse(exposed.contains(GatewayConstants.X_NONCE));
        assertFalse(exposed.contains(GatewayConstants.X_ENCRYPT_KEY));
        assertEquals(1, java.util.Arrays.stream(exposed.split(","))
                .map(String::trim)
                .filter(s -> s.equalsIgnoreCase(GatewayConstants.X_SIGNATURE))
                .count());
    }

    @Test
    @DisplayName("CORS 已配置通配符 Expose-Headers 或未激活 CORS 时不追加 Expose-Headers")
    void testSkipExposeMergeWhenWildcardOrNoCors() {
        GatewaySecurityHeadersFilter filter = new GatewaySecurityHeadersFilter(
                new AtengGatewaySecurityHeadersProperties(),
                new AtengGatewaySignProperties(),
                new AtengGatewayCryptoProperties());

        MockServerWebExchange noCorsExchange = MockServerWebExchange.from(MockServerHttpRequest.get("/api/test").build());
        noCorsExchange.getResponse().getHeaders().set(GatewayConstants.X_ENCRYPT_IV, "iv-1");
        filter.filter(noCorsExchange, ex -> Mono.empty()).block();
        noCorsExchange.getResponse().setComplete().block();
        assertNull(noCorsExchange.getResponse().getHeaders().getFirst(HttpHeaders.ACCESS_CONTROL_EXPOSE_HEADERS));

        MockServerWebExchange wildcardExchange = MockServerWebExchange.from(MockServerHttpRequest.get("/api/test").build());
        wildcardExchange.getResponse().getHeaders().set(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN, "https://a.com");
        wildcardExchange.getResponse().getHeaders().set(HttpHeaders.ACCESS_CONTROL_EXPOSE_HEADERS, "*");
        wildcardExchange.getResponse().getHeaders().set(GatewayConstants.X_ENCRYPT_IV, "iv-1");
        filter.filter(wildcardExchange, ex -> Mono.empty()).block();
        wildcardExchange.getResponse().setComplete().block();
        assertEquals("*", wildcardExchange.getResponse().getHeaders().getFirst(HttpHeaders.ACCESS_CONTROL_EXPOSE_HEADERS));
    }

    @Test
    @DisplayName("CORS 同时合并签名头、加解密头与自定义标头名称")
    void testMergeCustomAndFullSignCryptoHeaders() {
        AtengGatewaySecurityHeadersProperties secProps = new AtengGatewaySecurityHeadersProperties();
        AtengGatewaySignProperties signProps = new AtengGatewaySignProperties();
        signProps.setHeaderSignature("X-Custom-Sig");
        AtengGatewayCryptoProperties cryptoProps = new AtengGatewayCryptoProperties();
        cryptoProps.setHeaderEncryptKey("X-Custom-Key");
        GatewaySecurityHeadersFilter filter = new GatewaySecurityHeadersFilter(secProps, signProps, cryptoProps);

        MockServerWebExchange exchange = MockServerWebExchange.from(MockServerHttpRequest.get("/api/crypto/test").build());
        HttpHeaders respHeaders = exchange.getResponse().getHeaders();
        respHeaders.set(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN, "https://app.example.com");
        respHeaders.set("X-Custom-Sig", "sig");
        respHeaders.set(GatewayConstants.X_TIMESTAMP, "1700000000");
        respHeaders.set(GatewayConstants.X_NONCE, "n-1");
        respHeaders.set("X-Custom-Key", "ek");
        respHeaders.set(GatewayConstants.X_ENCRYPT_IV, "iv");
        respHeaders.set(GatewayConstants.X_KEY_ID, "v1");
        respHeaders.set(GatewayConstants.X_ENCRYPT_ALG, "RSA_AES_GCM");

        filter.filter(exchange, ex -> Mono.empty()).block();
        exchange.getResponse().setComplete().block();

        String exposed = respHeaders.getFirst(HttpHeaders.ACCESS_CONTROL_EXPOSE_HEADERS);
        assertTrue(exposed.contains("X-Custom-Sig"));
        assertTrue(exposed.contains(GatewayConstants.X_TIMESTAMP));
        assertTrue(exposed.contains(GatewayConstants.X_NONCE));
        assertTrue(exposed.contains("X-Custom-Key"));
        assertTrue(exposed.contains(GatewayConstants.X_ENCRYPT_IV));
        assertTrue(exposed.contains(GatewayConstants.X_KEY_ID));
        assertTrue(exposed.contains(GatewayConstants.X_ENCRYPT_ALG));
    }

    @Test
    @DisplayName("text/event-stream 流式响应自动补全防缓冲头，普通 JSON 不受影响，且不覆盖下游显式配置与支持关闭开关")
    void testSseAntiBufferingHeadersAndRespectExplicitDownstreamHeaders() {
        AtengGatewaySecurityHeadersProperties secProps = new AtengGatewaySecurityHeadersProperties();
        GatewaySecurityHeadersFilter filter = new GatewaySecurityHeadersFilter(secProps);

        // 1. text/event-stream;charset=UTF-8 流式写出自动注入 X-Accel-Buffering 与 Cache-Control
        MockServerWebExchange sseExchange = MockServerWebExchange.from(MockServerHttpRequest.post("/api/chat/stream").build());
        filter.filter(sseExchange, ex -> {
            ex.getResponse().getHeaders().setContentType(MediaType.parseMediaType("text/event-stream;charset=UTF-8"));
            return ex.getResponse().writeAndFlushWith(Flux.just(Flux.just(
                    ex.getResponse().bufferFactory().wrap("data: token1\n\n".getBytes(StandardCharsets.UTF_8))
            )));
        }).block();
        HttpHeaders sseHeaders = sseExchange.getResponse().getHeaders();
        assertEquals("no", sseHeaders.getFirst("X-Accel-Buffering"));
        assertEquals("no-cache, no-transform", sseHeaders.getFirst(HttpHeaders.CACHE_CONTROL));

        // 2. 普通 application/json 响应不得注入 SSE 防缓冲头
        MockServerWebExchange jsonExchange = MockServerWebExchange.from(MockServerHttpRequest.post("/api/chat/sync").build());
        filter.filter(jsonExchange, ex -> {
            ex.getResponse().getHeaders().setContentType(MediaType.APPLICATION_JSON);
            return ex.getResponse().setComplete();
        }).block();
        assertNull(jsonExchange.getResponse().getHeaders().getFirst("X-Accel-Buffering"));
        assertNull(jsonExchange.getResponse().getHeaders().getFirst(HttpHeaders.CACHE_CONTROL));

        // 3. 下游已显式设置 X-Accel-Buffering / Cache-Control 时不得覆盖
        MockServerWebExchange customExchange = MockServerWebExchange.from(MockServerHttpRequest.get("/api/chat/custom-sse").build());
        filter.filter(customExchange, ex -> {
            ex.getResponse().getHeaders().setContentType(MediaType.TEXT_EVENT_STREAM);
            ex.getResponse().getHeaders().set("X-Accel-Buffering", "yes");
            ex.getResponse().getHeaders().set(HttpHeaders.CACHE_CONTROL, "private, no-store");
            return ex.getResponse().setComplete();
        }).block();
        assertEquals("yes", customExchange.getResponse().getHeaders().getFirst("X-Accel-Buffering"));
        assertEquals("private, no-store", customExchange.getResponse().getHeaders().getFirst(HttpHeaders.CACHE_CONTROL));

        // 4. 关闭 sseAntiBufferingEnabled 后不再补全防缓冲头
        AtengGatewaySecurityHeadersProperties disabledSseProps = new AtengGatewaySecurityHeadersProperties();
        disabledSseProps.setSseAntiBufferingEnabled(false);
        GatewaySecurityHeadersFilter disabledFilter = new GatewaySecurityHeadersFilter(disabledSseProps);
        MockServerWebExchange offExchange = MockServerWebExchange.from(MockServerHttpRequest.post("/api/chat/stream").build());
        disabledFilter.filter(offExchange, ex -> {
            ex.getResponse().getHeaders().setContentType(MediaType.TEXT_EVENT_STREAM);
            return ex.getResponse().setComplete();
        }).block();
        assertNull(offExchange.getResponse().getHeaders().getFirst("X-Accel-Buffering"));
        assertNull(offExchange.getResponse().getHeaders().getFirst(HttpHeaders.CACHE_CONTROL));
    }
}
