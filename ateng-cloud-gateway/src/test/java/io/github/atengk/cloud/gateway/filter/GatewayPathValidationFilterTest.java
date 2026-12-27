package io.github.atengk.cloud.gateway.filter;

import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

import java.net.URI;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * URI 规范化与目录穿越防卫过滤器单元测试
 *
 * @author Ateng
 * @since 2026-10-28
 */
@DisplayName("URI 规范化与目录穿越防卫过滤器单元测试")
class GatewayPathValidationFilterTest {

    private final GatewayPathValidationFilter filter = new GatewayPathValidationFilter();

    @Test
    @DisplayName("正常合法路径正常放行并产出规范路径属性")
    void testNormalPathAllowed() {
        MockServerHttpRequest request = MockServerHttpRequest.get("/api/v1/users").build();
        MockServerWebExchange exchange = MockServerWebExchange.from(request);

        WebFilterChain chain = ex -> {
            assertEquals("/api/v1/users", ex.getRequest().getURI().getRawPath());
            assertEquals("/api/v1/users", ex.getAttribute(GatewayConstants.ATTR_NORMALIZED_PATH));
            return Mono.empty();
        };

        filter.filter(exchange, chain).block();
    }

    @Test
    @DisplayName("双点号目录穿越直接抛出 HTTP 400")
    void testDotDotBlocked() {
        MockServerHttpRequest request = MockServerHttpRequest.get("/api/../secret").build();
        MockServerWebExchange exchange = MockServerWebExchange.from(request);
        WebFilterChain chain = ex -> Mono.empty();

        ResponseStatusException ex = assertThrows(ResponseStatusException.class,
                () -> filter.filter(exchange, chain).block());
        assertEquals(HttpStatus.BAD_REQUEST, ex.getStatusCode());
    }

    @Test
    @DisplayName("十六进制编码点号 (%2e%2e)、矩阵参数 (;jsessionid)、反斜杠 (%5c) 与多层编码 (%2561) 直接拦截 400")
    void testEncodedDotDotAndBypassVectorsBlocked() {
        String[] maliciousUrls = {
                "http://localhost/api/%2e%2e/secret",
                "http://localhost/api/users;jsessionid=abc",
                "http://localhost/api/test%3badmin",
                "http://localhost/api/test%5csecret",
                "http://localhost/api/%2561dmin",
                "http://localhost/api/./secret"
        };
        for (String url : maliciousUrls) {
            MockServerHttpRequest request = MockServerHttpRequest.method(HttpMethod.GET, URI.create(url)).build();
            MockServerWebExchange exchange = MockServerWebExchange.from(request);
            ResponseStatusException ex = assertThrows(ResponseStatusException.class,
                    () -> filter.filter(exchange, e -> Mono.empty()).block(), "应拦截恶意路径: " + url);
            assertEquals(HttpStatus.BAD_REQUEST, ex.getStatusCode());
        }
    }

    @Test
    @DisplayName("空字节 (%00) 与编码控制字符 (%0A) 直接抛出 HTTP 400")
    void testNullByteAndControlCharBlocked() {
        for (String url : new String[]{"http://localhost/api/test%00evil", "http://localhost/api/test%0Aline"}) {
            MockServerHttpRequest request = MockServerHttpRequest.method(HttpMethod.GET, URI.create(url)).build();
            MockServerWebExchange exchange = MockServerWebExchange.from(request);
            ResponseStatusException ex = assertThrows(ResponseStatusException.class,
                    () -> filter.filter(exchange, e -> Mono.empty()).block(), "应拦截控制字符路径: " + url);
            assertEquals(HttpStatus.BAD_REQUEST, ex.getStatusCode());
        }
    }

    @Test
    @DisplayName("合法单层 UTF-8 与空格编码正常放行且保留加号 (+)")
    void testValidUtf8AndPlusSignAllowed() {
        MockServerHttpRequest request = MockServerHttpRequest.method(
                HttpMethod.GET,
                URI.create("http://localhost/api/a+b/%E4%B8%AD%E6%96%87%20file")
        ).build();
        MockServerWebExchange exchange = MockServerWebExchange.from(request);

        WebFilterChain chain = ex -> {
            assertEquals("/api/a+b/中文 file", ex.getAttribute(GatewayConstants.ATTR_NORMALIZED_PATH));
            return Mono.empty();
        };

        filter.filter(exchange, chain).block();
    }

    @Test
    @DisplayName("多重连续斜杠自动规范化折叠为单斜杠")
    void testMultiSlashNormalized() {
        MockServerHttpRequest request = MockServerHttpRequest.get("///api///v1////users").build();
        MockServerWebExchange exchange = MockServerWebExchange.from(request);

        WebFilterChain chain = ex -> {
            assertEquals("/api/v1/users", ex.getRequest().getURI().getRawPath());
            assertEquals("/api/v1/users", ex.getAttribute(GatewayConstants.ATTR_NORMALIZED_PATH));
            return Mono.empty();
        };

        filter.filter(exchange, chain).block();
    }
}
