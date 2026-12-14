package io.github.atengk.cloud.gateway.filter;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.atengk.boot.core.util.DigestUtil;
import io.github.atengk.boot.core.util.HmacUtil;
import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import io.github.atengk.cloud.gateway.properties.AtengGatewaySignProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewaySignProperties.SignAppProperties;
import io.github.atengk.cloud.gateway.provider.InMemoryReactiveGatewayNonceValidator;
import io.github.atengk.cloud.gateway.provider.InMemorySignSecretProvider;
import io.github.atengk.cloud.gateway.provider.PropertiesGatewaySignKeyProvider;
import io.github.atengk.cloud.gateway.sign.enums.GatewaySignAlgorithm;
import io.github.atengk.cloud.gateway.sign.enums.GatewaySignCanonicalMode;
import io.github.atengk.cloud.gateway.sign.model.GatewaySignApp;
import io.github.atengk.cloud.gateway.spi.GatewaySignContextPropagator;
import io.github.atengk.cloud.gateway.spi.GatewaySignKeyProvider;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.cloud.gateway.support.ServerWebExchangeUtils;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import org.springframework.util.unit.DataSize;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 开放接口 API 签名防篡改与 Nonce 防重放过滤器单元测试
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class GatewaySignGuardFilterTest {

    private final ObjectMapper objectMapper = new ObjectMapper();

    private String calculateHmac(String canonicalString, String secret) throws Exception {
        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
        return HexFormat.of().formatHex(mac.doFinal(canonicalString.getBytes(StandardCharsets.UTF_8)));
    }

    private String calculateSha256(byte[] bytes) throws Exception {
        MessageDigest md = MessageDigest.getInstance("SHA-256");
        return HexFormat.of().formatHex(md.digest(bytes));
    }

    @Test
    @DisplayName("测试合法签名请求顺利通过校验")
    void testValidSignaturePasses() throws Exception {
        AtengGatewaySignProperties props = new AtengGatewaySignProperties();
        props.setEnabled(true);
        props.setTimestampThreshold(Duration.ofMinutes(5));

        InMemorySignSecretProvider provider = new InMemorySignSecretProvider();
        provider.registerSecret("app-test-01", "my-secret-key-12345");

        GatewaySignGuardFilter filter = new GatewaySignGuardFilter(props, provider, objectMapper);

        long now = System.currentTimeMillis();
        String nonce = "nonce-unique-abc-001";
        String canonical = "appId=app-test-01&nonce=" + nonce + "&timestamp=" + now + "&user=ateng";
        String signature = calculateHmac(canonical, "my-secret-key-12345");

        MockServerHttpRequest request = MockServerHttpRequest.get("/api/open/data?user=ateng")
                .header(GatewayConstants.X_APP_ID, "app-test-01")
                .header(GatewayConstants.X_TIMESTAMP, String.valueOf(now))
                .header(GatewayConstants.X_NONCE, nonce)
                .header(GatewayConstants.X_SIGNATURE, signature)
                .build();
        MockServerWebExchange exchange = MockServerWebExchange.from(request);

        AtomicBoolean executed = new AtomicBoolean(false);
        filter.filter(exchange, ex -> {
            executed.set(true);
            return Mono.empty();
        }).block();

        assertTrue(executed.get(), "签名合法应放行请求");
    }

    @Test
    @DisplayName("测试缺少核心标头时快速失败拦截")
    void testMissingHeadersBlocksWith401() {
        AtengGatewaySignProperties props = new AtengGatewaySignProperties();
        props.setEnabled(true);

        InMemorySignSecretProvider provider = new InMemorySignSecretProvider();
        GatewaySignGuardFilter filter = new GatewaySignGuardFilter(props, provider, objectMapper);

        MockServerHttpRequest request = MockServerHttpRequest.get("/api/open/data").build();
        MockServerWebExchange exchange = MockServerWebExchange.from(request);

        AtomicBoolean executed = new AtomicBoolean(false);
        filter.filter(exchange, ex -> {
            executed.set(true);
            return Mono.empty();
        }).block();

        assertFalse(executed.get());
        assertEquals(HttpStatus.UNAUTHORIZED, exchange.getResponse().getStatusCode());
    }

    @Test
    @DisplayName("测试时间戳偏差超限（过期请求）被拦截")
    void testExpiredTimestampBlocksWith401() throws Exception {
        AtengGatewaySignProperties props = new AtengGatewaySignProperties();
        props.setEnabled(true);
        props.setTimestampThreshold(Duration.ofSeconds(60));

        InMemorySignSecretProvider provider = new InMemorySignSecretProvider();
        provider.registerSecret("app-01", "secret");

        GatewaySignGuardFilter filter = new GatewaySignGuardFilter(props, provider, objectMapper);

        // 10 分钟前的时间戳
        long expiredTime = System.currentTimeMillis() - 600_000L;
        String canonical = "appId=app-01&nonce=n-1&timestamp=" + expiredTime;
        String signature = calculateHmac(canonical, "secret");

        MockServerHttpRequest request = MockServerHttpRequest.get("/api/open/data")
                .header(GatewayConstants.X_APP_ID, "app-01")
                .header(GatewayConstants.X_TIMESTAMP, String.valueOf(expiredTime))
                .header(GatewayConstants.X_NONCE, "n-1")
                .header(GatewayConstants.X_SIGNATURE, signature)
                .build();
        MockServerWebExchange exchange = MockServerWebExchange.from(request);

        filter.filter(exchange, ex -> Mono.empty()).block();
        assertEquals(HttpStatus.UNAUTHORIZED, exchange.getResponse().getStatusCode());
    }

    @Test
    @DisplayName("测试重复 Nonce 请求（重放攻击）被拦截")
    void testDuplicateNonceBlocksWith401() throws Exception {
        AtengGatewaySignProperties props = new AtengGatewaySignProperties();
        props.setEnabled(true);

        InMemorySignSecretProvider provider = new InMemorySignSecretProvider();
        provider.registerSecret("app-01", "secret");

        GatewaySignGuardFilter filter = new GatewaySignGuardFilter(props, provider, objectMapper);

        long now = System.currentTimeMillis();
        String nonce = "replay-nonce-001";
        String canonical = "appId=app-01&nonce=" + nonce + "&timestamp=" + now;
        String signature = calculateHmac(canonical, "secret");

        MockServerHttpRequest req1 = MockServerHttpRequest.get("/api/open/data")
                .header(GatewayConstants.X_APP_ID, "app-01")
                .header(GatewayConstants.X_TIMESTAMP, String.valueOf(now))
                .header(GatewayConstants.X_NONCE, nonce)
                .header(GatewayConstants.X_SIGNATURE, signature)
                .build();
        MockServerWebExchange ex1 = MockServerWebExchange.from(req1);

        AtomicBoolean pass1 = new AtomicBoolean(false);
        filter.filter(ex1, ex -> {
            pass1.set(true);
            return Mono.empty();
        }).block();
        assertTrue(pass1.get(), "首次请求应通过");

        // 重放第二次请求，携带相同的 Nonce
        MockServerHttpRequest req2 = MockServerHttpRequest.get("/api/open/data")
                .header(GatewayConstants.X_APP_ID, "app-01")
                .header(GatewayConstants.X_TIMESTAMP, String.valueOf(now))
                .header(GatewayConstants.X_NONCE, nonce)
                .header(GatewayConstants.X_SIGNATURE, signature)
                .build();
        MockServerWebExchange ex2 = MockServerWebExchange.from(req2);

        AtomicBoolean pass2 = new AtomicBoolean(false);
        filter.filter(ex2, ex -> {
            pass2.set(true);
            return Mono.empty();
        }).block();
        assertFalse(pass2.get(), "重复 Nonce 应被拦截");
        assertEquals(HttpStatus.UNAUTHORIZED, ex2.getResponse().getStatusCode());
    }

    @Test
    @DisplayName("测试被篡改的签名被拦截")
    void testTamperedSignatureBlocksWith401() {
        AtengGatewaySignProperties props = new AtengGatewaySignProperties();
        props.setEnabled(true);

        InMemorySignSecretProvider provider = new InMemorySignSecretProvider();
        provider.registerSecret("app-01", "secret");

        GatewaySignGuardFilter filter = new GatewaySignGuardFilter(props, provider, objectMapper);

        long now = System.currentTimeMillis();
        MockServerHttpRequest request = MockServerHttpRequest.get("/api/open/data")
                .header(GatewayConstants.X_APP_ID, "app-01")
                .header(GatewayConstants.X_TIMESTAMP, String.valueOf(now))
                .header(GatewayConstants.X_NONCE, "nonce-1")
                .header(GatewayConstants.X_SIGNATURE, "tampered-bad-signature")
                .build();
        MockServerWebExchange exchange = MockServerWebExchange.from(request);

        filter.filter(exchange, ex -> Mono.empty()).block();
        assertEquals(HttpStatus.UNAUTHORIZED, exchange.getResponse().getStatusCode());
    }

    @Test
    @DisplayName("测试开启请求体验签时合法 Body 签名请求顺利通过校验且下游可正常读取缓存 Body")
    void testValidBodySignaturePasses() throws Exception {
        AtengGatewaySignProperties props = new AtengGatewaySignProperties();
        props.setEnabled(true);
        props.setBodyEnabled(true);

        InMemorySignSecretProvider provider = new InMemorySignSecretProvider();
        provider.registerSecret("app-test-01", "my-secret-key-12345");

        GatewaySignGuardFilter filter = new GatewaySignGuardFilter(props, provider, objectMapper);

        long now = System.currentTimeMillis();
        String nonce = "nonce-body-001";
        String body = "{\"name\":\"ateng\",\"role\":\"admin\"}";
        String bodyHash = calculateSha256(body.getBytes(StandardCharsets.UTF_8));
        String canonical = "appId=app-test-01&bodyHash=" + bodyHash + "&nonce=" + nonce + "&timestamp=" + now;
        String signature = calculateHmac(canonical, "my-secret-key-12345");

        MockServerHttpRequest request = MockServerHttpRequest.post("/api/open/data")
                .header(GatewayConstants.X_APP_ID, "app-test-01")
                .header(GatewayConstants.X_TIMESTAMP, String.valueOf(now))
                .header(GatewayConstants.X_NONCE, nonce)
                .header(GatewayConstants.X_SIGNATURE, signature)
                .body(body);
        MockServerWebExchange exchange = MockServerWebExchange.from(request);

        AtomicBoolean executed = new AtomicBoolean(false);
        filter.filter(exchange, ex -> {
            executed.set(true);
            // 验证下游可完整读取缓存后的请求体
            return ex.getRequest().getBody().collectList().flatMap(buffers -> {
                assertEquals(1, buffers.size());
                return Mono.empty();
            });
        }).block();

        assertTrue(executed.get(), "签名与请求体摘要合法应放行请求");
    }

    @Test
    @DisplayName("测试篡改请求体内容被拦截并确定性释放堆外内存")
    void testTamperedBodyBlocksWith401AndReleasesBuffer() throws Exception {
        AtengGatewaySignProperties props = new AtengGatewaySignProperties();
        props.setEnabled(true);
        props.setBodyEnabled(true);

        InMemorySignSecretProvider provider = new InMemorySignSecretProvider();
        provider.registerSecret("app-test-01", "my-secret-key-12345");

        GatewaySignGuardFilter filter = new GatewaySignGuardFilter(props, provider, objectMapper);

        long now = System.currentTimeMillis();
        String nonce = "nonce-body-002";
        String originalBody = "{\"name\":\"ateng\",\"role\":\"admin\"}";
        String bodyHash = calculateSha256(originalBody.getBytes(StandardCharsets.UTF_8));
        String canonical = "appId=app-test-01&bodyHash=" + bodyHash + "&nonce=" + nonce + "&timestamp=" + now;
        String signature = calculateHmac(canonical, "my-secret-key-12345");

        // 发送被恶意篡改的请求体
        String tamperedBody = "{\"name\":\"ateng\",\"role\":\"hacker\"}";
        MockServerHttpRequest request = MockServerHttpRequest.post("/api/open/data")
                .header(GatewayConstants.X_APP_ID, "app-test-01")
                .header(GatewayConstants.X_TIMESTAMP, String.valueOf(now))
                .header(GatewayConstants.X_NONCE, nonce)
                .header(GatewayConstants.X_SIGNATURE, signature)
                .body(tamperedBody);
        MockServerWebExchange exchange = MockServerWebExchange.from(request);

        AtomicBoolean executed = new AtomicBoolean(false);
        filter.filter(exchange, ex -> {
            executed.set(true);
            return Mono.empty();
        }).block();

        assertFalse(executed.get(), "被篡改的请求体应被拦截");
        assertEquals(HttpStatus.UNAUTHORIZED, exchange.getResponse().getStatusCode());
        // 强断言：验签失败后确定性释放 CACHED_REQUEST_BODY_ATTR 避免堆外内存泄露
        assertNull(exchange.getAttribute(ServerWebExchangeUtils.CACHED_REQUEST_BODY_ATTR));
    }

    @Test
    @DisplayName("测试 Content-Length 超过 2MB 快速熔断为 HTTP 413 Payload Too Large")
    void testContentLengthExceeds2MBBlocksWith413() {
        AtengGatewaySignProperties props = new AtengGatewaySignProperties();
        props.setEnabled(true);
        props.setBodyEnabled(true);

        InMemorySignSecretProvider provider = new InMemorySignSecretProvider();
        GatewaySignGuardFilter filter = new GatewaySignGuardFilter(props, provider, objectMapper);

        MockServerHttpRequest request = MockServerHttpRequest.post("/api/open/data")
                .header(org.springframework.http.HttpHeaders.CONTENT_LENGTH, String.valueOf(3 * 1024 * 1024))
                .build();
        MockServerWebExchange exchange = MockServerWebExchange.from(request);

        AtomicBoolean executed = new AtomicBoolean(false);
        filter.filter(exchange, ex -> {
            executed.set(true);
            return Mono.empty();
        }).block();

        assertFalse(executed.get());
        assertEquals(HttpStatus.PAYLOAD_TOO_LARGE, exchange.getResponse().getStatusCode());
    }

    @Test
    @DisplayName("测试开启请求体验签时空 Body POST 请求安全放行且签名不包含 bodyHash")
    void testEmptyBodyPostPassesWithoutBodyHash() throws Exception {
        AtengGatewaySignProperties props = new AtengGatewaySignProperties();
        props.setEnabled(true);
        props.setBodyEnabled(true);

        InMemorySignSecretProvider provider = new InMemorySignSecretProvider();
        provider.registerSecret("app-test-01", "my-secret-key-12345");

        GatewaySignGuardFilter filter = new GatewaySignGuardFilter(props, provider, objectMapper);

        long now = System.currentTimeMillis();
        String nonce = "nonce-empty-body";
        // 空 Body 签名串不包含 &bodyHash=...，完全向后兼容
        String canonical = "appId=app-test-01&nonce=" + nonce + "&timestamp=" + now;
        String signature = calculateHmac(canonical, "my-secret-key-12345");

        MockServerHttpRequest request = MockServerHttpRequest.post("/api/open/data")
                .header(GatewayConstants.X_APP_ID, "app-test-01")
                .header(GatewayConstants.X_TIMESTAMP, String.valueOf(now))
                .header(GatewayConstants.X_NONCE, nonce)
                .header(GatewayConstants.X_SIGNATURE, signature)
                .build();
        MockServerWebExchange exchange = MockServerWebExchange.from(request);

        AtomicBoolean executed = new AtomicBoolean(false);
        filter.filter(exchange, ex -> {
            executed.set(true);
            return Mono.empty();
        }).block();

        assertTrue(executed.get(), "空请求体应正常放行");
    }

    @Test
    @DisplayName("测试未开启请求体验签 (bodyEnabled=false) 时 POST 请求即使携带 Body 仍按无 BodyHash 格式验签")
    void testBodyDisabledBackwardCompatible() throws Exception {
        AtengGatewaySignProperties props = new AtengGatewaySignProperties();
        props.setEnabled(true);
        props.setBodyEnabled(false);

        InMemorySignSecretProvider provider = new InMemorySignSecretProvider();
        provider.registerSecret("app-test-01", "my-secret-key-12345");

        GatewaySignGuardFilter filter = new GatewaySignGuardFilter(props, provider, objectMapper);

        long now = System.currentTimeMillis();
        String nonce = "nonce-backward-001";
        // 未开启 bodyEnabled，签名串不包含 bodyHash
        String canonical = "appId=app-test-01&nonce=" + nonce + "&timestamp=" + now;
        String signature = calculateHmac(canonical, "my-secret-key-12345");

        MockServerHttpRequest request = MockServerHttpRequest.post("/api/open/data")
                .header(GatewayConstants.X_APP_ID, "app-test-01")
                .header(GatewayConstants.X_TIMESTAMP, String.valueOf(now))
                .header(GatewayConstants.X_NONCE, nonce)
                .header(GatewayConstants.X_SIGNATURE, signature)
                .body("{\"key\":\"value\"}");
        MockServerWebExchange exchange = MockServerWebExchange.from(request);

        AtomicBoolean executed = new AtomicBoolean(false);
        filter.filter(exchange, ex -> {
            executed.set(true);
            return Mono.empty();
        }).block();

        assertTrue(executed.get(), "未开启 bodyEnabled 应向后兼容顺利放行");
    }

    @Test
    @DisplayName("测试开启请求体验签时合法 PUT Body 签名请求顺利通过校验且下游可正常读取缓存 Body")
    void testValidBodySignaturePutPasses() throws Exception {
        AtengGatewaySignProperties props = new AtengGatewaySignProperties();
        props.setEnabled(true);
        props.setBodyEnabled(true);

        InMemorySignSecretProvider provider = new InMemorySignSecretProvider();
        provider.registerSecret("app-test-01", "my-secret-key-12345");

        GatewaySignGuardFilter filter = new GatewaySignGuardFilter(props, provider, objectMapper);

        long now = System.currentTimeMillis();
        String nonce = "nonce-put-001";
        String body = "{\"action\":\"update\",\"status\":\"active\"}";
        String bodyHash = calculateSha256(body.getBytes(StandardCharsets.UTF_8));
        String canonical = "appId=app-test-01&bodyHash=" + bodyHash + "&nonce=" + nonce + "&timestamp=" + now;
        String signature = calculateHmac(canonical, "my-secret-key-12345");

        MockServerHttpRequest request = MockServerHttpRequest.put("/api/open/update")
                .header(GatewayConstants.X_APP_ID, "app-test-01")
                .header(GatewayConstants.X_TIMESTAMP, String.valueOf(now))
                .header(GatewayConstants.X_NONCE, nonce)
                .header(GatewayConstants.X_SIGNATURE, signature)
                .body(body);
        MockServerWebExchange exchange = MockServerWebExchange.from(request);

        AtomicBoolean executed = new AtomicBoolean(false);
        filter.filter(exchange, ex -> {
            executed.set(true);
            return ex.getRequest().getBody().collectList().flatMap(buffers -> {
                assertEquals(1, buffers.size());
                return Mono.empty();
            });
        }).block();

        assertTrue(executed.get(), "PUT 请求签名与请求体摘要合法应放行请求");
    }

    @Test
    @DisplayName("测试开启请求体验签时 PATCH 请求体被篡改触发 401 拦截并确定性释放堆外内存")
    void testTamperedBodyPatchBlocksWith401() throws Exception {
        AtengGatewaySignProperties props = new AtengGatewaySignProperties();
        props.setEnabled(true);
        props.setBodyEnabled(true);

        InMemorySignSecretProvider provider = new InMemorySignSecretProvider();
        provider.registerSecret("app-test-01", "my-secret-key-12345");

        GatewaySignGuardFilter filter = new GatewaySignGuardFilter(props, provider, objectMapper);

        long now = System.currentTimeMillis();
        String nonce = "nonce-patch-001";
        String originalBody = "{\"patchField\":\"original\"}";
        String bodyHash = calculateSha256(originalBody.getBytes(StandardCharsets.UTF_8));
        String canonical = "appId=app-test-01&bodyHash=" + bodyHash + "&nonce=" + nonce + "&timestamp=" + now;
        String signature = calculateHmac(canonical, "my-secret-key-12345");

        // 发送被篡改的 PATCH 请求体
        String tamperedBody = "{\"patchField\":\"tampered\"}";
        MockServerHttpRequest request = MockServerHttpRequest.patch("/api/open/patch")
                .header(GatewayConstants.X_APP_ID, "app-test-01")
                .header(GatewayConstants.X_TIMESTAMP, String.valueOf(now))
                .header(GatewayConstants.X_NONCE, nonce)
                .header(GatewayConstants.X_SIGNATURE, signature)
                .body(tamperedBody);
        MockServerWebExchange exchange = MockServerWebExchange.from(request);

        AtomicBoolean executed = new AtomicBoolean(false);
        filter.filter(exchange, ex -> {
            executed.set(true);
            return Mono.empty();
        }).block();

        assertFalse(executed.get(), "被篡改的 PATCH 请求体应被拦截");
        assertEquals(HttpStatus.UNAUTHORIZED, exchange.getResponse().getStatusCode());
        assertNull(exchange.getAttribute(ServerWebExchangeUtils.CACHED_REQUEST_BODY_ATTR), "堆外内存应确定性释放");
    }

    @Test
    @DisplayName("测试未开启请求体验签 (bodyEnabled=false) 时超过 2MB 的请求不会被 413 拦截（向后兼容）")
    void testBodyDisabledWithLargeBodyPassesToNextFilter() throws Exception {
        AtengGatewaySignProperties props = new AtengGatewaySignProperties();
        props.setEnabled(true);
        props.setBodyEnabled(false);

        InMemorySignSecretProvider provider = new InMemorySignSecretProvider();
        provider.registerSecret("app-test-01", "my-secret-key-12345");

        GatewaySignGuardFilter filter = new GatewaySignGuardFilter(props, provider, objectMapper);

        long now = System.currentTimeMillis();
        String nonce = "nonce-large-001";
        String canonical = "appId=app-test-01&nonce=" + nonce + "&timestamp=" + now;
        String signature = calculateHmac(canonical, "my-secret-key-12345");

        // 模拟超过 2MB 的普通写请求（Content-Length = 3MB）
        MockServerHttpRequest request = MockServerHttpRequest.post("/api/open/upload")
                .header(GatewayConstants.X_APP_ID, "app-test-01")
                .header(GatewayConstants.X_TIMESTAMP, String.valueOf(now))
                .header(GatewayConstants.X_NONCE, nonce)
                .header(GatewayConstants.X_SIGNATURE, signature)
                .header(org.springframework.http.HttpHeaders.CONTENT_LENGTH, String.valueOf(3 * 1024 * 1024))
                .build();
        MockServerWebExchange exchange = MockServerWebExchange.from(request);

        AtomicBoolean executed = new AtomicBoolean(false);
        filter.filter(exchange, ex -> {
            executed.set(true);
            return Mono.empty();
        }).block();

        assertTrue(executed.get(), "未开启 bodyEnabled 时即使报文超过 2MB 也不应在签名层提前被 413 熔断，保持向后兼容");
    }

    @Test
    @DisplayName("测试 Nonce 缓存达到配置上限 (nonceMaxCapacity) 时以 Fail-Closed 策略拦截并返回 401")
    void testNonceMaxCapacityFailClosedBlocksWith401() throws Exception {
        AtengGatewaySignProperties props = new AtengGatewaySignProperties();
        props.setEnabled(true);
        props.setNonceMaxCapacity(2);

        InMemorySignSecretProvider provider = new InMemorySignSecretProvider();
        provider.registerSecret("app-test-01", "my-secret-key-12345");

        GatewaySignGuardFilter filter = new GatewaySignGuardFilter(props, provider, objectMapper);
        long now = System.currentTimeMillis();

        for (int i = 1; i <= 3; i++) {
            String nonce = "bounded-nonce-" + i;
            String canonical = "appId=app-test-01&nonce=" + nonce + "&timestamp=" + now;
            String signature = calculateHmac(canonical, "my-secret-key-12345");

            MockServerHttpRequest request = MockServerHttpRequest.get("/api/open/data")
                    .header(GatewayConstants.X_APP_ID, "app-test-01")
                    .header(GatewayConstants.X_TIMESTAMP, String.valueOf(now))
                    .header(GatewayConstants.X_NONCE, nonce)
                    .header(GatewayConstants.X_SIGNATURE, signature)
                    .build();
            MockServerWebExchange exchange = MockServerWebExchange.from(request);

            AtomicBoolean executed = new AtomicBoolean(false);
            filter.filter(exchange, ex -> {
                executed.set(true);
                return Mono.empty();
            }).block();

            if (i <= 2) {
                assertTrue(executed.get(), "容量内的第 " + i + " 个请求应正常放行");
            } else {
                assertFalse(executed.get(), "超过 nonceMaxCapacity 上限时应 Fail-Closed 拒绝放行");
                assertEquals(HttpStatus.UNAUTHORIZED, exchange.getResponse().getStatusCode());
            }
        }
    }

    @Test
    @DisplayName("allowDefaultAppIdFallback=false 时禁止缺省头回退静态配置 appId 并输出规范 JSON 401")
    void testStrictDisallowDefaultAppIdFallbackBlocksWithJson401() throws Exception {
        AtengGatewaySignProperties props = new AtengGatewaySignProperties();
        props.setEnabled(true);
        props.setAppId("legacy-default-app");
        props.setSecretKey("legacy-secret-123");
        props.setAllowDefaultAppIdFallback(false);

        GatewaySignGuardFilter filter = new GatewaySignGuardFilter(
                props,
                new PropertiesGatewaySignKeyProvider(props),
                new InMemoryReactiveGatewayNonceValidator(props.getNonceMaxCapacity()),
                List.of(),
                objectMapper
        );

        long now = System.currentTimeMillis();
        String nonce = "no-fallback-nonce-1";
        String canonical = "appId=legacy-default-app&nonce=" + nonce + "&timestamp=" + now;
        String signature = calculateHmac(canonical, "legacy-secret-123");

        // 未携带 X-App-Id 时在严格模式下必须返回 401 JSON
        MockServerWebExchange missingAppEx = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/open/data")
                        .header(GatewayConstants.X_TIMESTAMP, String.valueOf(now))
                        .header(GatewayConstants.X_NONCE, nonce)
                        .header(GatewayConstants.X_SIGNATURE, signature)
                        .build()
        );
        AtomicBoolean executed = new AtomicBoolean(false);
        filter.filter(missingAppEx, ex -> {
            executed.set(true);
            return Mono.empty();
        }).block();

        assertFalse(executed.get());
        assertEquals(HttpStatus.UNAUTHORIZED, missingAppEx.getResponse().getStatusCode());
        JsonNode errJson = objectMapper.readTree(missingAppEx.getResponse().getBodyAsString().block());
        assertEquals(401, errJson.get("code").asInt());
        assertTrue(errJson.get("msg").asText().contains(GatewayConstants.X_APP_ID));

        // 显式携带 X-App-Id 且开启 allowDefaultAppIdFallback=true 时的向后兼容验证
        props.setAllowDefaultAppIdFallback(true);
        MockServerWebExchange fallbackAllowedEx = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/open/data")
                        .header(GatewayConstants.X_TIMESTAMP, String.valueOf(now))
                        .header(GatewayConstants.X_NONCE, "fallback-allowed-nonce-1")
                        .header(GatewayConstants.X_SIGNATURE, calculateHmac(
                                "appId=legacy-default-app&nonce=fallback-allowed-nonce-1&timestamp=" + now,
                                "legacy-secret-123"))
                        .build()
        );
        AtomicBoolean fallbackPassed = new AtomicBoolean(false);
        filter.filter(fallbackAllowedEx, ex -> {
            fallbackPassed.set(true);
            return Mono.empty();
        }).block();
        assertTrue(fallbackPassed.get(), "默认 allowDefaultAppIdFallback=true 时必须 100% 向后兼容");
    }

    @Test
    @DisplayName("支持自定义签名四头名称，入站验签与出站响应回签均使用自定义标头")
    void testCustomFourSignHeadersInboundAndOutbound() throws Exception {
        AtengGatewaySignProperties props = new AtengGatewaySignProperties();
        props.setEnabled(true);
        props.setCanonicalMode(GatewaySignCanonicalMode.STANDARD);
        props.setAlgorithm(GatewaySignAlgorithm.HMAC_SHA256);
        props.setSignResponse(true);
        props.setHeaderAppId("X-Custom-App");
        props.setHeaderTimestamp("X-Custom-Ts");
        props.setHeaderNonce("X-Custom-Nonce");
        props.setHeaderSignature("X-Custom-Sign");
        props.setSecretKey("custom-header-secret");

        GatewaySignGuardFilter filter = new GatewaySignGuardFilter(
                props,
                new PropertiesGatewaySignKeyProvider(props),
                new InMemoryReactiveGatewayNonceValidator(props.getNonceMaxCapacity()),
                List.of(),
                objectMapper
        );

        String ts = String.valueOf(System.currentTimeMillis());
        String nonce = "custom-nonce-1";
        String canonical = "GET\n/api/open/custom\n" + ts + "\n" + nonce + "\n\n" + DigestUtil.sha256Hex("");
        String signature = HmacUtil.hmacSha256Base64(canonical, "custom-header-secret");

        MockServerWebExchange exchange = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/open/custom")
                        .header("X-Custom-App", "custom-app-01")
                        .header("X-Custom-Ts", ts)
                        .header("X-Custom-Nonce", nonce)
                        .header("X-Custom-Sign", signature)
                        .build()
        );

        filter.filter(exchange, ex -> {
            ex.getResponse().setStatusCode(HttpStatus.OK);
            ex.getResponse().getHeaders().setContentType(MediaType.APPLICATION_JSON);
            return ex.getResponse().writeWith(Mono.just(
                    ex.getResponse().bufferFactory().wrap("{\"ok\":true}".getBytes(StandardCharsets.UTF_8))));
        }).block();

        assertEquals(HttpStatus.OK, exchange.getResponse().getStatusCode());
        assertEquals(ts, exchange.getResponse().getHeaders().getFirst("X-Custom-Ts"));
        assertEquals(nonce, exchange.getResponse().getHeaders().getFirst("X-Custom-Nonce"));
        assertTrue(exchange.getResponse().getHeaders().containsKey("X-Custom-Sign"));
        assertFalse(exchange.getResponse().getHeaders().containsKey(GatewayConstants.X_SIGNATURE));
    }

    @Test
    @DisplayName("规范区分 JSON 401（应用不存在/验签失败）与 JSON 403（应用禁用/IP 不在白名单/路径未授权）")
    void testJson401And403Differentiation() throws Exception {
        AtengGatewaySignProperties props = new AtengGatewaySignProperties();
        props.setEnabled(true);
        props.setSecretKey("top-level-must-not-leak-to-disabled-app");

        SignAppProperties disabledApp = new SignAppProperties();
        disabledApp.setEnabled(false);
        disabledApp.setSecretKey("disabled-secret");
        props.getApps().put("app-disabled", disabledApp);

        SignAppProperties restrictedApp = new SignAppProperties();
        restrictedApp.setEnabled(true);
        restrictedApp.setSecretKey("restricted-secret");
        restrictedApp.setIpWhitelist(List.of("203.0.113.0/24"));
        restrictedApp.setAllowedPaths(List.of("/api/open/orders/**"));
        props.getApps().put("app-restricted", restrictedApp);

        GatewaySignGuardFilter filter = new GatewaySignGuardFilter(
                props,
                new PropertiesGatewaySignKeyProvider(props),
                new InMemoryReactiveGatewayNonceValidator(props.getNonceMaxCapacity()),
                List.of(),
                objectMapper
        );

        long now = System.currentTimeMillis();

        // 1. 未知应用 -> 401 JSON
        MockServerWebExchange unknownEx = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/open/orders/1")
                        .header(GatewayConstants.X_APP_ID, "app-unknown")
                        .header(GatewayConstants.X_TIMESTAMP, String.valueOf(now))
                        .header(GatewayConstants.X_NONCE, "n-unk-1")
                        .header(GatewayConstants.X_SIGNATURE, "sig")
                        .build()
        );
        filter.filter(unknownEx, ex -> Mono.empty()).block();
        assertEquals(HttpStatus.UNAUTHORIZED, unknownEx.getResponse().getStatusCode());
        assertEquals(401, objectMapper.readTree(unknownEx.getResponse().getBodyAsString().block()).get("code").asInt());

        // 2. 应用禁用（即使用户配置了顶层密钥或合法签名） -> 403 JSON
        String disabledSig = calculateHmac("appId=app-disabled&nonce=n-dis-1&timestamp=" + now, "disabled-secret");
        MockServerWebExchange disabledEx = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/open/orders/1")
                        .header(GatewayConstants.X_APP_ID, "app-disabled")
                        .header(GatewayConstants.X_TIMESTAMP, String.valueOf(now))
                        .header(GatewayConstants.X_NONCE, "n-dis-1")
                        .header(GatewayConstants.X_SIGNATURE, disabledSig)
                        .build()
        );
        filter.filter(disabledEx, ex -> Mono.empty()).block();
        assertEquals(HttpStatus.FORBIDDEN, disabledEx.getResponse().getStatusCode());
        assertEquals(403, objectMapper.readTree(disabledEx.getResponse().getBodyAsString().block()).get("code").asInt());

        // 3. 客户端 IP 不在应用白名单 -> 403 JSON
        String ipSig = calculateHmac("appId=app-restricted&nonce=n-ip-1&timestamp=" + now, "restricted-secret");
        MockServerWebExchange badIpEx = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/open/orders/1")
                        .header(GatewayConstants.X_APP_ID, "app-restricted")
                        .header(GatewayConstants.X_TIMESTAMP, String.valueOf(now))
                        .header(GatewayConstants.X_NONCE, "n-ip-1")
                        .header(GatewayConstants.X_SIGNATURE, ipSig)
                        .build()
        );
        badIpEx.getAttributes().put(GatewayConstants.ATTR_CLIENT_IP, "198.51.100.77");
        filter.filter(badIpEx, ex -> Mono.empty()).block();
        assertEquals(HttpStatus.FORBIDDEN, badIpEx.getResponse().getStatusCode());
        assertEquals(403, objectMapper.readTree(badIpEx.getResponse().getBodyAsString().block()).get("code").asInt());

        // 4. 路径未授权 -> 403 JSON
        String pathSig = calculateHmac("appId=app-restricted&nonce=n-path-1&timestamp=" + now, "restricted-secret");
        MockServerWebExchange badPathEx = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/open/admin/delete")
                        .header(GatewayConstants.X_APP_ID, "app-restricted")
                        .header(GatewayConstants.X_TIMESTAMP, String.valueOf(now))
                        .header(GatewayConstants.X_NONCE, "n-path-1")
                        .header(GatewayConstants.X_SIGNATURE, pathSig)
                        .build()
        );
        badPathEx.getAttributes().put(GatewayConstants.ATTR_CLIENT_IP, "203.0.113.20");
        filter.filter(badPathEx, ex -> Mono.empty()).block();
        assertEquals(HttpStatus.FORBIDDEN, badPathEx.getResponse().getStatusCode());
        assertEquals(403, objectMapper.readTree(badPathEx.getResponse().getBodyAsString().block()).get("code").asInt());

        // 5. 白名单 IP + 授权路径 + 合法签名 -> 放行
        String okSig = calculateHmac("appId=app-restricted&nonce=n-ok-1&timestamp=" + now, "restricted-secret");
        MockServerWebExchange okEx = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/open/orders/1")
                        .header(GatewayConstants.X_APP_ID, "app-restricted")
                        .header(GatewayConstants.X_TIMESTAMP, String.valueOf(now))
                        .header(GatewayConstants.X_NONCE, "n-ok-1")
                        .header(GatewayConstants.X_SIGNATURE, okSig)
                        .build()
        );
        okEx.getAttributes().put(GatewayConstants.ATTR_CLIENT_IP, "203.0.113.20");
        AtomicBoolean allowed = new AtomicBoolean(false);
        filter.filter(okEx, ex -> {
            allowed.set(true);
            return Mono.empty();
        }).block();
        assertTrue(allowed.get());
    }

    @Test
    @DisplayName("动态应用主体与 GatewaySignContextPropagator 钩子在验签通过后透传受信头且保留 POST 缓存请求体")
    void testDynamicAppContextPropagationAndCachedBodyPreserved() throws Exception {
        AtengGatewaySignProperties props = new AtengGatewaySignProperties();
        props.setEnabled(true);
        props.setBodyEnabled(true);
        props.setTrustedAppIdHeader(GatewayConstants.X_SIGN_APP_ID);
        props.setTrustedTenantIdHeader(GatewayConstants.X_TENANT_ID);

        GatewaySignKeyProvider dynamicProvider = new GatewaySignKeyProvider() {
            @Override
            public Mono<String> getSecretKey(String appId) {
                return "dyn-app-01".equals(appId) ? Mono.just("dyn-secret-888") : Mono.empty();
            }

            @Override
            public Mono<String> getPublicKey(String appId) {
                return Mono.empty();
            }

            @Override
            public Mono<String> getPrivateKey(String appId) {
                return Mono.empty();
            }

            @Override
            public Mono<GatewaySignApp> getApp(String appId, GatewaySignAlgorithm algorithm) {
                if ("dyn-app-01".equals(appId)) {
                    return Mono.just(GatewaySignApp.builder("dyn-app-01")
                            .enabled(true)
                            .verifyKey("dyn-secret-888")
                            .tenantId("tenant-dyn-88")
                            .trustedHeaders(Map.of("X-App-Scope", "orders:write"))
                            .build());
                }
                return Mono.empty();
            }
        };

        AtomicBoolean hookInvoked = new AtomicBoolean(false);
        GatewaySignContextPropagator propagator = (exchange, app) -> {
            hookInvoked.set(true);
            return Mono.just(Map.of("X-Partner-Tier", "ENTERPRISE"));
        };

        GatewaySignGuardFilter filter = new GatewaySignGuardFilter(
                props,
                dynamicProvider,
                new InMemoryReactiveGatewayNonceValidator(props.getNonceMaxCapacity()),
                List.of(),
                propagator,
                objectMapper
        );

        // 1. 验签失败绝不触发透传钩子
        long now = System.currentTimeMillis();
        MockServerWebExchange badEx = MockServerWebExchange.from(
                MockServerHttpRequest.post("/api/open/orders")
                        .header(GatewayConstants.X_APP_ID, "dyn-app-01")
                        .header(GatewayConstants.X_TIMESTAMP, String.valueOf(now))
                        .header(GatewayConstants.X_NONCE, "dyn-bad-1")
                        .header(GatewayConstants.X_SIGNATURE, "bad-sig")
                        .body("{\"id\":1}")
        );
        filter.filter(badEx, ex -> Mono.empty()).block();
        assertFalse(hookInvoked.get(), "验签失败不得触发受信头透传钩子");
        assertEquals(HttpStatus.UNAUTHORIZED, badEx.getResponse().getStatusCode());

        // 2. POST 请求体验签通过后注入受信头并保留完整下游请求体
        String body = "{\"orderId\":\"ORD-DYN-1\"}";
        String bodyHash = calculateSha256(body.getBytes(StandardCharsets.UTF_8));
        String canonical = "appId=dyn-app-01&bodyHash=" + bodyHash + "&nonce=dyn-ok-1&timestamp=" + now;
        String sig = calculateHmac(canonical, "dyn-secret-888");

        MockServerWebExchange okEx = MockServerWebExchange.from(
                MockServerHttpRequest.post("/api/open/orders")
                        .header(GatewayConstants.X_APP_ID, "dyn-app-01")
                        .header(GatewayConstants.X_TIMESTAMP, String.valueOf(now))
                        .header(GatewayConstants.X_NONCE, "dyn-ok-1")
                        .header(GatewayConstants.X_SIGNATURE, sig)
                        .body(body)
        );

        AtomicReference<String> downstreamApp = new AtomicReference<>();
        AtomicReference<String> downstreamTenant = new AtomicReference<>();
        AtomicReference<String> downstreamScope = new AtomicReference<>();
        AtomicReference<String> downstreamTier = new AtomicReference<>();
        AtomicReference<String> downstreamBody = new AtomicReference<>();

        filter.filter(okEx, ex -> {
            downstreamApp.set(ex.getRequest().getHeaders().getFirst(GatewayConstants.X_SIGN_APP_ID));
            downstreamTenant.set(ex.getRequest().getHeaders().getFirst(GatewayConstants.X_TENANT_ID));
            downstreamScope.set(ex.getRequest().getHeaders().getFirst("X-App-Scope"));
            downstreamTier.set(ex.getRequest().getHeaders().getFirst("X-Partner-Tier"));
            return ex.getRequest().getBody()
                    .collectList()
                    .doOnNext(buffers -> {
                        byte[] bytes = buffers.stream()
                                .map(buf -> {
                                    byte[] arr = new byte[buf.readableByteCount()];
                                    buf.read(arr);
                                    return arr;
                                })
                                .reduce(new byte[0], (a, b) -> {
                                    byte[] merged = new byte[a.length + b.length];
                                    System.arraycopy(a, 0, merged, 0, a.length);
                                    System.arraycopy(b, 0, merged, a.length, b.length);
                                    return merged;
                                });
                        downstreamBody.set(new String(bytes, StandardCharsets.UTF_8));
                    })
                    .then();
        }).block();

        assertTrue(hookInvoked.get());
        assertEquals("dyn-app-01", downstreamApp.get());
        assertEquals("tenant-dyn-88", downstreamTenant.get());
        assertEquals("orders:write", downstreamScope.get());
        assertEquals("ENTERPRISE", downstreamTier.get());
        assertEquals(body, downstreamBody.get());
        assertEquals("dyn-app-01", okEx.getAttribute(GatewayConstants.ATTR_SIGN_APP_ID));
        assertEquals("tenant-dyn-88", okEx.getAttribute(GatewayConstants.ATTR_TENANT_ID));
    }

    @Test
    @DisplayName("LEGACY 开启 bodyEnabled 时二进制/归档/PDF 请求体跳过 413 截断与缓存直通下游，常规超限 JSON 仍返 413")
    void testLegacyBodyEnabledBypassesBinaryAndArchiveUploadWhileBlockingOversizeJson() throws Exception {
        AtengGatewaySignProperties props = new AtengGatewaySignProperties();
        props.setEnabled(true);
        props.setBodyEnabled(true);
        props.setMaxBodySize(DataSize.ofBytes(64));

        InMemorySignSecretProvider provider = new InMemorySignSecretProvider();
        provider.registerSecret("app-test-01", "my-secret-key-12345");
        GatewaySignGuardFilter filter = new GatewaySignGuardFilter(props, provider, objectMapper);

        byte[] binaryPayload = new byte[160];
        for (int i = 0; i < binaryPayload.length; i++) {
            binaryPayload[i] = (byte) ((i * 17 + 0x80) & 0xFF);
        }

        List<MediaType> binaryUploadTypes = List.of(
                MediaType.APPLICATION_OCTET_STREAM,
                MediaType.parseMediaType("application/zip"),
                MediaType.APPLICATION_PDF
        );

        long now = System.currentTimeMillis();
        int idx = 0;
        for (MediaType mediaType : binaryUploadTypes) {
            idx++;
            String nonce = "legacy-bin-" + idx;
            String canonical = "appId=app-test-01&nonce=" + nonce + "&timestamp=" + now;
            String signature = calculateHmac(canonical, "my-secret-key-12345");

            MockServerWebExchange binEx = MockServerWebExchange.from(
                    MockServerHttpRequest.post("/api/open/upload")
                            .contentType(mediaType)
                            .header(HttpHeaders.CONTENT_LENGTH, String.valueOf(binaryPayload.length))
                            .header(GatewayConstants.X_APP_ID, "app-test-01")
                            .header(GatewayConstants.X_TIMESTAMP, String.valueOf(now))
                            .header(GatewayConstants.X_NONCE, nonce)
                            .header(GatewayConstants.X_SIGNATURE, signature)
                            .body(Flux.just(DefaultDataBufferFactory.sharedInstance.wrap(binaryPayload)))
            );

            AtomicReference<byte[]> received = new AtomicReference<>();
            filter.filter(binEx, ex -> DataBufferUtils.join(ex.getRequest().getBody())
                    .map(buf -> {
                        try {
                            byte[] bytes = new byte[buf.readableByteCount()];
                            buf.read(bytes);
                            return bytes;
                        } finally {
                            DataBufferUtils.release(buf);
                        }
                    })
                    .defaultIfEmpty(new byte[0])
                    .flatMap(bytes -> {
                        received.set(bytes);
                        return Mono.empty();
                    })).block();

            assertNull(binEx.getAttribute(ServerWebExchangeUtils.CACHED_REQUEST_BODY_ATTR));
            assertArrayEquals(binaryPayload, received.get());
        }

        // 常规 application/json 超过 maxBodySize (64B) 仍应拦截并返回 413 Payload Too Large
        String largeJson = "{\"payload\":\"" + "x".repeat(80) + "\"}";
        MockServerWebExchange jsonOversizeEx = MockServerWebExchange.from(
                MockServerHttpRequest.post("/api/open/data")
                        .contentType(MediaType.APPLICATION_JSON)
                        .header(HttpHeaders.CONTENT_LENGTH, String.valueOf(largeJson.length()))
                        .header(GatewayConstants.X_APP_ID, "app-test-01")
                        .header(GatewayConstants.X_TIMESTAMP, String.valueOf(now))
                        .header(GatewayConstants.X_NONCE, "legacy-json-over")
                        .header(GatewayConstants.X_SIGNATURE, "unused")
                        .body(largeJson)
        );
        AtomicBoolean jsonExecuted = new AtomicBoolean(false);
        filter.filter(jsonOversizeEx, ex -> {
            jsonExecuted.set(true);
            return Mono.empty();
        }).block();

        assertFalse(jsonExecuted.get());
        assertEquals(HttpStatus.PAYLOAD_TOO_LARGE, jsonOversizeEx.getResponse().getStatusCode());
    }
}
