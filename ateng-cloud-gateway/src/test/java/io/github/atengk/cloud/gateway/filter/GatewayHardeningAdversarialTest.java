package io.github.atengk.cloud.gateway.filter;

import com.alibaba.cloud.nacos.NacosConfigManager;
import com.alibaba.nacos.api.config.ConfigService;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.boot.core.util.CryptoUtil;
import io.github.atengk.boot.core.util.DigestUtil;
import io.github.atengk.boot.core.util.RsaUtil;
import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import io.github.atengk.cloud.gateway.crypto.cipher.RsaAesGcmGatewayCipher;
import io.github.atengk.cloud.gateway.crypto.cipher.Sm2Sm4GcmGatewayCipher;
import io.github.atengk.cloud.gateway.crypto.enums.GatewayCryptoAadMode;
import io.github.atengk.cloud.gateway.crypto.enums.GatewayCryptoAlgorithm;
import io.github.atengk.cloud.gateway.crypto.enums.GatewayCryptoResponseKeyMode;
import io.github.atengk.cloud.gateway.crypto.model.GatewayCryptoContext;
import io.github.atengk.cloud.gateway.filter.factory.AtengRetryGatewayFilterFactory;
import io.github.atengk.cloud.gateway.handler.GatewayGlobalExceptionHandler;
import io.github.atengk.cloud.gateway.loadbalancer.RoutableHealthServiceInstanceListSupplier;
import io.github.atengk.cloud.gateway.properties.AtengGatewayCryptoProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewayDynamicRouteProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewaySignProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewayTrafficProperties;
import io.github.atengk.cloud.gateway.provider.InMemoryGatewayNonceValidator;
import io.github.atengk.cloud.gateway.provider.InMemoryReactiveGatewayNonceValidator;
import io.github.atengk.cloud.gateway.provider.PropertiesGatewayCryptoKeyProvider;
import io.github.atengk.cloud.gateway.ratelimit.ApiKeyResolver;
import io.github.atengk.cloud.gateway.route.NacosRouteDefinitionRepository;
import io.github.atengk.cloud.gateway.sign.enums.GatewaySignAlgorithm;
import io.github.atengk.cloud.gateway.sign.enums.GatewaySignCanonicalMode;
import io.github.atengk.cloud.gateway.sign.model.GatewaySignApp;
import io.github.atengk.cloud.gateway.sign.signer.HmacSha256GatewaySigner;
import io.github.atengk.cloud.gateway.sign.util.GatewaySignCanonicalUtil;
import io.github.atengk.cloud.gateway.spi.GatewayCryptoKeyProvider;
import io.github.atengk.cloud.gateway.spi.GatewaySignKeyProvider;
import io.github.atengk.cloud.gateway.traffic.enums.GatewayTrafficInvalidTagPolicy;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.cloud.client.DefaultServiceInstance;
import org.springframework.cloud.client.ServiceInstance;
import org.springframework.cloud.client.loadbalancer.DefaultRequest;
import org.springframework.cloud.client.loadbalancer.RequestData;
import org.springframework.cloud.client.loadbalancer.RequestDataContext;
import org.springframework.cloud.gateway.config.GlobalCorsProperties;
import org.springframework.cloud.gateway.filter.GatewayFilter;
import org.springframework.cloud.gateway.filter.factory.RetryGatewayFilterFactory;
import org.springframework.cloud.gateway.route.RouteDefinition;
import org.springframework.cloud.gateway.support.NotFoundException;
import org.springframework.cloud.loadbalancer.core.ServiceInstanceListSupplier;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import org.springframework.util.LinkedMultiValueMap;
import org.springframework.util.unit.DataSize;
import org.springframework.web.cors.CorsConfiguration;
import org.springframework.web.server.MethodNotAllowedException;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.Exceptions;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.net.NoRouteToHostException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * 网关 P0/P1 安全加固与高可用防线全维度对抗性测试套件
 *
 * <p>集中校验以下高危攻击面与工业级边界：
 * <ul>
 *     <li>签名防线：Chunked 无 Content-Length OOM 413 熔断、验签前不消耗 Nonce、Nonce 洪水容量 Fail-Closed、
 *     {@code Long.MIN_VALUE}/超未来偏差时间戳拦截、{@code STANDARD_V2} + DELETE Body 哈希 + 双密钥轮转 + {@code expireAt}；</li>
 *     <li>加解密防线：响应侧伪造 {@code Accept: text/event-stream} 绝不泄露 JSON 明文、{@code STRICT} AAD 跨端点重放拒止、
 *     HKDF 双向派生子密钥、禁止客户端算法降级、剥离上游 {@code ETag} 与协商 {@code Accept-Encoding: identity}、{@code appId} 密钥隔离；</li>
 *     <li>动态路由防线：{@code []} 空数组保护、尾随垃圾字符 {@code FAIL_ON_TRAILING_TOKENS}、{@code save()} 失败回滚；</li>
 *     <li>流量/限流/重试/LB/异常防线：死节点重试避让、RESTful {@code :id} 与大括号清洗、{@code retries=0} 与 {@code NoRouteToHostException}、
 *     环状异常链防死循环、{@code NotFoundException} 屏蔽内部服务名泄露与原生 {@code globalcors} 兜底补全。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
@DisplayName("网关 P0/P1 安全与可靠性对抗性回归测试")
class GatewayHardeningAdversarialTest {

    private final ObjectMapper objectMapper = new ObjectMapper();

    // =========================================================================
    // 1. API 签名对抗性测试
    // =========================================================================

    @Test
    @DisplayName("签名防线：Chunked 无 Content-Length 超大请求体有界熔断 413，绝不触发 OOM")
    void testSignChunkedOversizedBodyFailsFastWith413() {
        AtengGatewaySignProperties props = new AtengGatewaySignProperties();
        props.setEnabled(true);
        props.setBodyEnabled(true);
        props.setMaxBodySize(DataSize.ofBytes(64));
        props.setCanonicalMode(GatewaySignCanonicalMode.STANDARD_V2);

        GatewaySignKeyProvider keyProvider = fixedSignAppProvider(GatewaySignApp.builder("app-chunk")
                .verifyKey("secret-key-01")
                .build());
        GatewaySignGuardFilter filter = new GatewaySignGuardFilter(
                props, keyProvider, new InMemoryReactiveGatewayNonceValidator(1000),
                List.of(new HmacSha256GatewaySigner()), null, objectMapper, null);

        // 构造不带 Content-Length 头的分块流，总计 128 字节 > 64 字节上限
        Flux<DataBuffer> chunkedBody = Flux.just(
                DefaultDataBufferFactory.sharedInstance.wrap("a".repeat(48).getBytes(StandardCharsets.UTF_8)),
                DefaultDataBufferFactory.sharedInstance.wrap("b".repeat(80).getBytes(StandardCharsets.UTF_8))
        );
        MockServerHttpRequest req = MockServerHttpRequest.post("/api/open/orders")
                .header(GatewayConstants.X_APP_ID, "app-chunk")
                .header(GatewayConstants.X_TIMESTAMP, String.valueOf(System.currentTimeMillis()))
                .header(GatewayConstants.X_NONCE, "nonce-chunk-01")
                .header(GatewayConstants.X_SIGNATURE, "00".repeat(32))
                .contentType(MediaType.APPLICATION_JSON)
                .body(chunkedBody);
        MockServerWebExchange exchange = MockServerWebExchange.from(req);

        AtomicBoolean downstreamCalled = new AtomicBoolean(false);
        filter.filter(exchange, ex -> {
            downstreamCalled.set(true);
            return Mono.empty();
        }).block();

        assertFalse(downstreamCalled.get());
        assertEquals(HttpStatus.PAYLOAD_TOO_LARGE, exchange.getResponse().getStatusCode());
    }

    @Test
    @DisplayName("签名防线：验签前不消耗 Nonce（防恶意错签占用正常 Nonce）、Long.MIN_VALUE/超前时间戳拒止、Nonce 洪水 Fail-Closed")
    void testSignVerifyBeforeConsumeNonceStrictTimestampAndFloodProtection() {
        AtengGatewaySignProperties props = new AtengGatewaySignProperties();
        props.setEnabled(true);
        props.setBodyEnabled(true);
        props.setCanonicalMode(GatewaySignCanonicalMode.STANDARD_V2);
        props.setTimestampThreshold(Duration.ofMinutes(5));
        props.setFutureTimestampSkew(Duration.ofSeconds(30));

        HmacSha256GatewaySigner signer = new HmacSha256GatewaySigner();
        GatewaySignKeyProvider keyProvider = fixedSignAppProvider(GatewaySignApp.builder("app-rot")
                .verifyKey("primary-secret")
                .secondaryVerifyKey("secondary-secret")
                .tenantId("tenant-locked-01")
                .build());
        InMemoryReactiveGatewayNonceValidator nonceValidator = new InMemoryReactiveGatewayNonceValidator(100);
        GatewaySignGuardFilter filter = new GatewaySignGuardFilter(
                props, keyProvider, nonceValidator, List.of(signer), null, objectMapper, null);

        String ts = String.valueOf(System.currentTimeMillis());
        String sharedNonce = "nonce-verify-first-001";
        String body = "{\"id\":42}";
        String bodyHash = DigestUtil.sha256Hex(body);

        // 1. 先发送篡改错误签名（带 sharedNonce）-> 401，但不得提前消费 sharedNonce！
        MockServerWebExchange badSigEx = MockServerWebExchange.from(
                MockServerHttpRequest.method(HttpMethod.DELETE, "/api/open/orders/42")
                        .header(GatewayConstants.X_APP_ID, "app-rot")
                        .header(GatewayConstants.X_TIMESTAMP, ts)
                        .header(GatewayConstants.X_NONCE, sharedNonce)
                        .header(GatewayConstants.X_SIGNATURE, "ff".repeat(32))
                        .contentType(MediaType.APPLICATION_JSON)
                        .body(body));
        filter.filter(badSigEx, ex -> Mono.empty()).block();
        assertEquals(HttpStatus.UNAUTHORIZED, badSigEx.getResponse().getStatusCode());

        // 2. 使用备用密钥（secondaryVerifyKey）与同一 sharedNonce、DELETE + Body 哈希构造 STANDARD_V2 合法签名 -> 必须成功并锁定租户！
        String canonicalV2 = GatewaySignCanonicalUtil.buildStandardV2RequestCanonicalString(
                "app-rot", "DELETE", "/api/open/orders/42", ts, sharedNonce, new LinkedMultiValueMap<>(), bodyHash);
        String validSecondarySig = signer.sign(canonicalV2, "secondary-secret");

        MockServerWebExchange goodSigEx = MockServerWebExchange.from(
                MockServerHttpRequest.method(HttpMethod.DELETE, "/api/open/orders/42")
                        .header(GatewayConstants.X_APP_ID, "app-rot")
                        .header(GatewayConstants.X_TIMESTAMP, ts)
                        .header(GatewayConstants.X_NONCE, sharedNonce)
                        .header(GatewayConstants.X_SIGNATURE, validSecondarySig)
                        .contentType(MediaType.APPLICATION_JSON)
                        .body(body));
        AtomicReference<ServerWebExchange> passedRef = new AtomicReference<>();
        filter.filter(goodSigEx, ex -> {
            passedRef.set(ex);
            return Mono.empty();
        }).block();
        assertNotNull(passedRef.get(), "验签失败不应提前污染合法 Nonce，且双密钥轮转与 DELETE Body V2 验签必须放行");
        assertEquals("tenant-locked-01", passedRef.get().getAttribute(GatewayConstants.ATTR_TENANT_ID));
        assertEquals(Boolean.TRUE, passedRef.get().getAttribute(GatewayConstants.ATTR_TENANT_LOCKED));

        // 3. Long.MIN_VALUE 溢出攻击与未来超前 120s 时间戳必须拦截 401
        for (String evilTs : List.of(String.valueOf(Long.MIN_VALUE), String.valueOf(System.currentTimeMillis() + 120_000L), "-12345", "12345abc")) {
            MockServerWebExchange evilTsEx = MockServerWebExchange.from(
                    MockServerHttpRequest.get("/api/open/orders")
                            .header(GatewayConstants.X_APP_ID, "app-rot")
                            .header(GatewayConstants.X_TIMESTAMP, evilTs)
                            .header(GatewayConstants.X_NONCE, "nonce-ts-" + evilTs.hashCode())
                            .header(GatewayConstants.X_SIGNATURE, "00".repeat(32))
                            .build());
            filter.filter(evilTsEx, ex -> Mono.empty()).block();
            assertEquals(HttpStatus.UNAUTHORIZED, evilTsEx.getResponse().getStatusCode());
        }

        // 4. 应用凭据 expireAt 已过期 -> 立即 401 拒绝
        GatewaySignKeyProvider expiredProvider = fixedSignAppProvider(GatewaySignApp.builder("app-exp")
                .verifyKey("expired-secret")
                .expireAt(Instant.now().minusSeconds(10))
                .build());
        GatewaySignGuardFilter expiredFilter = new GatewaySignGuardFilter(
                props, expiredProvider, new InMemoryReactiveGatewayNonceValidator(100),
                List.of(signer), null, objectMapper, null);
        String expCanonical = GatewaySignCanonicalUtil.buildStandardV2RequestCanonicalString(
                "app-exp", "GET", "/api/open/orders", ts, "nonce-exp-1", new LinkedMultiValueMap<>(), null);
        MockServerWebExchange expiredEx = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/open/orders")
                        .header(GatewayConstants.X_APP_ID, "app-exp")
                        .header(GatewayConstants.X_TIMESTAMP, ts)
                        .header(GatewayConstants.X_NONCE, "nonce-exp-1")
                        .header(GatewayConstants.X_SIGNATURE, signer.sign(expCanonical, "expired-secret"))
                        .build());
        expiredFilter.filter(expiredEx, ex -> Mono.empty()).block();
        assertEquals(HttpStatus.FORBIDDEN, expiredEx.getResponse().getStatusCode());

        // 5. 内存 Nonce 防洪水容量上限 Fail-Closed（小容量容器验证 O(1) 堆满时拒绝而非误驱逐活跃键）
        InMemoryGatewayNonceValidator boundedValidator = new InMemoryGatewayNonceValidator(3);
        assertTrue(boundedValidator.validateAndStore("app1:n1", Duration.ofMinutes(5)));
        assertTrue(boundedValidator.validateAndStore("app1:n2", Duration.ofMinutes(5)));
        assertTrue(boundedValidator.validateAndStore("app1:n3", Duration.ofMinutes(5)));
        assertFalse(boundedValidator.validateAndStore("app1:n4", Duration.ofMinutes(5)),
                "未过期活跃 Nonce 占满容量时必须 Fail-Closed 拒绝，防止驱逐活跃键打开重放窗口");
    }

    // =========================================================================
    // 2. 边缘混合加解密对抗性测试
    // =========================================================================

    @Test
    @DisplayName("加解密防线：伪造 Accept:text/event-stream 不得绕过 JSON 响应加密、STRICT AAD 防跨端点重放、HKDF 双向派生与 ETag 剥离")
    void testCryptoFailClosedResponseStreamingStrictAadHkdfAndHeaderGuards() throws Exception {
        KeyPair serverKp = RsaUtil.generateKeyPair();
        KeyPair clientKp = RsaUtil.generateKeyPair();

        AtengGatewayCryptoProperties props = new AtengGatewayCryptoProperties();
        props.setEnabled(true);
        props.setRequired(true);
        props.setDecryptEnabled(true);
        props.setEncryptEnabled(true);
        props.setAadMode(GatewayCryptoAadMode.STRICT);
        props.setHkdfDirectionKeyEnabled(true);
        props.setAllowClientAlgorithmOverride(false);
        props.setResponseKeyMode(GatewayCryptoResponseKeyMode.REQUEST_SESSION_KEY);
        props.setAlgorithm(GatewayCryptoAlgorithm.RSA_AES_GCM);

        String serverPriv = Base64.getEncoder().encodeToString(serverKp.getPrivate().getEncoded());
        String clientPub = Base64.getEncoder().encodeToString(clientKp.getPublic().getEncoded());

        GatewayCryptoKeyProvider keyProvider = new GatewayCryptoKeyProvider() {
            @Override
            public Mono<String> getDecryptPrivateKey(String appId, String keyId, GatewayCryptoAlgorithm algorithm) {
                return Mono.just(serverPriv);
            }

            @Override
            public Mono<String> getEncryptPublicKey(String appId, String keyId, GatewayCryptoAlgorithm algorithm) {
                return Mono.just(clientPub);
            }
        };

        RsaAesGcmGatewayCipher rsaCipher = new RsaAesGcmGatewayCipher();
        GatewayCryptoFilter filter = new GatewayCryptoFilter(
                props, keyProvider, List.of(rsaCipher, new Sm2Sm4GcmGatewayCipher()), objectMapper);

        // 构造请求：主会话密钥经 RSA-OAEP 封装，数据加密使用 HKDF 请求方向派生子密钥 + STRICT REQ AAD
        byte[] reqPlain = "{\"action\":\"transfer\",\"amount\":100}".getBytes(StandardCharsets.UTF_8);
        GatewayCryptoContext reqCtx = new GatewayCryptoContext(
                "app-bank", "v1", GatewayCryptoAlgorithm.RSA_AES_GCM,
                GatewayCryptoResponseKeyMode.REQUEST_SESSION_KEY,
                GatewayCryptoAadMode.STRICT, "POST", "/api/crypto/transfer", true);
        byte[] masterSessionKey = CryptoUtil.generateKey(256);
        byte[] reqDerivedKey = reqCtx.deriveDirectionalKey(masterSessionKey, false);
        byte[] reqIvBytes = CryptoUtil.generateGcmIv();
        byte[] reqCipherBytes = CryptoUtil.encryptGcm(reqPlain, reqDerivedKey, reqIvBytes, reqCtx.buildRequestAadBytes());
        String encryptedSessionKey = Base64.getEncoder().encodeToString(RsaUtil.encryptOaep(masterSessionKey, serverKp.getPublic()));
        String reqIvB64 = Base64.getEncoder().encodeToString(reqIvBytes);
        String reqCipherB64 = Base64.getEncoder().encodeToString(reqCipherBytes);
        String reqEnvelopeJson = "{\"cipherText\":\"" + reqCipherB64 + "\"}";

        // 1. 算法降级攻击：allowClientAlgorithmOverride=false 下篡改 X-Encrypt-Alg=SM2_SM4_GCM -> 必须 400
        MockServerWebExchange downgradeEx = MockServerWebExchange.from(
                MockServerHttpRequest.post("/api/crypto/transfer")
                        .header(GatewayConstants.X_APP_ID, "app-bank")
                        .header(GatewayConstants.X_KEY_ID, "v1")
                        .header(GatewayConstants.X_ENCRYPT_KEY, encryptedSessionKey)
                        .header(GatewayConstants.X_ENCRYPT_IV, reqIvB64)
                        .header(GatewayConstants.X_ENCRYPT_ALG, GatewayCryptoAlgorithm.SM2_SM4_GCM.name())
                        .contentType(MediaType.APPLICATION_JSON)
                        .body(reqEnvelopeJson));
        filter.filter(downgradeEx, ex -> Mono.empty()).block();
        assertEquals(HttpStatus.BAD_REQUEST, downgradeEx.getResponse().getStatusCode());

        // 2. STRICT AAD 跨端点重放攻击：将 /api/crypto/transfer 的合法密文重放至 /api/crypto/other -> 必须 400（AAD 认证失败）
        MockServerWebExchange replayUriEx = MockServerWebExchange.from(
                MockServerHttpRequest.post("/api/crypto/other")
                        .header(GatewayConstants.X_APP_ID, "app-bank")
                        .header(GatewayConstants.X_KEY_ID, "v1")
                        .header(GatewayConstants.X_ENCRYPT_KEY, encryptedSessionKey)
                        .header(GatewayConstants.X_ENCRYPT_IV, reqIvB64)
                        .contentType(MediaType.APPLICATION_JSON)
                        .body(reqEnvelopeJson));
        filter.filter(replayUriEx, ex -> Mono.empty()).block();
        assertEquals(HttpStatus.BAD_REQUEST, replayUriEx.getResponse().getStatusCode());

        // 3. 正常端点 + 伪造 Accept: text/event-stream + 下游返回 application/json & ETag：
        // 必须：下游收到 Accept-Encoding: identity，响应仍被强制加密（绝不泄明文），且剥离上游 ETag，且响应 IV != 请求 IV！
        MockServerWebExchange validEx = MockServerWebExchange.from(
                MockServerHttpRequest.post("/api/crypto/transfer")
                        .header(HttpHeaders.ACCEPT, MediaType.TEXT_EVENT_STREAM_VALUE)
                        .header(HttpHeaders.ACCEPT_ENCODING, "gzip, deflate")
                        .header(GatewayConstants.X_APP_ID, "app-bank")
                        .header(GatewayConstants.X_KEY_ID, "v1")
                        .header(GatewayConstants.X_ENCRYPT_KEY, encryptedSessionKey)
                        .header(GatewayConstants.X_ENCRYPT_IV, reqIvB64)
                        .contentType(MediaType.APPLICATION_JSON)
                        .body(reqEnvelopeJson));

        AtomicReference<String> downstreamAcceptEncoding = new AtomicReference<>();
        String respPlainJson = "{\"code\":200,\"data\":{\"balance\":9999}}";
        filter.filter(validEx, ex -> {
            downstreamAcceptEncoding.set(ex.getRequest().getHeaders().getFirst(HttpHeaders.ACCEPT_ENCODING));
            ex.getResponse().setStatusCode(HttpStatus.OK);
            ex.getResponse().getHeaders().setContentType(MediaType.APPLICATION_JSON);
            ex.getResponse().getHeaders().setETag("\"weak-plain-etag\"");
            return ex.getResponse().writeWith(Mono.just(
                    ex.getResponse().bufferFactory().wrap(respPlainJson.getBytes(StandardCharsets.UTF_8))));
        }).block();

        assertEquals("identity", downstreamAcceptEncoding.get(), "加解密过滤器转发下游前应强制协商 Accept-Encoding: identity");
        assertEquals(HttpStatus.OK, validEx.getResponse().getStatusCode());
        assertNull(validEx.getResponse().getHeaders().getETag(), "响应加密后必须剥离上游明文 ETag");
        String respIv = validEx.getResponse().getHeaders().getFirst(GatewayConstants.X_ENCRYPT_IV);
        assertNotNull(respIv, "伪造 Accept: text/event-stream 绝不能绕过 JSON 响应加密");
        assertNotEquals(reqIvB64, respIv, "同会话密钥响应 IV 不得与请求 IV 碰撞");

        String respEnvelopeBody = validEx.getResponse().getBodyAsString().block();
        assertFalse(respEnvelopeBody.contains("balance"), "响应体必须已密文化，绝不泄露明文");
        String respCipherBase64 = objectMapper.readTree(respEnvelopeBody).get("cipherText").asText();

        // 使用 HKDF 派生后的响应子密钥 + STRICT RESP AAD 解密验证字节级完整性
        byte[] respDerivedKey = reqCtx.deriveDirectionalKey(masterSessionKey, true);
        byte[] decryptedResp = rsaCipher.decryptWithSessionKey(
                Base64.getDecoder().decode(respCipherBase64), respDerivedKey, respIv, reqCtx.buildResponseAadBytes());
        assertEquals(respPlainJson, new String(decryptedResp, StandardCharsets.UTF_8));
    }

    @Test
    @DisplayName("加解密防线：PropertiesGatewayCryptoKeyProvider 按 appId 强隔离 & required=false 半残加密头直接 400")
    void testCryptoAppIdIsolationAndMalformedHalfHeadersReject() {
        KeyPair kpA = RsaUtil.generateKeyPair();
        KeyPair kpB = RsaUtil.generateKeyPair();

        AtengGatewayCryptoProperties props = new AtengGatewayCryptoProperties();
        props.setEnabled(true);
        props.setRequired(false);

        AtengGatewayCryptoProperties.CryptoKeyVersionProperties keyA = new AtengGatewayCryptoProperties.CryptoKeyVersionProperties();
        keyA.setServerPrivateKey(Base64.getEncoder().encodeToString(kpA.getPrivate().getEncoded()));
        keyA.setClientPublicKey(Base64.getEncoder().encodeToString(kpA.getPublic().getEncoded()));
        AtengGatewayCryptoProperties.CryptoAppProperties appA = new AtengGatewayCryptoProperties.CryptoAppProperties();
        appA.setActiveKeyId("v1");
        appA.setKeys(Map.of("v1", keyA));

        AtengGatewayCryptoProperties.CryptoKeyVersionProperties keyB = new AtengGatewayCryptoProperties.CryptoKeyVersionProperties();
        keyB.setServerPrivateKey(Base64.getEncoder().encodeToString(kpB.getPrivate().getEncoded()));
        keyB.setClientPublicKey(Base64.getEncoder().encodeToString(kpB.getPublic().getEncoded()));
        AtengGatewayCryptoProperties.CryptoAppProperties appB = new AtengGatewayCryptoProperties.CryptoAppProperties();
        appB.setActiveKeyId("v1");
        appB.setKeys(Map.of("v1", keyB));

        props.setApps(Map.of("app-A", appA, "app-B", appB));

        PropertiesGatewayCryptoKeyProvider provider = new PropertiesGatewayCryptoKeyProvider(props);
        assertEquals(keyA.getServerPrivateKey(),
                provider.getDecryptPrivateKey("app-A", "v1", GatewayCryptoAlgorithm.RSA_AES_GCM).block());
        assertEquals(keyB.getServerPrivateKey(),
                provider.getDecryptPrivateKey("app-B", "v1", GatewayCryptoAlgorithm.RSA_AES_GCM).block());
        assertThrows(BusinessException.class, () ->
                provider.getDecryptPrivateKey("app-unknown", "v1", GatewayCryptoAlgorithm.RSA_AES_GCM).block(),
                "未配置全局兜底密钥时，未知 appId 严禁越权串用其他 appId 的同 keyId");

        // required=false 时，客户端只传 X-Encrypt-Key 缺失 X-Encrypt-Iv（半残加密头）必须直接 400 而不是放行密文
        GatewayCryptoFilter filter = new GatewayCryptoFilter(props, provider, List.of(new RsaAesGcmGatewayCipher()), objectMapper);
        MockServerWebExchange halfHeaderEx = MockServerWebExchange.from(
                MockServerHttpRequest.post("/api/crypto/test")
                        .header(GatewayConstants.X_APP_ID, "app-A")
                        .header(GatewayConstants.X_KEY_ID, "v1")
                        .header(GatewayConstants.X_ENCRYPT_KEY, "partial-key-only")
                        .contentType(MediaType.TEXT_PLAIN)
                        .body("ciphertext"));
        filter.filter(halfHeaderEx, ex -> Mono.empty()).block();
        assertEquals(HttpStatus.BAD_REQUEST, halfHeaderEx.getResponse().getStatusCode());
    }

    // =========================================================================
    // 3. 动态路由、限流、流量染色、重试、LB 与全局异常对抗性测试
    // =========================================================================

    @Test
    @DisplayName("动态路由防线：[] 空数组误清防护、尾随垃圾 JSON 拦截、save 失败本地快照与持久化强一致回滚")
    void testNacosRouteEmptyWipeTrailingTokensAndSaveRollback() throws Exception {
        ConfigService configService = mock(ConfigService.class);
        NacosConfigManager configManager = mock(NacosConfigManager.class);
        when(configManager.getConfigService()).thenReturn(configService);
        @SuppressWarnings("unchecked")
        ObjectProvider<NacosConfigManager> provider = mock(ObjectProvider.class);
        when(provider.getIfAvailable()).thenReturn(configManager);

        AtengGatewayDynamicRouteProperties props = new AtengGatewayDynamicRouteProperties();
        props.setAllowEmptyRoutes(false);

        String validJson = "[{\"id\":\"r-safe\",\"uri\":\"http://127.0.0.1:8080\",\"predicates\":[{\"name\":\"Path\",\"args\":{\"pattern\":\"/api/safe/**\"}}]}]";
        when(configService.getConfig(anyString(), anyString(), anyLong())).thenReturn(validJson);

        NacosRouteDefinitionRepository repo = new NacosRouteDefinitionRepository(
                provider, props, objectMapper, mock(ApplicationEventPublisher.class));
        repo.afterPropertiesSet();
        assertEquals(1, repo.getRouteCount());
        assertTrue(repo.isSnapshotHealthy());

        // 1. 推送空数组 []（默认 allowEmptyRoutes=false）-> 拒绝清空并保留 r-safe 快照，且标记 snapshotHealthy=false
        assertFalse(repo.updateRoutes("[]"));
        assertEquals(1, repo.getRouteCount(), "allowEmptyRoutes=false 时推送 [] 绝不能清空线上可用路由");
        assertFalse(repo.isSnapshotHealthy());

        // 2. 推送合法 JSON 后跟尾随垃圾字符（FAIL_ON_TRAILING_TOKENS）-> 严格拦截并保留上次健康快照
        assertFalse(repo.updateRoutes(validJson + " GARBAGE_TRAILING"));
        assertEquals(1, repo.getRouteCount());
        assertFalse(repo.isSnapshotHealthy());

        // 3. save() 时 Nacos publishConfig 返回 false -> 必须自动回滚本地路由表，不留下幽灵路由
        when(configService.publishConfig(anyString(), anyString(), anyString(), eq("json"))).thenReturn(false);
        RouteDefinition newRoute = new RouteDefinition();
        newRoute.setId("r-ghost");
        newRoute.setUri(URI.create("http://127.0.0.1:8081"));
        assertThrows(RuntimeException.class, () -> repo.save(Mono.just(newRoute)).block());
        assertEquals(1, repo.getRouteCount(), "Nacos 持久化失败时必须回滚内存路由表");
        assertFalse(repo.getRoutesSnapshot().containsKey("r-ghost"));
    }

    @Test
    @DisplayName("流量染色防线：白名单 STRIP 剥离 vs REJECT 400 阻断与 Reactor Context 透传")
    void testTrafficTagAllowlistStripRejectAndReactorContext() {
        AtengGatewayTrafficProperties props = new AtengGatewayTrafficProperties();
        props.setEnabled(true);
        props.setAllowedTags(List.of("canary-v1", "canary-v2"));
        props.setInvalidTagPolicy(GatewayTrafficInvalidTagPolicy.STRIP);

        GatewayTrafficTagFilter stripFilter = new GatewayTrafficTagFilter(props);

        // 1. 非白名单标签 + STRIP 策略 -> 剥离非法标签并放行
        MockServerWebExchange stripEx = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/orders")
                        .header(GatewayConstants.X_TRAFFIC_TAG, "evil-unlisted")
                        .build());
        AtomicReference<ServerWebExchange> capturedStrip = new AtomicReference<>();
        stripFilter.filter(stripEx, ex -> {
            capturedStrip.set(ex);
            return Mono.empty();
        }).block();
        assertNull(capturedStrip.get().getRequest().getHeaders().getFirst(GatewayConstants.X_TRAFFIC_TAG));

        // 2. 合法白名单标签 -> 透传 Header 并写入 Reactor Context
        MockServerWebExchange validEx = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/orders")
                        .header(GatewayConstants.X_TRAFFIC_TAG, "canary-v2")
                        .build());
        AtomicReference<String> ctxTag = new AtomicReference<>();
        stripFilter.filter(validEx, ex -> Mono.deferContextual(ctx -> {
            ctxTag.set(ctx.getOrDefault(GatewayConstants.ATTR_TRAFFIC_TAG, null));
            return Mono.empty();
        })).block();
        assertEquals("canary-v2", ctxTag.get());

        // 3. REJECT 策略下非法标签直接阻断 400 BusinessException
        props.setInvalidTagPolicy(GatewayTrafficInvalidTagPolicy.REJECT);
        GatewayTrafficTagFilter rejectFilter = new GatewayTrafficTagFilter(props);
        MockServerWebExchange rejectEx = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/orders")
                        .header(GatewayConstants.X_TRAFFIC_TAG, "evil-unlisted")
                        .build());
        BusinessException rejectErr = assertThrows(BusinessException.class,
                () -> rejectFilter.filter(rejectEx, ex -> Mono.empty()).block());
        assertEquals(400, rejectErr.getCode());
    }

    @Test
    @DisplayName("LB 死节点避让 + ApiKeyResolver RESTful :id/大括号清洗 + AtengRetry retries=0 & NoRouteToHostException")
    void testLbExcludedInstancesApiKeyNormalizationAndRetryBoundaries() {
        // 1. RoutableHealthServiceInstanceListSupplier 避让重试已失败实例
        ServiceInstance inst1 = new DefaultServiceInstance("i-1", "svc", "10.0.0.1", 8080, false, Map.of("nacos.healthy", "true"));
        ServiceInstance inst2 = new DefaultServiceInstance("i-2", "svc", "10.0.0.2", 8080, false, Map.of("nacos.healthy", "true"));
        ServiceInstanceListSupplier delegate = new ServiceInstanceListSupplier() {
            @Override
            public String getServiceId() {
                return "svc";
            }

            @Override
            public Flux<List<ServiceInstance>> get() {
                return Flux.just(List.of(inst1, inst2));
            }
        };
        RoutableHealthServiceInstanceListSupplier healthSupplier = new RoutableHealthServiceInstanceListSupplier(delegate);
        RequestData reqData = new RequestData(HttpMethod.GET, URI.create("http://svc/api"), new HttpHeaders(),
                new LinkedMultiValueMap<>(), Map.of(GatewayConstants.ATTR_RETRY_EXCLUDED_INSTANCES, Set.of("i-1")));
        List<ServiceInstance> routed = healthSupplier.get(new DefaultRequest<>(new RequestDataContext(reqData))).blockFirst();
        assertEquals(1, routed.size());
        assertEquals("i-2", routed.get(0).getInstanceId());

        // 2. ApiKeyResolver 归一化 RESTful 数字/UUID/长 Hex 为 :id 并清洗大括号防止 Redis Cluster HashTag 槽倾斜
        ApiKeyResolver resolver = new ApiKeyResolver();
        MockServerWebExchange restEx = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/users/123456/orders/550e8400-e29b-41d4-a716-446655440000/items/0123456789abcdef")
                        .build());
        restEx.getAttributes().put(GatewayConstants.ATTR_CLIENT_IP, "10.0.0.9");
        String resolvedKey = resolver.resolve(restEx).block();
        assertEquals("/api/users/:id/orders/:id/items/:id_10.0.0.9", resolvedKey);
        assertFalse(ApiKeyResolver.sanitizeRateLimitKey("{evil-hashtag}:/api", 128).contains("{"));

        // 3. AtengRetryGatewayFilterFactory：retries=0 严禁重试；GET 遇 NoRouteToHostException 重试 1 次；POST 严禁重试
        AtengRetryGatewayFilterFactory retryFactory = new AtengRetryGatewayFilterFactory();
        RetryGatewayFilterFactory.RetryConfig zeroCfg = new RetryGatewayFilterFactory.RetryConfig();
        zeroCfg.setRetries(0);
        GatewayFilter zeroRetryFilter = retryFactory.apply(zeroCfg);
        AtomicInteger zeroAttempts = new AtomicInteger();
        RuntimeException zeroErr = assertThrows(RuntimeException.class, () -> zeroRetryFilter.filter(
                MockServerWebExchange.from(MockServerHttpRequest.get("/api/read").build()),
                ex -> {
                    zeroAttempts.incrementAndGet();
                    return Mono.error(new NoRouteToHostException("no route"));
                }).block());
        assertTrue(Exceptions.unwrap(zeroErr) instanceof NoRouteToHostException);
        assertEquals(1, zeroAttempts.get(), "retries=0 时必须执行 0 次重试（总计 1 次尝试）");

        RetryGatewayFilterFactory.RetryConfig oneCfg = new RetryGatewayFilterFactory.RetryConfig();
        oneCfg.setRetries(1);
        GatewayFilter oneRetryFilter = retryFactory.apply(oneCfg);
        AtomicInteger getAttempts = new AtomicInteger();
        oneRetryFilter.filter(MockServerWebExchange.from(MockServerHttpRequest.get("/api/read").build()),
                ex -> Mono.defer(() -> getAttempts.incrementAndGet() == 1
                        ? Mono.error(new NoRouteToHostException("dead host"))
                        : Mono.empty())).block();
        assertEquals(2, getAttempts.get(), "只读 GET 遇 NoRouteToHostException 应重试 1 次成功");

        AtomicInteger postAttempts = new AtomicInteger();
        RuntimeException postErr = assertThrows(RuntimeException.class, () -> oneRetryFilter.filter(
                MockServerWebExchange.from(MockServerHttpRequest.post("/api/write").build()),
                ex -> Mono.defer(() -> {
                    postAttempts.incrementAndGet();
                    return Mono.error(new NoRouteToHostException("dead host"));
                })).block());
        assertTrue(Exceptions.unwrap(postErr) instanceof NoRouteToHostException);
        assertEquals(1, postAttempts.get(), "非幂等写请求 POST 严禁自动重试");
    }

    @Test
    @DisplayName("全局异常处理器防线：环状异常链防死循环、NotFoundException 屏蔽内部服务名、405 Allow 头透传与原生 globalcors 兜底")
    void testGlobalExceptionHandlerCycleNotFoundMaskAllowHeaderAndGlobalCors() throws Exception {
        GlobalCorsProperties globalCors = new GlobalCorsProperties();
        CorsConfiguration corsCfg = new CorsConfiguration();
        corsCfg.setAllowedOrigins(List.of("https://spa.example.com"));
        corsCfg.setAllowCredentials(true);
        globalCors.getCorsConfigurations().put("/api/**", corsCfg);

        @SuppressWarnings("unchecked")
        ObjectProvider<GlobalCorsProperties> corsProvider = mock(ObjectProvider.class);
        when(corsProvider.getIfAvailable()).thenReturn(globalCors);

        GatewayGlobalExceptionHandler handler = new GatewayGlobalExceptionHandler(
                objectMapper, null, null, corsProvider);

        // 1. NotFoundException(with404=false -> 503) 严禁向公网泄露内部服务名
        MockServerWebExchange nfEx = MockServerWebExchange.from(
                MockServerHttpRequest.get("/api/secret/data")
                        .header(HttpHeaders.ORIGIN, "https://spa.example.com")
                        .build());
        handler.handle(nfEx, NotFoundException.create(false, "Unable to find instance for internal-billing-secret-svc")).block();
        assertEquals(HttpStatus.SERVICE_UNAVAILABLE, nfEx.getResponse().getStatusCode());
        assertEquals("https://spa.example.com",
                nfEx.getResponse().getHeaders().getFirst(HttpHeaders.ACCESS_CONTROL_ALLOW_ORIGIN));
        assertEquals("true",
                nfEx.getResponse().getHeaders().getFirst(HttpHeaders.ACCESS_CONTROL_ALLOW_CREDENTIALS));
        String nfBody = nfEx.getResponse().getBodyAsString().block();
        assertFalse(nfBody.contains("internal-billing-secret-svc"), "503 错误体严禁泄露内部微服务名");

        // 2. 405 MethodNotAllowedException 透传 Allow 响应头
        MockServerWebExchange mnaEx = MockServerWebExchange.from(MockServerHttpRequest.delete("/api/secret/data").build());
        handler.handle(mnaEx, new MethodNotAllowedException(HttpMethod.DELETE, List.of(HttpMethod.GET, HttpMethod.POST))).block();
        assertEquals(HttpStatus.METHOD_NOT_ALLOWED, mnaEx.getResponse().getStatusCode());
        String allowHeader = mnaEx.getResponse().getHeaders().getFirst(HttpHeaders.ALLOW);
        assertNotNull(allowHeader);
        assertTrue(allowHeader.contains("GET") && allowHeader.contains("POST"));

        // 3. 环状异常链（A -> B -> A）绝不陷入死循环，快速转译 500
        RuntimeException a = new RuntimeException("cycle-a");
        RuntimeException b = new RuntimeException("cycle-b", a);
        a.initCause(b);
        MockServerWebExchange cycleEx = MockServerWebExchange.from(MockServerHttpRequest.get("/api/cycle").build());
        handler.handle(cycleEx, a).block();
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, cycleEx.getResponse().getStatusCode());
        JsonNode cycleJson = objectMapper.readTree(cycleEx.getResponse().getBodyAsString().block());
        assertEquals(500, cycleJson.get("code").asInt());
    }

    private static GatewaySignKeyProvider fixedSignAppProvider(GatewaySignApp app) {
        return new GatewaySignKeyProvider() {
            @Override
            public Mono<String> getSecretKey(String appId) {
                return Mono.justOrEmpty(app.getVerifyKey());
            }

            @Override
            public Mono<String> getPublicKey(String appId) {
                return Mono.justOrEmpty(app.getVerifyKey());
            }

            @Override
            public Mono<String> getPrivateKey(String appId) {
                return Mono.justOrEmpty(app.getSignKey());
            }

            @Override
            public Mono<GatewaySignApp> getApp(String appId, GatewaySignAlgorithm algorithm) {
                return Mono.just(app);
            }
        };
    }
}
