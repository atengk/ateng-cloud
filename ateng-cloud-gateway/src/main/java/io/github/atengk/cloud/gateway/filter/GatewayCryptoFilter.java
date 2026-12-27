package io.github.atengk.cloud.gateway.filter;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.atengk.boot.core.code.CommonResultCode;
import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import io.github.atengk.cloud.gateway.crypto.cipher.RsaAesGcmGatewayCipher;
import io.github.atengk.cloud.gateway.crypto.cipher.Sm2Sm4GcmGatewayCipher;
import io.github.atengk.cloud.gateway.crypto.enums.GatewayCryptoAadMode;
import io.github.atengk.cloud.gateway.crypto.enums.GatewayCryptoAlgorithm;
import io.github.atengk.cloud.gateway.crypto.enums.GatewayCryptoResponseKeyMode;
import io.github.atengk.cloud.gateway.crypto.model.GatewayCipherResult;
import io.github.atengk.cloud.gateway.crypto.model.GatewayCryptoContext;
import io.github.atengk.cloud.gateway.crypto.model.GatewayEncryptedPayload;
import io.github.atengk.cloud.gateway.metrics.GatewayMetricsManager;
import io.github.atengk.cloud.gateway.properties.AtengGatewayCryptoProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewayCryptoProperties.CryptoAppProperties;
import io.github.atengk.cloud.gateway.spi.GatewayApiCipher;
import io.github.atengk.cloud.gateway.spi.GatewayCryptoKeyProvider;
import io.github.atengk.cloud.gateway.support.GatewayWsTicketSupport;
import io.github.atengk.cloud.gateway.util.GatewayMediaTypeUtils;
import io.github.atengk.cloud.gateway.util.GatewayPathNormalizer;
import io.github.atengk.cloud.gateway.util.GatewayResponseUtils;
import org.reactivestreams.Publisher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.core.Ordered;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferLimitException;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.MediaType;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.http.server.reactive.ServerHttpRequestDecorator;
import org.springframework.http.server.reactive.ServerHttpResponse;
import org.springframework.http.server.reactive.ServerHttpResponseDecorator;
import org.springframework.lang.Nullable;
import org.springframework.util.AntPathMatcher;
import org.springframework.util.ClassUtils;
import org.springframework.util.PathMatcher;
import org.springframework.util.StringUtils;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.NonBlocking;
import reactor.core.scheduler.Schedulers;

import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * 边缘 API 响应式混合加解密防窃听全局过滤器
 *
 * <p>核心加固治理语义：
 * <ol>
 *     <li><b>Encrypt-then-Sign 秩序与缓冲协同</b>：固定 {@code ORDER_CRYPTO = -95}，在出站响应加密激活时标记
 *     {@link GatewayConstants#ATTR_CRYPTO_RESPONSE_ACTIVE} 联动外层签名缓冲扩容，并强制上游请求
 *     {@code Accept-Encoding: identity} 与剥离 {@code ETag} 防止 Gzip 二次损坏与缓存错配；</li>
 *     <li><b>响应侧真实媒体类型 Fail-Closed 守卫</b>：彻底封堵攻击者伪造 {@code Accept: text/event-stream} 绕过
 *     {@code REQUEST_SESSION_KEY} 强制加密窃取 JSON 敏感响应的漏洞，同时保证真实 SSE / 二进制流零缓冲直通；</li>
 *     <li><b>三级 AAD 与 HKDF 方向密钥隔离</b>：完整支持 {@code NONE / STANDARD / STRICT}（定长前缀绑定方向+Method+URI+appId+keyId+algorithm）
 *     及 {@code REQUEST_SESSION_KEY} 模式下的 HKDF 请求/响应方向子密钥派生与响应 IV 碰撞重抽；</li>
 *     <li><b>算法防降级与异步卸载</b>：默认禁止客户端通过 {@code X-Encrypt-Alg} 覆盖服务端套件，支持将非对称与国密重算卸载至
 *     {@code boundedElastic} 保护 Netty EventLoop，使用密钥安全拷贝防并发取消竞态擦除并即时清零明文缓冲。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-11-27
 */
public class GatewayCryptoFilter implements GlobalFilter, Ordered {

    private static final Logger log = LoggerFactory.getLogger(GatewayCryptoFilter.class);

    /**
     * 默认单个加解密请求/响应体内存容量上限（2MB 防堆外 OOM）
     */
    public static final long MAX_BODY_SIZE = 2 * 1024 * 1024L;

    private static final int MAX_IV_RETRY_ATTEMPTS = 3;

    @Nullable
    private static final Class<?> NETTY_FAST_THREAD_LOCAL_CLASS = resolveNettyFastThreadLocalClass();

    private final AtengGatewayCryptoProperties properties;
    private final GatewayCryptoKeyProvider keyProvider;
    private final List<GatewayApiCipher> ciphers;
    private final ObjectMapper objectMapper;
    @Nullable
    private final GatewayMetricsManager metricsManager;
    private final PathMatcher pathMatcher = new AntPathMatcher();

    public GatewayCryptoFilter(AtengGatewayCryptoProperties properties,
                               GatewayCryptoKeyProvider keyProvider,
                               ObjectMapper objectMapper) {
        this(properties, keyProvider, defaultBuiltInCiphers(), objectMapper, null);
    }

    public GatewayCryptoFilter(AtengGatewayCryptoProperties properties,
                               GatewayCryptoKeyProvider keyProvider,
                               List<GatewayApiCipher> ciphers,
                               ObjectMapper objectMapper) {
        this(properties, keyProvider, ciphers, objectMapper, null);
    }

    public GatewayCryptoFilter(AtengGatewayCryptoProperties properties,
                               GatewayCryptoKeyProvider keyProvider,
                               List<GatewayApiCipher> ciphers,
                               ObjectMapper objectMapper,
                               @Nullable GatewayMetricsManager metricsManager) {
        this.properties = properties;
        this.keyProvider = keyProvider;
        this.ciphers = (ciphers != null && !ciphers.isEmpty()) ? List.copyOf(ciphers) : defaultBuiltInCiphers();
        this.objectMapper = objectMapper != null ? objectMapper : new ObjectMapper();
        this.metricsManager = metricsManager;
    }

    private static List<GatewayApiCipher> defaultBuiltInCiphers() {
        return List.of(
                new RsaAesGcmGatewayCipher(),
                new Sm2Sm4GcmGatewayCipher()
        );
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, GatewayFilterChain chain) {
        if (properties == null || !properties.isEnabled()) {
            return chain.filter(exchange);
        }

        if (HttpMethod.OPTIONS.equals(exchange.getRequest().getMethod())
                || GatewayWsTicketSupport.isWebSocketUpgradeRequest(exchange)) {
            return chain.filter(exchange);
        }

        String path = GatewayPathNormalizer.resolveNormalizedPath(exchange);
        if (matchesAny(path, properties.getExcludePaths())) {
            return chain.filter(exchange);
        }

        boolean needDecrypt = resolveDirectionEnabled(
                path,
                properties.isDecryptEnabled(),
                properties.getDecryptIncludePaths(),
                properties.getEncryptIncludePaths());
        boolean needEncrypt = resolveDirectionEnabled(
                path,
                properties.isEncryptEnabled(),
                properties.getEncryptIncludePaths(),
                properties.getDecryptIncludePaths());

        if (!needDecrypt && !needEncrypt) {
            return chain.filter(exchange);
        }

        HttpHeaders reqHeaders = exchange.getRequest().getHeaders();
        if (needDecrypt && GatewayMediaTypeUtils.isBinaryOrStreamingContentType(reqHeaders.getContentType())) {
            needDecrypt = false;
        }
        if (!needDecrypt && !needEncrypt) {
            return chain.filter(exchange);
        }

        CryptoHeaderNames headerNames = CryptoHeaderNames.from(properties);
        GatewayCryptoAlgorithm defaultAlg = properties.getAlgorithm() != null
                ? properties.getAlgorithm()
                : GatewayCryptoAlgorithm.RSA_AES_GCM;
        String rawAlg = reqHeaders.getFirst(headerNames.encryptAlg());
        GatewayCryptoAlgorithm algorithm = resolveAlgorithm(rawAlg, defaultAlg);
        if (algorithm == null) {
            log.warn("[GatewayCrypto] 拦截未知或不支持的加密算法标头: path={}", sanitizeForLog(path));
            recordCryptoFailed("invalid_algorithm", 400);
            return writeJsonError(exchange, HttpStatus.BAD_REQUEST, CommonResultCode.BAD_REQUEST.getCode(),
                    "不支持的加密算法套件");
        }
        if (StringUtils.hasText(rawAlg)
                && !properties.isAllowClientAlgorithmOverride()
                && algorithm != defaultAlg) {
            log.warn("[GatewayCrypto] 拦截客户端算法覆盖尝试: path={}, requested={}, configured={}",
                    sanitizeForLog(path), algorithm, defaultAlg);
            recordCryptoFailed("algorithm_override_denied", 400);
            return writeJsonError(exchange, HttpStatus.BAD_REQUEST, CommonResultCode.BAD_REQUEST.getCode(),
                    "不允许客户端覆盖服务端配置的加密算法套件");
        }

        GatewayApiCipher cipher = findCipher(algorithm);
        if (cipher == null) {
            recordCryptoFailed("missing_cipher", 500);
            return writeJsonError(exchange, HttpStatus.INTERNAL_SERVER_ERROR,
                    CommonResultCode.INTERNAL_SERVER_ERROR.getCode(),
                    "未装配支持指定加解密算法的引擎: " + algorithm);
        }

        String rawAppId = reqHeaders.getFirst(headerNames.appId());
        String appId = StringUtils.hasText(rawAppId)
                ? rawAppId.trim()
                : (StringUtils.hasText(properties.getAppId()) ? properties.getAppId().trim() : "default");
        // 保留原始客户端 X-Key-Id（可为 null），向 KeyProvider 传原始值以便精准区分客户端未知版本(400)与服务端激活版本失配(500)
        String requestKeyId = trimToNull(reqHeaders.getFirst(headerNames.keyId()));
        String defaultKeyId = resolveDefaultActiveKeyId(appId);
        String effectiveKeyId = requestKeyId != null ? requestKeyId : defaultKeyId;

        GatewayCryptoResponseKeyMode responseKeyMode = properties.getResponseKeyMode() != null
                ? properties.getResponseKeyMode()
                : GatewayCryptoResponseKeyMode.CLIENT_PUBLIC_KEY;
        GatewayCryptoAadMode aadMode = properties.resolveEffectiveAadMode();
        HttpMethod httpMethod = exchange.getRequest().getMethod();
        String methodName = httpMethod != null ? httpMethod.name() : "GET";

        GatewayCryptoContext ctx = new GatewayCryptoContext(
                appId, effectiveKeyId, algorithm, responseKeyMode,
                aadMode, methodName, path, properties.isHkdfDirectionKeyEnabled());

        boolean inboundBodyNeeded = needDecrypt && supportsRequestBody(httpMethod, reqHeaders);
        if (inboundBodyNeeded) {
            long contentLength = reqHeaders.getContentLength();
            long maxBodySize = resolveMaxBodySize();
            if (contentLength > maxBodySize) {
                log.warn("[GatewayCrypto] 入站加密请求体超出最大容量限制: contentLength={} > maxBodySize={}",
                        contentLength, maxBodySize);
                recordCryptoFailed("payload_too_large", 413);
                return writePayloadTooLarge(exchange);
            }
        }

        AtomicReference<byte[]> sessionKeyHolder = new AtomicReference<>();
        AtomicReference<String> requestIvHolder = new AtomicReference<>();
        boolean finalNeedEncrypt = needEncrypt;

        Mono<ServerWebExchange> preparedExchangeMono;
        if (!inboundBodyNeeded) {
            preparedExchangeMono = prepareBodylessExchange(
                    exchange, ctx, requestKeyId, cipher, headerNames, finalNeedEncrypt, sessionKeyHolder, requestIvHolder);
        } else {
            preparedExchangeMono = readRequestBodyBytes(exchange.getRequest())
                    .flatMap(rawBytes -> {
                        if (rawBytes.length == 0) {
                            ServerWebExchange emptyBodyExchange = buildMutatedRequestExchange(
                                    exchange, new byte[0], false, finalNeedEncrypt, headerNames);
                            return prepareBodylessExchange(
                                    emptyBodyExchange, ctx, requestKeyId, cipher, headerNames,
                                    finalNeedEncrypt, sessionKeyHolder, requestIvHolder);
                        }
                        return prepareBodyExchange(
                                exchange, ctx, requestKeyId, cipher, headerNames, rawBytes,
                                finalNeedEncrypt, sessionKeyHolder, requestIvHolder);
                    });
        }

        return preparedExchangeMono
                .onErrorResume(DataBufferLimitException.class, ex -> {
                    log.warn("[GatewayCrypto] 入站请求体流超出最大允许限制: {}", ex.getMessage());
                    recordCryptoFailed("payload_too_large", 413);
                    return writePayloadTooLarge(exchange).then(Mono.empty());
                })
                .onErrorResume(BusinessException.class, ex -> writeBusinessException(exchange, ex).then(Mono.empty()))
                .flatMap(chain::filter)
                .doFinally(signalType -> wipeHolder(sessionKeyHolder));
    }

    private Mono<ServerWebExchange> prepareBodylessExchange(ServerWebExchange exchange,
                                                            GatewayCryptoContext ctx,
                                                            @Nullable String requestKeyId,
                                                            GatewayApiCipher cipher,
                                                            CryptoHeaderNames headerNames,
                                                            boolean needEncrypt,
                                                            AtomicReference<byte[]> sessionKeyHolder,
                                                            AtomicReference<String> requestIvHolder) {
        if (!needEncrypt || ctx.responseKeyMode() != GatewayCryptoResponseKeyMode.REQUEST_SESSION_KEY) {
            ServerWebExchange forwardExchange = mutateRequestForForwarding(exchange, headerNames, needEncrypt);
            return Mono.just(wrapResponseIfNeeded(
                    forwardExchange, exchange, ctx, requestKeyId, cipher, headerNames,
                    needEncrypt, sessionKeyHolder, requestIvHolder));
        }

        String encKey = trimToNull(exchange.getRequest().getHeaders().getFirst(headerNames.encryptKey()));
        if (encKey == null) {
            if (properties.isRequired()) {
                // 当客户端声明流式/二进制 Accept 时，不直接放弃响应守卫，改为挂载响应侧真实 Content-Type Fail-Closed 守卫：
                // 下游真实返回 SSE/二进制流时放行，若返回敏感 JSON 则严格拒止 400 彻底堵死 Accept 伪造明文泄露漏洞
                if (isExplicitStreamingAccept(exchange.getRequest().getHeaders())) {
                    ServerWebExchange forwardExchange = mutateRequestForForwarding(exchange, headerNames, false);
                    return Mono.just(wrapStreamingOnlyGuard(forwardExchange, exchange, headerNames));
                }
                return Mono.error(new BusinessException(
                        CommonResultCode.BAD_REQUEST,
                        "REQUEST_SESSION_KEY 模式下缺少会话密钥信封标头 (" + headerNames.encryptKey() + ")"));
            }
            return Mono.just(mutateRequestForForwarding(exchange, headerNames, false));
        }

        if (keyProvider == null) {
            return Mono.error(new BusinessException(
                    CommonResultCode.INTERNAL_SERVER_ERROR,
                    "未配置网关加解密密钥提供者"));
        }

        return keyProvider.getDecryptPrivateKey(ctx.appId(), requestKeyId, ctx.algorithm())
                .switchIfEmpty(Mono.error(new BusinessException(
                        CommonResultCode.INTERNAL_SERVER_ERROR,
                        "未获取到服务端解密私钥")))
                .flatMap(serverPrivateKey -> runCryptoCpuTask(() -> cipher.unwrapSessionKey(encKey, serverPrivateKey)))
                .map(sessionKey -> {
                    sessionKeyHolder.set(sessionKey);
                    ServerWebExchange forwardExchange = mutateRequestForForwarding(exchange, headerNames, true);
                    return wrapResponseIfNeeded(
                            forwardExchange, exchange, ctx, requestKeyId, cipher, headerNames,
                            true, sessionKeyHolder, requestIvHolder);
                });
    }

    private Mono<ServerWebExchange> prepareBodyExchange(ServerWebExchange exchange,
                                                        GatewayCryptoContext ctx,
                                                        @Nullable String requestKeyId,
                                                        GatewayApiCipher cipher,
                                                        CryptoHeaderNames headerNames,
                                                        byte[] rawBytes,
                                                        boolean needEncrypt,
                                                        AtomicReference<byte[]> sessionKeyHolder,
                                                        AtomicReference<String> requestIvHolder) {
        HttpHeaders reqHeaders = exchange.getRequest().getHeaders();
        String encKey = trimToNull(reqHeaders.getFirst(headerNames.encryptKey()));
        String encIv = trimToNull(reqHeaders.getFirst(headerNames.encryptIv()));

        if (encKey == null || encIv == null) {
            // required=false 双模灰度场景下，若客户端仅携带半套加密头（有 key 无 iv 或反之），必须 Fail-Fast 返回 400
            if (properties.isRequired() || encKey != null || encIv != null) {
                return Mono.error(new BusinessException(
                        CommonResultCode.BAD_REQUEST,
                        "缺少请求加密信封标头 (" + headerNames.encryptKey() + "/" + headerNames.encryptIv() + ")"));
            }
            // 非强制模式下放行未加密明文，并跳过出站加密防止明文客户端无法解包
            ServerWebExchange passthroughExchange = buildMutatedRequestExchange(
                    exchange, rawBytes, false, false, headerNames);
            return Mono.just(passthroughExchange);
        }

        byte[] cipherBytes = parseEncryptedPayloadBytes(rawBytes);
        if (keyProvider == null) {
            return Mono.error(new BusinessException(
                    CommonResultCode.INTERNAL_SERVER_ERROR,
                    "未配置网关加解密密钥提供者"));
        }

        requestIvHolder.set(encIv);
        return keyProvider.getDecryptPrivateKey(ctx.appId(), requestKeyId, ctx.algorithm())
                .switchIfEmpty(Mono.error(new BusinessException(
                        CommonResultCode.INTERNAL_SERVER_ERROR,
                        "未获取到服务端解密私钥")))
                .flatMap(serverPrivateKey -> runCryptoCpuTask(() -> {
                    byte[] sessionKey = cipher.unwrapSessionKey(encKey, serverPrivateKey);
                    boolean keepSessionKey = needEncrypt
                            && ctx.responseKeyMode() == GatewayCryptoResponseKeyMode.REQUEST_SESSION_KEY;
                    boolean useHkdf = keepSessionKey && ctx.hkdfDirectionKeyEnabled();
                    byte[] decryptKey = null;
                    try {
                        decryptKey = useHkdf ? ctx.deriveDirectionalKey(sessionKey, false) : sessionKey;
                        byte[] plainBytes = cipher.decryptWithSessionKey(
                                cipherBytes, decryptKey, encIv, ctx.buildRequestAadBytes());
                        if (keepSessionKey) {
                            sessionKeyHolder.set(sessionKey);
                        } else {
                            wipeBytes(sessionKey);
                        }
                        return plainBytes;
                    } catch (Throwable ex) {
                        wipeBytes(sessionKey);
                        throw ex;
                    } finally {
                        if (useHkdf) {
                            wipeBytes(decryptKey);
                        }
                    }
                }))
                .map(plainBytes -> {
                    ServerWebExchange decryptedExchange = buildMutatedRequestExchange(
                            exchange, plainBytes, properties.isStripCryptoHeaders(), needEncrypt, headerNames);
                    return wrapResponseIfNeeded(
                            decryptedExchange, exchange, ctx, requestKeyId, cipher, headerNames,
                            needEncrypt, sessionKeyHolder, requestIvHolder);
                });
    }

    /**
     * 当无体请求缺失 {@code X-Encrypt-Key} 但声明了流式/二进制 {@code Accept} 时挂载的响应侧真实媒体类型 Fail-Closed 守卫
     */
    private ServerWebExchange wrapStreamingOnlyGuard(ServerWebExchange forwardExchange,
                                                     ServerWebExchange originalExchange,
                                                     CryptoHeaderNames headerNames) {
        HttpMethod requestMethod = originalExchange.getRequest().getMethod();
        ServerHttpResponse downstreamResponse = forwardExchange.getResponse();

        ServerHttpResponseDecorator guardDecorator = new ServerHttpResponseDecorator(downstreamResponse) {
            @Override
            public Mono<Void> setComplete() {
                if (shouldSkipResponseEncrypt(requestMethod, getStatusCode(), getHeaders())
                        || !properties.isEncryptEmptyResponse()) {
                    return super.setComplete();
                }
                return rejectSpoofedStreamingAccept();
            }

            @Override
            public Mono<Void> writeWith(Publisher<? extends DataBuffer> body) {
                if (shouldSkipResponseEncrypt(requestMethod, getStatusCode(), getHeaders())) {
                    return super.writeWith(body);
                }
                // 真实下游返回的是应加密文本/JSON 响应而非流式/二进制，立即释放下游缓冲并 400 拦截
                Mono<Void> drainAndRelease = body != null
                        ? Flux.from(body).doOnNext(DataBufferUtils::release).then()
                        : Mono.empty();
                return drainAndRelease.then(Mono.defer(this::rejectSpoofedStreamingAccept));
            }

            @Override
            public Mono<Void> writeAndFlushWith(Publisher<? extends Publisher<? extends DataBuffer>> body) {
                if (shouldSkipResponseEncrypt(requestMethod, getStatusCode(), getHeaders())) {
                    return super.writeAndFlushWith(body);
                }
                Mono<Void> drainAndRelease = body != null
                        ? Flux.from(body).flatMapSequential(Flux::from).doOnNext(DataBufferUtils::release).then()
                        : Mono.empty();
                return drainAndRelease.then(Mono.defer(this::rejectSpoofedStreamingAccept));
            }

            private Mono<Void> rejectSpoofedStreamingAccept() {
                log.warn("[GatewayCrypto] 拦截伪造流式 Accept 绕过强制响应加密尝试: path={}, contentType={}",
                        sanitizeForLog(GatewayPathNormalizer.resolveNormalizedPath(originalExchange)),
                        getHeaders().getContentType());
                recordCryptoFailed("streaming_accept_bypass_blocked", 400);
                clearCryptoResponseHeaders(getHeaders(), headerNames);
                return writeJsonError(originalExchange, HttpStatus.BAD_REQUEST, CommonResultCode.BAD_REQUEST.getCode(),
                        "REQUEST_SESSION_KEY 模式下缺少会话密钥信封标头 (" + headerNames.encryptKey() + ")");
            }
        };
        return forwardExchange.mutate().response(guardDecorator).build();
    }

    private ServerWebExchange wrapResponseIfNeeded(ServerWebExchange forwardExchange,
                                                   ServerWebExchange originalExchange,
                                                   GatewayCryptoContext ctx,
                                                   @Nullable String requestKeyId,
                                                   GatewayApiCipher cipher,
                                                   CryptoHeaderNames headerNames,
                                                   boolean needEncrypt,
                                                   AtomicReference<byte[]> sessionKeyHolder,
                                                   AtomicReference<String> requestIvHolder) {
        if (!needEncrypt) {
            return forwardExchange;
        }
        if (ctx.responseKeyMode() == GatewayCryptoResponseKeyMode.REQUEST_SESSION_KEY && sessionKeyHolder.get() == null) {
            return forwardExchange;
        }

        // 标记响应加密激活，供外层 GatewaySignGuardFilter 按 Base64 膨胀系数自动扩容回签缓冲上限
        originalExchange.getAttributes().put(GatewayConstants.ATTR_CRYPTO_RESPONSE_ACTIVE, Boolean.TRUE);
        forwardExchange.getAttributes().put(GatewayConstants.ATTR_CRYPTO_RESPONSE_ACTIVE, Boolean.TRUE);

        int maxBodyBytes = resolveMaxBodyBytes();
        AtomicBoolean encryptedOnce = new AtomicBoolean(false);
        HttpMethod requestMethod = originalExchange.getRequest().getMethod();
        ServerHttpResponse downstreamResponse = forwardExchange.getResponse();

        ServerHttpResponseDecorator decoratedResponse = new ServerHttpResponseDecorator(downstreamResponse) {
            @Override
            public Mono<Void> setComplete() {
                if (shouldSkipResponseEncrypt(requestMethod, getStatusCode(), getHeaders())
                        || !properties.isEncryptEmptyResponse()
                        || !encryptedOnce.compareAndSet(false, true)) {
                    return super.setComplete();
                }
                return encryptAndWriteResponse(new byte[0]);
            }

            @Override
            public Mono<Void> writeWith(Publisher<? extends DataBuffer> body) {
                if (shouldSkipResponseEncrypt(requestMethod, getStatusCode(), getHeaders())
                        || !encryptedOnce.compareAndSet(false, true)) {
                    return super.writeWith(body);
                }
                Flux<? extends DataBuffer> bodyFlux = body != null ? Flux.from(body) : Flux.empty();
                return DataBufferUtils.join(bodyFlux, maxBodyBytes)
                        .doOnDiscard(DataBuffer.class, DataBufferUtils::release)
                        .map(joinedBuffer -> {
                            try {
                                byte[] bytes = new byte[joinedBuffer.readableByteCount()];
                                joinedBuffer.read(bytes);
                                return bytes;
                            } finally {
                                DataBufferUtils.release(joinedBuffer);
                            }
                        })
                        .defaultIfEmpty(new byte[0])
                        .flatMap(bytes -> {
                            if (bytes.length == 0 && !properties.isEncryptEmptyResponse()) {
                                getHeaders().setContentLength(0);
                                getHeaders().remove(HttpHeaders.TRANSFER_ENCODING);
                                return getDelegate().setComplete();
                            }
                            return encryptAndWriteResponse(bytes);
                        })
                        .onErrorResume(DataBufferLimitException.class, ex -> {
                            log.warn("[GatewayCrypto] 出站响应体超出加密最大允许限制 ({} 字节)", maxBodyBytes);
                            recordCryptoFailed("response_payload_too_large", 413);
                            clearCryptoResponseHeaders(getHeaders(), headerNames);
                            return writePayloadTooLarge(originalExchange);
                        })
                        .onErrorResume(BusinessException.class, ex -> {
                            clearCryptoResponseHeaders(getHeaders(), headerNames);
                            return writeBusinessException(originalExchange, ex);
                        });
            }

            @Override
            public Mono<Void> writeAndFlushWith(Publisher<? extends Publisher<? extends DataBuffer>> body) {
                if (shouldSkipResponseEncrypt(requestMethod, getStatusCode(), getHeaders())
                        || encryptedOnce.get()) {
                    return super.writeAndFlushWith(body);
                }
                Flux<? extends DataBuffer> flattened = body != null
                        ? Flux.from(body).flatMapSequential(Flux::from)
                        : Flux.empty();
                return writeWith(flattened);
            }

            private Mono<Void> encryptAndWriteResponse(byte[] plainBytes) {
                return computeResponseCipher(plainBytes, ctx, requestKeyId, cipher, sessionKeyHolder, requestIvHolder)
                        .doFinally(sig -> wipeBytes(plainBytes))
                        .flatMap(cipherResult -> {
                            byte[] envelopeBytes = serializeEncryptedPayload(cipherResult.cipherBytes());
                            HttpHeaders headers = getHeaders();
                            headers.remove(HttpHeaders.TRANSFER_ENCODING);
                            headers.remove(HttpHeaders.CONTENT_ENCODING);
                            headers.remove(HttpHeaders.ETAG);
                            headers.setContentType(MediaType.APPLICATION_JSON);
                            headers.setContentLength(envelopeBytes.length);

                            if (ctx.responseKeyMode() == GatewayCryptoResponseKeyMode.REQUEST_SESSION_KEY) {
                                headers.remove(headerNames.encryptKey());
                            } else if (StringUtils.hasText(cipherResult.encryptedKey())) {
                                headers.set(headerNames.encryptKey(), cipherResult.encryptedKey());
                            }
                            headers.set(headerNames.encryptIv(), cipherResult.iv());
                            headers.set(headerNames.keyId(), ctx.keyId());
                            headers.set(headerNames.encryptAlg(), ctx.algorithm().name());

                            DataBuffer outBuffer = getDelegate().bufferFactory().wrap(envelopeBytes);
                            return getDelegate().writeWith(Mono.just(outBuffer));
                        })
                        .onErrorResume(BusinessException.class, ex -> {
                            clearCryptoResponseHeaders(getHeaders(), headerNames);
                            return writeBusinessException(originalExchange, ex);
                        });
            }
        };

        return forwardExchange.mutate().response(decoratedResponse).build();
    }

    private Mono<GatewayCipherResult> computeResponseCipher(byte[] plainBytes,
                                                            GatewayCryptoContext ctx,
                                                            @Nullable String requestKeyId,
                                                            GatewayApiCipher cipher,
                                                            AtomicReference<byte[]> sessionKeyHolder,
                                                            AtomicReference<String> requestIvHolder) {
        byte[] aad = ctx.buildResponseAadBytes();
        if (ctx.responseKeyMode() == GatewayCryptoResponseKeyMode.REQUEST_SESSION_KEY) {
            byte[] rawSessionKey = sessionKeyHolder.get();
            if (rawSessionKey == null) {
                return Mono.error(new BusinessException(
                        CommonResultCode.BAD_REQUEST,
                        "REQUEST_SESSION_KEY 模式下不存在有效请求会话密钥"));
            }
            // 拷贝局部密钥快照防止异步执行期间外层 doFinally 取消竞态提前将原数组清零
            byte[] keySnapshot = Arrays.copyOf(rawSessionKey, rawSessionKey.length);
            String requestIv = requestIvHolder.get();
            return runCryptoCpuTask(() -> {
                byte[] encryptKey = null;
                try {
                    encryptKey = ctx.hkdfDirectionKeyEnabled()
                            ? ctx.deriveDirectionalKey(keySnapshot, true)
                            : keySnapshot;
                    return encryptWithDistinctSessionIv(cipher, plainBytes, encryptKey, aad, requestIv);
                } finally {
                    if (ctx.hkdfDirectionKeyEnabled()) {
                        wipeBytes(encryptKey);
                    }
                    wipeBytes(keySnapshot);
                }
            });
        }

        if (keyProvider == null) {
            return Mono.error(new BusinessException(
                    CommonResultCode.INTERNAL_SERVER_ERROR,
                    "未配置网关加解密密钥提供者"));
        }
        return keyProvider.getEncryptPublicKey(ctx.appId(), requestKeyId, ctx.algorithm())
                .switchIfEmpty(Mono.error(new BusinessException(
                        CommonResultCode.INTERNAL_SERVER_ERROR,
                        "未获取到用于加密响应的客户端公钥")))
                .flatMap(clientPublicKey -> runCryptoCpuTask(() -> cipher.encrypt(plainBytes, clientPublicKey, aad)));
    }

    private static GatewayCipherResult encryptWithDistinctSessionIv(GatewayApiCipher cipher,
                                                                    byte[] plainBytes,
                                                                    byte[] encryptKey,
                                                                    @Nullable byte[] aad,
                                                                    @Nullable String requestIv) {
        GatewayCipherResult lastResult = null;
        for (int attempt = 0; attempt < MAX_IV_RETRY_ATTEMPTS; attempt++) {
            lastResult = cipher.encryptWithSessionKey(plainBytes, encryptKey, aad);
            if (!StringUtils.hasText(requestIv) || !requestIv.equals(lastResult.iv())) {
                return lastResult;
            }
        }
        throw new BusinessException(
                CommonResultCode.INTERNAL_SERVER_ERROR,
                "响应加密随机向量生成与请求向量冲突，已中止加密防重用");
    }

    private <T> Mono<T> runCryptoCpuTask(Callable<T> task) {
        if (!properties.isAsyncCryptoEnabled()) {
            return Mono.fromCallable(task);
        }
        return Mono.defer(() -> {
            Mono<T> mono = Mono.fromCallable(task);
            if (isEventLoopOrNonBlockingThread()) {
                mono = mono.subscribeOn(Schedulers.boundedElastic());
            }
            return mono;
        });
    }

    private static boolean isEventLoopOrNonBlockingThread() {
        Thread current = Thread.currentThread();
        if (current instanceof NonBlocking || Schedulers.isInNonBlockingThread()) {
            return true;
        }
        return NETTY_FAST_THREAD_LOCAL_CLASS != null && NETTY_FAST_THREAD_LOCAL_CLASS.isInstance(current);
    }

    @Nullable
    private static Class<?> resolveNettyFastThreadLocalClass() {
        try {
            return ClassUtils.forName("io.netty.util.concurrent.FastThreadLocalThread",
                    GatewayCryptoFilter.class.getClassLoader());
        } catch (Throwable ignored) {
            return null;
        }
    }

    private String resolveDefaultActiveKeyId(String appId) {
        if (properties.getApps() != null) {
            CryptoAppProperties appProps = properties.getApps().get(appId);
            if (appProps != null && StringUtils.hasText(appProps.getActiveKeyId())) {
                return appProps.getActiveKeyId().trim();
            }
        }
        return StringUtils.hasText(properties.getActiveKeyId())
                ? properties.getActiveKeyId().trim()
                : "v1";
    }

    private byte[] parseEncryptedPayloadBytes(byte[] rawBytes) {
        GatewayEncryptedPayload payload;
        try {
            payload = objectMapper.readValue(rawBytes, GatewayEncryptedPayload.class);
        } catch (Exception ex) {
            throw new BusinessException(
                    CommonResultCode.BAD_REQUEST,
                    "请求密文 JSON 信封解析失败，预期结构 {\"cipherText\":\"...\"}",
                    ex);
        }
        if (payload == null || !StringUtils.hasText(payload.getCipherText())) {
            throw new BusinessException(CommonResultCode.BAD_REQUEST, "请求加密载荷缺少 cipherText 字段");
        }
        try {
            byte[] decoded = Base64.getDecoder().decode(payload.getCipherText().trim());
            if (decoded.length == 0) {
                throw new BusinessException(CommonResultCode.BAD_REQUEST, "请求加密载荷 cipherText 内容为空");
            }
            return decoded;
        } catch (IllegalArgumentException ex) {
            throw new BusinessException(CommonResultCode.BAD_REQUEST, "请求 cipherText Base64 格式非法", ex);
        }
    }

    private byte[] serializeEncryptedPayload(byte[] cipherBytes) {
        GatewayEncryptedPayload envelope = new GatewayEncryptedPayload(
                Base64.getEncoder().encodeToString(cipherBytes));
        try {
            return objectMapper.writeValueAsBytes(envelope);
        } catch (Exception ex) {
            throw new BusinessException(
                    CommonResultCode.INTERNAL_SERVER_ERROR,
                    "序列化出站密文 JSON 信封失败",
                    ex);
        }
    }

    private Mono<byte[]> readRequestBodyBytes(ServerHttpRequest request) {
        int maxBodyBytes = resolveMaxBodyBytes();
        return DataBufferUtils.join(request.getBody(), maxBodyBytes)
                .doOnDiscard(DataBuffer.class, DataBufferUtils::release)
                .map(joined -> {
                    try {
                        byte[] bytes = new byte[joined.readableByteCount()];
                        joined.read(bytes);
                        return bytes;
                    } finally {
                        DataBufferUtils.release(joined);
                    }
                })
                .defaultIfEmpty(new byte[0]);
    }

    private ServerWebExchange mutateRequestForForwarding(ServerWebExchange exchange,
                                                         CryptoHeaderNames headerNames,
                                                         boolean forceIdentityEncoding) {
        HttpHeaders existing = exchange.getRequest().getHeaders();
        boolean needStrip = properties.isStripCryptoHeaders() && (existing.containsKey(headerNames.encryptKey())
                || existing.containsKey(headerNames.encryptIv())
                || existing.containsKey(headerNames.keyId())
                || existing.containsKey(headerNames.encryptAlg()));
        if (!needStrip && !forceIdentityEncoding) {
            return exchange;
        }
        ServerHttpRequest mutatedRequest = exchange.getRequest().mutate()
                .headers(headers -> {
                    if (needStrip) {
                        stripCryptoHeaders(headers, headerNames);
                    }
                    if (forceIdentityEncoding) {
                        headers.set(HttpHeaders.ACCEPT_ENCODING, "identity");
                    }
                })
                .build();
        return exchange.mutate().request(mutatedRequest).build();
    }

    private ServerWebExchange buildMutatedRequestExchange(ServerWebExchange exchange,
                                                          byte[] forwardBytes,
                                                          boolean stripHeaders,
                                                          boolean forceIdentityEncoding,
                                                          CryptoHeaderNames headerNames) {
        ServerHttpRequest originalRequest = exchange.getRequest();
        HttpHeaders mutatedHeaders = new HttpHeaders();
        mutatedHeaders.putAll(originalRequest.getHeaders());
        mutatedHeaders.remove(HttpHeaders.TRANSFER_ENCODING);
        mutatedHeaders.setContentLength(forwardBytes.length);
        if (stripHeaders) {
            stripCryptoHeaders(mutatedHeaders, headerNames);
        }
        if (forceIdentityEncoding) {
            mutatedHeaders.set(HttpHeaders.ACCEPT_ENCODING, "identity");
        }

        ServerHttpRequestDecorator decoratedRequest = new ServerHttpRequestDecorator(originalRequest) {
            @Override
            public HttpHeaders getHeaders() {
                return mutatedHeaders;
            }

            @Override
            public Flux<DataBuffer> getBody() {
                if (forwardBytes.length == 0) {
                    return Flux.empty();
                }
                return Flux.defer(() -> {
                    DataBuffer buffer = exchange.getResponse().bufferFactory().wrap(forwardBytes);
                    return Flux.just(buffer);
                });
            }
        };
        return exchange.mutate().request(decoratedRequest).build();
    }

    private static void stripCryptoHeaders(HttpHeaders headers, CryptoHeaderNames headerNames) {
        headers.remove(headerNames.encryptKey());
        headers.remove(headerNames.encryptIv());
        headers.remove(headerNames.keyId());
        headers.remove(headerNames.encryptAlg());
    }

    private static void clearCryptoResponseHeaders(HttpHeaders headers, CryptoHeaderNames headerNames) {
        if (headers == null) {
            return;
        }
        headers.remove(headerNames.encryptKey());
        headers.remove(headerNames.encryptIv());
        headers.remove(headerNames.keyId());
        headers.remove(headerNames.encryptAlg());
    }

    private boolean shouldSkipResponseEncrypt(HttpMethod requestMethod, HttpStatusCode statusCode, HttpHeaders headers) {
        if (HttpMethod.HEAD.equals(requestMethod)) {
            return true;
        }
        if (statusCode != null) {
            int statusValue = statusCode.value();
            if (statusValue == HttpStatus.NO_CONTENT.value()
                    || statusValue == HttpStatus.NOT_MODIFIED.value()
                    || statusCode.is1xxInformational()) {
                return true;
            }
            if (statusValue >= 400 && !properties.isEncryptError()) {
                return true;
            }
        }
        if (headers == null) {
            return false;
        }
        if (GatewayMediaTypeUtils.isBinaryOrStreamingContentType(headers.getContentType())) {
            return true;
        }
        return GatewayMediaTypeUtils.isAttachmentDisposition(headers);
    }

    private static boolean isExplicitStreamingAccept(HttpHeaders headers) {
        if (headers == null || headers.getAccept().isEmpty()) {
            return false;
        }
        boolean hasMedia = false;
        for (MediaType mt : headers.getAccept()) {
            if (mt == null || "*".equals(mt.getType())) {
                continue;
            }
            hasMedia = true;
            String type = mt.getType().toLowerCase(Locale.ROOT);
            String subtype = mt.getSubtype().toLowerCase(Locale.ROOT);
            boolean streaming = ("text".equals(type) && "event-stream".equals(subtype))
                    || ("application".equals(type) && "octet-stream".equals(subtype));
            if (!streaming) {
                return false;
            }
        }
        return hasMedia;
    }

    private boolean resolveDirectionEnabled(String path,
                                            boolean switchEnabled,
                                            List<String> directionIncludes,
                                            List<String> oppositeDirectionIncludes) {
        if (!switchEnabled) {
            return false;
        }
        if (directionIncludes != null && !directionIncludes.isEmpty()) {
            return matchesAny(path, directionIncludes);
        }
        List<String> commonIncludes = properties.getIncludePaths();
        if (commonIncludes != null && !commonIncludes.isEmpty()) {
            return matchesAny(path, commonIncludes);
        }
        return oppositeDirectionIncludes == null || oppositeDirectionIncludes.isEmpty();
    }

    private boolean matchesAny(String path, List<String> patterns) {
        if (patterns == null || patterns.isEmpty()) {
            return false;
        }
        for (String pattern : patterns) {
            if (StringUtils.hasText(pattern) && pathMatcher.match(pattern.trim(), path)) {
                return true;
            }
        }
        return false;
    }

    @Nullable
    private static GatewayCryptoAlgorithm resolveAlgorithm(@Nullable String rawHeaderAlg,
                                                           GatewayCryptoAlgorithm defaultAlg) {
        if (StringUtils.hasText(rawHeaderAlg)) {
            return GatewayCryptoAlgorithm.fromCode(rawHeaderAlg);
        }
        return defaultAlg;
    }

    @Nullable
    private GatewayApiCipher findCipher(GatewayCryptoAlgorithm algorithm) {
        if (ciphers == null) {
            return null;
        }
        for (GatewayApiCipher cipher : ciphers) {
            if (cipher != null && cipher.supports(algorithm)) {
                return cipher;
            }
        }
        return null;
    }

    private static boolean supportsRequestBody(HttpMethod method, HttpHeaders headers) {
        if (method == null) {
            return headers != null && headers.getContentLength() > 0;
        }
        if (HttpMethod.GET.equals(method)
                || HttpMethod.HEAD.equals(method)
                || HttpMethod.OPTIONS.equals(method)
                || HttpMethod.TRACE.equals(method)) {
            return false;
        }
        return true;
    }

    private long resolveMaxBodySize() {
        if (properties != null && properties.getMaxBodySize() != null) {
            long bytes = properties.getMaxBodySize().toBytes();
            if (bytes > 0) {
                return bytes;
            }
        }
        return MAX_BODY_SIZE;
    }

    private int resolveMaxBodyBytes() {
        return (int) Math.min(resolveMaxBodySize(), Integer.MAX_VALUE);
    }

    private Mono<Void> writePayloadTooLarge(ServerWebExchange exchange) {
        return writeJsonError(
                exchange,
                HttpStatus.PAYLOAD_TOO_LARGE,
                CommonResultCode.PAYLOAD_TOO_LARGE.getCode(),
                "加解密报文超出最大允许限制 (" + formatSizeLabel(resolveMaxBodySize()) + ")");
    }

    private static String formatSizeLabel(long bytes) {
        if (bytes >= 1024L * 1024L && bytes % (1024L * 1024L) == 0) {
            return (bytes / (1024L * 1024L)) + "MB";
        }
        if (bytes >= 1024L && bytes % 1024L == 0) {
            return (bytes / 1024L) + "KB";
        }
        return bytes + "B";
    }

    private Mono<Void> writeBusinessException(ServerWebExchange exchange, BusinessException ex) {
        int code = ex.getCode() != null ? ex.getCode() : CommonResultCode.INTERNAL_SERVER_ERROR.getCode();
        HttpStatus status = HttpStatus.resolve(code);
        if (status == null) {
            status = HttpStatus.INTERNAL_SERVER_ERROR;
        }
        if (status.is5xxServerError()) {
            log.error("[GatewayCrypto] 边缘加解密服务端异常: code={}, msg={}", code, ex.getMessage(), ex);
            recordCryptoFailed("server_error", status.value());
            return writeJsonError(exchange, status, code, "网关报文加解密处理异常，请稍后重试");
        }
        log.warn("[GatewayCrypto] 边缘加解密客户端拦截: code={}, msg={}", code, ex.getMessage());
        recordCryptoFailed("client_error", status.value());
        return writeJsonError(exchange, status, code, ex.getMessage());
    }

    private Mono<Void> writeJsonError(ServerWebExchange exchange, HttpStatus status, int code, String msg) {
        if (exchange.getResponse().isCommitted()) {
            return Mono.empty();
        }
        return GatewayResponseUtils.writeJsonError(exchange, objectMapper, status, code, msg);
    }

    private void recordCryptoFailed(String phase, int statusCode) {
        GatewayMetricsManager manager = metricsManager != null
                ? metricsManager : GatewayMetricsManager.getActiveInstance();
        if (manager != null) {
            manager.recordCryptoFailed(phase, statusCode);
        }
    }

    private static void wipeHolder(AtomicReference<byte[]> holder) {
        if (holder != null) {
            byte[] secret = holder.getAndSet(null);
            wipeBytes(secret);
        }
    }

    private static void wipeBytes(@Nullable byte[] bytes) {
        if (bytes != null && bytes.length > 0) {
            Arrays.fill(bytes, (byte) 0);
        }
    }

    @Nullable
    private static String trimToNull(@Nullable String value) {
        if (!StringUtils.hasText(value)) {
            return null;
        }
        return value.trim();
    }

    private static String sanitizeForLog(@Nullable String value) {
        return GatewayPathNormalizer.sanitizeForLog(value, 256);
    }

    @Override
    public int getOrder() {
        return GatewayConstants.ORDER_CRYPTO;
    }

    private record CryptoHeaderNames(
            String appId,
            String encryptKey,
            String encryptIv,
            String keyId,
            String encryptAlg
    ) {
        private static CryptoHeaderNames from(AtengGatewayCryptoProperties props) {
            return new CryptoHeaderNames(
                    resolve(props.getHeaderAppId(), GatewayConstants.X_APP_ID),
                    resolve(props.getHeaderEncryptKey(), GatewayConstants.X_ENCRYPT_KEY),
                    resolve(props.getHeaderEncryptIv(), GatewayConstants.X_ENCRYPT_IV),
                    resolve(props.getHeaderKeyId(), GatewayConstants.X_KEY_ID),
                    resolve(props.getHeaderEncryptAlg(), GatewayConstants.X_ENCRYPT_ALG)
            );
        }

        private static String resolve(String configured, String defaultName) {
            return StringUtils.hasText(configured) ? configured.trim() : defaultName;
        }
    }
}
