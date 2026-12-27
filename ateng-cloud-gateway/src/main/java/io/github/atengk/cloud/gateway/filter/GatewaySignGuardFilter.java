package io.github.atengk.cloud.gateway.filter;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.atengk.boot.core.code.CommonResultCode;
import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.boot.core.util.DigestUtil;
import io.github.atengk.boot.core.util.IdUtil;
import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import io.github.atengk.cloud.gateway.metrics.GatewayMetricsManager;
import io.github.atengk.cloud.gateway.properties.AtengGatewaySignProperties;
import io.github.atengk.cloud.gateway.provider.InMemoryGatewayNonceValidator;
import io.github.atengk.cloud.gateway.provider.LegacyGatewayNonceValidatorAdapter;
import io.github.atengk.cloud.gateway.provider.PropertiesGatewaySignKeyProvider;
import io.github.atengk.cloud.gateway.ratelimit.IpKeyResolver;
import io.github.atengk.cloud.gateway.sign.enums.GatewaySignAlgorithm;
import io.github.atengk.cloud.gateway.sign.enums.GatewaySignCanonicalMode;
import io.github.atengk.cloud.gateway.sign.model.GatewaySignApp;
import io.github.atengk.cloud.gateway.sign.signer.HmacSha256GatewaySigner;
import io.github.atengk.cloud.gateway.sign.signer.RsaGatewaySigner;
import io.github.atengk.cloud.gateway.sign.signer.Sm2GatewaySigner;
import io.github.atengk.cloud.gateway.sign.util.GatewaySignCanonicalUtil;
import io.github.atengk.cloud.gateway.spi.GatewayApiSigner;
import io.github.atengk.cloud.gateway.spi.GatewayNonceValidator;
import io.github.atengk.cloud.gateway.spi.GatewaySignContextPropagator;
import io.github.atengk.cloud.gateway.spi.GatewaySignKeyProvider;
import io.github.atengk.cloud.gateway.spi.ReactiveGatewayNonceValidator;
import io.github.atengk.cloud.gateway.spi.SignSecretProvider;
import io.github.atengk.cloud.gateway.support.GatewayWsTicketSupport;
import io.github.atengk.cloud.gateway.util.GatewayMediaTypeUtils;
import io.github.atengk.cloud.gateway.util.GatewayPathNormalizer;
import io.github.atengk.cloud.gateway.util.GatewayResponseUtils;
import io.github.atengk.cloud.gateway.util.IpMatcher;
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
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.http.server.reactive.ServerHttpRequestDecorator;
import org.springframework.http.server.reactive.ServerHttpResponse;
import org.springframework.http.server.reactive.ServerHttpResponseDecorator;
import org.springframework.lang.Nullable;
import org.springframework.util.AntPathMatcher;
import org.springframework.util.ClassUtils;
import org.springframework.util.MultiValueMap;
import org.springframework.util.PathMatcher;
import org.springframework.util.StringUtils;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.NonBlocking;
import reactor.core.scheduler.Schedulers;

import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 开放接口 API 签名防篡改与 Nonce 防重放全局过滤器
 *
 * <p>核心加固治理语义：
 * <ol>
 *     <li><b>有界流缓存与零污染转发</b>：摒弃无界 {@code cacheRequestBodyAndRequest}，全面采用有界
 *     {@code DataBufferUtils.join(..., maxBodyBytes)} + {@code doOnDiscard} + 局部请求装饰器重放，彻底根治
 *     Chunked 传输 OOM、异常路径堆外内存泄漏及 Encrypt-then-Sign 共享属性密文污染；</li>
 *     <li><b>先验签、后消费 Nonce（防重放存储 DoS）</b>：完成签名摘要比对（支持主/备双密钥无缝轮换）通过后再写入
 *     Redis/内存 Nonce 防重放窗，彻底阻断伪造签名耗尽防重放存储容量；</li>
 *     <li><b>严格时间戳与标头防卫</b>：仅接受纯 ASCII 数字 10/13 位时间戳，分离校验过去有效期与未来偏移（默认 30s）
 *     且杜绝 {@code Math.abs(Long.MIN_VALUE)} 溢出，限制 {@code appId/nonce/signature} 长度与字符集；</li>
 *     <li><b>三模规范串与全方法覆盖</b>：兼容 {@code LEGACY}、{@code STANDARD}（V1 6 行）与 {@code STANDARD_V2}（V2 8 行
 *     绑定 appId 与 RFC 3986 Query），支持带体 {@code DELETE} 摘要加签及应用有效期 {@code expireAt} 强制校验；</li>
 *     <li><b>ETS 协同与压缩安全</b>：开启出站回签时自动向下游强制 {@code Accept-Encoding: identity} 防止 Gzip 验签失真，
 *     并在内层加密激活时自动按 Base64 膨胀系数扩容回签缓冲上限（封顶 3MB），非对称验签/回签支持卸载至有界调度器。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class GatewaySignGuardFilter implements GlobalFilter, Ordered {

    private static final Logger log = LoggerFactory.getLogger(GatewaySignGuardFilter.class);

    /**
     * 单个请求/响应体最大允许内存阈值（默认 2MB 载荷硬防爆）
     */
    public static final long MAX_BODY_SIZE = 2 * 1024 * 1024L;

    /**
     * Encrypt-then-Sign 模式下因内层 Base64 密文信封膨胀允许的最大响应回签缓冲硬封顶（3MB）
     */
    private static final int ETS_MAX_RESPONSE_BUFFER_CAP = 3 * 1024 * 1024;
    private static final int MAX_APP_ID_LENGTH = 128;
    private static final int MAX_NONCE_LENGTH = 128;
    private static final int MAX_SIGNATURE_LENGTH = 2048;
    private static final long DEFAULT_PAST_DEVIATION_MS = 300_000L;
    private static final long DEFAULT_FUTURE_SKEW_MS = 30_000L;
    private static final long NONCE_TTL_SAFETY_MARGIN_MS = 5_000L;

    @Nullable
    private static final Class<?> NETTY_FAST_THREAD_LOCAL_CLASS = resolveNettyFastThreadLocalClass();

    private final AtengGatewaySignProperties properties;
    private final GatewaySignKeyProvider keyProvider;
    private final ReactiveGatewayNonceValidator reactiveNonceValidator;
    private final List<GatewayApiSigner> signers;
    @Nullable
    private final GatewaySignContextPropagator contextPropagator;
    private final ObjectMapper objectMapper;
    @Nullable
    private final GatewayMetricsManager metricsManager;
    private final PathMatcher pathMatcher = new AntPathMatcher();

    public GatewaySignGuardFilter(AtengGatewaySignProperties properties,
                                  SignSecretProvider secretProvider,
                                  ObjectMapper objectMapper) {
        this(properties, secretProvider,
                new InMemoryGatewayNonceValidator(
                        properties != null
                                ? properties.getNonceMaxCapacity()
                                : InMemoryGatewayNonceValidator.DEFAULT_MAX_CAPACITY),
                objectMapper);
    }

    public GatewaySignGuardFilter(AtengGatewaySignProperties properties,
                                  SignSecretProvider secretProvider,
                                  GatewayNonceValidator nonceValidator,
                                  ObjectMapper objectMapper) {
        this(properties,
                new PropertiesGatewaySignKeyProvider(properties, secretProvider),
                nonceValidator != null ? new LegacyGatewayNonceValidatorAdapter(nonceValidator) : null,
                defaultBuiltInSigners(),
                null,
                objectMapper,
                null);
    }

    public GatewaySignGuardFilter(AtengGatewaySignProperties properties,
                                  GatewaySignKeyProvider keyProvider,
                                  ReactiveGatewayNonceValidator reactiveNonceValidator,
                                  List<GatewayApiSigner> signers,
                                  ObjectMapper objectMapper) {
        this(properties, keyProvider, reactiveNonceValidator, signers, null, objectMapper, null);
    }

    public GatewaySignGuardFilter(AtengGatewaySignProperties properties,
                                  GatewaySignKeyProvider keyProvider,
                                  ReactiveGatewayNonceValidator reactiveNonceValidator,
                                  List<GatewayApiSigner> signers,
                                  @Nullable GatewaySignContextPropagator contextPropagator,
                                  ObjectMapper objectMapper) {
        this(properties, keyProvider, reactiveNonceValidator, signers, contextPropagator, objectMapper, null);
    }

    public GatewaySignGuardFilter(AtengGatewaySignProperties properties,
                                  GatewaySignKeyProvider keyProvider,
                                  ReactiveGatewayNonceValidator reactiveNonceValidator,
                                  List<GatewayApiSigner> signers,
                                  @Nullable GatewaySignContextPropagator contextPropagator,
                                  ObjectMapper objectMapper,
                                  @Nullable GatewayMetricsManager metricsManager) {
        this.properties = properties;
        this.keyProvider = keyProvider;
        this.reactiveNonceValidator = reactiveNonceValidator;
        this.signers = (signers != null && !signers.isEmpty()) ? List.copyOf(signers) : defaultBuiltInSigners();
        this.contextPropagator = contextPropagator;
        this.objectMapper = objectMapper != null ? objectMapper : new ObjectMapper();
        this.metricsManager = metricsManager;
    }

    private static List<GatewayApiSigner> defaultBuiltInSigners() {
        return List.of(
                new HmacSha256GatewaySigner(),
                new RsaGatewaySigner(),
                new Sm2GatewaySigner()
        );
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, GatewayFilterChain chain) {
        if (properties == null || !properties.isEnabled()) {
            return chain.filter(exchange);
        }

        if (GatewayWsTicketSupport.isWebSocketUpgradeRequest(exchange)
                || HttpMethod.OPTIONS.equals(exchange.getRequest().getMethod())) {
            return chain.filter(exchange);
        }

        String normalizedPath = GatewayPathNormalizer.resolveNormalizedPath(exchange);
        if (!shouldFilter(normalizedPath)) {
            return chain.filter(exchange);
        }

        GatewaySignCanonicalMode canonicalMode = properties.getCanonicalMode() != null
                ? properties.getCanonicalMode()
                : GatewaySignCanonicalMode.LEGACY;
        GatewaySignAlgorithm algorithm = properties.getAlgorithm() != null
                ? properties.getAlgorithm()
                : GatewaySignAlgorithm.HMAC_SHA256;

        String headerAppId = resolveHeaderName(properties.getHeaderAppId(), GatewayConstants.X_APP_ID);
        String headerTimestamp = resolveHeaderName(properties.getHeaderTimestamp(), GatewayConstants.X_TIMESTAMP);
        String headerNonce = resolveHeaderName(properties.getHeaderNonce(), GatewayConstants.X_NONCE);
        String headerSignature = resolveHeaderName(properties.getHeaderSignature(), GatewayConstants.X_SIGNATURE);

        HttpHeaders headers = exchange.getRequest().getHeaders();
        boolean inboundBodyNeeded = isInboundBodyCheckNeeded(exchange, canonicalMode);

        // 前置快速拦截声明 Content-Length 超限报文（Chunked 场景由下方有界 DataBufferUtils.join 兜底拦截）
        if (inboundBodyNeeded) {
            long contentLength = headers.getContentLength();
            long maxBodySize = resolveMaxBodySize();
            if (contentLength > maxBodySize) {
                log.warn("[GatewaySign] 请求体超出最大允许加签限制: contentLength={} > maxBodySize={}", contentLength, maxBodySize);
                recordSignRejected("payload_too_large", 413);
                return writePayloadTooLarge(exchange, true);
            }
        }

        // 1. 提取并校验签名核心标头（长度、字符集防控制字符/超大头攻击）
        String rawAppId = headers.getFirst(headerAppId);
        String appId = null;
        if (StringUtils.hasText(rawAppId)) {
            appId = rawAppId.trim();
        } else if (properties.isAllowDefaultAppIdFallback() && StringUtils.hasText(properties.getAppId())) {
            appId = properties.getAppId().trim();
        }
        String timestampStr = headers.getFirst(headerTimestamp);
        String nonce = headers.getFirst(headerNonce);
        String signature = headers.getFirst(headerSignature);

        if (!StringUtils.hasText(appId)) {
            recordSignRejected("missing_app_id", 401);
            return writeUnauthorizedError(exchange, "缺少签名 AppId 标头 (" + headerAppId + ")");
        }
        if (!isSafeHeaderToken(appId, MAX_APP_ID_LENGTH)) {
            recordSignRejected("invalid_app_id", 401);
            return writeUnauthorizedError(exchange, "非法的签名 AppId 标头格式");
        }
        if (!StringUtils.hasText(timestampStr)) {
            recordSignRejected("missing_timestamp", 401);
            return writeUnauthorizedError(exchange, "缺少签名时间戳标头 (" + headerTimestamp + ")");
        }
        if (!StringUtils.hasText(nonce)) {
            recordSignRejected("missing_nonce", 401);
            return writeUnauthorizedError(exchange, "缺少签名随机数标头 (" + headerNonce + ")");
        }
        if (!StringUtils.hasText(signature)) {
            recordSignRejected("missing_signature", 401);
            return writeUnauthorizedError(exchange, "缺少签名摘要标头 (" + headerSignature + ")");
        }

        String trimmedTimestamp = timestampStr.trim();
        String trimmedNonce = nonce.trim();
        String trimmedSignature = signature.trim();

        if (!isSafeHeaderToken(trimmedNonce, MAX_NONCE_LENGTH)) {
            recordSignRejected("invalid_nonce", 401);
            return writeUnauthorizedError(exchange, "非法的签名随机数 Nonce 格式");
        }
        if (!isSafeHeaderToken(trimmedSignature, MAX_SIGNATURE_LENGTH)) {
            recordSignRejected("invalid_signature_format", 401);
            return writeUnauthorizedError(exchange, "非法的签名摘要格式");
        }

        // 2. 严格纯数字时间戳解析与分离式过去/未来时钟偏差校验（杜绝 Long.MIN_VALUE 溢出与超长期预签）
        long timestampMillis = parseStrictTimestampMillis(trimmedTimestamp);
        if (timestampMillis < 0L) {
            recordSignRejected("invalid_timestamp", 401);
            return writeUnauthorizedError(exchange, "无效的签名时间戳格式");
        }

        long now = System.currentTimeMillis();
        long maxPastDeviation = resolvePastDeviationMs();
        long maxFutureSkew = resolveFutureSkewMs();
        if (timestampMillis < now - maxPastDeviation || timestampMillis > now + maxFutureSkew) {
            log.warn("[GatewaySign] 签名时间戳超出允许时钟窗口: clientTime={}, serverTime={}, maxPast={}ms, maxFuture={}ms",
                    timestampMillis, now, maxPastDeviation, maxFutureSkew);
            recordSignRejected("timestamp_expired", 401);
            return writeUnauthorizedError(exchange, "请求时间戳偏差过大或已过期");
        }

        GatewayApiSigner signer = findSigner(algorithm);
        if (signer == null) {
            recordSignRejected("missing_signer", 500);
            return writeJsonError(exchange, HttpStatus.INTERNAL_SERVER_ERROR,
                    CommonResultCode.INTERNAL_SERVER_ERROR.getCode(),
                    "未装配支持指定签名算法的引擎: " + algorithm);
        }

        if (keyProvider == null) {
            recordSignRejected("missing_key_provider", 401);
            return writeUnauthorizedError(exchange, "网关未配置签名密钥提供者");
        }

        String resolvedAppId = appId;
        // 3. 解析应用主体与授权边界 -> 4. 先验签（支持主/备双密钥平滑轮换）-> 5. 验签通过后再消费 Nonce 防重放
        return keyProvider.getApp(resolvedAppId, algorithm)
                .map(Optional::of)
                .defaultIfEmpty(Optional.empty())
                .flatMap(optionalApp -> {
                    if (optionalApp.isEmpty()) {
                        log.warn("[GatewaySign] 无效的 AppKey 或应用不存在: appId={}, algorithm={}",
                                sanitizeForLog(resolvedAppId), algorithm);
                        recordSignRejected("unknown_app", 401);
                        return writeUnauthorizedError(exchange, "无效的 AppKey 或密钥不存在");
                    }
                    GatewaySignApp app = optionalApp.get();
                    if (!app.isEnabled()) {
                        log.warn("[GatewaySign] 开放应用已被禁用: appId={}", sanitizeForLog(resolvedAppId));
                        recordSignRejected("app_disabled", 403);
                        return writeForbiddenError(exchange, "开放应用已被禁用，拒绝访问");
                    }
                    if (app.isExpired()) {
                        log.warn("[GatewaySign] 开放应用凭据已过期: appId={}, expireAt={}",
                                sanitizeForLog(resolvedAppId), app.getExpireAt());
                        recordSignRejected("app_expired", 403);
                        return writeForbiddenError(exchange, "开放应用凭据已过期，拒绝访问");
                    }
                    if (!isIpAllowed(exchange, app.getIpWhitelist())) {
                        log.warn("[GatewaySign] 客户端 IP 未在应用白名单授权范围: appId={}, clientIp={}",
                                sanitizeForLog(resolvedAppId), sanitizeForLog(IpKeyResolver.resolveClientIp(exchange)));
                        recordSignRejected("ip_forbidden", 403);
                        return writeForbiddenError(exchange, "当前客户端 IP 未在应用白名单授权范围");
                    }
                    if (!isPathAllowed(normalizedPath, app.getAllowedPaths())) {
                        log.warn("[GatewaySign] 开放应用未授权访问当前接口路径: appId={}, path={}",
                                sanitizeForLog(resolvedAppId), sanitizeForLog(normalizedPath));
                        recordSignRejected("path_forbidden", 403);
                        return writeForbiddenError(exchange, "当前应用未授权访问该接口路径");
                    }
                    if (!StringUtils.hasText(app.getVerifyKey()) && !StringUtils.hasText(app.getSecondaryVerifyKey())) {
                        log.warn("[GatewaySign] 无效的 AppKey 或密钥不存在: appId={}, algorithm={}",
                                sanitizeForLog(resolvedAppId), algorithm);
                        recordSignRejected("missing_verify_key", 401);
                        return writeUnauthorizedError(exchange, "无效的 AppKey 或密钥不存在");
                    }

                    SignRequestContext ctx = new SignRequestContext(
                            app, normalizedPath, trimmedTimestamp, trimmedNonce, trimmedSignature,
                            canonicalMode, algorithm, signer, inboundBodyNeeded,
                            headerTimestamp, headerNonce, headerSignature
                    );
                    return verifyThenConsumeNonceAndForward(exchange, chain, ctx);
                })
                .onErrorResume(BusinessException.class, ex -> writeBusinessException(exchange, ex));
    }

    private Mono<Void> verifyThenConsumeNonceAndForward(ServerWebExchange exchange,
                                                        GatewayFilterChain chain,
                                                        SignRequestContext ctx) {
        if (!ctx.inboundBodyNeeded()) {
            String canonicalString = buildCanonicalByMode(exchange, ctx, null);
            return verifySignatureWithDualKeyRotation(ctx, canonicalString)
                    .flatMap(valid -> {
                        if (!Boolean.TRUE.equals(valid)) {
                            log.warn("[GatewaySign] 签名比对失败: appId={}, algorithm={}, mode={}",
                                    sanitizeForLog(ctx.appId()), ctx.algorithm(), ctx.canonicalMode());
                            recordSignRejected("invalid_signature", 401);
                            return writeUnauthorizedError(exchange, "API 签名校验失败，请求可能被篡改");
                        }
                        return consumeNonceAndForward(exchange, chain, ctx);
                    });
        }

        // 有界聚合读取请求体并重放局部装饰器，彻底杜绝 Chunked OOM、DataBuffer 泄漏及 CACHED_REQUEST_BODY_ATTR 污染
        int maxBodyBytes = resolveMaxBodyBytes();
        return DataBufferUtils.join(exchange.getRequest().getBody(), maxBodyBytes)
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
                .defaultIfEmpty(new byte[0])
                .flatMap(bodyBytes -> {
                    String bodyHash = bodyBytes.length > 0 ? DigestUtil.sha256Hex(bodyBytes) : null;
                    String canonicalString = buildCanonicalByMode(exchange, ctx, bodyHash);
                    return verifySignatureWithDualKeyRotation(ctx, canonicalString)
                            .flatMap(valid -> {
                                if (!Boolean.TRUE.equals(valid)) {
                                    log.warn("[GatewaySign] 签名比对失败: appId={}, algorithm={}, mode={}",
                                            sanitizeForLog(ctx.appId()), ctx.algorithm(), ctx.canonicalMode());
                                    recordSignRejected("invalid_signature", 401);
                                    return writeUnauthorizedError(exchange, "API 签名校验失败，请求可能被篡改");
                                }
                                ServerWebExchange replayedExchange = wrapReplayedRequestBody(exchange, bodyBytes);
                                return consumeNonceAndForward(replayedExchange, chain, ctx);
                            });
                })
                .onErrorResume(DataBufferLimitException.class, ex -> {
                    log.warn("[GatewaySign] 请求体流超出最大允许限制 ({} 字节): {}", maxBodyBytes, ex.getMessage());
                    recordSignRejected("payload_too_large", 413);
                    return writePayloadTooLarge(exchange, true);
                });
    }

    private Mono<Boolean> verifySignatureWithDualKeyRotation(SignRequestContext ctx, String canonicalString) {
        Callable<Boolean> task = () -> {
            String primaryKey = ctx.app().getVerifyKey();
            if (StringUtils.hasText(primaryKey) && ctx.signer().verify(canonicalString, ctx.signature(), primaryKey)) {
                return true;
            }
            String secondaryKey = ctx.app().getSecondaryVerifyKey();
            return StringUtils.hasText(secondaryKey)
                    && ctx.signer().verify(canonicalString, ctx.signature(), secondaryKey);
        };
        return runSignCpuTask(ctx.algorithm(), task);
    }

    private Mono<Void> consumeNonceAndForward(ServerWebExchange exchange,
                                              GatewayFilterChain chain,
                                              SignRequestContext ctx) {
        Duration nonceTtlArg = resolveEffectiveNonceTtlArg();
        Mono<Boolean> nonceMono = reactiveNonceValidator != null
                ? reactiveNonceValidator.validateAndStore(ctx.appId(), ctx.nonce(), nonceTtlArg)
                : Mono.just(true);

        return nonceMono
                .defaultIfEmpty(Boolean.FALSE)
                .flatMap(validNonce -> {
                    if (!Boolean.TRUE.equals(validNonce)) {
                        log.warn("[GatewaySign] 检测到重复 Nonce 请求，疑似重放攻击: appId={}, nonce={}",
                                sanitizeForLog(ctx.appId()), sanitizeForLog(ctx.nonce()));
                        recordSignRejected("nonce_replay", 401);
                        return writeUnauthorizedError(exchange, "请求随机数 Nonce 重复，疑似重放攻击");
                    }
                    return propagateTrustedContext(exchange, ctx.app())
                            .flatMap(propagatedExchange -> {
                                ServerWebExchange readyExchange = prepareForResponseSignIfNeeded(propagatedExchange, ctx);
                                return chain.filter(readyExchange);
                            });
                });
    }

    /**
     * 构造独立的有界请求体重放装饰器（不污染全局 {@code CACHED_REQUEST_BODY_ATTR}）
     */
    private static ServerWebExchange wrapReplayedRequestBody(ServerWebExchange exchange, byte[] bodyBytes) {
        ServerHttpRequest originalRequest = exchange.getRequest();
        HttpHeaders headers = new HttpHeaders();
        headers.putAll(originalRequest.getHeaders());
        headers.remove(HttpHeaders.TRANSFER_ENCODING);
        headers.setContentLength(bodyBytes.length);

        ServerHttpRequestDecorator decoratedRequest = new ServerHttpRequestDecorator(originalRequest) {
            @Override
            public HttpHeaders getHeaders() {
                return headers;
            }

            @Override
            public Flux<DataBuffer> getBody() {
                if (bodyBytes.length == 0) {
                    return Flux.empty();
                }
                return Flux.defer(() -> Flux.just(exchange.getResponse().bufferFactory().wrap(bodyBytes)));
            }
        };
        return exchange.mutate().request(decoratedRequest).build();
    }

    private Mono<ServerWebExchange> propagateTrustedContext(ServerWebExchange exchange, GatewaySignApp app) {
        if (app == null) {
            return Mono.just(exchange);
        }
        if (StringUtils.hasText(app.getAppId())) {
            exchange.getAttributes().put(GatewayConstants.ATTR_SIGN_APP_ID, app.getAppId());
        }

        Map<String, String> trustedHeaders = collectBaseTrustedHeaders(app);
        Mono<Map<String, String>> dynamicHeadersMono = contextPropagator != null
                ? Mono.defer(() -> {
                    Mono<Map<String, String>> resolved = contextPropagator.resolveTrustedHeaders(exchange, app);
                    return resolved != null ? resolved : Mono.empty();
                }).defaultIfEmpty(Collections.emptyMap())
                : Mono.just(Collections.emptyMap());

        return dynamicHeadersMono.map(dynamicHeaders -> {
            mergeHeadersCaseInsensitive(trustedHeaders, dynamicHeaders);
            syncTenantAttribute(exchange, app, trustedHeaders);
            if (trustedHeaders.isEmpty()) {
                return exchange;
            }
            ServerHttpRequest mutatedRequest = exchange.getRequest().mutate()
                    .headers(httpHeaders -> trustedHeaders.forEach(httpHeaders::set))
                    .build();
            return exchange.mutate().request(mutatedRequest).build();
        });
    }

    private Map<String, String> collectBaseTrustedHeaders(GatewaySignApp app) {
        Map<String, String> headers = new LinkedHashMap<>();
        if (StringUtils.hasText(properties.getTrustedAppIdHeader()) && StringUtils.hasText(app.getAppId())) {
            putHeaderCaseInsensitive(headers, properties.getTrustedAppIdHeader().trim(), app.getAppId().trim());
        }
        if (StringUtils.hasText(properties.getTrustedTenantIdHeader()) && StringUtils.hasText(app.getTenantId())) {
            putHeaderCaseInsensitive(headers, properties.getTrustedTenantIdHeader().trim(), app.getTenantId().trim());
        }
        mergeHeadersCaseInsensitive(headers, app.getTrustedHeaders());
        return headers;
    }

    private static void mergeHeadersCaseInsensitive(Map<String, String> target, Map<String, String> additions) {
        if (additions == null || additions.isEmpty()) {
            return;
        }
        additions.forEach((key, value) -> {
            if (StringUtils.hasText(key) && StringUtils.hasText(value)) {
                putHeaderCaseInsensitive(target, key.trim(), value.trim());
            }
        });
    }

    private static void putHeaderCaseInsensitive(Map<String, String> target, String key, String value) {
        String existingKey = findCaseInsensitiveKey(target, key);
        if (existingKey != null && !existingKey.equals(key)) {
            target.remove(existingKey);
        }
        target.put(key, value);
    }

    private static String findCaseInsensitiveKey(Map<String, String> map, String targetKey) {
        for (String existing : map.keySet()) {
            if (existing.equalsIgnoreCase(targetKey)) {
                return existing;
            }
        }
        return null;
    }

    private void syncTenantAttribute(ServerWebExchange exchange,
                                     GatewaySignApp app,
                                     Map<String, String> trustedHeaders) {
        String resolvedTenant = null;
        if (StringUtils.hasText(properties.getTrustedTenantIdHeader())) {
            resolvedTenant = findHeaderValueCaseInsensitive(trustedHeaders, properties.getTrustedTenantIdHeader().trim());
        }
        if (!StringUtils.hasText(resolvedTenant)) {
            resolvedTenant = findHeaderValueCaseInsensitive(trustedHeaders, GatewayConstants.X_TENANT_ID);
        }
        if (StringUtils.hasText(resolvedTenant)) {
            exchange.getAttributes().put(GatewayConstants.ATTR_TENANT_ID, resolvedTenant.trim());
            exchange.getAttributes().put(GatewayConstants.ATTR_TENANT_LOCKED, Boolean.TRUE);
        }
    }

    private static String findHeaderValueCaseInsensitive(Map<String, String> headers, String headerName) {
        if (headers == null || headers.isEmpty() || !StringUtils.hasText(headerName)) {
            return null;
        }
        String matchedKey = findCaseInsensitiveKey(headers, headerName);
        return matchedKey != null ? headers.get(matchedKey) : null;
    }

    private boolean isIpAllowed(ServerWebExchange exchange, List<String> ipWhitelist) {
        if (!hasEffectiveRules(ipWhitelist)) {
            return true;
        }
        String clientIp = IpKeyResolver.resolveClientIp(exchange);
        return IpMatcher.matchesAny(clientIp, ipWhitelist);
    }

    private boolean isPathAllowed(String path, List<String> allowedPaths) {
        if (!hasEffectiveRules(allowedPaths)) {
            return true;
        }
        for (String pattern : allowedPaths) {
            if (StringUtils.hasText(pattern) && pathMatcher.match(pattern.trim(), path)) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasEffectiveRules(List<String> rules) {
        if (rules == null || rules.isEmpty()) {
            return false;
        }
        for (String rule : rules) {
            if (StringUtils.hasText(rule)) {
                return true;
            }
        }
        return false;
    }

    private ServerWebExchange prepareForResponseSignIfNeeded(ServerWebExchange exchange, SignRequestContext ctx) {
        if (!properties.isSignResponse()) {
            return exchange;
        }
        // 开启出站响应加签时向下游显式声明 Accept-Encoding: identity，防止上游 Gzip 压缩破坏响应体摘要一致性
        ServerHttpRequest identityRequest = exchange.getRequest().mutate()
                .headers(h -> h.set(HttpHeaders.ACCEPT_ENCODING, "identity"))
                .build();
        ServerWebExchange identityExchange = exchange.mutate().request(identityRequest).build();
        return decorateExchangeIfResponseSign(identityExchange, ctx);
    }

    private ServerWebExchange decorateExchangeIfResponseSign(ServerWebExchange exchange, SignRequestContext ctx) {
        int baseMaxBodyBytes = resolveMaxBodyBytes();
        AtomicBoolean signedOnce = new AtomicBoolean(false);
        HttpMethod requestMethod = exchange.getRequest().getMethod();
        ServerHttpResponse originalResponse = exchange.getResponse();

        ServerHttpResponseDecorator decoratedResponse = new ServerHttpResponseDecorator(originalResponse) {
            @Override
            public Mono<Void> setComplete() {
                if (shouldSkipResponseSign(requestMethod, getStatusCode(), getHeaders())
                        || !signedOnce.compareAndSet(false, true)) {
                    return super.setComplete();
                }
                return computeResponseSignHeaders(this, new byte[0], ctx)
                        .then(Mono.defer(super::setComplete))
                        .onErrorResume(BusinessException.class, ex -> {
                            clearSignHeaders(getHeaders(), ctx);
                            return writeBusinessException(exchange, ex);
                        });
            }

            @Override
            public Mono<Void> writeWith(Publisher<? extends DataBuffer> body) {
                if (shouldSkipResponseSign(requestMethod, getStatusCode(), getHeaders())
                        || !signedOnce.compareAndSet(false, true)) {
                    return super.writeWith(body);
                }
                int effectiveMaxBytes = resolveEffectiveResponseBufferBytes(exchange, baseMaxBodyBytes);
                Flux<? extends DataBuffer> bodyFlux = body != null ? Flux.from(body) : Flux.empty();
                return DataBufferUtils.join(bodyFlux, effectiveMaxBytes)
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
                        .flatMap(bytes -> computeResponseSignHeaders(this, bytes, ctx)
                                .then(Mono.defer(() -> {
                                    if (bytes.length == 0) {
                                        getHeaders().setContentLength(0);
                                        getHeaders().remove(HttpHeaders.TRANSFER_ENCODING);
                                        return getDelegate().setComplete();
                                    }
                                    getHeaders().setContentLength(bytes.length);
                                    getHeaders().remove(HttpHeaders.TRANSFER_ENCODING);
                                    DataBuffer outBuffer = getDelegate().bufferFactory().wrap(bytes);
                                    return getDelegate().writeWith(Mono.just(outBuffer));
                                })))
                        .onErrorResume(DataBufferLimitException.class, ex -> {
                            log.warn("[GatewaySign] 出站响应体超过加签最大允许限制 ({} 字节)", effectiveMaxBytes);
                            clearSignHeaders(getHeaders(), ctx);
                            recordSignRejected("response_payload_too_large", 413);
                            return writePayloadTooLarge(exchange, false);
                        })
                        .onErrorResume(BusinessException.class, ex -> {
                            clearSignHeaders(getHeaders(), ctx);
                            return writeBusinessException(exchange, ex);
                        });
            }

            @Override
            public Mono<Void> writeAndFlushWith(Publisher<? extends Publisher<? extends DataBuffer>> body) {
                if (shouldSkipResponseSign(requestMethod, getStatusCode(), getHeaders()) || signedOnce.get()) {
                    return super.writeAndFlushWith(body);
                }
                Flux<? extends DataBuffer> flattened = body != null
                        ? Flux.from(body).flatMapSequential(Flux::from)
                        : Flux.empty();
                return writeWith(flattened);
            }
        };

        return exchange.mutate().response(decoratedResponse).build();
    }

    private static int resolveEffectiveResponseBufferBytes(ServerWebExchange exchange, int baseMaxBodyBytes) {
        if (Boolean.TRUE.equals(exchange.getAttribute(GatewayConstants.ATTR_CRYPTO_RESPONSE_ACTIVE))) {
            // ETS 模式下响应体经过内层加密与 Base64 JSON 封装（约 4/3 膨胀 + 信封元数据），放宽回签缓冲上限并硬封顶 3MB
            long expanded = ((long) baseMaxBodyBytes * 4L + 2L) / 3L + 1024L;
            return (int) Math.min(ETS_MAX_RESPONSE_BUFFER_CAP, Math.max(baseMaxBodyBytes, expanded));
        }
        return baseMaxBodyBytes;
    }

    private Mono<Void> computeResponseSignHeaders(ServerHttpResponseDecorator response,
                                                  byte[] bodyBytes,
                                                  SignRequestContext ctx) {
        Mono<String> signKeyMono;
        if (StringUtils.hasText(ctx.app().getSignKey())) {
            signKeyMono = Mono.just(ctx.app().getSignKey());
        } else if (keyProvider == null) {
            return Mono.error(new BusinessException(CommonResultCode.INTERNAL_SERVER_ERROR, "未配置签名密钥提供者，无法执行响应加签"));
        } else {
            signKeyMono = keyProvider.getSignKey(ctx.appId(), ctx.algorithm());
        }

        return signKeyMono
                .defaultIfEmpty("")
                .flatMap(signKey -> {
                    if (!StringUtils.hasText(signKey)) {
                        return Mono.error(new BusinessException(
                                CommonResultCode.INTERNAL_SERVER_ERROR,
                                "未配置对应应用的出站加签密钥: " + ctx.appId()));
                    }
                    String respTimestamp = StringUtils.hasText(ctx.timestamp())
                            ? ctx.timestamp()
                            : String.valueOf(System.currentTimeMillis());
                    String respNonce = StringUtils.hasText(ctx.nonce())
                            ? ctx.nonce()
                            : IdUtil.fastSimpleUUID();
                    String bodySha256 = DigestUtil.sha256Hex(bodyBytes != null ? bodyBytes : new byte[0]);
                    String responseCanonical = GatewaySignCanonicalUtil.buildResponseCanonicalString(
                            respTimestamp, respNonce, bodySha256);

                    return runSignCpuTask(ctx.algorithm(), () -> {
                        try {
                            String sig = ctx.signer().sign(responseCanonical, signKey);
                            if (!StringUtils.hasText(sig)) {
                                throw new BusinessException(
                                        CommonResultCode.INTERNAL_SERVER_ERROR,
                                        "出站响应签名计算结果为空");
                            }
                            return sig;
                        } catch (BusinessException ex) {
                            throw ex;
                        } catch (Exception ex) {
                            throw new BusinessException(
                                    CommonResultCode.INTERNAL_SERVER_ERROR,
                                    "出站响应签名计算失败",
                                    ex);
                        }
                    }).doOnNext(responseSignature -> {
                        HttpHeaders headers = response.getHeaders();
                        headers.set(ctx.headerSignature(), responseSignature);
                        headers.set(ctx.headerTimestamp(), respTimestamp);
                        headers.set(ctx.headerNonce(), respNonce);
                    }).then();
                });
    }

    private <T> Mono<T> runSignCpuTask(GatewaySignAlgorithm algorithm, Callable<T> task) {
        boolean asymmetric = algorithm == GatewaySignAlgorithm.RSA || algorithm == GatewaySignAlgorithm.SM2;
        if (!asymmetric || !properties.isAsyncVerifyEnabled()) {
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
                    GatewaySignGuardFilter.class.getClassLoader());
        } catch (Throwable ignored) {
            return null;
        }
    }

    private boolean shouldSkipResponseSign(HttpMethod requestMethod, HttpStatusCode statusCode, HttpHeaders headers) {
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
            if (statusValue >= 400 && !properties.isSignErrorResponse()) {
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

    private static void clearSignHeaders(HttpHeaders headers, SignRequestContext ctx) {
        if (headers == null) {
            return;
        }
        headers.remove(ctx.headerTimestamp());
        headers.remove(ctx.headerNonce());
        headers.remove(ctx.headerSignature());
    }

    private String buildCanonicalByMode(ServerWebExchange exchange, SignRequestContext ctx, @Nullable String bodyHash) {
        HttpMethod method = exchange.getRequest().getMethod();
        String methodName = method != null ? method.name() : "GET";
        if (ctx.canonicalMode() == GatewaySignCanonicalMode.STANDARD_V2) {
            return GatewaySignCanonicalUtil.buildStandardV2RequestCanonicalString(
                    ctx.appId(), methodName, ctx.normalizedPath(), ctx.timestamp(), ctx.nonce(),
                    exchange.getRequest().getQueryParams(), bodyHash);
        }
        if (ctx.canonicalMode() == GatewaySignCanonicalMode.STANDARD) {
            return GatewaySignCanonicalUtil.buildStandardRequestCanonicalString(
                    methodName, ctx.normalizedPath(), ctx.timestamp(), ctx.nonce(),
                    exchange.getRequest().getQueryParams(), bodyHash);
        }
        return buildCanonicalString(exchange, ctx.appId(), ctx.timestamp(), ctx.nonce(), bodyHash);
    }

    @Nullable
    private GatewayApiSigner findSigner(GatewaySignAlgorithm algorithm) {
        if (signers == null) {
            return null;
        }
        for (GatewayApiSigner signer : signers) {
            if (signer != null && signer.supports(algorithm)) {
                return signer;
            }
        }
        return null;
    }

    /**
     * 判断当前请求是否需要执行请求体（Request Body）加签验签（支持带请求体的 DELETE 方法）
     */
    private boolean isInboundBodyCheckNeeded(ServerWebExchange exchange, GatewaySignCanonicalMode canonicalMode) {
        if (properties == null) {
            return false;
        }
        HttpMethod method = exchange.getRequest().getMethod();
        HttpHeaders headers = exchange.getRequest().getHeaders();
        boolean isWriteMethod = HttpMethod.POST.equals(method)
                || HttpMethod.PUT.equals(method)
                || HttpMethod.PATCH.equals(method);
        boolean isDeleteWithBody = HttpMethod.DELETE.equals(method)
                && (headers.getContentLength() > 0
                || headers.containsKey(HttpHeaders.TRANSFER_ENCODING)
                || headers.getContentType() != null);
        if (!isWriteMethod && !isDeleteWithBody) {
            return false;
        }
        if (GatewayMediaTypeUtils.isBinaryOrStreamingContentType(headers.getContentType())) {
            return false;
        }
        if (canonicalMode == GatewaySignCanonicalMode.STANDARD
                || canonicalMode == GatewaySignCanonicalMode.STANDARD_V2) {
            return true;
        }
        return properties.isBodyEnabled();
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

    private long resolvePastDeviationMs() {
        Duration threshold = properties != null ? properties.getTimestampThreshold() : null;
        if (threshold != null && !threshold.isNegative() && !threshold.isZero()) {
            return threshold.toMillis();
        }
        return DEFAULT_PAST_DEVIATION_MS;
    }

    private long resolveFutureSkewMs() {
        Duration skew = properties != null ? properties.getFutureTimestampSkew() : null;
        if (skew != null && !skew.isNegative()) {
            return skew.toMillis();
        }
        return DEFAULT_FUTURE_SKEW_MS;
    }

    private Duration resolveEffectiveNonceTtlArg() {
        long pastMs = resolvePastDeviationMs();
        long futureMs = resolveFutureSkewMs();
        // 下游校验器按 2 * arg 设置存储 TTL，保证 2 * arg >= pastMs + futureMs + 5s 边界安全余量
        long minHalfWindowMs = (pastMs + futureMs + NONCE_TTL_SAFETY_MARGIN_MS + 1L) / 2L;
        return Duration.ofMillis(Math.max(pastMs, minHalfWindowMs));
    }

    /**
     * 严格解析纯 ASCII 数字 10 位（秒）或 13 位（毫秒）时间戳，拒绝负号、加号与溢出值
     */
    static long parseStrictTimestampMillis(String raw) {
        if (raw == null) {
            return -1L;
        }
        int len = raw.length();
        if (len != 10 && len != 13) {
            return -1L;
        }
        for (int i = 0; i < len; i++) {
            char c = raw.charAt(i);
            if (c < '0' || c > '9') {
                return -1L;
            }
        }
        try {
            long value = Long.parseLong(raw);
            return len == 10 ? value * 1000L : value;
        } catch (NumberFormatException ex) {
            return -1L;
        }
    }

    private static boolean isSafeHeaderToken(String value, int maxLength) {
        if (value == null || value.isEmpty() || value.length() > maxLength) {
            return false;
        }
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c <= 0x20 || c >= 0x7F) {
                return false;
            }
        }
        return true;
    }

    private static String resolveHeaderName(String configured, String defaultName) {
        return StringUtils.hasText(configured) ? configured.trim() : defaultName;
    }

    /**
     * 计算 DataBuffer 的 SHA-256 摘要十六进制小写字符串（使用 try-with-resources 确保释放底层切片迭代器）
     *
     * @param dataBuffer 待计算摘要的响应式数据缓冲
     * @return 64 位 SHA-256 十六进制摘要，若缓冲为空或为 0 字节则返回 null
     */
    public String computeSha256Hex(DataBuffer dataBuffer) {
        if (dataBuffer == null || dataBuffer.readableByteCount() == 0) {
            return null;
        }
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            try (DataBuffer.ByteBufferIterator iterator = dataBuffer.readableByteBuffers()) {
                while (iterator.hasNext()) {
                    ByteBuffer byteBuffer = iterator.next();
                    md.update(byteBuffer.asReadOnlyBuffer());
                }
            }
            byte[] digest = md.digest();
            return HexFormat.of().formatHex(digest);
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException("当前运行环境不支持 SHA-256 摘要算法", e);
        }
    }

    private boolean shouldFilter(String path) {
        List<String> excludes = properties.getExcludePaths();
        if (excludes != null && !excludes.isEmpty()) {
            for (String pattern : excludes) {
                if (StringUtils.hasText(pattern) && pathMatcher.match(pattern.trim(), path)) {
                    return false;
                }
            }
        }
        List<String> includes = properties.getIncludePaths();
        if (includes == null || includes.isEmpty()) {
            return true;
        }
        for (String pattern : includes) {
            if (StringUtils.hasText(pattern) && pathMatcher.match(pattern.trim(), path)) {
                return true;
            }
        }
        return false;
    }

    /**
     * 构建兼容模式规范签名字符串 (appId + nonce + timestamp + 排序后的 query 参数)
     */
    public String buildCanonicalString(ServerWebExchange exchange, String appId, String timestamp, String nonce) {
        return buildCanonicalString(exchange, appId, timestamp, nonce, null);
    }

    /**
     * 构建兼容模式规范签名字符串 (按照参数名字典升序排序：appId -> bodyHash -> nonce -> timestamp -> queryParams)
     */
    public String buildCanonicalString(ServerWebExchange exchange, String appId, String timestamp, String nonce, String bodyHash) {
        StringBuilder sb = new StringBuilder();
        sb.append("appId=").append(appId);
        if (StringUtils.hasText(bodyHash)) {
            sb.append("&bodyHash=").append(bodyHash);
        }
        sb.append("&nonce=").append(nonce)
                .append("&timestamp=").append(timestamp);

        MultiValueMap<String, String> queryParams = exchange.getRequest().getQueryParams();
        if (!queryParams.isEmpty()) {
            List<String> sortedKeys = new ArrayList<>(queryParams.keySet());
            Collections.sort(sortedKeys);
            for (String key : sortedKeys) {
                List<String> values = queryParams.get(key);
                if (values != null && !values.isEmpty()) {
                    for (String val : values) {
                        sb.append('&').append(key).append('=').append(val);
                    }
                }
            }
        }

        return sb.toString();
    }

    /**
     * 校验 HMAC-SHA256 签名（支持 HEX 或 Base64 格式，常量时间比对）
     */
    public boolean verifySignature(String canonicalString, String secret, String actualSignature) {
        GatewayApiSigner hmacSigner = findSigner(GatewaySignAlgorithm.HMAC_SHA256);
        if (hmacSigner != null) {
            return hmacSigner.verify(canonicalString, actualSignature, secret);
        }
        return new HmacSha256GatewaySigner().verify(canonicalString, actualSignature, secret);
    }

    private Mono<Void> writeUnauthorizedError(ServerWebExchange exchange, String msg) {
        return writeJsonError(exchange, HttpStatus.UNAUTHORIZED, CommonResultCode.UNAUTHORIZED.getCode(), msg);
    }

    private Mono<Void> writeForbiddenError(ServerWebExchange exchange, String msg) {
        return writeJsonError(exchange, HttpStatus.FORBIDDEN, CommonResultCode.FORBIDDEN.getCode(), msg);
    }

    private Mono<Void> writePayloadTooLarge(ServerWebExchange exchange, boolean inbound) {
        String label = formatSizeLabel(resolveMaxBodySize());
        String msg = inbound
                ? "请求报文超出最大允许限制 (" + label + ")"
                : "响应报文超出最大允许限制 (" + label + ")";
        return writeJsonError(exchange, HttpStatus.PAYLOAD_TOO_LARGE,
                CommonResultCode.PAYLOAD_TOO_LARGE.getCode(), msg);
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
            log.error("[GatewaySign] 签名治理服务端异常: code={}, msg={}", code, ex.getMessage(), ex);
            recordSignRejected("server_error", status.value());
        } else {
            log.warn("[GatewaySign] 签名治理客户端拦截: code={}, msg={}", code, ex.getMessage());
            recordSignRejected("client_error", status.value());
        }
        return writeJsonError(exchange, status, code, ex.getMessage());
    }

    private Mono<Void> writeJsonError(ServerWebExchange exchange, HttpStatus status, int code, String msg) {
        if (exchange.getResponse().isCommitted()) {
            return Mono.empty();
        }
        return GatewayResponseUtils.writeJsonError(exchange, objectMapper, status, code, msg);
    }

    private void recordSignRejected(String reason, int statusCode) {
        GatewayMetricsManager manager = metricsManager != null
                ? metricsManager : GatewayMetricsManager.getActiveInstance();
        if (manager != null) {
            manager.recordSignRejected(reason, statusCode);
        }
    }

    private static String sanitizeForLog(@Nullable String value) {
        return GatewayPathNormalizer.sanitizeForLog(value, 128);
    }

    @Override
    public int getOrder() {
        return GatewayConstants.ORDER_SIGN_GUARD;
    }

    private record SignRequestContext(
            GatewaySignApp app,
            String normalizedPath,
            String timestamp,
            String nonce,
            String signature,
            GatewaySignCanonicalMode canonicalMode,
            GatewaySignAlgorithm algorithm,
            GatewayApiSigner signer,
            boolean inboundBodyNeeded,
            String headerTimestamp,
            String headerNonce,
            String headerSignature
    ) {
        String appId() {
            return app.getAppId();
        }
    }
}
