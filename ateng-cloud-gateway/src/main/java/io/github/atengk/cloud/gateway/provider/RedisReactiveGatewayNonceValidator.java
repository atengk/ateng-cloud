package io.github.atengk.cloud.gateway.provider;

import io.github.atengk.boot.core.code.CommonResultCode;
import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.cloud.gateway.spi.GatewayNonceValidator;
import io.github.atengk.cloud.gateway.spi.ReactiveGatewayNonceValidator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.time.Duration;
import java.util.Objects;

/**
 * 基于 {@link ReactiveStringRedisTemplate} 的非阻塞分布式 Nonce 防重放校验器
 *
 * <p>核心契约：
 * <ul>
 *     <li>使用原子 {@code setIfAbsent(key, "1", effectiveTtl)} 写入 Redis 并施加有界操作超时，零阻塞 Netty EventLoop；</li>
 *     <li>对 {@code appId} 与 {@code nonce} 中的特殊分隔符（{@code :}、{@code {}}、空白、控制字符等）执行安全转义，
 *     兼顾常规字母数字键零变化与彻底杜绝跨应用键碰撞和 Redis Cluster HashTag 槽倾斜；</li>
 *     <li>有效 TTL 取 {@code 2 * timestampThreshold}，完整覆盖双向时钟偏差窗口；</li>
 *     <li>Redis 异常或超时时默认执行 {@code Fail-Closed} 返回 503，显式开启 {@code nonceFailOpen=true} 时降级至有界内存校验。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-11-27
 */
public class RedisReactiveGatewayNonceValidator implements ReactiveGatewayNonceValidator {

    private static final Logger log = LoggerFactory.getLogger(RedisReactiveGatewayNonceValidator.class);

    public static final String DEFAULT_NONCE_PREFIX = "ateng:gateway:sign:nonce:";
    public static final Duration DEFAULT_OPERATION_TIMEOUT = Duration.ofSeconds(3);
    private static final Duration DEFAULT_TTL = Duration.ofMinutes(5);
    private static final char[] UPPER_HEX = "0123456789ABCDEF".toCharArray();

    private final ReactiveStringRedisTemplate redisTemplate;
    private final String noncePrefix;
    private final boolean failOpen;
    @Nullable
    private final GatewayNonceValidator fallbackValidator;
    private final Duration operationTimeout;

    public RedisReactiveGatewayNonceValidator(ReactiveStringRedisTemplate redisTemplate,
                                              String noncePrefix,
                                              boolean failOpen,
                                              @Nullable GatewayNonceValidator fallbackValidator) {
        this(redisTemplate, noncePrefix, failOpen, fallbackValidator, DEFAULT_OPERATION_TIMEOUT);
    }

    public RedisReactiveGatewayNonceValidator(ReactiveStringRedisTemplate redisTemplate,
                                              String noncePrefix,
                                              boolean failOpen,
                                              @Nullable GatewayNonceValidator fallbackValidator,
                                              @Nullable Duration operationTimeout) {
        this.redisTemplate = Objects.requireNonNull(redisTemplate, "ReactiveStringRedisTemplate 不能为空");
        this.noncePrefix = StringUtils.hasText(noncePrefix) ? noncePrefix.trim() : DEFAULT_NONCE_PREFIX;
        this.failOpen = failOpen;
        this.fallbackValidator = failOpen
                ? (fallbackValidator != null ? fallbackValidator : new InMemoryGatewayNonceValidator())
                : fallbackValidator;
        this.operationTimeout = (operationTimeout != null && !operationTimeout.isNegative() && !operationTimeout.isZero())
                ? operationTimeout
                : DEFAULT_OPERATION_TIMEOUT;
    }

    @Override
    public Mono<Boolean> validateAndStore(String appId, String nonce, Duration ttl) {
        if (!StringUtils.hasText(nonce)) {
            return Mono.just(false);
        }
        String namespacedKey = buildNamespacedNonceKey(appId, nonce);
        String redisKey = noncePrefix + namespacedKey;
        Duration safeTtl = (ttl != null && !ttl.isNegative() && !ttl.isZero()) ? ttl : DEFAULT_TTL;
        Duration effectiveTtl = safeTtl.multipliedBy(2);

        return redisTemplate.opsForValue()
                .setIfAbsent(redisKey, "1", effectiveTtl)
                .timeout(operationTimeout)
                .map(Boolean.TRUE::equals)
                .defaultIfEmpty(Boolean.FALSE)
                .onErrorResume(ex -> {
                    if (failOpen && fallbackValidator != null) {
                        log.warn("[GatewaySign] Redis Nonce 校验异常或超时，因 nonceFailOpen=true 降级至本地有界内存校验: key={}",
                                redisKey, ex);
                        return Mono.fromCallable(() -> fallbackValidator.validateAndStore(namespacedKey, safeTtl))
                                .subscribeOn(Schedulers.boundedElastic());
                    }
                    return Mono.error(new BusinessException(
                            CommonResultCode.SERVICE_UNAVAILABLE, "防重放存储服务暂不可用", ex));
                });
    }

    /**
     * 构造无冒号碰撞且免疫 Redis Cluster HashTag 槽倾斜的隔离键 {@code <safeAppId>:<safeNonce>}
     */
    static String buildNamespacedNonceKey(@Nullable String appId, String nonce) {
        String safeAppId = StringUtils.hasText(appId) ? encodeKeySegment(appId.trim()) : "default";
        String safeNonce = encodeKeySegment(nonce.trim());
        return safeAppId + ":" + safeNonce;
    }

    /**
     * 保留安全键字符 {@code [A-Za-z0-9._-]} 零改写，仅对 {@code :}、{@code {}}、{@code %}、空白及控制字符做百分号转义
     */
    private static String encodeKeySegment(String segment) {
        boolean needsEncoding = false;
        for (int i = 0; i < segment.length(); i++) {
            if (!isSafeKeyChar(segment.charAt(i))) {
                needsEncoding = true;
                break;
            }
        }
        if (!needsEncoding) {
            return segment;
        }
        StringBuilder sb = new StringBuilder(segment.length() + 12);
        for (int i = 0; i < segment.length(); i++) {
            char c = segment.charAt(i);
            if (isSafeKeyChar(c)) {
                sb.append(c);
            } else {
                int code = c & 0xFF;
                sb.append('%')
                        .append(UPPER_HEX[(code >> 4) & 0x0F])
                        .append(UPPER_HEX[code & 0x0F]);
            }
        }
        return sb.toString();
    }

    private static boolean isSafeKeyChar(char c) {
        return (c >= 'A' && c <= 'Z')
                || (c >= 'a' && c <= 'z')
                || (c >= '0' && c <= '9')
                || c == '.' || c == '_' || c == '-';
    }
}
