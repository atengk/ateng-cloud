package io.github.atengk.cloud.gateway.dao;

import cn.dev33.satoken.dao.SaTokenDao;
import cn.dev33.satoken.dao.auto.SaTokenDaoByObjectFollowString;
import cn.dev33.satoken.util.SaFoxUtil;
import org.springframework.data.redis.connection.RedisStringCommands;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.ScanOptions;
import org.springframework.data.redis.core.types.Expiration;
import reactor.core.publisher.Mono;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * 网关分布式 Sa-Token 响应式 Redis 会话与数据持久层实现（基于 {@link ReactiveStringRedisTemplate}）
 *
 * <p>与 {@code ateng-boot-satoken:1.2.2} 保持 100% 线协议一致，且配合 {@code SaTokenGatewayFilter}
 * 异步卸载至 {@code Schedulers.boundedElastic()} 执行，彻底避免 Netty/Lettuce EventLoop 阻塞与自死锁；
 * {@link #searchData} 对 {@code keyword} 执行 Redis Glob 元字符转义并受 {@link #DEFAULT_MAX_SCAN_KEYS} 硬上限保护。</p>
 *
 * @author Ateng
 * @since 2026-11-28
 */
public class ReactiveGatewaySaTokenRedisDao implements SaTokenDaoByObjectFollowString, SaTokenDao {

    private static final long DEFAULT_TIMEOUT_MILLIS = 3000L;
    public static final int DEFAULT_MAX_SCAN_KEYS = GatewaySaTokenRedisDao.DEFAULT_MAX_SCAN_KEYS;

    private final ReactiveStringRedisTemplate reactiveStringRedisTemplate;
    private final long operationTimeoutMillis;
    private final int maxScanKeys;

    public ReactiveGatewaySaTokenRedisDao(ReactiveStringRedisTemplate reactiveStringRedisTemplate) {
        this(reactiveStringRedisTemplate, Duration.ofMillis(DEFAULT_TIMEOUT_MILLIS), DEFAULT_MAX_SCAN_KEYS);
    }

    public ReactiveGatewaySaTokenRedisDao(ReactiveStringRedisTemplate reactiveStringRedisTemplate, Duration operationTimeout) {
        this(reactiveStringRedisTemplate, operationTimeout, DEFAULT_MAX_SCAN_KEYS);
    }

    public ReactiveGatewaySaTokenRedisDao(ReactiveStringRedisTemplate reactiveStringRedisTemplate,
                                          Duration operationTimeout,
                                          int maxScanKeys) {
        this.reactiveStringRedisTemplate = Objects.requireNonNull(
                reactiveStringRedisTemplate, "reactiveStringRedisTemplate 不能为空");
        long millis = (operationTimeout != null && !operationTimeout.isNegative() && !operationTimeout.isZero())
                ? operationTimeout.toMillis()
                : DEFAULT_TIMEOUT_MILLIS;
        this.operationTimeoutMillis = Math.max(1L, millis);
        this.maxScanKeys = maxScanKeys > 0 ? maxScanKeys : DEFAULT_MAX_SCAN_KEYS;
    }

    @Override
    public String get(String key) {
        if (key == null) {
            return null;
        }
        return await(reactiveStringRedisTemplate.opsForValue().get(key), "get");
    }

    @Override
    public void set(String key, String value, long timeout) {
        if (key == null || timeout == 0 || timeout <= SaTokenDao.NOT_VALUE_EXPIRE) {
            return;
        }
        if (timeout == SaTokenDao.NEVER_EXPIRE) {
            await(reactiveStringRedisTemplate.opsForValue().set(key, value), "set");
        } else {
            await(reactiveStringRedisTemplate.opsForValue().set(key, value, Duration.ofSeconds(timeout)), "set");
        }
    }

    @Override
    public void update(String key, String value) {
        if (key == null) {
            return;
        }
        byte[] keyBytes = serialize(key);
        byte[] valueBytes = serialize(value);
        Boolean updated = await(reactiveStringRedisTemplate.createMono(connection ->
                connection.stringCommands().set(
                        ByteBuffer.wrap(keyBytes),
                        ByteBuffer.wrap(valueBytes),
                        Expiration.keepTtl(),
                        RedisStringCommands.SetOption.ifPresent()
                )), "update");
        if (Boolean.FALSE.equals(updated)) {
            Duration expire = await(reactiveStringRedisTemplate.getExpire(key), "update.getExpire");
            if (expire != null) {
                if (expire.isZero()) {
                    await(reactiveStringRedisTemplate.opsForValue().set(key, value), "update.setPersist");
                } else if (!expire.isNegative()) {
                    await(reactiveStringRedisTemplate.opsForValue().set(key, value, expire), "update.setWithExpire");
                }
            }
        }
    }

    @Override
    public void delete(String key) {
        if (key == null) {
            return;
        }
        await(reactiveStringRedisTemplate.delete(key), "delete");
    }

    @Override
    public long getTimeout(String key) {
        if (key == null) {
            return SaTokenDao.NOT_VALUE_EXPIRE;
        }
        Duration expire = await(reactiveStringRedisTemplate.getExpire(key), "getTimeout");
        if (expire == null || expire.isNegative()) {
            return SaTokenDao.NOT_VALUE_EXPIRE;
        }
        if (expire.isZero()) {
            return SaTokenDao.NEVER_EXPIRE;
        }
        long seconds = expire.toSeconds();
        return seconds > 0L ? seconds : 1L;
    }

    @Override
    public void updateTimeout(String key, long timeout) {
        if (key == null || timeout <= SaTokenDao.NOT_VALUE_EXPIRE) {
            return;
        }
        if (timeout == 0L) {
            await(reactiveStringRedisTemplate.delete(key), "deleteOnZeroTimeout");
            return;
        }
        if (timeout == SaTokenDao.NEVER_EXPIRE) {
            long currentExpire = getTimeout(key);
            if (currentExpire != SaTokenDao.NEVER_EXPIRE && currentExpire > 0) {
                await(reactiveStringRedisTemplate.persist(key), "persist");
            }
            return;
        }
        await(reactiveStringRedisTemplate.expire(key, Duration.ofSeconds(timeout)), "expire");
    }

    @Override
    public List<String> searchData(String prefix, String keyword, int start, int size, boolean sortType) {
        String safePrefix = prefix != null ? prefix : "";
        String escapedKeyword = GatewaySaTokenRedisDao.escapeRedisGlob(keyword);
        String matchPattern = escapedKeyword.isEmpty()
                ? safePrefix + "*"
                : safePrefix + "*" + escapedKeyword + "*";
        ScanOptions scanOptions = ScanOptions.scanOptions().match(matchPattern).count(1000).build();
        List<String> keys = await(
                reactiveStringRedisTemplate.scan(scanOptions)
                        .filter(key -> key != null && !key.isBlank())
                        .distinct()
                        .take(maxScanKeys)
                        .collectList(),
                "searchData"
        );
        return SaFoxUtil.searchList(keys != null ? new ArrayList<>(keys) : Collections.emptyList(), start, size, sortType);
    }

    private <T> T await(Mono<T> mono, String operation) {
        if (mono == null) {
            return null;
        }
        CompletableFuture<T> future = mono.toFuture();
        try {
            return future.get(operationTimeoutMillis, TimeUnit.MILLISECONDS);
        } catch (InterruptedException ex) {
            future.cancel(true);
            Thread.currentThread().interrupt();
            throw new IllegalStateException("ReactiveGatewaySaTokenRedisDao " + operation + " 操作被中断", ex);
        } catch (TimeoutException ex) {
            future.cancel(true);
            throw new IllegalStateException(
                    "ReactiveGatewaySaTokenRedisDao " + operation + " 操作超时 (" + operationTimeoutMillis + "ms)", ex);
        } catch (ExecutionException ex) {
            Throwable cause = ex.getCause() != null ? ex.getCause() : ex;
            throw new IllegalStateException(
                    "ReactiveGatewaySaTokenRedisDao " + operation + " 操作执行失败: " + cause.getMessage(), cause);
        }
    }

    private byte[] serialize(String raw) {
        if (raw == null) {
            return new byte[0];
        }
        return raw.getBytes(StandardCharsets.UTF_8);
    }
}
