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
 * <p>当网关仅装配 {@link ReactiveStringRedisTemplate}（未提供同步 {@code StringRedisTemplate}）时作为回退实现生效：
 * 与 {@code ateng-boot-satoken} {@code SaTokenRedisDao} 保持 100% 线协议兼容（零自定义前缀、纯净 JSON 载荷、
 * {@code SET KEEPTTL} 与 {@code SCAN} 游标扫描），并通过有界超时的 {@code CompletableFuture#get}
 * 适配同步 {@link SaTokenDao} 契约，避免 {@code Mono.block()} 在 Reactor Netty 非阻塞线程抛出异常。</p>
 *
 * @author Ateng
 * @since 2026-11-28
 */
public class ReactiveGatewaySaTokenRedisDao implements SaTokenDaoByObjectFollowString, SaTokenDao {

    private static final long DEFAULT_TIMEOUT_MILLIS = 3000L;

    private final ReactiveStringRedisTemplate reactiveStringRedisTemplate;
    private final long operationTimeoutMillis;

    public ReactiveGatewaySaTokenRedisDao(ReactiveStringRedisTemplate reactiveStringRedisTemplate) {
        this(reactiveStringRedisTemplate, Duration.ofMillis(DEFAULT_TIMEOUT_MILLIS));
    }

    public ReactiveGatewaySaTokenRedisDao(ReactiveStringRedisTemplate reactiveStringRedisTemplate, Duration operationTimeout) {
        this.reactiveStringRedisTemplate = Objects.requireNonNull(
                reactiveStringRedisTemplate, "reactiveStringRedisTemplate 不能为空");
        long millis = (operationTimeout != null && !operationTimeout.isNegative() && !operationTimeout.isZero())
                ? operationTimeout.toMillis()
                : DEFAULT_TIMEOUT_MILLIS;
        this.operationTimeoutMillis = Math.max(1L, millis);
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
        // Spring Data Redis ReactiveRedisTemplate.getExpire: -2 映射 Mono.empty() -> null; -1 映射 Duration.ZERO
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
        if (key == null) {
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
        String matchPattern = (prefix != null ? prefix : "") + "*" + (keyword != null ? keyword : "") + "*";
        ScanOptions scanOptions = ScanOptions.scanOptions().match(matchPattern).count(1000).build();
        List<String> keys = await(
                reactiveStringRedisTemplate.scan(scanOptions)
                        .filter(key -> key != null && !key.isBlank())
                        .distinct()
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
        // 统一使用 UTF-8 编码对齐 StringRedisTemplate 默认 StringRedisSerializer
        return raw.getBytes(StandardCharsets.UTF_8);
    }
}
