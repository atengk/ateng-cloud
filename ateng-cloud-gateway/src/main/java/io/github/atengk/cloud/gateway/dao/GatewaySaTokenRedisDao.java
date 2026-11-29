package io.github.atengk.cloud.gateway.dao;

import cn.dev33.satoken.dao.SaTokenDao;
import cn.dev33.satoken.dao.auto.SaTokenDaoByObjectFollowString;
import cn.dev33.satoken.util.SaFoxUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.connection.RedisStringCommands;
import org.springframework.data.redis.core.Cursor;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.ScanOptions;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.types.Expiration;
import org.springframework.data.redis.serializer.RedisSerializer;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * 网关分布式 Sa-Token Redis 会话与数据持久层实现（基于 {@link StringRedisTemplate}）
 *
 * <p>与 {@code ateng-boot-satoken} 的 {@code SaTokenRedisDao} 保持 100% 线协议一致：
 * 不附加任何自定义 Key 前缀，依托 Sa-Token 纯净 JSON 序列化写入与读取，采用 Redis 6+ {@code SET KEEPTTL}
 * 保留 TTL 覆写与 {@code SCAN} 增量游标检索杜绝 {@code KEYS *} 阻塞风险。</p>
 *
 * @author Ateng
 * @since 2026-11-28
 */
public class GatewaySaTokenRedisDao implements SaTokenDaoByObjectFollowString, SaTokenDao {

    private static final Logger log = LoggerFactory.getLogger(GatewaySaTokenRedisDao.class);

    private final StringRedisTemplate stringRedisTemplate;

    public GatewaySaTokenRedisDao(StringRedisTemplate stringRedisTemplate) {
        this.stringRedisTemplate = Objects.requireNonNull(stringRedisTemplate, "stringRedisTemplate 不能为空");
    }

    @Override
    public String get(String key) {
        if (key == null) {
            return null;
        }
        return stringRedisTemplate.opsForValue().get(key);
    }

    @Override
    public void set(String key, String value, long timeout) {
        if (key == null || timeout == 0 || timeout <= SaTokenDao.NOT_VALUE_EXPIRE) {
            return;
        }
        if (timeout == SaTokenDao.NEVER_EXPIRE) {
            stringRedisTemplate.opsForValue().set(key, value);
        } else {
            stringRedisTemplate.opsForValue().set(key, value, timeout, TimeUnit.SECONDS);
        }
    }

    @Override
    public void update(String key, String value) {
        if (key == null) {
            return;
        }
        Boolean updated = stringRedisTemplate.execute((RedisCallback<Boolean>) connection -> {
            byte[] keyBytes = serialize(key);
            byte[] valueBytes = serialize(value);
            return connection.stringCommands().set(
                    keyBytes,
                    valueBytes,
                    Expiration.keepTtl(),
                    RedisStringCommands.SetOption.ifPresent()
            );
        });
        if (Boolean.FALSE.equals(updated)) {
            Long expire = stringRedisTemplate.getExpire(key, TimeUnit.SECONDS);
            if (expire != null && expire > 0) {
                stringRedisTemplate.opsForValue().set(key, value, expire, TimeUnit.SECONDS);
            } else if (expire != null && expire == -1L) {
                stringRedisTemplate.opsForValue().set(key, value);
            }
        }
    }

    @Override
    public void delete(String key) {
        if (key == null) {
            return;
        }
        stringRedisTemplate.delete(key);
    }

    @Override
    public long getTimeout(String key) {
        if (key == null) {
            return SaTokenDao.NOT_VALUE_EXPIRE;
        }
        Long expire = stringRedisTemplate.getExpire(key, TimeUnit.SECONDS);
        return expire != null ? expire : SaTokenDao.NOT_VALUE_EXPIRE;
    }

    @Override
    public void updateTimeout(String key, long timeout) {
        if (key == null) {
            return;
        }
        if (timeout == SaTokenDao.NEVER_EXPIRE) {
            long currentExpire = getTimeout(key);
            if (currentExpire != SaTokenDao.NEVER_EXPIRE && currentExpire > 0) {
                stringRedisTemplate.persist(key);
            }
            return;
        }
        stringRedisTemplate.expire(key, timeout, TimeUnit.SECONDS);
    }

    @Override
    public List<String> searchData(String prefix, String keyword, int start, int size, boolean sortType) {
        String matchPattern = (prefix != null ? prefix : "") + "*" + (keyword != null ? keyword : "") + "*";
        Set<String> keys = new HashSet<>();
        ScanOptions scanOptions = ScanOptions.scanOptions().match(matchPattern).count(1000).build();

        stringRedisTemplate.execute((RedisCallback<Void>) connection -> {
            try (Cursor<byte[]> cursor = connection.keyCommands().scan(scanOptions)) {
                while (cursor.hasNext()) {
                    String key = deserialize(cursor.next());
                    if (key != null && !key.isBlank()) {
                        keys.add(key);
                    }
                }
            } catch (Exception ex) {
                log.warn("GatewaySaTokenRedisDao 执行游标扫描异常: pattern={}", matchPattern, ex);
            }
            return null;
        });

        return SaFoxUtil.searchList(new ArrayList<>(keys), start, size, sortType);
    }

    private byte[] serialize(String raw) {
        if (raw == null) {
            return new byte[0];
        }
        RedisSerializer<String> serializer = stringRedisTemplate.getStringSerializer();
        if (serializer != null) {
            byte[] bytes = serializer.serialize(raw);
            if (bytes != null) {
                return bytes;
            }
        }
        return raw.getBytes(StandardCharsets.UTF_8);
    }

    private String deserialize(byte[] bytes) {
        if (bytes == null) {
            return null;
        }
        RedisSerializer<String> serializer = stringRedisTemplate.getStringSerializer();
        if (serializer != null) {
            return serializer.deserialize(bytes);
        }
        return new String(bytes, StandardCharsets.UTF_8);
    }
}
