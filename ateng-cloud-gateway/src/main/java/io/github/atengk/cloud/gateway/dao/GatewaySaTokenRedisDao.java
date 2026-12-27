package io.github.atengk.cloud.gateway.dao;

import cn.dev33.satoken.dao.SaTokenDao;
import cn.dev33.satoken.dao.auto.SaTokenDaoByObjectFollowString;
import cn.dev33.satoken.util.SaFoxUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.connection.RedisClusterConnection;
import org.springframework.data.redis.connection.RedisClusterNode;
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
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * 网关分布式 Sa-Token Redis 会话与数据持久层实现（基于 {@link StringRedisTemplate}）
 *
 * <p>与 {@code ateng-boot-satoken:1.2.2} {@code SaTokenRedisDao} 保持 100% 线协议与安全基线一致：
 * <ol>
 *     <li>零自定义 Key 前缀与纯净 JSON 载荷，实现网关与下游微服务会话及 {@code Same-Token} 无缝互通；</li>
 *     <li>{@link #update(String, String)} 优先使用 Redis 6.0+ {@code SET XX KEEPTTL}（键不存在时零额外 RTT），
 *     低版本不支持时自动缓存降级毫秒级 {@code PTTL + PSETEX}；</li>
 *     <li>{@link #searchData} 采用 {@code SCAN} 游标增量扫描，自动适配 Redis Cluster 全主分片遍历、转义 {@code keyword} Glob 元字符
 *     并受 {@link #DEFAULT_MAX_SCAN_KEYS}（50,000）硬上限保护，彻底杜绝 {@code KEYS *} 阻塞与 OOM。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-11-28
 */
public class GatewaySaTokenRedisDao implements SaTokenDaoByObjectFollowString, SaTokenDao {

    private static final Logger log = LoggerFactory.getLogger(GatewaySaTokenRedisDao.class);

    /**
     * 单次 searchData 游标扫描默认硬上限（防御海量键场景 OOM）
     */
    public static final int DEFAULT_MAX_SCAN_KEYS = 50_000;

    private final StringRedisTemplate stringRedisTemplate;
    private final int maxScanKeys;
    private volatile boolean keepTtlSupported = true;

    public GatewaySaTokenRedisDao(StringRedisTemplate stringRedisTemplate) {
        this(stringRedisTemplate, DEFAULT_MAX_SCAN_KEYS);
    }

    public GatewaySaTokenRedisDao(StringRedisTemplate stringRedisTemplate, int maxScanKeys) {
        this.stringRedisTemplate = Objects.requireNonNull(stringRedisTemplate, "stringRedisTemplate 不能为空");
        this.maxScanKeys = maxScanKeys > 0 ? maxScanKeys : DEFAULT_MAX_SCAN_KEYS;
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
        if (keepTtlSupported) {
            try {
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
                if (!Boolean.FALSE.equals(updated)) {
                    return;
                }
                // 兼容低版本 Redis/Mock 场景返回 false 时的毫秒级 TTL 检查兜底
                updateWithMillisecondFallback(key, value);
                return;
            } catch (RuntimeException ex) {
                if (isKeepTtlUnsupportedError(ex)) {
                    keepTtlSupported = false;
                    log.info("检测到当前 Redis 服务端不支持 SET KEEPTTL，已自动切换毫秒级 PTTL+PSETEX 兼容路径");
                } else {
                    throw ex;
                }
            }
        }
        updateWithMillisecondFallback(key, value);
    }

    private void updateWithMillisecondFallback(String key, String value) {
        Long pttl = stringRedisTemplate.getExpire(key, TimeUnit.MILLISECONDS);
        if (pttl == null || pttl == SaTokenDao.NOT_VALUE_EXPIRE) {
            return;
        }
        if (pttl == SaTokenDao.NEVER_EXPIRE) {
            stringRedisTemplate.opsForValue().set(key, value);
        } else if (pttl > 0L) {
            stringRedisTemplate.opsForValue().set(key, value, pttl, TimeUnit.MILLISECONDS);
        }
    }

    private static boolean isKeepTtlUnsupportedError(Throwable ex) {
        Throwable cursor = ex;
        while (cursor != null) {
            String msg = cursor.getMessage();
            if (msg != null) {
                String lower = msg.toLowerCase(Locale.ROOT);
                if (lower.contains("syntax error") || lower.contains("keepttl")) {
                    return true;
                }
            }
            cursor = cursor.getCause();
        }
        return false;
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
        if (key == null || timeout <= SaTokenDao.NOT_VALUE_EXPIRE) {
            return;
        }
        if (timeout == 0L) {
            stringRedisTemplate.delete(key);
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
        String safePrefix = prefix != null ? prefix : "";
        String escapedKeyword = escapeRedisGlob(keyword);
        String matchPattern = escapedKeyword.isEmpty()
                ? safePrefix + "*"
                : safePrefix + "*" + escapedKeyword + "*";
        Set<String> keys = new HashSet<>();
        ScanOptions scanOptions = ScanOptions.scanOptions().match(matchPattern).count(1000).build();

        stringRedisTemplate.execute((RedisCallback<Void>) connection -> {
            if (connection instanceof RedisClusterConnection clusterConnection) {
                scanClusterMasters(clusterConnection, scanOptions, keys, matchPattern);
            } else {
                try (Cursor<byte[]> cursor = connection.keyCommands().scan(scanOptions)) {
                    drainCursor(cursor, keys, matchPattern);
                } catch (Exception ex) {
                    log.warn("GatewaySaTokenRedisDao 执行游标扫描异常: pattern={}", matchPattern, ex);
                }
            }
            return null;
        });

        return SaFoxUtil.searchList(new ArrayList<>(keys), start, size, sortType);
    }

    private void scanClusterMasters(RedisClusterConnection clusterConnection,
                                    ScanOptions scanOptions,
                                    Set<String> keys,
                                    String matchPattern) {
        Iterable<RedisClusterNode> nodes = clusterConnection.clusterGetNodes();
        if (nodes == null) {
            return;
        }
        for (RedisClusterNode node : nodes) {
            if (node == null || !node.isMaster()) {
                continue;
            }
            if (keys.size() >= maxScanKeys) {
                log.warn("GatewaySaTokenRedisDao Cluster 游标扫描达到键数硬上限 ({}), 已安全截断: pattern={}", maxScanKeys, matchPattern);
                return;
            }
            try (Cursor<byte[]> cursor = clusterConnection.scan(node, scanOptions)) {
                drainCursor(cursor, keys, matchPattern);
            } catch (Exception ex) {
                log.warn("GatewaySaTokenRedisDao Cluster 节点扫描异常: node={}, pattern={}", node.asString(), matchPattern, ex);
            }
        }
    }

    private void drainCursor(Cursor<byte[]> cursor, Set<String> keys, String matchPattern) {
        if (cursor == null) {
            return;
        }
        while (cursor.hasNext()) {
            if (keys.size() >= maxScanKeys) {
                log.warn("GatewaySaTokenRedisDao 游标扫描达到键数硬上限 ({}), 已安全截断: pattern={}", maxScanKeys, matchPattern);
                return;
            }
            String key = deserialize(cursor.next());
            if (key != null && !key.isBlank()) {
                keys.add(key);
            }
        }
    }

    /**
     * 转义 Redis SCAN MATCH Glob 元字符，防止攻击者利用通配符扩大扫描面
     */
    public static String escapeRedisGlob(String raw) {
        if (raw == null || raw.isEmpty()) {
            return "";
        }
        StringBuilder sb = new StringBuilder(raw.length() + 4);
        for (int i = 0; i < raw.length(); i++) {
            char c = raw.charAt(i);
            if (c == '*' || c == '?' || c == '[' || c == ']' || c == '\\') {
                sb.append('\\');
            }
            sb.append(c);
        }
        return sb.toString();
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
