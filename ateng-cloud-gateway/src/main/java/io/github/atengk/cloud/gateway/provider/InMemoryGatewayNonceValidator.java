package io.github.atengk.cloud.gateway.provider;

import io.github.atengk.cloud.gateway.spi.GatewayNonceValidator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

/**
 * 基于单调时钟与最小过期堆的有界内存 Nonce 防重放校验器默认实现
 *
 * <p>核心加固特性：
 * <ol>
 *     <li><b>单调时钟防 NTP 回拨</b>：全程采用 {@link System#nanoTime()} 与溢出安全差值判定过期，免疫系统时间跳变；</li>
 *     <li><b>$O(1)$ 满载防洪泛拒止</b>：内置按过期时刻排序的最小堆索引，驱逐仅弹出已过期堆顶（$O(k \log N)$）；
 *     在 10 万条全活跃满载洪泛攻击下，堆顶未过期判断为 $O(1)$ 纳秒级 Fail-Closed，彻底杜绝全表扫描冻结 EventLoop；</li>
 *     <li><b>Fail-Fast 参数校验</b>：显式传入 {@code ttl <= 0} 时直接拒绝并返回 {@code false}。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-29
 */
public class InMemoryGatewayNonceValidator implements GatewayNonceValidator {

    private static final Logger log = LoggerFactory.getLogger(InMemoryGatewayNonceValidator.class);

    public static final int DEFAULT_MAX_CAPACITY = 100_000;
    private static final int DEFAULT_CLEANUP_THRESHOLD = 5_000;
    private static final long DEFAULT_CLEANUP_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(1);
    private static final long DEFAULT_TTL_NANOS = TimeUnit.MINUTES.toNanos(5);

    private final Map<String, NonceRecord> nonceCache = new ConcurrentHashMap<>();
    private final PriorityQueue<ExpiryEntry> expiryQueue = new PriorityQueue<>();
    private final ReentrantLock cacheLock = new ReentrantLock();
    private final int maxCapacity;
    private final int cleanupThreshold;
    private long lastCleanupNanos = System.nanoTime() - DEFAULT_CLEANUP_INTERVAL_NANOS;

    public InMemoryGatewayNonceValidator() {
        this(DEFAULT_MAX_CAPACITY);
    }

    public InMemoryGatewayNonceValidator(int maxCapacity) {
        if (maxCapacity <= 0) {
            throw new IllegalArgumentException("nonceMaxCapacity 必须大于 0");
        }
        this.maxCapacity = maxCapacity;
        this.cleanupThreshold = Math.min(DEFAULT_CLEANUP_THRESHOLD, maxCapacity);
    }

    @Override
    public boolean validateAndStore(String nonce, Duration ttl) {
        if (nonce == null || nonce.isBlank()) {
            return false;
        }
        if (ttl != null && (ttl.isNegative() || ttl.isZero())) {
            return false;
        }
        String normalizedNonce = nonce.trim();
        long nowNanos = System.nanoTime();

        // 1. 无锁前置快速失败：若既有 Nonce 存在且未过期，立即判定为重放攻击，阻断对同步锁的无效竞争
        NonceRecord existingRecord = nonceCache.get(normalizedNonce);
        if (existingRecord != null && !isExpired(nowNanos, existingRecord.expireAtNanos())) {
            return false;
        }

        long allowedNanos = ttl != null ? safeToNanos(ttl) : DEFAULT_TTL_NANOS;
        long windowNanos = allowedNanos > Long.MAX_VALUE / 4 ? Long.MAX_VALUE / 2 : allowedNanos * 2;
        long expireAtNanos = nowNanos + windowNanos;

        cacheLock.lock();
        try {
            // 2. 最小堆按需驱逐过期条目：堆顶未过期时为 O(1) 判定，彻底消除满载全表扫描冻死风险
            boolean reachCapacity = nonceCache.size() >= maxCapacity;
            boolean reachThresholdAndInterval = nonceCache.size() >= cleanupThreshold
                    && (nowNanos - lastCleanupNanos >= DEFAULT_CLEANUP_INTERVAL_NANOS);

            if (reachCapacity || reachThresholdAndInterval) {
                evictExpiredEntriesLocked(nowNanos);
                lastCleanupNanos = nowNanos;
            }

            // 3. 锁内二次检查防并发重复写入
            existingRecord = nonceCache.get(normalizedNonce);
            if (existingRecord != null) {
                if (!isExpired(nowNanos, existingRecord.expireAtNanos())) {
                    return false;
                }
                nonceCache.remove(normalizedNonce);
            }

            // 4. 因上方已优先驱逐全部已过期条目；若仍满载则执行 Fail-Closed
            if (nonceCache.size() >= maxCapacity) {
                log.warn("[GatewaySign] 内存 Nonce 防重放缓存已达容量上限且无过期条目可驱逐，执行 Fail-Closed 拒绝: maxCapacity={}",
                        maxCapacity);
                return false;
            }

            NonceRecord newRecord = new NonceRecord(expireAtNanos);
            nonceCache.put(normalizedNonce, newRecord);
            expiryQueue.offer(new ExpiryEntry(normalizedNonce, expireAtNanos));
            return true;
        } finally {
            if (cacheLock.isHeldByCurrentThread()) {
                cacheLock.unlock();
            }
        }
    }

    private void evictExpiredEntriesLocked(long nowNanos) {
        while (!expiryQueue.isEmpty()) {
            ExpiryEntry head = expiryQueue.peek();
            if (!isExpired(nowNanos, head.expireAtNanos())) {
                break;
            }
            expiryQueue.poll();
            NonceRecord current = nonceCache.get(head.key());
            if (current != null && current.expireAtNanos() == head.expireAtNanos()) {
                nonceCache.remove(head.key(), current);
            }
        }
    }

    private static boolean isExpired(long nowNanos, long expireAtNanos) {
        return nowNanos - expireAtNanos > 0L;
    }

    private static long safeToNanos(Duration duration) {
        try {
            return duration.toNanos();
        } catch (ArithmeticException overflow) {
            return Long.MAX_VALUE / 4;
        }
    }

    /**
     * Nonce 缓存元数据记录（单调时钟纳秒到期戳）
     */
    private record NonceRecord(long expireAtNanos) {
    }

    /**
     * 最小过期堆索引节点（使用差值比较防止 nanoTime 符号位环绕）
     */
    private record ExpiryEntry(String key, long expireAtNanos) implements Comparable<ExpiryEntry> {
        @Override
        public int compareTo(ExpiryEntry other) {
            return Long.compare(this.expireAtNanos - other.expireAtNanos, 0L);
        }
    }
}
