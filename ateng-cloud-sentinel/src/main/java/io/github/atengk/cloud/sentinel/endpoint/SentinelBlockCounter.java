package io.github.atengk.cloud.sentinel.endpoint;

import com.alibaba.csp.sentinel.slots.block.BlockException;
import io.github.atengk.cloud.sentinel.event.SentinelBlockEvent;
import io.github.atengk.cloud.sentinel.util.SentinelMaskingUtil;
import io.github.atengk.cloud.sentinel.util.SentinelServletUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.context.ApplicationEventPublisher;

import java.io.Serializable;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Sentinel 流量防卫高并发无锁阻断计数器与有界环形事件历史
 *
 * <p>升级核心计数原语为 {@link LongAdder} 以彻底消除高并发限流洪峰下的 CAS 争用，
 * 同时通过轻量 {@link ReentrantLock} 维护固定容量（默认 32 条）的近期阻断事件环形队列，
 * 供全景自省端点（{@code /actuator/sentinel-panorama}）微秒级只读查询，并支持可选发布
 * {@link SentinelBlockEvent} 审计事件与外部观察器回调。</p>
 *
 * @author Ateng
 * @since 2026-10-31
 */
public class SentinelBlockCounter {

    public static final int DEFAULT_HISTORY_SIZE = 32;

    private static final Logger log = LoggerFactory.getLogger(SentinelBlockCounter.class);

    private final LongAdder totalBlocked = new LongAdder();
    private final LongAdder flowCount = new LongAdder();
    private final LongAdder degradeCount = new LongAdder();
    private final LongAdder paramFlowCount = new LongAdder();
    private final LongAdder systemCount = new LongAdder();
    private final LongAdder authorityCount = new LongAdder();
    private final LongAdder otherCount = new LongAdder();

    private final AtomicReference<BlockEventSnapshot> lastBlockEvent = new AtomicReference<>();
    private final int maxHistorySize;
    private final Deque<BlockEventSnapshot> recentHistory;
    private final ReentrantLock historyLock = new ReentrantLock();

    private volatile ApplicationEventPublisher eventPublisher;
    private volatile boolean blockEventEnabled;

    /**
     * 兼容存量无参构造器（默认保留最近 32 条阻断历史）
     */
    public SentinelBlockCounter() {
        this(DEFAULT_HISTORY_SIZE);
    }

    /**
     * 指定近期阻断环形历史容量的构造器
     *
     * @param maxHistorySize 环形历史队列最大容量（0 表示不保留历史列表，仅保留 {@code lastBlockEvent}）
     */
    public SentinelBlockCounter(int maxHistorySize) {
        this.maxHistorySize = Math.max(0, maxHistorySize);
        this.recentHistory = this.maxHistorySize > 0 ? new ArrayDeque<>(this.maxHistorySize) : null;
    }

    /**
     * 配置可选 Spring {@link SentinelBlockEvent} 审计事件发布器
     *
     * @param eventPublisher    Spring 事件发布器
     * @param blockEventEnabled 是否启用事件发布
     */
    public void configureEventPublishing(ApplicationEventPublisher eventPublisher, boolean blockEventEnabled) {
        this.eventPublisher = eventPublisher;
        this.blockEventEnabled = blockEventEnabled;
    }

    /**
     * 记录一次阻断事件（缺省 clientIp）
     *
     * @param ex       阻断异常
     * @param resource 资源名称
     */
    public void recordBlock(BlockException ex, String resource) {
        recordBlock(ex, resource, null);
    }

    /**
     * 记录一次阻断事件
     *
     * @param ex       阻断异常
     * @param resource 资源名称
     * @param clientIp 客户端来源 IP
     */
    public void recordBlock(BlockException ex, String resource, String clientIp) {
        recordBlock(ex, resource, clientIp, null, null);
    }

    /**
     * 记录一次阻断事件（包含全链路 traceId 与调用来源 origin）
     *
     * @param ex       阻断异常
     * @param resource 资源名称
     * @param clientIp 客户端来源 IP
     * @param traceId  全链路追踪标识（缺省时自动从 MDC 读取）
     * @param origin   请求调用源标识
     */
    public void recordBlock(BlockException ex, String resource, String clientIp, String traceId, String origin) {
        if (ex == null) {
            return;
        }

        totalBlocked.increment();

        String ruleType = SentinelServletUtil.determineRuleType(ex);
        switch (ruleType) {
            case "FLOW" -> flowCount.increment();
            case "DEGRADE" -> degradeCount.increment();
            case "PARAM_FLOW" -> paramFlowCount.increment();
            case "SYSTEM" -> systemCount.increment();
            case "AUTHORITY" -> authorityCount.increment();
            default -> otherCount.increment();
        }

        String safeResource = (resource != null && !resource.trim().isEmpty())
                ? SentinelMaskingUtil.sanitizeForLog(resource.trim(), 256)
                : "unknown";
        String message = ex.getMessage();
        if (message == null || message.trim().isEmpty()) {
            message = ex.getRuleLimitApp();
        }
        if (message == null || message.trim().isEmpty()) {
            message = ex.getClass().getSimpleName();
        }
        String safeMessage = SentinelMaskingUtil.maskSensitiveText(message, 256);
        String safeTraceId = normalizeBlankToNull(traceId);
        if (safeTraceId == null) {
            safeTraceId = normalizeBlankToNull(MDC.get("traceId"));
        }
        String safeOrigin = normalizeBlankToNull(origin);
        String safeClientIp = normalizeBlankToNull(clientIp);

        BlockEventSnapshot snapshot = new BlockEventSnapshot(
                System.currentTimeMillis(), safeResource, ruleType, safeClientIp, safeMessage, safeTraceId, safeOrigin);
        lastBlockEvent.set(snapshot);

        if (recentHistory != null && maxHistorySize > 0) {
            historyLock.lock();
            try {
                while (recentHistory.size() >= maxHistorySize) {
                    recentHistory.pollLast();
                }
                recentHistory.addFirst(snapshot);
            } finally {
                if (historyLock.isHeldByCurrentThread()) {
                    historyLock.unlock();
                }
            }
        }

        if (blockEventEnabled && eventPublisher != null) {
            try {
                eventPublisher.publishEvent(new SentinelBlockEvent(this, snapshot));
            } catch (Throwable pubEx) {
                log.debug("Failed to publish SentinelBlockEvent: {}",
                        SentinelMaskingUtil.sanitizeForLog(pubEx.getMessage(), 128));
            }
        }
    }

    private static String normalizeBlankToNull(String value) {
        if (value == null || value.trim().isEmpty()) {
            return null;
        }
        return SentinelMaskingUtil.sanitizeForLog(value.trim(), 128);
    }

    /**
     * 获取累计总阻断数 (符合 Spec 契约命名)
     */
    public long getBlockedTotal() {
        return totalBlocked.sum();
    }

    /**
     * 获取累计总阻断数 (兼容存量 getter)
     */
    public long getTotalBlocked() {
        return getBlockedTotal();
    }

    public long getFlowCount() {
        return flowCount.sum();
    }

    public long getDegradeCount() {
        return degradeCount.sum();
    }

    public long getParamFlowCount() {
        return paramFlowCount.sum();
    }

    public long getSystemCount() {
        return systemCount.sum();
    }

    public long getAuthorityCount() {
        return authorityCount.sum();
    }

    public long getOtherCount() {
        return otherCount.sum();
    }

    public BlockEventSnapshot getLastBlockEvent() {
        return lastBlockEvent.get();
    }

    /**
     * 获取按时间倒序排列的近期阻断事件有界历史只读快照（最新在前）
     *
     * @return 不可变历史快照列表
     */
    public List<BlockEventSnapshot> getRecentBlockEvents() {
        if (recentHistory == null) {
            return Collections.emptyList();
        }
        historyLock.lock();
        try {
            if (recentHistory.isEmpty()) {
                return Collections.emptyList();
            }
            return Collections.unmodifiableList(new ArrayList<>(recentHistory));
        } finally {
            if (historyLock.isHeldByCurrentThread()) {
                historyLock.unlock();
            }
        }
    }

    public int getMaxHistorySize() {
        return maxHistorySize;
    }

    /**
     * 重置所有阻断计数、最近快照与环形历史（主要用于单元测试与运维重置）
     */
    public void reset() {
        totalBlocked.reset();
        flowCount.reset();
        degradeCount.reset();
        paramFlowCount.reset();
        systemCount.reset();
        authorityCount.reset();
        otherCount.reset();
        lastBlockEvent.set(null);
        if (recentHistory != null) {
            historyLock.lock();
            try {
                recentHistory.clear();
            } finally {
                if (historyLock.isHeldByCurrentThread()) {
                    historyLock.unlock();
                }
            }
        }
    }

    /**
     * 阻断事件只读快照
     */
    public record BlockEventSnapshot(
            long timestamp,
            String resource,
            String ruleType,
            String clientIp,
            String message,
            String traceId,
            String origin
    ) implements Serializable {

        /**
         * 兼容存量 5 参数构造器（默认自动提取当前 MDC traceId）
         */
        public BlockEventSnapshot(long timestamp, String resource, String ruleType, String clientIp, String message) {
            this(timestamp, resource, ruleType, clientIp, message, normalizeBlankToNull(MDC.get("traceId")), null);
        }
    }
}
