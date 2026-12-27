package io.github.atengk.cloud.seata.metrics;

import io.github.atengk.cloud.seata.constant.SeataConstants;
import io.github.atengk.cloud.seata.util.SeataMaskingUtil;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.lang.Nullable;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;

/**
 * Seata 分布式事务低基数 Micrometer 指标与无锁遥测管理器
 * <p>
 * 严守可观测低基数红线与可选依赖字节码隔离：
 * <ul>
 *     <li>绝不将 {@code xid}、{@code branchId}、SQL 或业务主键作为 Meter Tag，
 *         仅使用有限枚举标签（{@code outcome}、{@code stage}、{@code phase}、{@code category}、{@code action}）；</li>
 *     <li>主类字段、构造器与公开方法签名零引用 {@code io.micrometer.*} 类型，
 *         全部 Micrometer 调用下沉至惰性加载的内部录制器实现；</li>
 *     <li>无 Micrometer 依赖或未开启指标时自动零开销退化为纯内存 {@link LongAdder} 计数与有界环形事件缓冲，
 *         同步赋能 {@code AtengSeataHealthIndicator} 与 {@code /actuator/atengSeata} 只读全景诊断。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class SeataMetricsManager {

    public static final String METRIC_TX_TOTAL = SeataConstants.METRICS_PREFIX + ".tx.total";
    public static final String METRIC_TX_DURATION = SeataConstants.METRICS_PREFIX + ".tx.duration";
    public static final String METRIC_TX_SLOW_TOTAL = SeataConstants.METRICS_PREFIX + ".tx.slow.total";
    public static final String METRIC_TX_FAILURE_TOTAL = SeataConstants.METRICS_PREFIX + ".tx.failure.total";
    public static final String METRIC_TCC_FENCE_TOTAL = SeataConstants.METRICS_PREFIX + ".tcc.fence.total";
    public static final String METRIC_TCC_CLEAN_DELETED = SeataConstants.METRICS_PREFIX + ".tcc.clean.deleted";
    public static final String METRIC_LOCK_TOTAL = SeataConstants.METRICS_PREFIX + ".lock.total";
    public static final String METRIC_FALLBACK_BLOCKED_TOTAL = SeataConstants.METRICS_PREFIX + ".fallback.blocked.total";
    public static final String METRIC_DATASOURCE_FALSE_SWITCH_TOTAL = SeataConstants.METRICS_PREFIX + ".datasource.false_switch.total";

    @Nullable
    private final TelemetryRecorder micrometerRecorder;
    private final boolean metricsEnabled;
    private final int maxRecentEvents;

    private final Map<String, LongAdder> counters = new ConcurrentHashMap<>();
    private final Deque<RecentDiagnosticEvent> recentEvents = new ConcurrentLinkedDeque<>();
    private final AtomicInteger recentEventSize = new AtomicInteger(0);

    private final AtomicReference<CleanExecutionSnapshot> lastCleanSnapshot = new AtomicReference<>();

    /**
     * 构造纯内存遥测管理器（零 Micrometer 依赖）
     */
    public SeataMetricsManager() {
        this(null, false, 50);
    }

    /**
     * 构造 Seata 遥测管理器（可选传入 Micrometer {@code MeterRegistry} 实例）
     *
     * @param meterRegistry Micrometer MeterRegistry 实例（可为 null，传 Object 避免缺省 Micrometer 触发类加载错误）
     */
    public SeataMetricsManager(@Nullable Object meterRegistry) {
        this(meterRegistry, true, 50);
    }

    /**
     * 构造 Seata 遥测管理器
     *
     * @param meterRegistry   可选 Micrometer MeterRegistry 实例
     * @param metricsEnabled  是否启用 Micrometer 指标上报
     * @param maxRecentEvents 最近诊断事件环形缓冲上限
     */
    public SeataMetricsManager(@Nullable Object meterRegistry, boolean metricsEnabled, int maxRecentEvents) {
        this.metricsEnabled = metricsEnabled;
        this.maxRecentEvents = Math.max(0, maxRecentEvents);
        this.micrometerRecorder = (metricsEnabled && meterRegistry != null)
                ? MicrometerRecorderFactory.create(meterRegistry)
                : null;
    }

    /**
     * 记录一次全局事务执行结果与耗时
     *
     * @param outcome       事务结果枚举（committed / rollbacked / timeout / failed）
     * @param durationNanos 执行耗时（纳秒）
     */
    public void recordTransaction(String outcome, long durationNanos) {
        String safeOutcome = normalizeTag(outcome);
        incrementLocal("tx." + safeOutcome);
        if (micrometerRecorder != null) {
            micrometerRecorder.recordTransaction(safeOutcome, durationNanos);
        }
    }

    /**
     * 记录一次慢全局事务事件
     *
     * @param method    方法或事务名
     * @param xid       全局事务 XID
     * @param elapsedMs 实际耗时（毫秒）
     * @param limitMs   告警阈值（毫秒）
     */
    public void recordSlowTransaction(String method, @Nullable String xid, long elapsedMs, long limitMs) {
        incrementLocal("tx.slow");
        if (micrometerRecorder != null) {
            micrometerRecorder.recordSlowTransaction();
        }
        appendRecentEvent("SLOW_TX", xid,
                String.format("method=%s, elapsedMs=%d, thresholdMs=%d",
                        SeataMaskingUtil.sanitizeForLog(method, 128), elapsedMs, limitMs));
    }

    /**
     * 记录一次 TM 阶段性失败（begin / commit / rollback / rollbacking）
     *
     * @param stage   失败阶段
     * @param xid     全局事务 XID
     * @param summary 脱敏错误摘要
     */
    public void recordTransactionFailure(String stage, @Nullable String xid, @Nullable String summary) {
        String safeStage = normalizeTag(stage);
        incrementLocal("tx.failure." + safeStage);
        incrementLocal("tx.failure.total");
        if ("commit".equals(safeStage) || "rollback".equals(safeStage) || "rollbacking".equals(safeStage)) {
            incrementLocal("tx.two_phase_failure.total");
        }
        if (micrometerRecorder != null) {
            micrometerRecorder.recordTransactionFailure(safeStage);
        }
        appendRecentEvent("TX_FAILURE_" + safeStage.toUpperCase(Locale.ROOT), xid,
                SeataMaskingUtil.maskSensitiveText(summary, 256));
    }

    /**
     * 记录 TCC Fence 屏障一次状态裁决结果
     *
     * @param phase   阶段（prepare / commit / rollback）
     * @param outcome 结果（success / empty_rollback / hanging / duplicate / failed）
     */
    public void recordTccFence(String phase, String outcome) {
        String safePhase = normalizeTag(phase);
        String safeOutcome = normalizeTag(outcome);
        incrementLocal("tcc.fence." + safePhase + "." + safeOutcome);
        if (micrometerRecorder != null) {
            micrometerRecorder.recordTccFence(safePhase, safeOutcome);
        }
    }

    /**
     * 记录一次 TCC Fence 分级清理执行结果
     *
     * @param terminalDeleted  终态删除条数
     * @param suspendedDeleted 悬挂态删除条数
     * @param success          本次清理是否成功
     * @param errorSummary     失败摘要（成功时为 null）
     */
    public void recordTccClean(int terminalDeleted, int suspendedDeleted, boolean success, @Nullable String errorSummary) {
        if (terminalDeleted > 0) {
            incrementLocal("tcc.clean.terminal", terminalDeleted);
            if (micrometerRecorder != null) {
                micrometerRecorder.recordTccCleanDeleted("terminal", terminalDeleted);
            }
        }
        if (suspendedDeleted > 0) {
            incrementLocal("tcc.clean.suspended", suspendedDeleted);
            if (micrometerRecorder != null) {
                micrometerRecorder.recordTccCleanDeleted("suspended", suspendedDeleted);
            }
        }
        if (!success) {
            incrementLocal("tcc.clean.failed");
            appendRecentEvent("TCC_CLEAN_FAILED", null, SeataMaskingUtil.maskSensitiveText(errorSummary, 256));
        }
        lastCleanSnapshot.set(new CleanExecutionSnapshot(
                Instant.now().toEpochMilli(),
                success,
                terminalDeleted,
                suspendedDeleted,
                SeataMaskingUtil.maskSensitiveText(errorSummary, 256)
        ));
    }

    /**
     * 记录全局锁操作计数
     *
     * @param outcome 操作结果（acquired / conflict / retry / failed）
     */
    public void recordGlobalLock(String outcome) {
        String safeOutcome = normalizeTag(outcome);
        incrementLocal("lock." + safeOutcome);
        if (micrometerRecorder != null) {
            micrometerRecorder.recordGlobalLock(safeOutcome);
        }
    }

    /**
     * 记录一次活跃全局事务降级阻断（5104）
     *
     * @param xid        全局事务 XID
     * @param actionDesc 下游动作描述
     */
    public void recordFallbackBlocked(@Nullable String xid, @Nullable String actionDesc) {
        incrementLocal("fallback.blocked");
        if (micrometerRecorder != null) {
            micrometerRecorder.recordFallbackBlocked();
        }
        appendRecentEvent("FALLBACK_BLOCKED", xid, SeataMaskingUtil.sanitizeForLog(actionDesc, 160));
    }

    /**
     * 记录一次假切源拦截或告警（5105）
     *
     * @param blocked   true 表示抛出 5105 阻断，false 表示 WARN 降级放行
     * @param currentDs 当前事务绑定数据源
     * @param targetDs  目标数据源
     */
    public void recordFalseDatasourceSwitch(boolean blocked, @Nullable String currentDs, @Nullable String targetDs) {
        String action = blocked ? "blocked" : "warned";
        incrementLocal("datasource.false_switch." + action);
        if (micrometerRecorder != null) {
            micrometerRecorder.recordFalseDatasourceSwitch(action);
        }
        appendRecentEvent(blocked ? "FALSE_DS_SWITCH_BLOCKED" : "FALSE_DS_SWITCH_WARN",
                null,
                "current=" + SeataMaskingUtil.sanitizeForLog(currentDs, 64)
                        + ", target=" + SeataMaskingUtil.sanitizeForLog(targetDs, 64));
    }

    /**
     * 获取累计二阶段提交/回滚失败次数（用于健康探针降级预警）
     *
     * @return 二阶段失败累计次数
     */
    public long getTwoPhaseFailureCount() {
        LongAdder adder = counters.get("tx.two_phase_failure.total");
        return adder != null ? adder.sum() : 0L;
    }

    /**
     * 获取全部内部无锁计数器的只读快照
     *
     * @return 按键名排序的只读指标快照
     */
    public Map<String, Long> snapshotCounters() {
        Map<String, Long> snapshot = new LinkedHashMap<>();
        List<String> keys = new ArrayList<>(counters.keySet());
        Collections.sort(keys);
        for (String key : keys) {
            LongAdder adder = counters.get(key);
            if (adder != null) {
                snapshot.put(key, adder.sum());
            }
        }
        return Collections.unmodifiableMap(snapshot);
    }

    /**
     * 获取最近的诊断事件列表（按时间倒序）
     *
     * @return 只读事件快照
     */
    public List<RecentDiagnosticEvent> getRecentEvents() {
        return Collections.unmodifiableList(new ArrayList<>(recentEvents));
    }

    /**
     * 获取最近一次 TCC 防卫日志清理执行快照
     *
     * @return 清理快照，尚未执行过则返回 null
     */
    @Nullable
    public CleanExecutionSnapshot getLastCleanSnapshot() {
        return lastCleanSnapshot.get();
    }

    public boolean isMicrometerActive() {
        return metricsEnabled && micrometerRecorder != null;
    }

    private void incrementLocal(String key) {
        incrementLocal(key, 1L);
    }

    private void incrementLocal(String key, long delta) {
        counters.computeIfAbsent(key, k -> new LongAdder()).add(delta);
    }

    private void appendRecentEvent(String type, @Nullable String xid, @Nullable String detail) {
        if (maxRecentEvents <= 0) {
            return;
        }
        recentEvents.addFirst(new RecentDiagnosticEvent(
                Instant.now().toEpochMilli(),
                type,
                SeataMaskingUtil.sanitizeForLog(xid, 128),
                detail
        ));
        if (recentEventSize.incrementAndGet() > maxRecentEvents) {
            while (recentEventSize.get() > maxRecentEvents && recentEvents.pollLast() != null) {
                recentEventSize.decrementAndGet();
            }
        }
    }

    private static String normalizeTag(@Nullable String raw) {
        if (raw == null || raw.isBlank()) {
            return "unknown";
        }
        return raw.trim().toLowerCase(Locale.ROOT);
    }

    /**
     * 内部零耦合遥测录制器抽象（将 io.micrometer.* 引用物理隔离在惰性内部类中）
     */
    private interface TelemetryRecorder {

        void recordTransaction(String outcome, long durationNanos);

        void recordSlowTransaction();

        void recordTransactionFailure(String stage);

        void recordTccFence(String phase, String outcome);

        void recordTccCleanDeleted(String category, int count);

        void recordGlobalLock(String outcome);

        void recordFallbackBlocked();

        void recordFalseDatasourceSwitch(String action);
    }

    /**
     * 惰性加载的 Micrometer 录制器工厂（仅在 metricsEnabled 且传入非空 registry 时触发加载）
     */
    private static final class MicrometerRecorderFactory {

        @Nullable
        static TelemetryRecorder create(Object candidate) {
            if (candidate instanceof MeterRegistry registry) {
                return new DefaultMicrometerRecorder(registry);
            }
            return null;
        }
    }

    /**
     * Micrometer 指标录制器实现
     */
    private static final class DefaultMicrometerRecorder implements TelemetryRecorder {

        private final MeterRegistry meterRegistry;

        private DefaultMicrometerRecorder(MeterRegistry meterRegistry) {
            this.meterRegistry = meterRegistry;
        }

        @Override
        public void recordTransaction(String outcome, long durationNanos) {
            Counter.builder(METRIC_TX_TOTAL)
                    .description("Total count of Seata global transactions by outcome")
                    .tag("outcome", outcome)
                    .register(meterRegistry)
                    .increment();
            if (durationNanos >= 0L) {
                Timer.builder(METRIC_TX_DURATION)
                        .description("Duration of Seata global transactions by outcome")
                        .tag("outcome", outcome)
                        .register(meterRegistry)
                        .record(durationNanos, TimeUnit.NANOSECONDS);
            }
        }

        @Override
        public void recordSlowTransaction() {
            Counter.builder(METRIC_TX_SLOW_TOTAL)
                    .description("Total count of slow Seata global transactions")
                    .register(meterRegistry)
                    .increment();
        }

        @Override
        public void recordTransactionFailure(String stage) {
            Counter.builder(METRIC_TX_FAILURE_TOTAL)
                    .description("Total count of Seata global transaction failures by stage")
                    .tag("stage", stage)
                    .register(meterRegistry)
                    .increment();
        }

        @Override
        public void recordTccFence(String phase, String outcome) {
            Counter.builder(METRIC_TCC_FENCE_TOTAL)
                    .description("Total count of TCC fence barrier executions")
                    .tag("phase", phase)
                    .tag("outcome", outcome)
                    .register(meterRegistry)
                    .increment();
        }

        @Override
        public void recordTccCleanDeleted(String category, int count) {
            Counter.builder(METRIC_TCC_CLEAN_DELETED)
                    .description("Total deleted TCC fence log rows by retention category")
                    .tag("category", category)
                    .register(meterRegistry)
                    .increment(count);
        }

        @Override
        public void recordGlobalLock(String outcome) {
            Counter.builder(METRIC_LOCK_TOTAL)
                    .description("Total count of Seata global lock executions by outcome")
                    .tag("outcome", outcome)
                    .register(meterRegistry)
                    .increment();
        }

        @Override
        public void recordFallbackBlocked() {
            Counter.builder(METRIC_FALLBACK_BLOCKED_TOTAL)
                    .description("Total count of Sentinel fallbacks blocked by active Seata global transactions")
                    .register(meterRegistry)
                    .increment();
        }

        @Override
        public void recordFalseDatasourceSwitch(String action) {
            Counter.builder(METRIC_DATASOURCE_FALSE_SWITCH_TOTAL)
                    .description("Total count of false datasource switch detections")
                    .tag("action", action)
                    .register(meterRegistry)
                    .increment();
        }
    }

    /**
     * 最近诊断事件不可变快照
     *
     * @param timestampMs 事件发生毫秒时间戳
     * @param type        事件类型
     * @param xid         关联全局事务 XID（可空）
     * @param detail      脱敏后的事件详情摘要
     */
    public record RecentDiagnosticEvent(
            long timestampMs,
            String type,
            @Nullable String xid,
            @Nullable String detail) {
    }

    /**
     * 最近一次 TCC 防卫日志清理执行状态快照
     *
     * @param timestampMs      执行完成时间戳
     * @param success          是否成功
     * @param terminalDeleted  终态删除条数
     * @param suspendedDeleted 悬挂态删除条数
     * @param errorSummary     失败摘要（成功时为 null）
     */
    public record CleanExecutionSnapshot(
            long timestampMs,
            boolean success,
            int terminalDeleted,
            int suspendedDeleted,
            @Nullable String errorSummary) {
    }
}
