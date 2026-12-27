package io.github.atengk.cloud.sentinel.metrics;

import com.alibaba.csp.sentinel.Constants;
import com.alibaba.csp.sentinel.CtSph;
import com.alibaba.csp.sentinel.EntryType;
import com.alibaba.csp.sentinel.context.ContextUtil;
import com.alibaba.csp.sentinel.slots.block.BlockException;
import com.alibaba.csp.sentinel.slots.block.authority.AuthorityRuleManager;
import com.alibaba.csp.sentinel.slots.block.degrade.DegradeRuleManager;
import com.alibaba.csp.sentinel.slots.block.degrade.circuitbreaker.CircuitBreaker;
import com.alibaba.csp.sentinel.slots.block.flow.FlowRuleManager;
import com.alibaba.csp.sentinel.slots.block.flow.param.ParamFlowRuleManager;
import com.alibaba.csp.sentinel.slots.system.SystemRuleManager;
import io.github.atengk.cloud.sentinel.datasource.SentinelNacosRuleSubscriber;
import io.github.atengk.cloud.sentinel.event.SentinelCircuitBreakerObserver;
import io.github.atengk.cloud.sentinel.parser.OriginCardinalityStats;
import io.github.atengk.cloud.sentinel.util.SentinelServletUtil;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.lang.Nullable;
import org.springframework.util.ClassUtils;
import org.springframework.util.StringUtils;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.atomic.LongAdder;

/**
 * Sentinel 字节码物理类隔离低基数 Micrometer 指标管理器（Sentinel Telemetry &amp; Capacity Probe）
 *
 * <p>全面对齐 {@code DubboMetricsManager} 与 {@code GatewayMetricsManager} 工业级标杆设计：
 * <ul>
 *     <li><b>字节码物理类隔离</b>：全部 Micrometer 类型收敛于 {@link MicrometerBridge} 静态内部类，
 *     缺失 {@code micrometer-core} 时零 {@link NoClassDefFoundError} 平滑降级至 {@link LongAdder} 内存快照；</li>
 *     <li><b>严格低基数枚举 Tag</b>：统一使用 {@code ateng.sentinel.*} 前缀，Tag 严格锁定有限枚举
 *     （{@code outcome}/{@code entry_type}/{@code block_type}/{@code from}/{@code to}/{@code rule_type}），
 *     绝不将动态 {@code resource} 或 {@code origin} 打入 Prometheus 维度，杜绝 TSDB 基数爆炸；</li>
 *     <li><b>异常旁路隔离</b>：全部指标写入包裹 {@code try/catch (Throwable)}，绝不反向击穿业务请求主链路。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class SentinelMetricsManager {

    private static final Logger log = LoggerFactory.getLogger(SentinelMetricsManager.class);

    private static final boolean MICROMETER_PRESENT = ClassUtils.isPresent(
            "io.micrometer.core.instrument.MeterRegistry", SentinelMetricsManager.class.getClassLoader());

    private final LongAdder passTotal = new LongAdder();
    private final LongAdder blockedTotal = new LongAdder();
    private final LongAdder exceptionTotal = new LongAdder();
    private final LongAdder circuitBreakerTransitionTotal = new LongAdder();
    private final LongAdder nacosFailSafeTotal = new LongAdder();

    private final ObjectProvider<? extends OriginCardinalityStats> originStatsProvider;
    private final ObjectProvider<SentinelCircuitBreakerObserver> circuitBreakerObserverProvider;
    private final ObjectProvider<SentinelNacosRuleSubscriber> nacosRuleSubscriberProvider;

    private volatile MicrometerBridge bridge;

    public SentinelMetricsManager() {
        this(null, null, null);
    }

    public SentinelMetricsManager(
            @Nullable ObjectProvider<? extends OriginCardinalityStats> originStatsProvider,
            @Nullable ObjectProvider<SentinelCircuitBreakerObserver> circuitBreakerObserverProvider,
            @Nullable ObjectProvider<SentinelNacosRuleSubscriber> nacosRuleSubscriberProvider) {
        this.originStatsProvider = originStatsProvider;
        this.circuitBreakerObserverProvider = circuitBreakerObserverProvider;
        this.nacosRuleSubscriberProvider = nacosRuleSubscriberProvider;
    }

    /**
     * 安全绑定 {@code MeterRegistry}（入参声明为 {@link Object}，物理隔离 Micrometer 类加载）
     *
     * @param meterRegistry 可选的 {@code io.micrometer.core.instrument.MeterRegistry} 实例
     */
    public void bindRegistry(@Nullable Object meterRegistry) {
        if (!MICROMETER_PRESENT || meterRegistry == null) {
            return;
        }
        try {
            if (MicrometerBridge.isMeterRegistry(meterRegistry)) {
                this.bridge = new MicrometerBridge(meterRegistry, this);
                log.debug("Bound SentinelMetricsManager to Micrometer MeterRegistry successfully.");
            }
        } catch (Throwable ex) {
            log.warn("Failed to bind SentinelMetricsManager to MeterRegistry, falling back to in-memory counters: {}",
                    ex.getMessage());
        }
    }

    public boolean isMicrometerBound() {
        return bridge != null;
    }

    /**
     * 记录一次通过请求（来自 {@link SentinelSlotMetricsCallback#onPass}）
     */
    public void recordPass(@Nullable EntryType entryType) {
        passTotal.increment();
        MicrometerBridge current = this.bridge;
        if (current != null) {
            current.recordRequest("pass", normalizeEntryType(entryType));
        }
    }

    /**
     * 记录一次被 Sentinel 规则阻断的请求
     */
    public void recordBlocked(@Nullable BlockException ex, @Nullable EntryType entryType) {
        blockedTotal.increment();
        MicrometerBridge current = this.bridge;
        if (current != null) {
            current.recordRequest("blocked", normalizeEntryType(entryType));
            current.recordBlockType(normalizeRuleType(ex != null ? SentinelServletUtil.determineRuleType(ex) : "UNKNOWN"));
        }
    }

    /**
     * 记录一次非阻断异常（来自 {@link SentinelSlotMetricsCallback#onExit}）
     */
    public void recordException(@Nullable EntryType entryType) {
        exceptionTotal.increment();
        MicrometerBridge current = this.bridge;
        if (current != null) {
            current.recordRequest("exception", normalizeEntryType(entryType));
        }
    }

    /**
     * 记录一次熔断器状态跃迁
     */
    public void recordCircuitBreakerTransition(
            @Nullable CircuitBreaker.State fromState,
            @Nullable CircuitBreaker.State toState) {
        circuitBreakerTransitionTotal.increment();
        MicrometerBridge current = this.bridge;
        if (current != null) {
            String from = fromState != null ? fromState.name().toLowerCase(Locale.ROOT) : "unknown";
            String to = toState != null ? toState.name().toLowerCase(Locale.ROOT) : "unknown";
            current.recordCircuitBreakerTransition(from, to);
        }
    }

    /**
     * 记录一次 Nacos 规则 Fail-Safe 容错拦截
     */
    public void recordNacosFailSafe(@Nullable String ruleTypeName) {
        nacosFailSafeTotal.increment();
        MicrometerBridge current = this.bridge;
        if (current != null) {
            current.recordNacosFailSafe(normalizeNacosRuleType(ruleTypeName));
        }
    }

    /**
     * 获取无锁内存治理计数器只读快照（缺失 Micrometer 时仍可完整观测）
     */
    public Map<String, Long> snapshotCounters() {
        Map<String, Long> snapshot = new LinkedHashMap<>(8);
        snapshot.put("passTotal", passTotal.sum());
        snapshot.put("blockedTotal", blockedTotal.sum());
        snapshot.put("exceptionTotal", exceptionTotal.sum());
        snapshot.put("circuitBreakerTransitionTotal", circuitBreakerTransitionTotal.sum());
        snapshot.put("nacosFailSafeTotal", nacosFailSafeTotal.sum());
        snapshot.put("originOverflowTotal", readOriginOverflowCount());
        return Collections.unmodifiableMap(snapshot);
    }

    public long getPassTotal() {
        return passTotal.sum();
    }

    public long getBlockedTotal() {
        return blockedTotal.sum();
    }

    public long getExceptionTotal() {
        return exceptionTotal.sum();
    }

    public long getCircuitBreakerTransitionTotal() {
        return circuitBreakerTransitionTotal.sum();
    }

    public long getNacosFailSafeTotal() {
        return nacosFailSafeTotal.sum();
    }

    /**
     * 重置无锁内存计数（用于单元测试隔离）
     */
    public void resetLocalCounters() {
        passTotal.reset();
        blockedTotal.reset();
        exceptionTotal.reset();
        circuitBreakerTransitionTotal.reset();
        nacosFailSafeTotal.reset();
    }

    double readResourceCount() {
        return CtSph.entrySize();
    }

    double readResourceRatio() {
        return Constants.MAX_SLOT_CHAIN_SIZE > 0
                ? (double) CtSph.entrySize() / (double) Constants.MAX_SLOT_CHAIN_SIZE
                : 0.0d;
    }

    double readContextCount() {
        return ContextUtil.contextSize();
    }

    double readContextRatio() {
        return Constants.MAX_CONTEXT_NAME_SIZE > 0
                ? (double) ContextUtil.contextSize() / (double) Constants.MAX_CONTEXT_NAME_SIZE
                : 0.0d;
    }

    double readTrackedOrigins() {
        OriginCardinalityStats stats = originStatsProvider != null ? originStatsProvider.getIfAvailable() : null;
        return stats != null ? stats.getTrackedOriginCount() : 0.0d;
    }

    long readOriginOverflowCount() {
        OriginCardinalityStats stats = originStatsProvider != null ? originStatsProvider.getIfAvailable() : null;
        return stats != null ? stats.getOverflowCount() : 0L;
    }

    double readOpenCircuitBreakerCount() {
        SentinelCircuitBreakerObserver observer = circuitBreakerObserverProvider != null
                ? circuitBreakerObserverProvider.getIfAvailable() : null;
        return observer != null ? observer.getOpenCount() : 0.0d;
    }

    double readHalfOpenCircuitBreakerCount() {
        SentinelCircuitBreakerObserver observer = circuitBreakerObserverProvider != null
                ? circuitBreakerObserverProvider.getIfAvailable() : null;
        return observer != null ? observer.getHalfOpenCount() : 0.0d;
    }

    double readHealthyNacosSubscriptionCount() {
        SentinelNacosRuleSubscriber subscriber = nacosRuleSubscriberProvider != null
                ? nacosRuleSubscriberProvider.getIfAvailable() : null;
        return subscriber != null ? subscriber.getHealthySubscriptionCount() : 0.0d;
    }

    static double safeListSize(@Nullable List<?> rules) {
        return rules != null ? rules.size() : 0.0d;
    }

    private static String normalizeEntryType(@Nullable EntryType entryType) {
        return entryType == EntryType.IN ? "in" : "out";
    }

    private static String normalizeRuleType(@Nullable String raw) {
        if (!StringUtils.hasText(raw)) {
            return "other";
        }
        return switch (raw.trim().toUpperCase(Locale.ROOT)) {
            case "FLOW" -> "flow";
            case "DEGRADE" -> "degrade";
            case "PARAM_FLOW" -> "param_flow";
            case "SYSTEM" -> "system";
            case "AUTHORITY" -> "authority";
            default -> "other";
        };
    }

    private static String normalizeNacosRuleType(@Nullable String raw) {
        if (!StringUtils.hasText(raw)) {
            return "other";
        }
        String lower = raw.trim().toLowerCase(Locale.ROOT);
        if (lower.contains("param")) {
            return "param_flow";
        }
        if (lower.contains("degrade")) {
            return "degrade";
        }
        if (lower.contains("system")) {
            return "system";
        }
        if (lower.contains("authority")) {
            return "authority";
        }
        if (lower.contains("flow")) {
            return "flow";
        }
        return "other";
    }

    /**
     * 物理类隔离 Micrometer 桥接器（仅当 {@code MeterRegistry} 存在且被绑定时才由 JVM 加载）
     */
    private static final class MicrometerBridge {

        private final MeterRegistry registry;

        private MicrometerBridge(Object rawRegistry, SentinelMetricsManager manager) {
            this.registry = (MeterRegistry) rawRegistry;
            registerGauges(manager);
        }

        private static boolean isMeterRegistry(Object candidate) {
            return candidate instanceof MeterRegistry;
        }

        private void registerGauges(SentinelMetricsManager manager) {
            Gauge.builder("ateng.sentinel.capacity.resources", manager, SentinelMetricsManager::readResourceCount)
                    .description("Current Sentinel slot chain resource count")
                    .register(registry);
            Gauge.builder("ateng.sentinel.capacity.resources.ratio", manager, SentinelMetricsManager::readResourceRatio)
                    .description("Ratio of Sentinel slot chain resources to MAX_SLOT_CHAIN_SIZE (6000)")
                    .register(registry);
            Gauge.builder("ateng.sentinel.capacity.contexts", manager, SentinelMetricsManager::readContextCount)
                    .description("Current Sentinel entrance context count")
                    .register(registry);
            Gauge.builder("ateng.sentinel.capacity.contexts.ratio", manager, SentinelMetricsManager::readContextRatio)
                    .description("Ratio of Sentinel contexts to MAX_CONTEXT_NAME_SIZE (2000)")
                    .register(registry);
            Gauge.builder("ateng.sentinel.capacity.origins", manager, SentinelMetricsManager::readTrackedOrigins)
                    .description("Tracked distinct origins guarded by AtengRequestOriginParser")
                    .register(registry);
            Gauge.builder("ateng.sentinel.origin.overflow.total", manager, m -> (double) m.readOriginOverflowCount())
                    .description("Total origin resolutions routed to overflow bucket due to cardinality limit")
                    .register(registry);
            Gauge.builder("ateng.sentinel.circuit_breaker.open.count", manager, SentinelMetricsManager::readOpenCircuitBreakerCount)
                    .description("Current number of OPEN Sentinel circuit breakers")
                    .register(registry);
            Gauge.builder("ateng.sentinel.circuit_breaker.half_open.count", manager, SentinelMetricsManager::readHalfOpenCircuitBreakerCount)
                    .description("Current number of HALF_OPEN Sentinel circuit breakers")
                    .register(registry);
            Gauge.builder("ateng.sentinel.nacos.subscriptions.healthy", manager, SentinelMetricsManager::readHealthyNacosSubscriptionCount)
                    .description("Current number of healthy managed Sentinel Nacos rule subscriptions")
                    .register(registry);

            Gauge.builder("ateng.sentinel.rules.active", () -> safeListSize(FlowRuleManager.getRules()))
                    .tag("rule_type", "flow")
                    .description("Active in-memory Sentinel rules count")
                    .register(registry);
            Gauge.builder("ateng.sentinel.rules.active", () -> safeListSize(DegradeRuleManager.getRules()))
                    .tag("rule_type", "degrade")
                    .description("Active in-memory Sentinel rules count")
                    .register(registry);
            Gauge.builder("ateng.sentinel.rules.active", () -> safeListSize(ParamFlowRuleManager.getRules()))
                    .tag("rule_type", "param_flow")
                    .description("Active in-memory Sentinel rules count")
                    .register(registry);
            Gauge.builder("ateng.sentinel.rules.active", () -> safeListSize(SystemRuleManager.getRules()))
                    .tag("rule_type", "system")
                    .description("Active in-memory Sentinel rules count")
                    .register(registry);
            Gauge.builder("ateng.sentinel.rules.active", () -> safeListSize(AuthorityRuleManager.getRules()))
                    .tag("rule_type", "authority")
                    .description("Active in-memory Sentinel rules count")
                    .register(registry);
        }

        private void recordRequest(String outcome, String entryType) {
            try {
                Counter.builder("ateng.sentinel.requests.total")
                        .description("Total Sentinel protected invocations by outcome and entry direction")
                        .tag("outcome", outcome)
                        .tag("entry_type", entryType)
                        .register(registry)
                        .increment();
            } catch (Throwable ignored) {
                // 异常旁路隔离
            }
        }

        private void recordBlockType(String blockType) {
            try {
                Counter.builder("ateng.sentinel.blocks.total")
                        .description("Total Sentinel blocked invocations by rule type")
                        .tag("block_type", blockType)
                        .register(registry)
                        .increment();
            } catch (Throwable ignored) {
                // 异常旁路隔离
            }
        }

        private void recordCircuitBreakerTransition(String from, String to) {
            try {
                Counter.builder("ateng.sentinel.circuit_breaker.transitions.total")
                        .description("Total Sentinel circuit breaker state transitions")
                        .tag("from", from)
                        .tag("to", to)
                        .register(registry)
                        .increment();
            } catch (Throwable ignored) {
                // 异常旁路隔离
            }
        }

        private void recordNacosFailSafe(String ruleType) {
            try {
                Counter.builder("ateng.sentinel.nacos.failsafe.total")
                        .description("Total Sentinel Nacos rule Fail-Safe interceptions")
                        .tag("rule_type", ruleType)
                        .register(registry)
                        .increment();
            } catch (Throwable ignored) {
                // 异常旁路隔离
            }
        }
    }
}
