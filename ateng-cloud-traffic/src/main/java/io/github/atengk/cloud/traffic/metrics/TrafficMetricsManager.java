package io.github.atengk.cloud.traffic.metrics;

import io.github.atengk.cloud.traffic.constant.TrafficConstants;
import io.github.atengk.cloud.traffic.properties.AtengTrafficProperties;
import io.github.atengk.cloud.traffic.rule.model.TrafficRule;
import io.github.atengk.cloud.traffic.rule.provider.TrafficRuleProvider;
import io.github.atengk.cloud.traffic.util.TrafficSanitizer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.lang.Nullable;
import org.springframework.util.ClassUtils;
import org.springframework.util.StringUtils;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.ReentrantLock;

/**
 * 全链路流量治理与金丝雀灰度低基数 Micrometer 指标度量管理器（字节码物理隔离零强依赖）
 *
 * <p>核心加固设计：
 * <ol>
 *     <li><b>字节码物理隔离与异常旁路</b>：全部 {@code io.micrometer.*} 引用收敛至静态内部类 {@link MicrometerBridge}，
 *     无 Micrometer 依赖时零 {@link NoClassDefFoundError} 平滑降级，持续维护无锁 {@link LongAdder} 内存计数快照；
 *     所有 Micrometer 调用均做 {@code Throwable} 旁路隔离，绝不因监控上报异常拖垮业务主链路；</li>
 *     <li><b>高基数防爆防线（Anti-OOM Cardinality Cap）</b>：
 *     白名单剥离/拒绝事件（{@code whitelist_stripped} / {@code whitelist_rejected}）的 {@code tag} 维度强制归并至
 *     {@code __unauthorized__}，彻底封堵公网伪造随机标签打爆 Prometheus/MeterRegistry 堆内存的 DoS 攻击面；
 *     正常 {@code service}（默认上限 128）与 {@code tag}（默认上限 64）超出基数上限时自动归并至 {@code __overflow__}
 *     并累加溢出水位计数器供健康探针与运维端点感知；</li>
 *     <li><b>全状态可观测覆盖</b>：输出 {@code ateng.cloud.traffic.requests.total}（Counter）与
 *     {@code ateng.cloud.traffic.rules.active}（Gauge），覆盖 {@code gray_hit}、{@code baseline_hit}、
 *     {@code fallback}、{@code fallback_denied}、{@code strict_blocked}、{@code whitelist_stripped}、
 *     {@code whitelist_rejected}、{@code rule_matched}、{@code nacos_failsafe}。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-31
 */
public class TrafficMetricsManager {

    private static final Logger log = LoggerFactory.getLogger(TrafficMetricsManager.class);

    public static final String METRIC_REQUESTS_TOTAL = "ateng.cloud.traffic.requests.total";
    public static final String METRIC_RULES_ACTIVE = "ateng.cloud.traffic.rules.active";

    public static final String STATUS_GRAY_HIT = "gray_hit";
    public static final String STATUS_BASELINE_HIT = "baseline_hit";
    public static final String STATUS_FALLBACK = "fallback";
    public static final String STATUS_FALLBACK_DENIED = "fallback_denied";
    public static final String STATUS_STRICT_BLOCKED = "strict_blocked";
    public static final String STATUS_WHITELIST_STRIPPED = "whitelist_stripped";
    public static final String STATUS_WHITELIST_REJECTED = "whitelist_rejected";
    public static final String STATUS_RULE_MATCHED = "rule_matched";
    public static final String STATUS_NACOS_FAILSAFE = "nacos_failsafe";

    private static final boolean MICROMETER_PRESENT = ClassUtils.isPresent(
            "io.micrometer.core.instrument.MeterRegistry", TrafficMetricsManager.class.getClassLoader());

    private static final Set<String> RESERVED_FIXED_TAGS = Set.of(
            "baseline", "none", "failsafe",
            TrafficConstants.METRIC_TAG_UNAUTHORIZED,
            TrafficConstants.METRIC_TAG_OVERFLOW
    );

    private static final Set<String> RESERVED_FIXED_SERVICES = Set.of(
            "unknown", "inbound", "nacos",
            TrafficConstants.METRIC_TAG_OVERFLOW
    );

    private final AtomicReference<Object> meterRegistryRef = new AtomicReference<>();
    @Nullable
    private final TrafficRuleProvider ruleProvider;
    private final int maxDistinctServices;
    private final int maxDistinctTags;

    private final LongAdder totalRequests = new LongAdder();
    private final ConcurrentHashMap<String, LongAdder> statusCounts = new ConcurrentHashMap<>();

    /**
     * 低基数维度追踪集合与慢路径插入互斥锁（快速路径读无锁，仅新增未知维度时加 ReentrantLock）
     */
    private final ReentrantLock cardinalityLock = new ReentrantLock();
    private final Set<String> trackedServices = ConcurrentHashMap.newKeySet();
    private final Set<String> trackedTags = ConcurrentHashMap.newKeySet();
    private final LongAdder serviceOverflowCount = new LongAdder();
    private final LongAdder tagOverflowCount = new LongAdder();

    public TrafficMetricsManager() {
        this(null, null, null);
    }

    public TrafficMetricsManager(@Nullable Object meterRegistry) {
        this(meterRegistry, null, null);
    }

    public TrafficMetricsManager(@Nullable Object meterRegistry,
                                 @Nullable TrafficRuleProvider ruleProvider) {
        this(meterRegistry, ruleProvider, null);
    }

    public TrafficMetricsManager(@Nullable Object meterRegistry,
                                 @Nullable TrafficRuleProvider ruleProvider,
                                 @Nullable AtengTrafficProperties properties) {
        this.ruleProvider = ruleProvider;
        AtengTrafficProperties.MetricsProperties metricsProps = properties != null && properties.getMetrics() != null
                ? properties.getMetrics()
                : new AtengTrafficProperties.MetricsProperties();
        this.maxDistinctServices = metricsProps.getMaxDistinctServices() > 0 ? metricsProps.getMaxDistinctServices() : 128;
        this.maxDistinctTags = metricsProps.getMaxDistinctTags() > 0 ? metricsProps.getMaxDistinctTags() : 64;

        if (meterRegistry != null) {
            bindRegistry(meterRegistry);
        }
    }

    /**
     * 判断类路径是否存在 Micrometer
     */
    public static boolean isMicrometerPresent() {
        return MICROMETER_PRESENT;
    }

    /**
     * 是否已成功绑定有效 Micrometer {@code MeterRegistry}
     */
    public boolean isRegistryBound() {
        return MICROMETER_PRESENT && meterRegistryRef.get() != null;
    }

    /**
     * 绑定 Micrometer {@code MeterRegistry} 并注册活跃规则数 Gauge（入参声明为 {@link Object} 保证字节码级隔离）
     *
     * @param meterRegistry Micrometer 注册表对象（可为 null）
     */
    public void bindRegistry(@Nullable Object meterRegistry) {
        if (!MICROMETER_PRESENT || meterRegistry == null) {
            return;
        }
        try {
            if (MicrometerBridge.isMeterRegistry(meterRegistry)
                    && meterRegistryRef.compareAndSet(null, meterRegistry)) {
                MicrometerBridge.registerActiveRulesGauge(meterRegistry, this);
            }
        } catch (Throwable ex) {
            log.debug("[TrafficMetrics] 绑定 MeterRegistry 失败（已旁路隔离）: {}", ex.getMessage());
        }
    }

    /**
     * 记录流量路由度量事件
     *
     * @param service 目标服务名称或请求源
     * @param tag     流量染色标签
     * @param status  路由状态
     */
    public void recordRequest(String service, String tag, String status) {
        String safeStatus = StringUtils.hasText(status) ? TrafficSanitizer.sanitizeForLog(status.trim(), 64) : "unknown";

        // 1. 始终先更新无锁内存统计快照
        totalRequests.increment();
        statusCounts.computeIfAbsent(safeStatus, k -> new LongAdder()).increment();

        // 2. 若已绑定 Micrometer，经低基数防爆守卫后旁路安全上报
        Object registry = MICROMETER_PRESENT ? meterRegistryRef.get() : null;
        if (registry == null) {
            return;
        }

        String rawService = StringUtils.hasText(service) ? TrafficSanitizer.sanitizeForLog(service.trim(), 64) : "unknown";
        String boundedService = boundCardinality(rawService, RESERVED_FIXED_SERVICES, trackedServices,
                maxDistinctServices, serviceOverflowCount);

        String boundedTag;
        if (STATUS_WHITELIST_STRIPPED.equals(safeStatus) || STATUS_WHITELIST_REJECTED.equals(safeStatus)) {
            // 白名单异常标签强制归并，彻底免疫随机伪造标签打爆 MeterRegistry OOM
            boundedTag = TrafficConstants.METRIC_TAG_UNAUTHORIZED;
        } else {
            String rawTag = StringUtils.hasText(tag) ? TrafficSanitizer.sanitizeForLog(tag.trim(), 64) : "none";
            boundedTag = boundCardinality(rawTag, RESERVED_FIXED_TAGS, trackedTags,
                    maxDistinctTags, tagOverflowCount);
        }

        try {
            MicrometerBridge.incrementRequestCounter(registry, boundedService, boundedTag, safeStatus);
        } catch (Throwable ex) {
            log.debug("[TrafficMetrics] 上报流量计数指标失败（已旁路隔离）: {}", ex.getMessage());
        }
    }

    /**
     * 记录灰度命中
     */
    public void recordGrayHit(String service, String tag) {
        recordRequest(service, tag, STATUS_GRAY_HIT);
    }

    /**
     * 记录基线命中
     */
    public void recordBaselineHit(String service) {
        recordRequest(service, "baseline", STATUS_BASELINE_HIT);
    }

    /**
     * 记录灰度池缺失后的平滑降级至基线
     */
    public void recordFallback(String service, String tag) {
        recordRequest(service, tag, STATUS_FALLBACK);
    }

    /**
     * 记录关闭平滑降级（{@code fallback-to-default=false}）时因灰度池缺失返回空列表的拒绝调度事件
     */
    public void recordFallbackDenied(String service, String tag) {
        recordRequest(service, tag, STATUS_FALLBACK_DENIED);
    }

    /**
     * 记录金融级严格泳道阻断（4210）
     */
    public void recordStrictBlocked(String service, String tag) {
        recordRequest(service, tag, STATUS_STRICT_BLOCKED);
    }

    /**
     * 记录入站白名单/非法格式剥离（Micrometer {@code tag} 维度自动归并至 {@code __unauthorized__}）
     */
    public void recordWhitelistStripped(String tag) {
        recordRequest("inbound", TrafficConstants.METRIC_TAG_UNAUTHORIZED, STATUS_WHITELIST_STRIPPED);
    }

    /**
     * 记录入站白名单/非法格式 4212 阻断（Micrometer {@code tag} 维度自动归并至 {@code __unauthorized__}）
     */
    public void recordWhitelistRejected(String tag) {
        recordRequest("inbound", TrafficConstants.METRIC_TAG_UNAUTHORIZED, STATUS_WHITELIST_REJECTED);
    }

    /**
     * 记录入站请求成功命中动态/静态分流规则染色
     */
    public void recordRuleMatched(String tag) {
        recordRequest("inbound", tag, STATUS_RULE_MATCHED);
    }

    /**
     * 记录 Nacos 规则引擎触发 Fail-Safe 保活拦截（损坏 JSON / 非法语义 / 空白拦截 / 超限报文）
     */
    public void recordNacosFailSafe(@Nullable String dataId) {
        recordRequest("nacos", "failsafe", STATUS_NACOS_FAILSAFE);
    }

    /**
     * 获取当前活跃规则数
     */
    public double getActiveRulesCount() {
        if (ruleProvider != null) {
            List<TrafficRule> rules = ruleProvider.getActiveRules();
            return rules != null ? rules.size() : 0;
        }
        return 0;
    }

    public int getTrackedServiceCount() {
        return trackedServices.size();
    }

    public int getMaxDistinctServices() {
        return maxDistinctServices;
    }

    public long getServiceOverflowCount() {
        return serviceOverflowCount.sum();
    }

    public int getTrackedTagCount() {
        return trackedTags.size();
    }

    public int getMaxDistinctTags() {
        return maxDistinctTags;
    }

    public long getTagOverflowCount() {
        return tagOverflowCount.sum();
    }

    /**
     * 获取无锁统计与低基数水位摘要快照（供 {@code /actuator/traffic} 端点与健康探针消费）
     */
    public Map<String, Object> getMetricsSummary() {
        Map<String, Object> summary = new LinkedHashMap<>();
        summary.put("totalRequests", totalRequests.sum());
        summary.put("activeRulesCount", (int) getActiveRulesCount());
        summary.put("meterRegistryBound", isRegistryBound());

        Map<String, Long> statuses = new LinkedHashMap<>();
        statuses.put(STATUS_GRAY_HIT, getStatusCount(STATUS_GRAY_HIT));
        statuses.put(STATUS_BASELINE_HIT, getStatusCount(STATUS_BASELINE_HIT));
        statuses.put(STATUS_FALLBACK, getStatusCount(STATUS_FALLBACK));
        statuses.put(STATUS_FALLBACK_DENIED, getStatusCount(STATUS_FALLBACK_DENIED));
        statuses.put(STATUS_STRICT_BLOCKED, getStatusCount(STATUS_STRICT_BLOCKED));
        statuses.put(STATUS_WHITELIST_STRIPPED, getStatusCount(STATUS_WHITELIST_STRIPPED));
        statuses.put(STATUS_WHITELIST_REJECTED, getStatusCount(STATUS_WHITELIST_REJECTED));
        statuses.put(STATUS_RULE_MATCHED, getStatusCount(STATUS_RULE_MATCHED));
        statuses.put(STATUS_NACOS_FAILSAFE, getStatusCount(STATUS_NACOS_FAILSAFE));

        for (Map.Entry<String, LongAdder> entry : statusCounts.entrySet()) {
            if (!statuses.containsKey(entry.getKey())) {
                statuses.put(entry.getKey(), entry.getValue().sum());
            }
        }
        summary.put("statusCounts", statuses);

        Map<String, Object> cardinality = new LinkedHashMap<>();
        cardinality.put("trackedServices", getTrackedServiceCount());
        cardinality.put("maxDistinctServices", maxDistinctServices);
        cardinality.put("serviceOverflows", getServiceOverflowCount());
        cardinality.put("trackedTags", getTrackedTagCount());
        cardinality.put("maxDistinctTags", maxDistinctTags);
        cardinality.put("tagOverflows", getTagOverflowCount());
        summary.put("cardinality", cardinality);

        return Collections.unmodifiableMap(summary);
    }

    /**
     * 获取特定状态累计计数
     */
    public long getStatusCount(String status) {
        LongAdder adder = statusCounts.get(status);
        return adder != null ? adder.sum() : 0L;
    }

    /**
     * 获取总请求计数
     */
    public long getTotalRequests() {
        return totalRequests.sum();
    }

    /**
     * 重置所有内存计数器与维度追踪集（仅用于单元测试隔离）
     */
    public void reset() {
        totalRequests.reset();
        statusCounts.clear();
        cardinalityLock.lock();
        try {
            trackedServices.clear();
            trackedTags.clear();
            serviceOverflowCount.reset();
            tagOverflowCount.reset();
        } finally {
            if (cardinalityLock.isHeldByCurrentThread()) {
                cardinalityLock.unlock();
            }
        }
    }

    private String boundCardinality(String value,
                                    Set<String> reservedFixed,
                                    Set<String> tracked,
                                    int maxDistinct,
                                    LongAdder overflowCounter) {
        if (reservedFixed.contains(value) || tracked.contains(value)) {
            return value;
        }
        cardinalityLock.lock();
        try {
            if (tracked.contains(value)) {
                return value;
            }
            if (tracked.size() < maxDistinct) {
                tracked.add(value);
                return value;
            }
        } finally {
            if (cardinalityLock.isHeldByCurrentThread()) {
                cardinalityLock.unlock();
            }
        }
        overflowCounter.increment();
        return TrafficConstants.METRIC_TAG_OVERFLOW;
    }

    /**
     * 静态内部类物理隔离全部 Micrometer 字节码引用，缺失 Micrometer 依赖时绝不触发类加载
     */
    private static final class MicrometerBridge {

        static boolean isMeterRegistry(Object candidate) {
            return candidate instanceof io.micrometer.core.instrument.MeterRegistry;
        }

        static void registerActiveRulesGauge(Object registryObj, TrafficMetricsManager manager) {
            io.micrometer.core.instrument.MeterRegistry registry =
                    (io.micrometer.core.instrument.MeterRegistry) registryObj;
            io.micrometer.core.instrument.Gauge.builder(
                            METRIC_RULES_ACTIVE, manager, TrafficMetricsManager::getActiveRulesCount)
                    .description("当前内存中生效的流量灰度分流规则总数")
                    .register(registry);
        }

        static void incrementRequestCounter(Object registryObj, String service, String tag, String status) {
            io.micrometer.core.instrument.MeterRegistry registry =
                    (io.micrometer.core.instrument.MeterRegistry) registryObj;
            io.micrometer.core.instrument.Counter.builder(METRIC_REQUESTS_TOTAL)
                    .tag("service", service)
                    .tag("tag", tag)
                    .tag("status", status)
                    .description("全链路流量灰度调度与防护统计计数器")
                    .register(registry)
                    .increment();
        }
    }
}
