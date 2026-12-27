package io.github.atengk.cloud.dubbo.metrics;

import io.github.atengk.cloud.dubbo.overload.DubboOverloadListener;
import io.github.atengk.cloud.dubbo.properties.AtengDubboMetricsProperties;
import io.github.atengk.cloud.dubbo.properties.AtengDubboProperties;
import org.apache.dubbo.common.constants.CommonConstants;
import org.apache.dubbo.common.store.DataStore;
import org.apache.dubbo.rpc.model.ApplicationModel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.lang.Nullable;
import org.springframework.util.ClassUtils;
import org.springframework.util.StringUtils;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;

/**
 * Dubbo 全维度可观测指标与真实线程池水位统一管理器（类隔离零强依赖 Micrometer）
 * <p>
 * 对标 {@code ateng-cloud-feign} ({@code FeignMetricsManager}) 与 {@code ateng-cloud-nacos} ({@code NacosMetricsManager})：
 * 1. 类路径存在 Micrometer {@code MeterRegistry} 时，通过内部类隔离桥梁导出严格低基数 RPC 耗时、真实运行期线程池水位与 6 大治理事件计数器；
 * 2. 类路径缺失 Micrometer 时零 {@link NoClassDefFoundError} 平滑降级，持续维护内存只读线程池与治理计数快照供 {@code /actuator/dubboServices} 使用；
 * 3. 通过 {@link #registerLiveThreadPool} 实时登记与 {@link #refreshAndBindDubboExecutors()} 延迟补绑，彻底修复服务导出晚于 {@code MeterBinder.bindTo} 导致的漏绑缺陷。
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class DubboMetricsManager {

    private static final Logger log = LoggerFactory.getLogger(DubboMetricsManager.class);

    public static final String METRIC_RPC_CALLS = "dubbo.rpc.calls";
    public static final String METRIC_SLOW_CALLS = "dubbo.rpc.slow.calls";
    public static final String METRIC_THREADPOOL_REJECT = "dubbo.threadpool.reject";
    public static final String METRIC_THREADPOOL_ACTIVE = "dubbo.threadpool.active";
    public static final String METRIC_THREADPOOL_SIZE = "dubbo.threadpool.size";
    public static final String METRIC_THREADPOOL_CORE = "dubbo.threadpool.core";
    public static final String METRIC_THREADPOOL_MAX = "dubbo.threadpool.max";
    public static final String METRIC_THREADPOOL_QUEUE_SIZE = "dubbo.threadpool.queue.size";
    public static final String METRIC_THREADPOOL_COMPLETED = "dubbo.threadpool.completed";
    public static final String METRIC_SAME_TOKEN_REJECTED = "dubbo.rpc.same_token.rejected";
    public static final String METRIC_VALIDATION_REJECTED = "dubbo.rpc.validation.rejected";
    public static final String METRIC_CONTRACT_ASSERT_FAILURES = "dubbo.rpc.contract.assert.failures";
    public static final String METRIC_EXCEPTION_TRANSLATED = "dubbo.rpc.exception.translated";

    /**
     * Dubbo 3.3 Consumer 侧线程池在 DataStore 中的标准组件键
     */
    private static final String CONSUMER_EXECUTOR_COMPONENT_KEY = CommonConstants.EXECUTOR_SERVICE_COMPONENT_KEY + ".consumer";

    private static final int MAX_TAG_LENGTH = 96;

    private static final boolean MICROMETER_PRESENT = ClassUtils.isPresent(
            "io.micrometer.core.instrument.MeterRegistry", DubboMetricsManager.class.getClassLoader());

    private static final Map<String, ThreadPoolExecutor> LIVE_THREAD_POOLS = new ConcurrentHashMap<>();
    private static final Map<String, VirtualPoolSnapshotSupplier> LIVE_VIRTUAL_POOLS = new ConcurrentHashMap<>();
    private static final AtomicReference<DubboMetricsManager> ACTIVE_INSTANCE = new AtomicReference<>();

    @Nullable
    private final AtengDubboProperties properties;
    private final AtomicReference<Object> registryRef = new AtomicReference<>();
    private final Set<String> boundMeterPools = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean rejectCounterBound = new AtomicBoolean(false);

    private final LongAdder slowCallsCount = new LongAdder();
    private final LongAdder overloadRejectsCount = new LongAdder();
    private final LongAdder sameTokenRejectedCount = new LongAdder();
    private final LongAdder validationRejectedCount = new LongAdder();
    private final LongAdder contractAssertFailuresCount = new LongAdder();
    private final LongAdder exceptionTranslatedCount = new LongAdder();

    public DubboMetricsManager(@Nullable AtengDubboProperties properties) {
        this(properties, null);
    }

    public DubboMetricsManager(@Nullable AtengDubboProperties properties, @Nullable Object meterRegistry) {
        this.properties = properties;
        ACTIVE_INSTANCE.set(this);
        if (meterRegistry != null) {
            bindRegistry(meterRegistry);
        }
    }

    /**
     * 判断当前类路径是否存在 Micrometer {@code MeterRegistry}
     *
     * @return 存在返回 {@code true}
     */
    public static boolean isMicrometerPresent() {
        return MICROMETER_PRESENT;
    }

    /**
     * 将本指标管理器绑定至 {@code MeterRegistry}（参数类型声明为 {@link Object} 以保证缺失 Micrometer 时绝对类隔离）
     *
     * @param meterRegistry Micrometer {@code MeterRegistry} 实例
     */
    public void bindRegistry(@Nullable Object meterRegistry) {
        if (!MICROMETER_PRESENT || meterRegistry == null) {
            return;
        }
        if (!MicrometerBridge.isMeterRegistry(meterRegistry)) {
            return;
        }
        Object previous = registryRef.getAndSet(meterRegistry);
        if (previous != meterRegistry) {
            boundMeterPools.clear();
            rejectCounterBound.set(false);
        }
        if (isOverloadMetricsEnabled() && rejectCounterBound.compareAndSet(false, true)) {
            MicrometerBridge.registerRejectCounter(meterRegistry, this);
        }
        refreshAndBindDubboExecutors();
    }

    /**
     * 主动扫描 Dubbo 3.3 {@link ApplicationModel} 中所有 Provider / Consumer 线程池以及实时注册表并完成延迟补绑
     */
    public void refreshAndBindDubboExecutors() {
        Object registry = registryRef.get();
        if (MICROMETER_PRESENT && registry != null && isOverloadMetricsEnabled()) {
            for (Map.Entry<String, ThreadPoolExecutor> entry : LIVE_THREAD_POOLS.entrySet()) {
                bindSingleExecutorIfAbsent(registry, entry.getKey(), entry.getValue());
            }
            for (Map.Entry<String, VirtualPoolSnapshotSupplier> entry : LIVE_VIRTUAL_POOLS.entrySet()) {
                bindVirtualPoolIfAbsent(registry, entry.getKey(), entry.getValue());
            }
        }

        try {
            ApplicationModel appModel = ApplicationModel.defaultModel();
            if (appModel == null || appModel.isDestroyed()) {
                return;
            }
            DataStore dataStore = appModel.getExtensionLoader(DataStore.class).getDefaultExtension();
            if (dataStore == null) {
                return;
            }
            scanDataStoreComponent(dataStore, CommonConstants.EXECUTOR_SERVICE_COMPONENT_KEY, "provider", registry);
            scanDataStoreComponent(dataStore, CONSUMER_EXECUTOR_COMPONENT_KEY, "consumer", registry);
        } catch (Throwable t) {
            log.debug("[DUBBO-METRICS] 扫描 Dubbo 运行期线程池提示: {}", t.getMessage());
        }
    }

    private void scanDataStoreComponent(DataStore dataStore, String componentKey, String rolePrefix, @Nullable Object registry) {
        Map<String, Object> executors = dataStore.get(componentKey);
        if (executors == null || executors.isEmpty()) {
            return;
        }
        for (Map.Entry<String, Object> entry : executors.entrySet()) {
            if (entry.getValue() instanceof ThreadPoolExecutor executor) {
                String poolKey = rolePrefix + ":" + entry.getKey();
                LIVE_THREAD_POOLS.putIfAbsent(poolKey, executor);
                if (MICROMETER_PRESENT && registry != null && isOverloadMetricsEnabled()) {
                    bindSingleExecutorIfAbsent(registry, poolKey, executor);
                }
            }
        }
    }

    /**
     * 供 {@code DubboOverloadThreadPool} 在创建线程池瞬间实时登记，彻底消除启动时序漏绑
     *
     * @param poolName 线程池标识
     * @param executor 线程池实例
     */
    public static void registerLiveThreadPool(String poolName, ThreadPoolExecutor executor) {
        if (executor == null) {
            return;
        }
        String key = StringUtils.hasText(poolName) ? poolName.trim() : "overload";
        LIVE_THREAD_POOLS.put(key, executor);
        DubboMetricsManager active = ACTIVE_INSTANCE.get();
        if (active != null && MICROMETER_PRESENT) {
            Object registry = active.registryRef.get();
            if (registry != null && active.isOverloadMetricsEnabled()) {
                active.bindSingleExecutorIfAbsent(registry, key, executor);
            }
        }
    }

    /**
     * 注销已登记的平台线程池（与 {@link #registerLiveThreadPool} 对称清理）
     *
     * @param poolName 线程池标识
     */
    public static void unregisterLiveThreadPool(String poolName) {
        if (StringUtils.hasText(poolName)) {
            LIVE_THREAD_POOLS.remove(poolName.trim());
        }
    }

    /**
     * 登记受限虚拟线程过载池状态快照提供器（同步实时绑定 Micrometer Gauge 并供 {@code /actuator/dubboServices} 实时展示）
     *
     * @param poolName 池名称
     * @param supplier 实时状态快照提供器
     */
    public static void registerLiveVirtualPool(String poolName, VirtualPoolSnapshotSupplier supplier) {
        if (supplier == null) {
            return;
        }
        String key = StringUtils.hasText(poolName) ? poolName.trim() : "virtual-overload";
        LIVE_VIRTUAL_POOLS.put(key, supplier);
        DubboMetricsManager active = ACTIVE_INSTANCE.get();
        if (active != null && MICROMETER_PRESENT) {
            Object registry = active.registryRef.get();
            if (registry != null && active.isOverloadMetricsEnabled()) {
                active.bindVirtualPoolIfAbsent(registry, key, supplier);
            }
        }
    }

    /**
     * 注销已登记的虚拟线程过载池（与 {@link #registerLiveVirtualPool} 对称清理）
     *
     * @param poolName 池名称
     */
    public static void unregisterLiveVirtualPool(String poolName) {
        if (StringUtils.hasText(poolName)) {
            LIVE_VIRTUAL_POOLS.remove(poolName.trim());
        }
    }

    /**
     * 手动显式注册一个受管线程池至当前管理器与 Micrometer
     *
     * @param meterRegistry Micrometer 注册表对象（可空，默认使用已绑定注册表）
     * @param poolName      线程池名称
     * @param executor      线程池实例
     */
    public void registerCustomExecutor(@Nullable Object meterRegistry, String poolName, ThreadPoolExecutor executor) {
        if (executor == null) {
            return;
        }
        String key = StringUtils.hasText(poolName) ? poolName.trim() : "custom";
        LIVE_THREAD_POOLS.put(key, executor);
        Object target = meterRegistry != null ? meterRegistry : registryRef.get();
        if (MICROMETER_PRESENT && target != null && MicrometerBridge.isMeterRegistry(target) && isOverloadMetricsEnabled()) {
            bindSingleExecutorIfAbsent(target, key, executor);
        }
    }

    private void bindSingleExecutorIfAbsent(Object registry, String poolName, ThreadPoolExecutor executor) {
        if (!boundMeterPools.add(poolName)) {
            return;
        }
        MicrometerBridge.registerExecutorGauges(registry, sanitizeTag(poolName), executor);
        log.debug("[DUBBO-METRICS] 成功绑定 Dubbo 线程池指标监控: pool={}", poolName);
    }

    private void bindVirtualPoolIfAbsent(Object registry, String poolName, VirtualPoolSnapshotSupplier supplier) {
        if (!boundMeterPools.add("virtual:" + poolName)) {
            return;
        }
        MicrometerBridge.registerVirtualPoolGauges(registry, sanitizeTag(poolName), supplier);
        log.debug("[DUBBO-METRICS] 成功绑定 Dubbo 虚拟线程过载池指标监控: pool={}", poolName);
    }

    /**
     * 记录一次 Unary RPC 调用耗时（低基数 {@code dubbo.rpc.calls} Timer）
     *
     * @param side        调用角色 ({@code consumer} / {@code provider})
     * @param serviceName 接口全限定名
     * @param methodName  方法名
     * @param outcome     调用结果 ({@code success} / {@code error})
     * @param elapsedMs   耗时（毫秒）
     */
    public void recordRpcCall(String side, String serviceName, String methodName, String outcome, long elapsedMs) {
        if (!MICROMETER_PRESENT || !isRpcTimerEnabled()) {
            return;
        }
        Object registry = registryRef.get();
        if (registry == null) {
            return;
        }
        MicrometerBridge.recordRpcTimer(
                registry,
                sanitizeTag(side),
                sanitizeTag(serviceName),
                sanitizeTag(methodName),
                sanitizeTag(outcome),
                Math.max(0L, elapsedMs)
        );
    }

    /**
     * 记录一次 RPC 慢调用告警计数
     *
     * @param side        调用角色
     * @param serviceName 接口全限定名
     * @param methodName  方法名
     * @param outcome     调用结果 ({@code success} / {@code error})
     */
    public void recordSlowCall(String side, String serviceName, String methodName, String outcome) {
        slowCallsCount.increment();
        Object registry = registryRef.get();
        if (MICROMETER_PRESENT && registry != null && isMetricsEnabled()) {
            MicrometerBridge.incrementSlowCall(
                    registry,
                    sanitizeTag(side),
                    sanitizeTag(serviceName),
                    sanitizeTag(methodName),
                    sanitizeTag(outcome)
            );
        }
    }

    /**
     * 记录一次过载拒绝事件（单一记账归口使用）
     */
    public void recordOverloadReject() {
        overloadRejectsCount.increment();
    }

    /**
     * 记录一次零信任 Same-Token 校验拒绝事件
     *
     * @param reason 拒绝原因 ({@code missing} / {@code invalid} / {@code no_provider} / {@code provider_error})
     */
    public void recordSameTokenRejected(String reason) {
        sameTokenRejectedCount.increment();
        Object registry = registryRef.get();
        if (MICROMETER_PRESENT && registry != null && isMetricsEnabled()) {
            MicrometerBridge.incrementSameTokenRejected(registry, sanitizeTag(reason));
        }
    }

    /**
     * 记录一次 JSR-303 参数校验拦截事件
     *
     * @param side        调用角色
     * @param serviceName 接口全限定名
     * @param methodName  方法名
     */
    public void recordValidationRejected(String side, String serviceName, String methodName) {
        validationRejectedCount.increment();
        Object registry = registryRef.get();
        if (MICROMETER_PRESENT && registry != null && isMetricsEnabled()) {
            MicrometerBridge.incrementValidationRejected(
                    registry, sanitizeTag(side), sanitizeTag(serviceName), sanitizeTag(methodName));
        }
    }

    /**
     * 记录一次双模契约断言失败事件
     *
     * @param serviceName 接口全限定名
     * @param methodName  方法名
     * @param reason      断言原因 ({@code non_200} / {@code null_result} / {@code null_primitive})
     */
    public void recordContractAssertFailure(String serviceName, String methodName, String reason) {
        contractAssertFailuresCount.increment();
        Object registry = registryRef.get();
        if (MICROMETER_PRESENT && registry != null && isMetricsEnabled()) {
            MicrometerBridge.incrementContractAssertFailure(
                    registry, sanitizeTag(serviceName), sanitizeTag(methodName), sanitizeTag(reason));
        }
    }

    /**
     * 记录一次异常转译或不可信 cause 剥离事件
     *
     * @param side 角色 ({@code provider} / {@code consumer})
     * @param type 转译分类 ({@code untrusted_cause_sanitized} / {@code unknown_translated} / {@code sentinel_block} / {@code consumer_rpc})
     */
    public void recordExceptionTranslated(String side, String type) {
        exceptionTranslatedCount.increment();
        Object registry = registryRef.get();
        if (MICROMETER_PRESENT && registry != null && isMetricsEnabled()) {
            MicrometerBridge.incrementExceptionTranslated(registry, sanitizeTag(side), sanitizeTag(type));
        }
    }

    /**
     * 读取实时线程池水位快照（供 {@code /actuator/dubboServices} 端点只读诊断）
     *
     * @return 不可变线程池快照列表
     */
    public List<Map<String, Object>> getThreadPoolsSnapshot() {
        refreshAndBindDubboExecutors();
        List<Map<String, Object>> snapshots = new ArrayList<>();
        for (Map.Entry<String, ThreadPoolExecutor> entry : LIVE_THREAD_POOLS.entrySet()) {
            ThreadPoolExecutor exec = entry.getValue();
            if (exec.isShutdown()) {
                continue;
            }
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("pool", entry.getKey());
            item.put("type", "platform");
            item.put("active", exec.getActiveCount());
            item.put("poolSize", exec.getPoolSize());
            item.put("core", exec.getCorePoolSize());
            item.put("max", exec.getMaximumPoolSize());
            item.put("queueSize", exec.getQueue() != null ? exec.getQueue().size() : 0);
            item.put("completed", exec.getCompletedTaskCount());
            snapshots.add(Collections.unmodifiableMap(item));
        }
        for (Map.Entry<String, VirtualPoolSnapshotSupplier> entry : LIVE_VIRTUAL_POOLS.entrySet()) {
            Map<String, Object> vItem = entry.getValue().snapshot();
            if (vItem != null && !vItem.isEmpty()) {
                snapshots.add(Collections.unmodifiableMap(vItem));
            }
        }
        return Collections.unmodifiableList(snapshots);
    }

    /**
     * 读取 6 大治理事件计数内存只读快照（无 Micrometer 依赖时同样可用）
     *
     * @return 不可变治理事件计数映射
     */
    public Map<String, Long> getGovernanceCountersSnapshot() {
        Map<String, Long> counters = new LinkedHashMap<>();
        counters.put("slowCalls", slowCallsCount.sum());
        counters.put("overloadRejects", Math.max(overloadRejectsCount.sum(), DubboOverloadListener.getRejectedCount()));
        counters.put("sameTokenRejected", sameTokenRejectedCount.sum());
        counters.put("validationRejected", validationRejectedCount.sum());
        counters.put("contractAssertFailures", contractAssertFailuresCount.sum());
        counters.put("exceptionTranslated", exceptionTranslatedCount.sum());
        return Collections.unmodifiableMap(counters);
    }

    public boolean isMeterRegistryAvailable() {
        return registryRef.get() != null;
    }

    @Nullable
    public static DubboMetricsManager getActiveInstance() {
        return ACTIVE_INSTANCE.get();
    }

    /**
     * 重置全局静态注册状态（仅供单元测试隔离清理）
     */
    public static void resetGlobalState() {
        ACTIVE_INSTANCE.set(null);
        LIVE_THREAD_POOLS.clear();
        LIVE_VIRTUAL_POOLS.clear();
    }

    private boolean isMetricsEnabled() {
        if (properties == null) {
            return true;
        }
        if (!properties.isEnabled()) {
            return false;
        }
        AtengDubboMetricsProperties metricsProps = properties.getMetrics();
        return metricsProps == null || metricsProps.isEnabled();
    }

    private boolean isOverloadMetricsEnabled() {
        if (!isMetricsEnabled()) {
            return false;
        }
        return properties == null
                || properties.getOverload() == null
                || properties.getOverload().isMetricsEnabled();
    }

    private boolean isRpcTimerEnabled() {
        if (!isMetricsEnabled()) {
            return false;
        }
        AtengDubboMetricsProperties metricsProps = properties != null ? properties.getMetrics() : null;
        return metricsProps == null || metricsProps.isRecordRpcTimer();
    }

    private static String sanitizeTag(@Nullable String raw) {
        if (!StringUtils.hasText(raw)) {
            return "unknown";
        }
        String trimmed = raw.trim();
        return trimmed.length() <= MAX_TAG_LENGTH ? trimmed : trimmed.substring(0, MAX_TAG_LENGTH);
    }

    /**
     * 虚拟线程过载保护池状态快照回调接口
     */
    @FunctionalInterface
    public interface VirtualPoolSnapshotSupplier {
        Map<String, Object> snapshot();
    }

    /**
     * Micrometer 字节码隔离委托类（仅当类路径存在 {@code MeterRegistry} 时才会被 JVM 加载）
     */
    private static final class MicrometerBridge {

        private static boolean isMeterRegistry(Object candidate) {
            return candidate instanceof io.micrometer.core.instrument.MeterRegistry;
        }

        private static void registerRejectCounter(Object registryObj, DubboMetricsManager owner) {
            io.micrometer.core.instrument.MeterRegistry registry = (io.micrometer.core.instrument.MeterRegistry) registryObj;
            io.micrometer.core.instrument.FunctionCounter.builder(
                            METRIC_THREADPOOL_REJECT, owner, m -> DubboOverloadListener.getRejectedCount())
                    .description("Dubbo 线程池触发过载保护拒绝任务的总累计计数")
                    .register(registry);
        }

        private static void registerExecutorGauges(Object registryObj, String poolTag, ThreadPoolExecutor executor) {
            io.micrometer.core.instrument.MeterRegistry registry = (io.micrometer.core.instrument.MeterRegistry) registryObj;
            Iterable<io.micrometer.core.instrument.Tag> tags = io.micrometer.core.instrument.Tags.of("pool", poolTag);
            io.micrometer.core.instrument.Gauge.builder(METRIC_THREADPOOL_ACTIVE, executor, ThreadPoolExecutor::getActiveCount)
                    .tags(tags).description("Dubbo 线程池当前活跃线程数").register(registry);
            io.micrometer.core.instrument.Gauge.builder(METRIC_THREADPOOL_SIZE, executor, ThreadPoolExecutor::getPoolSize)
                    .tags(tags).description("Dubbo 线程池当前物理线程数").register(registry);
            io.micrometer.core.instrument.Gauge.builder(METRIC_THREADPOOL_CORE, executor, ThreadPoolExecutor::getCorePoolSize)
                    .tags(tags).description("Dubbo 线程池核心线程数").register(registry);
            io.micrometer.core.instrument.Gauge.builder(METRIC_THREADPOOL_MAX, executor, ThreadPoolExecutor::getMaximumPoolSize)
                    .tags(tags).description("Dubbo 线程池最大线程数").register(registry);
            io.micrometer.core.instrument.Gauge.builder(METRIC_THREADPOOL_QUEUE_SIZE, executor,
                            e -> e.getQueue() != null ? e.getQueue().size() : 0)
                    .tags(tags).description("Dubbo 线程池工作队列当前积压任务数").register(registry);
            io.micrometer.core.instrument.Gauge.builder(METRIC_THREADPOOL_COMPLETED, executor, ThreadPoolExecutor::getCompletedTaskCount)
                    .tags(tags).description("Dubbo 线程池已完成任务总数").register(registry);
        }

        private static void registerVirtualPoolGauges(Object registryObj, String poolTag, VirtualPoolSnapshotSupplier supplier) {
            io.micrometer.core.instrument.MeterRegistry registry = (io.micrometer.core.instrument.MeterRegistry) registryObj;
            Iterable<io.micrometer.core.instrument.Tag> tags = io.micrometer.core.instrument.Tags.of("pool", poolTag, "type", "virtual");
            io.micrometer.core.instrument.Gauge.builder(METRIC_THREADPOOL_ACTIVE, supplier,
                            s -> readNumericSnapshotField(s, "active"))
                    .tags(tags).description("Dubbo 虚拟线程过载池当前活跃并发任务数").register(registry);
            io.micrometer.core.instrument.Gauge.builder(METRIC_THREADPOOL_MAX, supplier,
                            s -> readNumericSnapshotField(s, "maxConcurrency"))
                    .tags(tags).description("Dubbo 虚拟线程过载池最大并发许可上限").register(registry);
            io.micrometer.core.instrument.Gauge.builder(METRIC_THREADPOOL_COMPLETED, supplier,
                            s -> readNumericSnapshotField(s, "completed"))
                    .tags(tags).description("Dubbo 虚拟线程过载池已完成任务总数").register(registry);
        }

        private static double readNumericSnapshotField(VirtualPoolSnapshotSupplier supplier, String field) {
            try {
                Map<String, Object> snap = supplier.snapshot();
                if (snap != null && snap.get(field) instanceof Number n) {
                    return n.doubleValue();
                }
            } catch (Throwable ignored) {
                return 0.0;
            }
            return 0.0;
        }

        private static void recordRpcTimer(Object registryObj, String side, String service, String method, String outcome, long elapsedMs) {
            io.micrometer.core.instrument.MeterRegistry registry = (io.micrometer.core.instrument.MeterRegistry) registryObj;
            io.micrometer.core.instrument.Timer.builder(METRIC_RPC_CALLS)
                    .description("Dubbo Unary RPC 调用耗时分布")
                    .tag("side", side)
                    .tag("service", service)
                    .tag("method", method)
                    .tag("outcome", outcome)
                    .register(registry)
                    .record(elapsedMs, TimeUnit.MILLISECONDS);
        }

        private static void incrementSlowCall(Object registryObj, String side, String service, String method, String outcome) {
            io.micrometer.core.instrument.MeterRegistry registry = (io.micrometer.core.instrument.MeterRegistry) registryObj;
            io.micrometer.core.instrument.Counter.builder(METRIC_SLOW_CALLS)
                    .description("Dubbo RPC 慢调用累计次数")
                    .tag("side", side)
                    .tag("service", service)
                    .tag("method", method)
                    .tag("outcome", outcome)
                    .register(registry)
                    .increment();
        }

        private static void incrementSameTokenRejected(Object registryObj, String reason) {
            io.micrometer.core.instrument.MeterRegistry registry = (io.micrometer.core.instrument.MeterRegistry) registryObj;
            io.micrometer.core.instrument.Counter.builder(METRIC_SAME_TOKEN_REJECTED)
                    .description("Dubbo 入站零信任 Same-Token 校验拒绝次数")
                    .tag("reason", reason)
                    .register(registry)
                    .increment();
        }

        private static void incrementValidationRejected(Object registryObj, String side, String service, String method) {
            io.micrometer.core.instrument.MeterRegistry registry = (io.micrometer.core.instrument.MeterRegistry) registryObj;
            io.micrometer.core.instrument.Counter.builder(METRIC_VALIDATION_REJECTED)
                    .description("Dubbo JSR-303 参数校验快速失败拦截次数")
                    .tag("side", side)
                    .tag("service", service)
                    .tag("method", method)
                    .register(registry)
                    .increment();
        }

        private static void incrementContractAssertFailure(Object registryObj, String service, String method, String reason) {
            io.micrometer.core.instrument.MeterRegistry registry = (io.micrometer.core.instrument.MeterRegistry) registryObj;
            io.micrometer.core.instrument.Counter.builder(METRIC_CONTRACT_ASSERT_FAILURES)
                    .description("Dubbo 消费端双模契约断言失败转译次数")
                    .tag("service", service)
                    .tag("method", method)
                    .tag("reason", reason)
                    .register(registry)
                    .increment();
        }

        private static void incrementExceptionTranslated(Object registryObj, String side, String type) {
            io.micrometer.core.instrument.MeterRegistry registry = (io.micrometer.core.instrument.MeterRegistry) registryObj;
            io.micrometer.core.instrument.Counter.builder(METRIC_EXCEPTION_TRANSLATED)
                    .description("Dubbo 因果异常转译或不可信 cause 安全剥离累计次数")
                    .tag("side", side)
                    .tag("type", type)
                    .register(registry)
                    .increment();
        }
    }
}
