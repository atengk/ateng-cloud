package io.github.atengk.cloud.nacos.metrics;

import io.github.atengk.boot.core.concurrent.ConcurrentLruCache;
import io.github.atengk.cloud.nacos.event.NacosConnectionEvent;
import io.github.atengk.cloud.nacos.lifecycle.NacosInstanceLifecycleState;
import io.github.atengk.cloud.nacos.lifecycle.NacosLifecycleStateMachine;
import io.github.atengk.cloud.nacos.metadata.NacosMetadataProvider;
import io.github.atengk.cloud.nacos.metadata.NacosWarmupHelper;
import io.github.atengk.cloud.nacos.properties.AtengNacosProperties;
import io.github.atengk.cloud.nacos.template.NacosTemplate;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.core.env.Environment;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;

import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;

/**
 * Nacos 基础设施与配置治理 Micrometer 全维监控标尺
 *
 * <p>向 Micrometer / Prometheus 导出全维度核心指标：
 * <ul>
 *     <li>{@code nacos.grpc.connection.status} (Gauge)：Nacos gRPC 连接与配置服务连通状态（1: UP，0: DOWN）</li>
 *     <li>{@code nacos.grpc.disconnect.total} (Counter)：gRPC 长连接断连抖动总次数</li>
 *     <li>{@code nacos.config.refresh.total} (Counter)：配置动态热更触发总次数</li>
 *     <li>{@code nacos.config.refresh.failure} (Counter)：配置动态热更失败计数</li>
 *     <li>{@code nacos.config.refresh.duration} (Timer)：配置动态热更端到端执行耗时分布</li>
 *     <li>{@code nacos.instances.healthy} (Gauge)：当前微服务健康实例数（内置 5s 单飞 TTL 缓存，防止 Prometheus 抓取触发高频远程调用）</li>
 *     <li>{@code nacos.lifecycle.state} (Gauge)：当前节点生命周期状态（1.0: UP，0.5: DRAINING，0.0: OUT_OF_SERVICE）</li>
 *     <li>{@code nacos.instance.warmup.remaining.seconds} (Gauge)：当前节点启动平滑预热窗口剩余秒数</li>
 *     <li>{@code nacos.subscriptions.active} (Gauge)：当前进程活跃的编程式受管订阅数（配置订阅 + 实例订阅）</li>
 * </ul>
 * 具备 {@code MeterRegistry} 为空时的静默防御与无异常降级机制。</p>
 *
 * @author Ateng
 * @since 2026-10-27
 */
public class NacosMetricsManager {

    private static final Logger log = LoggerFactory.getLogger(NacosMetricsManager.class);

    public static final String METRIC_GRPC_CONNECTION_STATUS = "nacos.grpc.connection.status";
    public static final String METRIC_GRPC_DISCONNECT_TOTAL = "nacos.grpc.disconnect.total";
    public static final String METRIC_CONFIG_REFRESH_TOTAL = "nacos.config.refresh.total";
    public static final String METRIC_CONFIG_REFRESH_FAILURE = "nacos.config.refresh.failure";
    public static final String METRIC_CONFIG_REFRESH_DURATION = "nacos.config.refresh.duration";
    public static final String METRIC_INSTANCES_HEALTHY = "nacos.instances.healthy";
    public static final String METRIC_LIFECYCLE_STATE = "nacos.lifecycle.state";
    public static final String METRIC_WARMUP_REMAINING_SECONDS = "nacos.instance.warmup.remaining.seconds";
    public static final String METRIC_SUBSCRIPTIONS_ACTIVE = "nacos.subscriptions.active";

    private static final Duration DEFAULT_HEALTHY_INSTANCES_CACHE_TTL = Duration.ofSeconds(5);

    private final MeterRegistry meterRegistry;
    private final ObjectProvider<NacosTemplate> nacosTemplateProvider;
    private final ObjectProvider<NacosLifecycleStateMachine> stateMachineProvider;
    private final ObjectProvider<NacosMetadataProvider> metadataProvider;
    private final AtengNacosProperties properties;
    private final String serviceName;
    private final ConcurrentMap<String, Boolean> moduleConnectionStatus = new ConcurrentHashMap<>();

    /**
     * 健康实例计数短周期单飞缓存（5 秒 TTL），阻断高频 Prometheus 抓取放大为 Nacos 远端 RPC 压力
     */
    private final ConcurrentLruCache<String, Double> healthyInstancesCache;

    private Counter grpcDisconnectCounter;
    private Counter refreshTotalCounter;
    private Counter refreshFailureCounter;
    private Timer refreshDurationTimer;

    public NacosMetricsManager(@Nullable MeterRegistry meterRegistry,
                               ObjectProvider<NacosTemplate> nacosTemplateProvider,
                               ObjectProvider<NacosLifecycleStateMachine> stateMachineProvider,
                               Environment environment) {
        this(meterRegistry, nacosTemplateProvider, stateMachineProvider, environment, null, null);
    }

    public NacosMetricsManager(@Nullable MeterRegistry meterRegistry,
                               ObjectProvider<NacosTemplate> nacosTemplateProvider,
                               ObjectProvider<NacosLifecycleStateMachine> stateMachineProvider,
                               Environment environment,
                               @Nullable ObjectProvider<NacosMetadataProvider> metadataProvider,
                               @Nullable AtengNacosProperties properties) {
        this(meterRegistry, nacosTemplateProvider, stateMachineProvider, environment, metadataProvider, properties,
                DEFAULT_HEALTHY_INSTANCES_CACHE_TTL);
    }

    public NacosMetricsManager(@Nullable MeterRegistry meterRegistry,
                               ObjectProvider<NacosTemplate> nacosTemplateProvider,
                               ObjectProvider<NacosLifecycleStateMachine> stateMachineProvider,
                               Environment environment,
                               @Nullable ObjectProvider<NacosMetadataProvider> metadataProvider,
                               @Nullable AtengNacosProperties properties,
                               Duration healthyInstancesCacheTtl) {
        this.meterRegistry = meterRegistry;
        this.nacosTemplateProvider = nacosTemplateProvider;
        this.stateMachineProvider = stateMachineProvider;
        this.metadataProvider = metadataProvider;
        this.properties = properties;
        this.serviceName = resolveServiceName(environment);
        Duration effectiveTtl = (healthyInstancesCacheTtl != null && !healthyInstancesCacheTtl.isNegative())
                ? healthyInstancesCacheTtl
                : DEFAULT_HEALTHY_INSTANCES_CACHE_TTL;
        this.healthyInstancesCache = new ConcurrentLruCache<>(16, effectiveTtl);

        if (this.meterRegistry != null) {
            registerMetrics();
        } else {
            log.debug("MeterRegistry not present. Nacos Micrometer metrics registration skipped.");
        }
    }

    private String resolveServiceName(Environment environment) {
        if (environment == null) {
            return "unknown";
        }
        String name = environment.getProperty("spring.application.name");
        return StringUtils.hasText(name) ? name : "unknown";
    }

    private void registerMetrics() {
        // 1. nacos.grpc.connection.status (Gauge)
        Gauge.builder(METRIC_GRPC_CONNECTION_STATUS, this, NacosMetricsManager::getGrpcConnectionStatus)
                .description("Nacos gRPC connection and config server status (1: UP/connected, 0: DOWN/disconnected)")
                .tag("service", serviceName)
                .register(meterRegistry);

        // 1.1 nacos.grpc.disconnect.total (Counter)
        this.grpcDisconnectCounter = Counter.builder(METRIC_GRPC_DISCONNECT_TOTAL)
                .description("Total count of Nacos gRPC connection disconnections (network flappings)")
                .tag("service", serviceName)
                .register(meterRegistry);

        // 2. nacos.config.refresh.total (Counter)
        this.refreshTotalCounter = Counter.builder(METRIC_CONFIG_REFRESH_TOTAL)
                .description("Total count of Nacos dynamic config refresh triggers")
                .tag("service", serviceName)
                .register(meterRegistry);

        // 3. nacos.config.refresh.failure (Counter)
        this.refreshFailureCounter = Counter.builder(METRIC_CONFIG_REFRESH_FAILURE)
                .description("Total count of Nacos dynamic config refresh failures")
                .tag("service", serviceName)
                .register(meterRegistry);

        // 3.1 nacos.config.refresh.duration (Timer)
        this.refreshDurationTimer = Timer.builder(METRIC_CONFIG_REFRESH_DURATION)
                .description("Execution latency distribution of Nacos dynamic config refresh")
                .tag("service", serviceName)
                .register(meterRegistry);

        // 4. nacos.instances.healthy (Gauge)
        Gauge.builder(METRIC_INSTANCES_HEALTHY, this, NacosMetricsManager::getHealthyInstancesCount)
                .description("Number of healthy instances registered in Nacos for current service")
                .tag("service", serviceName)
                .register(meterRegistry);

        // 5. nacos.lifecycle.state (Gauge)
        Gauge.builder(METRIC_LIFECYCLE_STATE, this, NacosMetricsManager::getLifecycleState)
                .description("Nacos instance graceful lifecycle state (1: UP, 0.5: DRAINING, 0: OUT_OF_SERVICE)")
                .tag("service", serviceName)
                .register(meterRegistry);

        // 6. nacos.instance.warmup.remaining.seconds (Gauge)
        Gauge.builder(METRIC_WARMUP_REMAINING_SECONDS, this, NacosMetricsManager::getWarmupRemainingSeconds)
                .description("Remaining seconds of Nacos instance startup preheating window")
                .tag("service", serviceName)
                .register(meterRegistry);

        // 7. nacos.subscriptions.active (Gauge)
        Gauge.builder(METRIC_SUBSCRIPTIONS_ACTIVE, this, NacosMetricsManager::getActiveSubscriptionsCount)
                .description("Number of active managed programmatic Nacos config and instance subscriptions")
                .tag("service", serviceName)
                .register(meterRegistry);

        log.info("ateng-cloud Nacos Micrometer metrics registered successfully: service={}", serviceName);
    }

    /**
     * 读取 Nacos gRPC 与配置服务连接状态标尺
     */
    public double getGrpcConnectionStatus() {
        if (moduleConnectionStatus.containsValue(Boolean.FALSE)) {
            return 0.0;
        }
        try {
            NacosTemplate template = nacosTemplateProvider != null ? nacosTemplateProvider.getIfAvailable() : null;
            if (template != null) {
                if (template.isConfigAvailable()) {
                    String status = template.getConfigServerStatus();
                    return "UP".equalsIgnoreCase(status) ? 1.0 : 0.0;
                }
                return template.isDiscoveryAvailable() ? 1.0 : 0.0;
            }
        } catch (Exception ex) {
            log.debug("Error probing Nacos gRPC connection status: {}", ex.getMessage());
        }
        return (!moduleConnectionStatus.isEmpty() && !moduleConnectionStatus.containsValue(Boolean.FALSE)) ? 1.0 : 0.0;
    }

    /**
     * 记录一次 gRPC 长连接断开事件（强类型枚举重载）
     *
     * @param moduleType    模块类型
     * @param serverAddress 远端服务地址
     */
    public void recordGrpcDisconnect(NacosConnectionEvent.ModuleType moduleType, @Nullable String serverAddress) {
        recordGrpcDisconnect(moduleType != null ? moduleType.name() : null, serverAddress);
    }

    /**
     * 记录一次 gRPC 长连接断开事件
     *
     * @param moduleType    模块类型 (NAMING / CONFIG)
     * @param serverAddress 远端服务地址
     */
    public void recordGrpcDisconnect(String moduleType, @Nullable String serverAddress) {
        String key = StringUtils.hasText(moduleType) ? moduleType.trim().toUpperCase() : "DEFAULT";
        moduleConnectionStatus.put(key, Boolean.FALSE);
        if (grpcDisconnectCounter != null) {
            grpcDisconnectCounter.increment();
        }
        log.warn("[ateng-cloud-nacos] Recorded Nacos gRPC connection disconnect [module: {}, server: {}]",
                moduleType, serverAddress);
    }

    /**
     * 记录一次 gRPC 长连接重连恢复事件（强类型枚举重载）
     *
     * @param moduleType    模块类型
     * @param serverAddress 远端服务地址
     */
    public void recordGrpcConnect(NacosConnectionEvent.ModuleType moduleType, @Nullable String serverAddress) {
        recordGrpcConnect(moduleType != null ? moduleType.name() : null, serverAddress);
    }

    /**
     * 记录一次 gRPC 长连接重连恢复事件
     *
     * @param moduleType    模块类型 (NAMING / CONFIG)
     * @param serverAddress 远端服务地址
     */
    public void recordGrpcConnect(String moduleType, @Nullable String serverAddress) {
        String key = StringUtils.hasText(moduleType) ? moduleType.trim().toUpperCase() : "DEFAULT";
        moduleConnectionStatus.put(key, Boolean.TRUE);
        log.info("[ateng-cloud-nacos] Recorded Nacos gRPC connection restored [module: {}, server: {}]",
                moduleType, serverAddress);
    }

    /**
     * 查询指定模块的 gRPC 连接状态（强类型枚举重载）
     *
     * @param moduleType 模块类型
     * @return 该模块是否处于连接状态
     */
    public boolean isModuleConnected(NacosConnectionEvent.ModuleType moduleType) {
        return isModuleConnected(moduleType != null ? moduleType.name() : null);
    }

    /**
     * 查询指定模块的 gRPC 连接状态（与 {@link #getGrpcConnectionStatus()} 口径一致）
     *
     * @param moduleType 模块标识（如 NAMING / CONFIG）
     * @return 该模块是否处于连接状态
     */
    public boolean isModuleConnected(String moduleType) {
        String key = StringUtils.hasText(moduleType) ? moduleType.trim().toUpperCase() : "DEFAULT";
        Boolean recorded = moduleConnectionStatus.get(key);
        if (recorded != null) {
            return recorded;
        }
        try {
            NacosTemplate template = nacosTemplateProvider != null ? nacosTemplateProvider.getIfAvailable() : null;
            if (template != null) {
                if ("CONFIG".equals(key) && template.isConfigAvailable()) {
                    return "UP".equalsIgnoreCase(template.getConfigServerStatus());
                }
                if ("NAMING".equals(key)) {
                    return template.isDiscoveryAvailable();
                }
            }
        } catch (Exception ex) {
            log.debug("Error probing module '{}' connection status: {}", key, ex.getMessage());
            return false;
        }
        return true;
    }

    /**
     * 获取当前已记录的各模块 gRPC 连接状态只读快照
     *
     * @return 模块名 -> 是否已连接
     */
    public Map<String, Boolean> getModuleConnectionSnapshot() {
        if (moduleConnectionStatus.isEmpty()) {
            return Collections.emptyMap();
        }
        return Collections.unmodifiableMap(new LinkedHashMap<>(moduleConnectionStatus));
    }

    /**
     * 获取断连抖动总计数
     */
    public double getGrpcDisconnectCount() {
        return grpcDisconnectCounter != null ? grpcDisconnectCounter.count() : 0.0;
    }

    /**
     * 读取当前微服务在 Nacos 中的健康实例数量标尺（内置短周期单飞缓存防止 Prometheus 抓取放大远端 RPC）
     */
    public double getHealthyInstancesCount() {
        try {
            NacosTemplate template = nacosTemplateProvider != null ? nacosTemplateProvider.getIfAvailable() : null;
            if (template == null || !template.isDiscoveryAvailable()) {
                return 0.0;
            }
            if (healthyInstancesCache.getTtl() == null) {
                List<?> healthyInstances = template.getHealthyInstances(serviceName);
                return healthyInstances != null ? healthyInstances.size() : 0.0;
            }
            Double cached = healthyInstancesCache.computeIfAbsent(serviceName, svc -> {
                List<?> healthyInstances = template.getHealthyInstances(svc);
                return healthyInstances != null ? (double) healthyInstances.size() : 0.0;
            });
            return cached != null ? cached : 0.0;
        } catch (Exception ex) {
            log.debug("Error querying Nacos healthy instances count for service '{}': {}", serviceName, ex.getMessage());
            return 0.0;
        }
    }

    /**
     * 主动清空健康实例数量缓存（用于测试或实例状态突变后的立即刷新）
     */
    public void evictHealthyInstancesCache() {
        healthyInstancesCache.clear();
    }

    /**
     * 读取当前节点生命周期状态标尺（UP=1.0，DRAINING=0.5，OUT_OF_SERVICE=0.0）
     */
    public double getLifecycleState() {
        try {
            NacosLifecycleStateMachine stateMachine = stateMachineProvider != null ? stateMachineProvider.getIfAvailable() : null;
            if (stateMachine != null) {
                NacosInstanceLifecycleState state = stateMachine.getState();
                if (state == NacosInstanceLifecycleState.UP) {
                    return 1.0;
                }
                if (state == NacosInstanceLifecycleState.DRAINING) {
                    return 0.5;
                }
                return 0.0;
            }
        } catch (Exception ex) {
            log.debug("Error reading Nacos lifecycle state: {}", ex.getMessage());
        }
        return 0.0;
    }

    /**
     * 读取当前节点预热窗口剩余秒数标尺（预热结束或已过预热期时为 0.0）
     */
    public double getWarmupRemainingSeconds() {
        try {
            NacosMetadataProvider provider = metadataProvider != null ? metadataProvider.getIfAvailable() : null;
            NacosWarmupHelper.WarmupStatus warmup = NacosWarmupHelper.calculateWarmupStatus(provider, properties);
            return (double) warmup.warmupRemainingSeconds();
        } catch (Exception ex) {
            log.debug("Error computing warmup remaining seconds: {}", ex.getMessage());
            return 0.0;
        }
    }

    /**
     * 读取当前进程活跃的编程式受管订阅总数（配置订阅 + 实例订阅）
     */
    public double getActiveSubscriptionsCount() {
        try {
            NacosTemplate template = nacosTemplateProvider != null ? nacosTemplateProvider.getIfAvailable() : null;
            return template != null ? (double) template.getActiveSubscriptionCount() : 0.0;
        } catch (Exception ex) {
            log.debug("Error reading active Nacos subscriptions count: {}", ex.getMessage());
            return 0.0;
        }
    }

    /**
     * 记录一次配置热更成功事件
     *
     * @param durationMs       热更耗时（毫秒）
     * @param changedKeysCount 变更键数量
     */
    public void recordRefreshSuccess(long durationMs, int changedKeysCount) {
        if (refreshTotalCounter != null) {
            refreshTotalCounter.increment();
        }
        if (refreshDurationTimer != null && durationMs >= 0L) {
            refreshDurationTimer.record(durationMs, TimeUnit.MILLISECONDS);
        }
        log.debug("Recorded Nacos config refresh success [duration: {}ms, changedKeysCount: {}]", durationMs, changedKeysCount);
    }

    /**
     * 记录一次配置热更失败事件
     *
     * @param durationMs 热更耗时（毫秒）
     * @param error      错误信息
     */
    public void recordRefreshFailure(long durationMs, @Nullable String error) {
        if (refreshTotalCounter != null) {
            refreshTotalCounter.increment();
        }
        if (refreshFailureCounter != null) {
            refreshFailureCounter.increment();
        }
        if (refreshDurationTimer != null && durationMs >= 0L) {
            refreshDurationTimer.record(durationMs, TimeUnit.MILLISECONDS);
        }
        log.warn("Recorded Nacos config refresh failure [duration: {}ms, error: {}]", durationMs, error);
    }

    public boolean isEnabled() {
        return meterRegistry != null;
    }
}
