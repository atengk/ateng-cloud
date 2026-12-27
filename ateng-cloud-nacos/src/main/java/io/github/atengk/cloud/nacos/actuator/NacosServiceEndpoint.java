package io.github.atengk.cloud.nacos.actuator;

import io.github.atengk.cloud.nacos.event.NacosConnectionManager;
import io.github.atengk.cloud.nacos.health.NacosHealthChecker;
import io.github.atengk.cloud.nacos.lifecycle.NacosInstanceLifecycleState;
import io.github.atengk.cloud.nacos.lifecycle.NacosLifecycleStateMachine;
import io.github.atengk.cloud.nacos.mask.ConfigMasker;
import io.github.atengk.cloud.nacos.metadata.NacosMetadataProvider;
import io.github.atengk.cloud.nacos.metadata.NacosTopologyResolver;
import io.github.atengk.cloud.nacos.metadata.NacosWarmupHelper;
import io.github.atengk.cloud.nacos.metrics.NacosMetricsManager;
import io.github.atengk.cloud.nacos.network.NetworkAddressResult;
import io.github.atengk.cloud.nacos.properties.AtengNacosProperties;
import io.github.atengk.cloud.nacos.refresh.NacosConfigRefreshEngine;
import io.github.atengk.cloud.nacos.spi.NacosConfigChangeListener;
import io.github.atengk.cloud.nacos.template.NacosTemplate;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.actuate.endpoint.annotation.Endpoint;
import org.springframework.boot.actuate.endpoint.annotation.ReadOperation;
import org.springframework.boot.actuate.endpoint.annotation.WriteOperation;
import org.springframework.core.env.Environment;
import org.springframework.lang.Nullable;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Nacos 服务实例专属运维与生命周期端点
 *
 * <p>暴露路径为 {@code /actuator/nacosService}，支持查看当前节点脱敏元数据、生命周期状态、
 * 统一解析的可用区/集群拓扑、网卡绑定、gRPC 长连接与活跃订阅全景、受管配置监听器列表与最近一次动态热更记录；
 * 写操作（{@code offline}/{@code online}）受 {@code ateng.cloud.nacos.endpoint.write-enabled} 权限门禁保护。</p>
 *
 * @author Ateng
 * @since 2026-10-27
 */
@Endpoint(id = "nacosService")
public class NacosServiceEndpoint {

    private final NacosLifecycleStateMachine stateMachine;
    @Nullable
    private final NacosMetadataProvider metadataProvider;
    private final AtengNacosProperties properties;
    private final Environment environment;
    @Nullable
    private final NacosConfigRefreshEngine refreshEngine;
    @Nullable
    private final ObjectProvider<NacosConnectionManager> connectionManagerProvider;
    @Nullable
    private final ObjectProvider<NacosMetricsManager> metricsManagerProvider;
    @Nullable
    private final ObjectProvider<NacosHealthChecker> healthCheckerProvider;
    @Nullable
    private final ObjectProvider<NacosTemplate> nacosTemplateProvider;

    public NacosServiceEndpoint(NacosLifecycleStateMachine stateMachine,
                                @Nullable NacosMetadataProvider metadataProvider,
                                AtengNacosProperties properties,
                                Environment environment) {
        this(stateMachine, metadataProvider, properties, environment, null, null, null, null, null);
    }

    public NacosServiceEndpoint(NacosLifecycleStateMachine stateMachine,
                                @Nullable NacosMetadataProvider metadataProvider,
                                AtengNacosProperties properties,
                                Environment environment,
                                @Nullable NacosConfigRefreshEngine refreshEngine) {
        this(stateMachine, metadataProvider, properties, environment, refreshEngine, null, null, null, null);
    }

    public NacosServiceEndpoint(NacosLifecycleStateMachine stateMachine,
                                @Nullable NacosMetadataProvider metadataProvider,
                                AtengNacosProperties properties,
                                Environment environment,
                                @Nullable NacosConfigRefreshEngine refreshEngine,
                                @Nullable ObjectProvider<NacosConnectionManager> connectionManagerProvider,
                                @Nullable ObjectProvider<NacosMetricsManager> metricsManagerProvider,
                                @Nullable ObjectProvider<NacosHealthChecker> healthCheckerProvider,
                                @Nullable ObjectProvider<NacosTemplate> nacosTemplateProvider) {
        this.stateMachine = stateMachine;
        this.metadataProvider = metadataProvider;
        this.properties = properties;
        this.environment = environment;
        this.refreshEngine = refreshEngine;
        this.connectionManagerProvider = connectionManagerProvider;
        this.metricsManagerProvider = metricsManagerProvider;
        this.healthCheckerProvider = healthCheckerProvider;
        this.nacosTemplateProvider = nacosTemplateProvider;
    }

    /**
     * 读取当前微服务节点的生命周期状态、排空配置、脱敏全量元数据、网络/gRPC 诊断及动态配置热更受管信息
     */
    @ReadOperation
    public Map<String, Object> getStatus() {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("status", stateMachine.getState().name());
        result.put("serviceName", environment != null ? environment.getProperty("spring.application.name", "unknown") : "unknown");
        result.put("drainTimeout", NacosHealthChecker.formatDurationReadable(
                properties != null ? properties.getDrainTimeout() : null));
        result.put("writeEnabled", isWriteEnabled());

        Map<String, String> rawMetadata = metadataProvider != null ? metadataProvider.getMetadata() : null;
        result.put("zone", NacosTopologyResolver.resolveEffectiveZone(rawMetadata, properties, environment));
        result.put("cluster", NacosTopologyResolver.resolveEffectiveCluster(rawMetadata, properties, environment));
        if (rawMetadata != null) {
            result.put("metadata", ConfigMasker.maskMap(rawMetadata));
        }

        NacosWarmupHelper.WarmupStatus warmup = NacosWarmupHelper.calculateWarmupStatus(metadataProvider, properties);
        result.put("warmupDuration", warmup.warmupDuration());
        result.put("warmupUptimeSeconds", warmup.warmupUptimeSeconds());
        result.put("warmupRemainingSeconds", warmup.warmupRemainingSeconds());
        result.put("warmupCompleted", warmup.warmupCompleted());

        // 网络绑定、服务端状态与容灾快照诊断信息
        NacosHealthChecker healthChecker = healthCheckerProvider != null ? healthCheckerProvider.getIfAvailable() : null;
        if (healthChecker != null) {
            result.put("serverStatus", healthChecker.detectServerStatus());
            result.put("snapshotWritable", healthChecker.checkActiveSnapshotDirectoriesWritable());
            NetworkAddressResult net = healthChecker.detectNetworkAddress();
            if (net != null) {
                Map<String, Object> netInfo = new LinkedHashMap<>();
                netInfo.put("interface", net.getNetworkInterface());
                netInfo.put("ip", net.getIp());
                netInfo.put("loopback", net.isLoopback());
                result.put("network", netInfo);
            }
        }

        // gRPC 长连接与已纳管客户端诊断信息
        NacosMetricsManager metricsManager = metricsManagerProvider != null ? metricsManagerProvider.getIfAvailable() : null;
        NacosConnectionManager connectionManager = connectionManagerProvider != null ? connectionManagerProvider.getIfAvailable() : null;
        if (metricsManager != null || connectionManager != null) {
            Map<String, Object> grpcInfo = new LinkedHashMap<>();
            if (metricsManager != null) {
                grpcInfo.put("connected", metricsManager.getGrpcConnectionStatus() > 0.0);
                grpcInfo.put("disconnectCount", (long) metricsManager.getGrpcDisconnectCount());
                grpcInfo.put("moduleStatus", metricsManager.getModuleConnectionSnapshot());
            }
            if (connectionManager != null) {
                grpcInfo.put("registeredClients", connectionManager.getRegisteredClients());
                grpcInfo.put("clientModules", connectionManager.getRegisteredClientModules());
            }
            result.put("grpc", grpcInfo);
        }

        // 活跃编程式订阅数
        NacosTemplate nacosTemplate = nacosTemplateProvider != null ? nacosTemplateProvider.getIfAvailable() : null;
        if (nacosTemplate != null) {
            result.put("activeSubscriptions", nacosTemplate.getActiveSubscriptionCount());
        }

        if (refreshEngine != null) {
            Map<String, Object> configInfo = new LinkedHashMap<>();
            configInfo.put("enforceBeanImmutability", properties != null && properties.getConfig() != null && properties.getConfig().isEnforceBeanImmutability());

            List<Map<String, Object>> listenerDetails = new ArrayList<>();
            for (NacosConfigChangeListener listener : refreshEngine.getListeners()) {
                if (listener != null) {
                    Map<String, Object> item = new LinkedHashMap<>();
                    item.put("class", listener.getClass().getName());
                    item.put("prefix", listener.getPrefix());
                    item.put("order", listener.getOrder());
                    listenerDetails.add(item);
                }
            }
            configInfo.put("listeners", listenerDetails);

            NacosConfigRefreshEngine.RefreshRecord lastRecord = refreshEngine.getLastRefreshRecord();
            if (lastRecord != null) {
                Map<String, Object> recordMap = new LinkedHashMap<>();
                recordMap.put("traceId", lastRecord.getTraceId());
                recordMap.put("timestamp", lastRecord.getTimestamp());
                recordMap.put("changedKeys", lastRecord.getChangedKeys());
                recordMap.put("success", lastRecord.isSuccess());
                recordMap.put("durationMs", lastRecord.getDurationMs());
                recordMap.put("errorMessage", ConfigMasker.maskMessage(lastRecord.getError()));
                // 在 config 节点内部与根节点同时暴露 lastRefresh，兼顾微服务通用端点扁平视图与配置中心分组视图
                configInfo.put("lastRefresh", recordMap);
                result.put("lastRefresh", recordMap);
            } else {
                configInfo.put("lastRefresh", null);
                result.put("lastRefresh", null);
            }
            result.put("config", configInfo);
        }

        return result;
    }

    /**
     * 执行主动摘牌下线（offline）或重新挂牌上线（online）运维操作
     *
     * @param action 动作指令：offline 或 online
     */
    @WriteOperation
    public Map<String, Object> executeAction(@Nullable String action) {
        Map<String, Object> response = new LinkedHashMap<>();
        if (!isWriteEnabled()) {
            response.put("action", action);
            response.put("success", false);
            response.put("message", "Write operations on /actuator/nacosService are disabled (ateng.cloud.nacos.endpoint.write-enabled=false)");
            response.put("state", stateMachine.getState().name());
            return response;
        }

        if ("offline".equalsIgnoreCase(action)) {
            boolean changed = stateMachine.markOffline();
            response.put("action", "offline");
            response.put("success", true);
            response.put("message", changed ? "Instance successfully drained and marked offline" : "Instance was already draining or offline");
            response.put("state", stateMachine.getState().name());
            return response;
        }

        if ("online".equalsIgnoreCase(action)) {
            NacosInstanceLifecycleState before = stateMachine.getState();
            boolean changed = stateMachine.markOnline();
            NacosInstanceLifecycleState after = stateMachine.getState();
            response.put("action", "online");
            if (changed) {
                response.put("success", true);
                response.put("message", "Instance successfully registered and marked online");
            } else if (before == NacosInstanceLifecycleState.UP && after == NacosInstanceLifecycleState.UP) {
                response.put("success", true);
                response.put("message", "Instance was already online");
            } else {
                response.put("success", false);
                response.put("message", stateMachine.isShuttingDown()
                        ? "Instance is shutting down and cannot be marked online"
                        : "Failed to register instance back to Nacos from state " + before);
            }
            response.put("state", after.name());
            return response;
        }

        response.put("success", false);
        response.put("message", "Invalid action: '" + action + "'. Supported actions: 'offline', 'online'");
        response.put("state", stateMachine.getState().name());
        return response;
    }

    private boolean isWriteEnabled() {
        return properties == null
                || properties.getEndpoint() == null
                || properties.getEndpoint().isWriteEnabled();
    }
}
