package io.github.atengk.cloud.nacos.event;

import com.alibaba.nacos.common.remote.client.Connection;
import com.alibaba.nacos.common.remote.client.ConnectionEventListener;
import com.alibaba.nacos.common.remote.client.RpcClient;
import io.github.atengk.cloud.nacos.context.NacosContextBarrier;
import io.github.atengk.cloud.nacos.metrics.NacosMetricsManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.lang.Nullable;
import org.springframework.util.ReflectionUtils;
import org.springframework.util.StringUtils;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.Map;

/**
 * Nacos 原生 gRPC 长连接事件监听器实现
 *
 * <p>捕获 Nacos 底层 RPC Client 状态流转，在洁净上下文隔离屏障内向 Spring 领域事件总线广播
 * {@link NacosConnectionEvent}，并联动 {@link NacosMetricsManager} 记录指标与告警；
 * 支持优先基于 {@link RpcClient#getLabels()} 的 {@code module} 标签精准识别 NAMING/CONFIG 模块类型，
 * 以及通过 {@link Connection} 内置 {@code serverInfo} 提取真实远端服务地址。</p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class NacosConnectionEventListener implements ConnectionEventListener, AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(NacosConnectionEventListener.class);

    @Nullable
    private static final Method SERVER_INFO_GETTER = ReflectionUtils.findMethod(Connection.class, "getServerInfo");
    @Nullable
    private static final Field SERVER_INFO_FIELD = ReflectionUtils.findField(Connection.class, "serverInfo");

    static {
        if (SERVER_INFO_FIELD != null) {
            try {
                ReflectionUtils.makeAccessible(SERVER_INFO_FIELD);
            } catch (Throwable ignored) {
                // 模块系统限制时静默降级至 connectionId 解析
            }
        }
    }

    private final String clientName;
    private final NacosConnectionEvent.ModuleType moduleType;
    private final ApplicationEventPublisher eventPublisher;
    private final NacosMetricsManager metricsManager;
    private volatile boolean closed = false;

    public NacosConnectionEventListener(String clientName,
                                        ApplicationEventPublisher eventPublisher,
                                        @Nullable NacosMetricsManager metricsManager) {
        this(clientName, resolveModuleType(clientName), eventPublisher, metricsManager);
    }

    public NacosConnectionEventListener(String clientName,
                                        @Nullable NacosConnectionEvent.ModuleType moduleType,
                                        ApplicationEventPublisher eventPublisher,
                                        @Nullable NacosMetricsManager metricsManager) {
        this.clientName = clientName != null ? clientName : "default";
        this.moduleType = moduleType != null ? moduleType : resolveModuleType(this.clientName);
        this.eventPublisher = eventPublisher;
        this.metricsManager = metricsManager;
    }

    /**
     * 关闭并注销当前监听器，阻断后续事件传播
     */
    @Override
    public void close() {
        this.closed = true;
    }

    public boolean isClosed() {
        return closed;
    }

    @Override
    public void onConnected(Connection connection) {
        if (closed) {
            return;
        }
        NacosContextBarrier.runIsolated(() -> {
            if (closed) {
                return;
            }
            String serverAddress = resolveServerAddress(connection);
            log.info("[ateng-cloud-nacos] Nacos gRPC connection CONNECTED for module '{}' (client: '{}', server: '{}')",
                    moduleType, clientName, serverAddress);

            if (metricsManager != null) {
                metricsManager.recordGrpcConnect(moduleType, serverAddress);
            }

            publishEvent(NacosConnectionEvent.ConnectionStatus.CONNECTED, serverAddress);
        });
    }

    @Override
    public void onDisConnect(Connection connection) {
        if (closed) {
            return;
        }
        NacosContextBarrier.runIsolated(() -> {
            if (closed) {
                return;
            }
            String serverAddress = resolveServerAddress(connection);
            log.warn("[ateng-cloud-nacos] Nacos gRPC connection DISCONNECTED for module '{}' (client: '{}', server: '{}'). Network flapping or server unavailable.",
                    moduleType, clientName, serverAddress);

            if (metricsManager != null) {
                metricsManager.recordGrpcDisconnect(moduleType, serverAddress);
            }

            publishEvent(NacosConnectionEvent.ConnectionStatus.DISCONNECTED, serverAddress);
        });
    }

    private void publishEvent(NacosConnectionEvent.ConnectionStatus status, String serverAddress) {
        if (eventPublisher == null) {
            return;
        }
        try {
            NacosConnectionEvent event = new NacosConnectionEvent(this, moduleType, status, serverAddress, clientName);
            eventPublisher.publishEvent(event);
        } catch (Exception ex) {
            log.warn("[ateng-cloud-nacos] Failed to publish NacosConnectionEvent for module '{}': {}",
                    moduleType, ex.getMessage());
        }
    }

    /**
     * 提取连接对端 Nacos 服务端地址：
     * 优先读取 {@link Connection} 内部 {@code serverInfo}（避免 Nacos 2.4.x UUID/时间戳格式 connectionId 失真），
     * 缺失时兼容回退解析 {@code connectionId}（支持 {@code server#client} 形态）。
     */
    public static String resolveServerAddress(@Nullable Connection connection) {
        if (connection == null) {
            return "unknown";
        }
        String fromServerInfo = extractServerAddressFromServerInfo(connection);
        if (StringUtils.hasText(fromServerInfo)) {
            return fromServerInfo;
        }
        String connId = connection.getConnectionId();
        if (connId != null && !connId.isBlank()) {
            int idx = connId.indexOf('#');
            return idx > 0 ? connId.substring(0, idx) : connId;
        }
        return "unknown";
    }

    @Nullable
    private static String extractServerAddressFromServerInfo(Connection connection) {
        Object infoObj = null;
        try {
            if (SERVER_INFO_GETTER != null) {
                infoObj = ReflectionUtils.invokeMethod(SERVER_INFO_GETTER, connection);
            }
            if (infoObj == null && SERVER_INFO_FIELD != null) {
                infoObj = ReflectionUtils.getField(SERVER_INFO_FIELD, connection);
            }
        } catch (Throwable ignored) {
            return null;
        }
        if (infoObj instanceof RpcClient.ServerInfo serverInfo) {
            if (StringUtils.hasText(serverInfo.getServerIp())) {
                return serverInfo.getServerPort() > 0
                        ? serverInfo.getServerIp() + ":" + serverInfo.getServerPort()
                        : serverInfo.getServerIp();
            }
            if (StringUtils.hasText(serverInfo.getAddress())) {
                return serverInfo.getAddress();
            }
        }
        return null;
    }

    /**
     * 优先基于 {@link RpcClient#getLabels()} 的 {@code module} 标签识别模块类型，
     * 解决 Nacos 2.4.x 客户端名称为随机 UUID 时误判为 UNKNOWN 的问题。
     */
    public static NacosConnectionEvent.ModuleType resolveModuleTypeFromClient(@Nullable RpcClient client) {
        if (client == null) {
            return NacosConnectionEvent.ModuleType.UNKNOWN;
        }
        try {
            Map<String, String> labels = client.getLabels();
            if (labels != null) {
                String moduleLabel = labels.get("module");
                NacosConnectionEvent.ModuleType byLabel = resolveModuleType(moduleLabel);
                if (byLabel != NacosConnectionEvent.ModuleType.UNKNOWN) {
                    return byLabel;
                }
            }
        } catch (Throwable ignored) {
            // 读取 labels 失败时降级按名称推断
        }
        return resolveModuleType(client.getName());
    }

    public static NacosConnectionEvent.ModuleType resolveModuleType(@Nullable String name) {
        if (name == null) {
            return NacosConnectionEvent.ModuleType.UNKNOWN;
        }
        String lower = name.toLowerCase();
        if (lower.contains("naming")) {
            return NacosConnectionEvent.ModuleType.NAMING;
        }
        if (lower.contains("config")) {
            return NacosConnectionEvent.ModuleType.CONFIG;
        }
        return NacosConnectionEvent.ModuleType.UNKNOWN;
    }

    public String getClientName() {
        return clientName;
    }

    public NacosConnectionEvent.ModuleType getModuleType() {
        return moduleType;
    }
}
