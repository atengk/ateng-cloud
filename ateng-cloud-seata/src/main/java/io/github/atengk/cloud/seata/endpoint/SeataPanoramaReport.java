package io.github.atengk.cloud.seata.endpoint;

import io.github.atengk.cloud.seata.metrics.SeataMetricsManager;
import org.springframework.lang.Nullable;

import java.util.List;
import java.util.Map;

/**
 * Seata 分布式事务只读全景诊断报告模型（不可变 Record）
 * <p>
 * 面向 {@code /actuator/atengSeata} 只读运维端点输出脱敏后的运行时状态、配置快照、
 * 已注册 RM 资源清单、低基数遥测计数器与最近故障/慢事务环形历史事件。
 * </p>
 *
 * @param status          总体健康状态（UP / DEGRADED / DISABLED）
 * @param applicationId   Seata 客户端应用 ID
 * @param seataVersion    Seata 客户端版本
 * @param txServiceGroup  事务分组名
 * @param proxyMode       数据源代理模式（AT / XA）
 * @param seataEnabled    原生 seata.enabled 开关状态
 * @param scannerActive   GlobalTransactionScanner 是否已激活
 * @param config          关键运行时配置脱敏快照
 * @param resources       已注册 RM 资源列表（JDBC URL 已严格脱敏）
 * @param counters        内部无锁低基数计数器快照
 * @param lastTccClean    最近一次 TCC 防卫日志分级清理快照（可空）
 * @param recentEvents    最近故障、慢事务与阻断事件列表（时间倒序）
 * @param warnings        运维风险提示清单
 * @author Ateng
 * @since 2026-12-27
 */
public record SeataPanoramaReport(
        String status,
        String applicationId,
        String seataVersion,
        String txServiceGroup,
        String proxyMode,
        boolean seataEnabled,
        boolean scannerActive,
        ConfigSnapshot config,
        List<ManagedResourceView> resources,
        Map<String, Long> counters,
        @Nullable SeataMetricsManager.CleanExecutionSnapshot lastTccClean,
        List<SeataMetricsManager.RecentDiagnosticEvent> recentEvents,
        List<String> warnings) {

    /**
     * 关键配置快照（不含任何凭据或敏感密钥）
     */
    public record ConfigSnapshot(
            boolean atengEnabled,
            long defaultTimeoutMs,
            long effectiveSlowThresholdMs,
            boolean degradeCheckEnabled,
            boolean allowDegradeCheck,
            boolean autoInitUndoLog,
            String undoLogTable,
            long lockRetryIntervalMs,
            int lockRetryTimes,
            boolean tccFenceEnabled,
            String tccTableName,
            String tccJsonParserType,
            boolean tccDisableNativeCleanTask,
            boolean tccCleanEnabled,
            boolean dynamicDatasourceEnabled,
            String dynamicDatasourceMode,
            boolean dynamicDatasourceGuardEnabled,
            boolean dynamicDatasourceFailOnFalseSwitch,
            boolean propagationEnabled,
            boolean propagateBranchType,
            boolean micrometerActive) {
    }

    /**
     * 已注册 Seata 资源管理器受管资源脱敏视图
     *
     * @param branchType 分支类型（AT / XA / TCC / SAGA）
     * @param resourceId 脱敏后的资源标识（JDBC URL 已剔除 query 凭据与内嵌密码）
     * @param groupId    资源分组 ID
     */
    public record ManagedResourceView(
            String branchType,
            String resourceId,
            @Nullable String groupId) {
    }
}
