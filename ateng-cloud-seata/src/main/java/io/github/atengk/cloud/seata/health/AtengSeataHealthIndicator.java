package io.github.atengk.cloud.seata.health;

import io.github.atengk.cloud.seata.metrics.SeataMetricsManager;
import io.github.atengk.cloud.seata.properties.AtengSeataPropertiesValidator;
import io.github.atengk.cloud.seata.properties.SeataProperties;
import org.apache.seata.core.model.Resource;
import org.apache.seata.rm.DefaultResourceManager;
import org.apache.seata.spring.annotation.GlobalTransactionScanner;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.actuate.health.AbstractHealthIndicator;
import org.springframework.boot.actuate.health.Health;
import org.springframework.core.env.Environment;
import org.springframework.lang.Nullable;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Seata 分布式事务 K8s 纯内存无阻塞健康指示器
 * <p>
 * 严守生产探针安全红线：
 * <ul>
 *     <li><b>纯内存零网络阻塞</b>：严禁向 Seata TC 发起同步心跳 RPC，严禁在 Seata 关闭态触发 Netty 客户端懒加载；</li>
 *     <li><b>降级保活防雪崩</b>：默认 {@code down-on-degraded=false}，当检测到二阶段失败预警、原生 {@code degrade-check=true}
 *         或最近一次 TCC 清理失败时，上报 {@code UP + degraded=true + warnings}，避免 K8s Readiness 探针误摘全集群流量；</li>
 *     <li>支持用户显式开启 {@code ateng.cloud.seata.health.down-on-degraded=true} 切换为强下线模式。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class AtengSeataHealthIndicator extends AbstractHealthIndicator {

    private final ObjectProvider<SeataProperties> propertiesProvider;
    private final ObjectProvider<SeataMetricsManager> metricsManagerProvider;
    private final ObjectProvider<GlobalTransactionScanner> scannerProvider;
    @Nullable
    private final Environment environment;

    public AtengSeataHealthIndicator(
            ObjectProvider<SeataProperties> propertiesProvider,
            ObjectProvider<SeataMetricsManager> metricsManagerProvider,
            ObjectProvider<GlobalTransactionScanner> scannerProvider,
            @Nullable Environment environment) {
        super("Seata 分布式事务健康状态检查失败");
        this.propertiesProvider = propertiesProvider;
        this.metricsManagerProvider = metricsManagerProvider;
        this.scannerProvider = scannerProvider;
        this.environment = environment;
    }

    @Override
    protected void doHealthCheck(Health.Builder builder) {
        SeataProperties properties = propertiesProvider.getIfAvailable(SeataProperties::new);
        SeataMetricsManager metricsManager = metricsManagerProvider.getIfAvailable();

        boolean seataNativeEnabled = isNativeSeataEnabled(environment);
        boolean scannerActive = scannerProvider.getIfAvailable() != null;
        boolean degradeCheckEnabled = AtengSeataPropertiesValidator.isNativeDegradeCheckEnabled(environment);
        String txServiceGroup = resolveTxServiceGroup(environment);

        long twoPhaseFailureCount = metricsManager != null ? metricsManager.getTwoPhaseFailureCount() : 0L;
        long warningThreshold = Math.max(1L, properties.getHealth().getFailureWarningThreshold());
        SeataMetricsManager.CleanExecutionSnapshot lastClean =
                metricsManager != null ? metricsManager.getLastCleanSnapshot() : null;

        int managedResourceCount = resolveManagedResourceCountSafely(seataNativeEnabled, scannerActive);

        List<String> warnings = new ArrayList<>();
        if (degradeCheckEnabled) {
            warnings.add("原生 seata.client.tm.degrade-check=true 已开启，TC 异常时存在本地单边落库风险");
        }
        if (twoPhaseFailureCount >= warningThreshold) {
            warnings.add("累计二阶段提交/回滚失败次数 (" + twoPhaseFailureCount + ") 已达到预警阈值 (" + warningThreshold + ")");
        }
        if (lastClean != null && !lastClean.success()) {
            warnings.add("最近一次 TCC Fence 分级清理执行失败: " + lastClean.errorSummary());
        }

        boolean degraded = !warnings.isEmpty();
        if (degraded && properties.getHealth().isDownOnDegraded()) {
            builder.down();
        } else {
            builder.up();
        }

        Map<String, Object> details = new LinkedHashMap<>();
        details.put("seataEnabled", seataNativeEnabled);
        details.put("scannerActive", scannerActive);
        details.put("txServiceGroup", txServiceGroup);
        details.put("degradeCheckEnabled", degradeCheckEnabled);
        details.put("managedResourceCount", managedResourceCount);
        details.put("twoPhaseFailureCount", twoPhaseFailureCount);
        details.put("failureWarningThreshold", warningThreshold);
        details.put("degraded", degraded);
        details.put("nonBlocking", true);
        if (lastClean != null) {
            details.put("lastTccCleanSuccess", lastClean.success());
            details.put("lastTccCleanTimestampMs", lastClean.timestampMs());
        }
        if (!warnings.isEmpty()) {
            details.put("warnings", warnings);
        }
        builder.withDetails(details);
    }

    static boolean isNativeSeataEnabled(@Nullable Environment environment) {
        if (environment == null) {
            return true;
        }
        return Boolean.parseBoolean(environment.getProperty("seata.enabled", "true"));
    }

    static String resolveTxServiceGroup(@Nullable Environment environment) {
        if (environment == null) {
            return "default_tx_group";
        }
        String group = environment.getProperty("seata.tx-service-group");
        if (group == null || group.isBlank()) {
            group = environment.getProperty("seata.txServiceGroup");
        }
        return (group != null && !group.isBlank()) ? group.trim() : "default_tx_group";
    }

    /**
     * 仅在 Seata 客户端已实际激活时读取内存资源表，杜绝离线或禁用态触发静态初始化副作用
     */
    static int resolveManagedResourceCountSafely(boolean seataNativeEnabled, boolean scannerActive) {
        if (!seataNativeEnabled || !scannerActive) {
            return 0;
        }
        try {
            Map<String, Resource> resources = DefaultResourceManager.get().getManagedResources();
            return resources != null ? resources.size() : 0;
        } catch (Exception ignored) {
            return 0;
        }
    }
}
