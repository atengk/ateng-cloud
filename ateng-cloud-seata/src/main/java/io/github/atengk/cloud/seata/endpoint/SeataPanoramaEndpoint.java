package io.github.atengk.cloud.seata.endpoint;

import io.github.atengk.cloud.seata.constant.SeataConstants;
import io.github.atengk.cloud.seata.metrics.SeataMetricsManager;
import io.github.atengk.cloud.seata.properties.AtengSeataPropertiesValidator;
import io.github.atengk.cloud.seata.properties.SeataProperties;
import io.github.atengk.cloud.seata.util.SeataMaskingUtil;
import org.apache.seata.core.model.Resource;
import org.apache.seata.rm.DefaultResourceManager;
import org.apache.seata.spring.annotation.GlobalTransactionScanner;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.actuate.endpoint.annotation.Endpoint;
import org.springframework.boot.actuate.endpoint.annotation.ReadOperation;
import org.springframework.core.env.Environment;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Seata 分布式事务只读全景运维诊断端点（{@code /actuator/atengSeata}）
 * <p>
 * 全程纯内存只读自省，零网络阻塞、零写操作、所有 JDBC URL 与异常消息均经 {@link SeataMaskingUtil} 脱敏处理，
 * 全面暴露应用事务标识、有效配置、已注册 RM 资源清单、低基数计数遥测、TCC 清理状态与最近故障事件，
 * 支撑生产排障与可观测大盘接入。
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
@Endpoint(id = SeataConstants.ENDPOINT_ID)
public class SeataPanoramaEndpoint {

    private final ObjectProvider<SeataProperties> propertiesProvider;
    private final ObjectProvider<SeataMetricsManager> metricsManagerProvider;
    private final ObjectProvider<GlobalTransactionScanner> scannerProvider;
    @Nullable
    private final Environment environment;

    public SeataPanoramaEndpoint(
            ObjectProvider<SeataProperties> propertiesProvider,
            ObjectProvider<SeataMetricsManager> metricsManagerProvider,
            ObjectProvider<GlobalTransactionScanner> scannerProvider,
            @Nullable Environment environment) {
        this.propertiesProvider = propertiesProvider;
        this.metricsManagerProvider = metricsManagerProvider;
        this.scannerProvider = scannerProvider;
        this.environment = environment;
    }

    /**
     * 获取 Seata 分布式事务运行时只读全景诊断报告
     *
     * @return 全景诊断报告快照
     */
    @ReadOperation
    public SeataPanoramaReport panorama() {
        SeataProperties props = propertiesProvider.getIfAvailable(SeataProperties::new);
        SeataMetricsManager metrics = metricsManagerProvider.getIfAvailable();

        boolean seataNativeEnabled = isNativeSeataEnabled();
        boolean scannerActive = scannerProvider.getIfAvailable() != null;
        boolean degradeCheckEnabled = AtengSeataPropertiesValidator.isNativeDegradeCheckEnabled(environment);
        String applicationId = resolveApplicationId();
        String txServiceGroup = resolveTxServiceGroup();
        String proxyMode = resolveDataSourceProxyMode(props);
        String seataVersion = resolveSeataVersion();

        List<SeataPanoramaReport.ManagedResourceView> resources = collectManagedResources(seataNativeEnabled, scannerActive);
        Map<String, Long> counters = metrics != null ? metrics.snapshotCounters() : Collections.emptyMap();
        SeataMetricsManager.CleanExecutionSnapshot lastClean = metrics != null ? metrics.getLastCleanSnapshot() : null;
        List<SeataMetricsManager.RecentDiagnosticEvent> recentEvents =
                metrics != null ? metrics.getRecentEvents() : Collections.emptyList();

        List<String> warnings = new ArrayList<>();
        if (degradeCheckEnabled) {
            warnings.add("原生 seata.client.tm.degrade-check=true 已开启，存在 TC 不可达时单边落库风险");
        }
        long twoPhaseFailures = metrics != null ? metrics.getTwoPhaseFailureCount() : 0L;
        long threshold = Math.max(1L, props.getHealth().getFailureWarningThreshold());
        if (twoPhaseFailures >= threshold) {
            warnings.add("累计二阶段提交/回滚失败次数 (" + twoPhaseFailures + ") 达到预警阈值 (" + threshold + ")");
        }
        if (lastClean != null && !lastClean.success()) {
            warnings.add("最近一次 TCC Fence 日志清理执行失败: " + lastClean.errorSummary());
        }
        if (!props.getDynamicDatasource().isFailOnFalseSwitch()) {
            warnings.add("dynamic-datasource.fail-on-false-switch=false，假切源拦截已降级为 WARN");
        }

        String status;
        if (!seataNativeEnabled || !props.isEnabled()) {
            status = "DISABLED";
        } else if (!warnings.isEmpty()) {
            status = "DEGRADED";
        } else {
            status = "UP";
        }

        Duration defaultTimeout = props.getTx().getDefaultTimeout();
        Duration effectiveSlow = props.getTx().resolveEffectiveSlowThreshold();
        SeataPanoramaReport.ConfigSnapshot configSnapshot = new SeataPanoramaReport.ConfigSnapshot(
                props.isEnabled(),
                defaultTimeout != null ? defaultTimeout.toMillis() : 0L,
                effectiveSlow != null ? effectiveSlow.toMillis() : 0L,
                degradeCheckEnabled,
                props.getTx().isAllowDegradeCheck(),
                props.getTx().isAutoInitUndoLog(),
                AtengSeataPropertiesValidator.resolveUndoLogTableName(environment),
                props.getLock().getRetryInterval().toMillis(),
                props.getLock().getRetryTimes(),
                props.getTcc().isFenceEnabled(),
                props.getTcc().getTableName(),
                props.getTcc().getContextJsonParserType(),
                props.getTcc().isDisableNativeCleanTask(),
                props.getTcc().isCleanEnabled(),
                props.getDynamicDatasource().isEnabled(),
                props.getDynamicDatasource().getMode(),
                props.getDynamicDatasource().isGuardEnabled(),
                props.getDynamicDatasource().isFailOnFalseSwitch(),
                props.getPropagation().isEnabled(),
                props.getPropagation().isPropagateBranchType(),
                metrics != null && metrics.isMicrometerActive()
        );

        return new SeataPanoramaReport(
                status,
                applicationId,
                seataVersion,
                txServiceGroup,
                proxyMode,
                seataNativeEnabled,
                scannerActive,
                configSnapshot,
                resources,
                counters,
                lastClean,
                recentEvents,
                Collections.unmodifiableList(warnings)
        );
    }

    private boolean isNativeSeataEnabled() {
        if (environment == null) {
            return true;
        }
        return Boolean.parseBoolean(environment.getProperty("seata.enabled", "true"));
    }

    private String resolveApplicationId() {
        if (environment == null) {
            return "unknown";
        }
        String appId = environment.getProperty("seata.application-id");
        if (!StringUtils.hasText(appId)) {
            appId = environment.getProperty("spring.application.name");
        }
        return StringUtils.hasText(appId) ? appId.trim() : "unknown";
    }

    private String resolveTxServiceGroup() {
        if (environment == null) {
            return "default_tx_group";
        }
        String group = environment.getProperty("seata.tx-service-group");
        if (!StringUtils.hasText(group)) {
            group = environment.getProperty("seata.txServiceGroup");
        }
        return StringUtils.hasText(group) ? group.trim() : "default_tx_group";
    }

    private String resolveDataSourceProxyMode(SeataProperties props) {
        if (environment != null) {
            String nativeMode = environment.getProperty("seata.data-source-proxy-mode");
            if (StringUtils.hasText(nativeMode)) {
                return nativeMode.trim().toUpperCase(Locale.ROOT);
            }
        }
        return props.getDynamicDatasource().getMode();
    }

    private String resolveSeataVersion() {
        Package pkg = DefaultResourceManager.class.getPackage();
        String implVersion = pkg != null ? pkg.getImplementationVersion() : null;
        return StringUtils.hasText(implVersion) ? implVersion : "2.5.0";
    }

    private List<SeataPanoramaReport.ManagedResourceView> collectManagedResources(
            boolean seataNativeEnabled, boolean scannerActive) {
        if (!seataNativeEnabled || !scannerActive) {
            return Collections.emptyList();
        }
        try {
            Map<String, Resource> managed = DefaultResourceManager.get().getManagedResources();
            if (managed == null || managed.isEmpty()) {
                return Collections.emptyList();
            }
            List<SeataPanoramaReport.ManagedResourceView> list = new ArrayList<>(managed.size());
            for (Resource resource : managed.values()) {
                if (resource == null) {
                    continue;
                }
                String branchType = resource.getBranchType() != null ? resource.getBranchType().name() : "UNKNOWN";
                String maskedResourceId = SeataMaskingUtil.maskJdbcUrl(resource.getResourceId());
                list.add(new SeataPanoramaReport.ManagedResourceView(
                        branchType,
                        maskedResourceId,
                        resource.getResourceGroupId()
                ));
            }
            list.sort(Comparator.comparing(SeataPanoramaReport.ManagedResourceView::branchType)
                    .thenComparing(SeataPanoramaReport.ManagedResourceView::resourceId));
            return Collections.unmodifiableList(list);
        } catch (Exception ignored) {
            return Collections.emptyList();
        }
    }
}
