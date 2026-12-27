package io.github.atengk.cloud.seata.properties;

import io.github.atengk.cloud.seata.constant.SeataConstants;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.env.Environment;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;

import java.time.Duration;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Seata 配置启动期 Fail-Fast 强校验与金融级风险巡检器
 * <p>
 * 在容器启动阶段零外部依赖校验 {@link SeataProperties} 全量数值边界、枚举合法性、SQL 表名白名单
 * 及原生 {@code seata.client.tm.degrade-check} 降级防线，阻断危险参数静默进入生产运行时，
 * 并对高风险运维配置输出结构化 {@code WARN} 诊断告警。
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public final class AtengSeataPropertiesValidator {

    private static final Logger log = LoggerFactory.getLogger(AtengSeataPropertiesValidator.class);

    private static final Pattern VALID_TABLE_NAME_PATTERN = Pattern.compile("^[a-zA-Z0-9_]+(\\.[a-zA-Z0-9_]+)?$");
    private static final Set<String> SUPPORTED_DS_MODES = Set.of("AT", "XA");
    private static final int MAX_TCC_BATCH_SIZE = 50_000;
    private static final int MAX_RECENT_HISTORY_SIZE = 1_000;
    private static final int MAX_XID_LENGTH_UPPER_BOUND = 512;

    private AtengSeataPropertiesValidator() {
    }

    /**
     * 执行 {@link SeataProperties} 与可选 {@link Environment} 的启动期 Fail-Fast 校验
     *
     * @param properties  Seata 增强配置属性
     * @param environment Spring 运行环境（可选，用于核查原生 {@code seata.*} 高危开关）
     * @throws IllegalArgumentException 存在非法或违背金融级安全红线的配置时抛出
     */
    public static void validate(@Nullable SeataProperties properties, @Nullable Environment environment) {
        if (properties == null || !properties.isEnabled()) {
            return;
        }

        validateTx(properties.getTx(), environment);
        validateLock(properties.getLock());
        validateTcc(properties.getTcc());
        validateDynamicDatasource(properties.getDynamicDatasource());
        validatePropagation(properties.getPropagation());
        validateHealth(properties.getHealth());
        validateEndpoint(properties.getEndpoint());
        validateNativeUndoTable(environment);
    }

    private static void validateTx(@Nullable SeataProperties.TxProperties tx, @Nullable Environment environment) {
        if (tx == null) {
            return;
        }
        Duration defaultTimeout = tx.getDefaultTimeout();
        if (defaultTimeout == null || defaultTimeout.isZero() || defaultTimeout.isNegative()
                || defaultTimeout.toMillis() > Integer.MAX_VALUE) {
            throw new IllegalArgumentException(
                    "ateng.cloud.seata.tx.default-timeout 必须为正数且不超过 Integer.MAX_VALUE 毫秒，当前值: "
                            + defaultTimeout);
        }
        Duration slowThreshold = tx.getSlowThreshold();
        if (slowThreshold != null && (slowThreshold.isZero() || slowThreshold.isNegative())) {
            throw new IllegalArgumentException(
                    "ateng.cloud.seata.tx.slow-threshold 配置时必须为正数时长，当前值: " + slowThreshold);
        }

        // 金融级 Fail-Fast 红线：禁止静默开启原生 seata.client.tm.degrade-check=true
        boolean nativeDegradeCheck = isNativeDegradeCheckEnabled(environment);
        if (nativeDegradeCheck) {
            if (!tx.isAllowDegradeCheck()) {
                throw new IllegalArgumentException(
                        "检测到原生 seata.client.tm.degrade-check=true，违背金融级 Fail-Fast 容灾红线（TC 异常时可能静默单边落库造成资损）；"
                                + "请关闭 degrade-check，若确需在非资金场景放行请显式配置 ateng.cloud.seata.tx.allow-degrade-check=true");
            }
            log.warn("[ATENG-SEATA-DIAG] 已显式放行原生 seata.client.tm.degrade-check=true (allow-degrade-check=true)，"
                    + "TC 不可达时全局事务将降级为本地事务执行，请确认无单边脏写资损风险");
        }

        if (tx.isAutoInitUndoLog()) {
            log.warn("[ATENG-SEATA-DIAG] ateng.cloud.seata.tx.auto-init-undo-log=true 已开启，仅推荐用于开发或测试沙箱，生产环境请由 DBA 审核执行 DDL");
        }
    }

    private static void validateLock(@Nullable SeataProperties.LockProperties lock) {
        if (lock == null) {
            return;
        }
        Duration retryInterval = lock.getRetryInterval();
        if (retryInterval == null || retryInterval.isZero() || retryInterval.isNegative()
                || retryInterval.toMillis() > Integer.MAX_VALUE) {
            throw new IllegalArgumentException(
                    "ateng.cloud.seata.lock.retry-interval 必须为正数且不超过 Integer.MAX_VALUE 毫秒，当前值: "
                            + retryInterval);
        }
        if (lock.getRetryTimes() < 0) {
            throw new IllegalArgumentException(
                    "ateng.cloud.seata.lock.retry-times 必须为非负整数，当前值: " + lock.getRetryTimes());
        }
    }

    private static void validateTcc(@Nullable SeataProperties.TccProperties tcc) {
        if (tcc == null) {
            return;
        }
        validateSqlTableName("ateng.cloud.seata.tcc.table-name", tcc.getTableName());
        Duration cleanPeriod = tcc.getCleanPeriod();
        if (cleanPeriod == null || cleanPeriod.isZero() || cleanPeriod.isNegative()) {
            throw new IllegalArgumentException(
                    "ateng.cloud.seata.tcc.clean-period 必须为正数时长，当前值: " + cleanPeriod);
        }
        Duration logTtl = tcc.getLogTtl();
        if (logTtl == null || logTtl.isZero() || logTtl.isNegative()) {
            throw new IllegalArgumentException(
                    "ateng.cloud.seata.tcc.log-ttl 必须为正数时长，当前值: " + logTtl);
        }
        if (tcc.getCleanBatchSize() <= 0 || tcc.getCleanBatchSize() > MAX_TCC_BATCH_SIZE) {
            throw new IllegalArgumentException(
                    "ateng.cloud.seata.tcc.clean-batch-size 必须在 [1, " + MAX_TCC_BATCH_SIZE + "] 范围内，当前值: "
                            + tcc.getCleanBatchSize());
        }
        if (tcc.getSuspendedRetentionMultiplier() < 1) {
            throw new IllegalArgumentException(
                    "ateng.cloud.seata.tcc.suspended-retention-multiplier 必须大于等于 1，当前值: "
                            + tcc.getSuspendedRetentionMultiplier());
        }
        if (!StringUtils.hasText(tcc.getContextJsonParserType())) {
            throw new IllegalArgumentException(
                    "ateng.cloud.seata.tcc.context-json-parser-type 不能为空白");
        }
        if (tcc.isAutoInitTable()) {
            log.warn("[ATENG-SEATA-DIAG] ateng.cloud.seata.tcc.auto-init-table=true 已开启，仅推荐用于开发或测试沙箱，生产环境请由 DBA 审核建表");
        }
        if (!tcc.isDisableNativeCleanTask() && tcc.isCleanEnabled()) {
            log.warn("[ATENG-SEATA-DIAG] 同时启用了 TccFenceLogCleanScheduler 与 Seata 原生 CommonFenceConfig 清理任务，"
                    + "原生清理器可能提前清理 SUSPENDED 悬挂护盾记录，建议保持 disable-native-clean-task=true");
        }
    }

    private static void validateDynamicDatasource(@Nullable SeataProperties.DynamicDatasourceProperties ds) {
        if (ds == null) {
            return;
        }
        String mode = ds.getMode();
        if (!StringUtils.hasText(mode) || !SUPPORTED_DS_MODES.contains(mode.trim().toUpperCase(Locale.ROOT))) {
            throw new IllegalArgumentException(
                    "ateng.cloud.seata.dynamic-datasource.mode 仅支持 AT 或 XA，当前值: " + mode);
        }
        if (ds.isGuardEnabled() && !ds.isFailOnFalseSwitch()) {
            log.warn("[ATENG-SEATA-DIAG] dynamic-datasource.fail-on-false-switch=false 已降级假切源拦截为 WARN 放行，"
                    + "生产强一致环境建议保持 true 以杜绝单连接事务串库");
        }
    }

    private static void validatePropagation(@Nullable SeataProperties.PropagationProperties propagation) {
        if (propagation == null) {
            return;
        }
        int maxLen = propagation.getMaxXidLength();
        if (maxLen < 16 || maxLen > MAX_XID_LENGTH_UPPER_BOUND) {
            throw new IllegalArgumentException(
                    "ateng.cloud.seata.propagation.max-xid-length 必须在 [16, " + MAX_XID_LENGTH_UPPER_BOUND
                            + "] 范围内，当前值: " + maxLen);
        }
    }

    private static void validateHealth(@Nullable SeataProperties.HealthProperties health) {
        if (health == null) {
            return;
        }
        if (health.getFailureWarningThreshold() <= 0L) {
            throw new IllegalArgumentException(
                    "ateng.cloud.seata.health.failure-warning-threshold 必须大于 0，当前值: "
                            + health.getFailureWarningThreshold());
        }
    }

    private static void validateEndpoint(@Nullable SeataProperties.EndpointProperties endpoint) {
        if (endpoint == null) {
            return;
        }
        int historySize = endpoint.getRecentEventHistorySize();
        if (historySize < 0 || historySize > MAX_RECENT_HISTORY_SIZE) {
            throw new IllegalArgumentException(
                    "ateng.cloud.seata.endpoint.recent-event-history-size 必须在 [0, " + MAX_RECENT_HISTORY_SIZE
                            + "] 范围内，当前值: " + historySize);
        }
    }

    private static void validateNativeUndoTable(@Nullable Environment environment) {
        if (environment == null) {
            return;
        }
        String undoTable = resolveUndoLogTableName(environment);
        validateSqlTableName("seata.client.undo.log-table", undoTable);
    }

    /**
     * 校验 SQL 表名是否满足合法标识符白名单（支持 {@code table} 与 {@code schema.table}）
     *
     * @param propertyKey 属性键名
     * @param tableName   待校验表名
     */
    public static void validateSqlTableName(String propertyKey, @Nullable String tableName) {
        if (!StringUtils.hasText(tableName) || !VALID_TABLE_NAME_PATTERN.matcher(tableName.trim()).matches()) {
            throw new IllegalArgumentException(
                    propertyKey + " 包含非法 SQL 表名标识符: [" + tableName
                            + "]，仅允许 [a-zA-Z0-9_] 或 schema.table 格式");
        }
    }

    /**
     * 判断当前环境中是否开启了原生 Seata {@code seata.client.tm.degrade-check}
     *
     * @param environment Spring 运行环境
     * @return true 表示已开启原生事务自动降级检测
     */
    public static boolean isNativeDegradeCheckEnabled(@Nullable Environment environment) {
        if (environment == null) {
            return false;
        }
        Boolean kebab = environment.getProperty("seata.client.tm.degrade-check", Boolean.class);
        if (kebab != null) {
            return kebab;
        }
        Boolean camel = environment.getProperty("seata.client.tm.degradeCheck", Boolean.class);
        return Boolean.TRUE.equals(camel);
    }

    /**
     * 解析当前环境生效的 AT 模式 {@code undo_log} 表名（兼容 kebab-case 与 camelCase）
     *
     * @param environment Spring 运行环境
     * @return 生效的 undo_log 表名（缺省返回 {@code undo_log}）
     */
    public static String resolveUndoLogTableName(@Nullable Environment environment) {
        if (environment == null) {
            return SeataConstants.DEFAULT_UNDO_LOG_TABLE_NAME;
        }
        String kebab = environment.getProperty("seata.client.undo.log-table");
        if (StringUtils.hasText(kebab)) {
            return kebab.trim();
        }
        String camel = environment.getProperty("seata.client.undo.logTable");
        if (StringUtils.hasText(camel)) {
            return camel.trim();
        }
        return SeataConstants.DEFAULT_UNDO_LOG_TABLE_NAME;
    }
}
