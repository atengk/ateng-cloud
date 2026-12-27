package io.github.atengk.cloud.seata.properties;

import io.github.atengk.cloud.seata.constant.SeataConstants;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.NestedConfigurationProperty;

import java.time.Duration;

/**
 * 分布式事务增强配置属性类
 * <p>
 * 统管 {@code ateng.cloud.seata.*} 全域强类型配置，涵盖全局事务控制与原生属性桥接、
 * 全局排他锁调优、TCC 防卫屏障与分级清理、动态多数据源协同守卫、全链路跨进程透传、
 * Micrometer 指标、纯内存无阻塞 K8s 健康探针与只读全景诊断端点。
 * </p>
 *
 * @author Ateng
 * @since 2026-10-29
 */
@ConfigurationProperties(prefix = SeataConstants.PROPERTIES_PREFIX)
public class SeataProperties {

    /**
     * 是否开启 Seata 分布式事务增强底座
     */
    private boolean enabled = true;

    /**
     * 全局事务控制与原生桥接配置
     */
    @NestedConfigurationProperty
    private TxProperties tx = new TxProperties();

    /**
     * 全局锁与排他锁配置
     */
    @NestedConfigurationProperty
    private LockProperties lock = new LockProperties();

    /**
     * TCC 模式防卫屏障与分级清理配置
     */
    @NestedConfigurationProperty
    private TccProperties tcc = new TccProperties();

    /**
     * 动态数据源协同与假切源守卫配置
     */
    @NestedConfigurationProperty
    private DynamicDatasourceProperties dynamicDatasource = new DynamicDatasourceProperties();

    /**
     * 跨进程 HTTP/RPC 与异步上下文透传配置
     */
    @NestedConfigurationProperty
    private PropagationProperties propagation = new PropagationProperties();

    /**
     * Micrometer 指标遥测配置
     */
    @NestedConfigurationProperty
    private MetricsProperties metrics = new MetricsProperties();

    /**
     * K8s 纯内存无阻塞健康探针配置
     */
    @NestedConfigurationProperty
    private HealthProperties health = new HealthProperties();

    /**
     * Actuator 只读全景诊断端点配置
     */
    @NestedConfigurationProperty
    private EndpointProperties endpoint = new EndpointProperties();

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public TxProperties getTx() {
        return tx;
    }

    public void setTx(TxProperties tx) {
        this.tx = tx;
    }

    public LockProperties getLock() {
        return lock;
    }

    public void setLock(LockProperties lock) {
        this.lock = lock;
    }

    public TccProperties getTcc() {
        return tcc;
    }

    public void setTcc(TccProperties tcc) {
        this.tcc = tcc;
    }

    public DynamicDatasourceProperties getDynamicDatasource() {
        return dynamicDatasource;
    }

    public void setDynamicDatasource(DynamicDatasourceProperties dynamicDatasource) {
        this.dynamicDatasource = dynamicDatasource;
    }

    public PropagationProperties getPropagation() {
        return propagation;
    }

    public void setPropagation(PropagationProperties propagation) {
        this.propagation = propagation;
    }

    public MetricsProperties getMetrics() {
        return metrics;
    }

    public void setMetrics(MetricsProperties metrics) {
        this.metrics = metrics;
    }

    public HealthProperties getHealth() {
        return health;
    }

    public void setHealth(HealthProperties health) {
        this.health = health;
    }

    public EndpointProperties getEndpoint() {
        return endpoint;
    }

    public void setEndpoint(EndpointProperties endpoint) {
        this.endpoint = endpoint;
    }

    /**
     * 全局事务控制、原生属性桥接与沙箱自愈配置属性
     */
    public static class TxProperties {

        /**
         * 全局事务默认超时时间（默认 30 秒，防止长事务阻塞连接池；自动桥接至 seata.client.tm.default-global-transaction-timeout）
         */
        private Duration defaultTimeout = Duration.ofSeconds(30);

        /**
         * 慢全局事务 WARN 告警阈值（为空时自动复用 {@link #defaultTimeout}）
         */
        private Duration slowThreshold;

        /**
         * 是否允许开启原生 {@code seata.client.tm.degrade-check=true}（默认 false：遵循金融级 Fail-Fast 禁令启动阻断）
         */
        private boolean allowDegradeCheck = false;

        /**
         * 是否开启 AT 模式 {@code undo_log} 表按需安全自愈建表（生产环境坚决默认 false，仅限开发/测试沙箱开启）
         */
        private boolean autoInitUndoLog = false;

        /**
         * 是否通过 {@code EnvironmentPostProcessor} 将 {@code ateng.cloud.seata.*} 低优先级桥接至原生 {@code seata.*} 属性（默认 true）
         */
        private boolean syncNativeProperties = true;

        public Duration getDefaultTimeout() {
            return defaultTimeout;
        }

        public void setDefaultTimeout(Duration defaultTimeout) {
            this.defaultTimeout = defaultTimeout;
        }

        public Duration getSlowThreshold() {
            return slowThreshold;
        }

        public void setSlowThreshold(Duration slowThreshold) {
            this.slowThreshold = slowThreshold;
        }

        /**
         * 解析实际生效的慢事务告警阈值（显式配置 slowThreshold 优先，否则回退 defaultTimeout）
         *
         * @return 生效的慢事务阈值
         */
        public Duration resolveEffectiveSlowThreshold() {
            return slowThreshold != null ? slowThreshold : defaultTimeout;
        }

        public boolean isAllowDegradeCheck() {
            return allowDegradeCheck;
        }

        public void setAllowDegradeCheck(boolean allowDegradeCheck) {
            this.allowDegradeCheck = allowDegradeCheck;
        }

        public boolean isAutoInitUndoLog() {
            return autoInitUndoLog;
        }

        public void setAutoInitUndoLog(boolean autoInitUndoLog) {
            this.autoInitUndoLog = autoInitUndoLog;
        }

        public boolean isSyncNativeProperties() {
            return syncNativeProperties;
        }

        public void setSyncNativeProperties(boolean syncNativeProperties) {
            this.syncNativeProperties = syncNativeProperties;
        }
    }

    /**
     * 全局锁重试与排他锁配置属性
     */
    public static class LockProperties {

        /**
         * 全局锁获取重试间隔（默认 50ms，避免高频自旋打爆网络；自动桥接至 seata.client.rm.lock.retry-interval）
         */
        private Duration retryInterval = Duration.ofMillis(50);

        /**
         * 全局锁获取最大重试次数（默认 30 次，总计约 1.5 秒后 Fail-Fast 释放本地事务；自动桥接至 seata.client.rm.lock.retry-times）
         */
        private int retryTimes = 30;

        public Duration getRetryInterval() {
            return retryInterval;
        }

        public void setRetryInterval(Duration retryInterval) {
            this.retryInterval = retryInterval;
        }

        public int getRetryTimes() {
            return retryTimes;
        }

        public void setRetryTimes(int retryTimes) {
            this.retryTimes = retryTimes;
        }
    }

    /**
     * TCC 模式防悬挂屏障与防卫日志配置
     */
    public static class TccProperties {

        /**
         * 是否开启 TCC 防悬挂、防空回滚与幂等业务防卫屏障
         */
        private boolean fenceEnabled = true;

        /**
         * TCC 防卫日志历史记录清理定时任务执行周期
         */
        private Duration cleanPeriod = Duration.ofDays(1);

        /**
         * TCC 防卫日志存活保留时长（超过此时间的终态历史日志被自动物理清理）
         */
        private Duration logTtl = Duration.ofDays(3);

        /**
         * 是否开启 TCC 防卫日志历史记录定时清理调度（默认 true）
         */
        private boolean cleanEnabled = true;

        /**
         * TCC 防卫日志单批次物理清理最大记录数（防御锁表与慢查询，默认 500）
         */
        private int cleanBatchSize = 500;

        /**
         * 悬挂状态（SUSPENDED）防卫日志超长保留时长倍数（默认 3 倍 logTtl，即 9 天）
         */
        private int suspendedRetentionMultiplier = 3;

        /**
         * 是否开启 TCC 防卫日志表自动安全自愈初始化建表（生产环境坚决默认 false，仅推荐在开发/沙箱/H2 内存库中开启）
         */
        private boolean autoInitTable = false;

        /**
         * TCC 防卫日志存储数据表名（同步至原生 SpringFenceConfig 与多租户排除）
         */
        private String tableName = SeataConstants.DEFAULT_TCC_FENCE_TABLE_NAME;

        /**
         * Seata 原生 TCC BusinessActionContext JSON 序列化解析器类型（默认 jackson，规避 Boot 3 下原生默认 fastjson 1.x 缺类故障）
         */
        private String contextJsonParserType = "jackson";

        /**
         * 是否停用 Seata 原生 {@code CommonFenceConfig} 的粗粒度清理任务（默认 true，统一交由 {@code TccFenceLogCleanScheduler} 分级清理，防止 1 天误删悬挂护盾）
         */
        private boolean disableNativeCleanTask = true;

        public boolean isFenceEnabled() {
            return fenceEnabled;
        }

        public void setFenceEnabled(boolean fenceEnabled) {
            this.fenceEnabled = fenceEnabled;
        }

        public boolean isCleanEnabled() {
            return cleanEnabled;
        }

        public void setCleanEnabled(boolean cleanEnabled) {
            this.cleanEnabled = cleanEnabled;
        }

        public Duration getCleanPeriod() {
            return cleanPeriod;
        }

        public void setCleanPeriod(Duration cleanPeriod) {
            this.cleanPeriod = cleanPeriod;
        }

        public Duration getLogTtl() {
            return logTtl;
        }

        public void setLogTtl(Duration logTtl) {
            this.logTtl = logTtl;
        }

        public int getCleanBatchSize() {
            return cleanBatchSize;
        }

        public void setCleanBatchSize(int cleanBatchSize) {
            this.cleanBatchSize = cleanBatchSize;
        }

        public int getSuspendedRetentionMultiplier() {
            return suspendedRetentionMultiplier;
        }

        public void setSuspendedRetentionMultiplier(int suspendedRetentionMultiplier) {
            this.suspendedRetentionMultiplier = suspendedRetentionMultiplier;
        }

        public boolean isAutoInitTable() {
            return autoInitTable;
        }

        public void setAutoInitTable(boolean autoInitTable) {
            this.autoInitTable = autoInitTable;
        }

        public String getTableName() {
            return tableName;
        }

        public void setTableName(String tableName) {
            this.tableName = tableName;
        }

        public String getContextJsonParserType() {
            return contextJsonParserType;
        }

        public void setContextJsonParserType(String contextJsonParserType) {
            this.contextJsonParserType = contextJsonParserType;
        }

        public boolean isDisableNativeCleanTask() {
            return disableNativeCleanTask;
        }

        public void setDisableNativeCleanTask(boolean disableNativeCleanTask) {
            this.disableNativeCleanTask = disableNativeCleanTask;
        }
    }

    /**
     * Baomidou dynamic-datasource 动态数据源协同与切源守卫配置属性
     */
    public static class DynamicDatasourceProperties {

        /**
         * 是否开启 Baomidou dynamic-datasource 协同增强
         */
        private boolean enabled = true;

        /**
         * 动态数据源 Seata 事务代理模式（AT 或 XA，默认 AT）
         */
        private String mode = "AT";

        /**
         * 是否自动对 DynamicRoutingDataSource 中已注册的物理连接池进行 Seata 代理包装
         */
        private boolean autoProxy = true;

        /**
         * 是否开启切源安全守卫协同（感知 Seata 全局分布式事务并放行合法切源）
         */
        private boolean guardEnabled = true;

        /**
         * 检测到假切源时是否抛出异常阻断执行（默认 true：刚性拦截；若为 false 则降级为 warn 日志告警）
         */
        private boolean failOnFalseSwitch = true;

        /**
         * 物理连接池就地包装 Seata 代理发生异常时是否快速失败阻断启动（默认 true，严禁静默退化裸奔无代理）
         */
        private boolean failOnProxyError = true;

        /**
         * 是否自动将 {@code DynamicRoutingDataSource} 与 {@code AtengDynamicRoutingDataSource} 加入 Seata 自动代理排除名单，杜绝双层代理冲突（默认 true）
         */
        private boolean excludeRoutingFromSeataAutoProxy = true;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public String getMode() {
            return mode;
        }

        public void setMode(String mode) {
            this.mode = mode;
        }

        public boolean isAutoProxy() {
            return autoProxy;
        }

        public void setAutoProxy(boolean autoProxy) {
            this.autoProxy = autoProxy;
        }

        public boolean isGuardEnabled() {
            return guardEnabled;
        }

        public void setGuardEnabled(boolean guardEnabled) {
            this.guardEnabled = guardEnabled;
        }

        public boolean isFailOnFalseSwitch() {
            return failOnFalseSwitch;
        }

        public void setFailOnFalseSwitch(boolean failOnFalseSwitch) {
            this.failOnFalseSwitch = failOnFalseSwitch;
        }

        public boolean isFailOnProxyError() {
            return failOnProxyError;
        }

        public void setFailOnProxyError(boolean failOnProxyError) {
            this.failOnProxyError = failOnProxyError;
        }

        public boolean isExcludeRoutingFromSeataAutoProxy() {
            return excludeRoutingFromSeataAutoProxy;
        }

        public void setExcludeRoutingFromSeataAutoProxy(boolean excludeRoutingFromSeataAutoProxy) {
            this.excludeRoutingFromSeataAutoProxy = excludeRoutingFromSeataAutoProxy;
        }
    }

    /**
     * 跨进程 HTTP/RPC 与异步上下文透传配置属性
     */
    public static class PropagationProperties {

        /**
         * 是否开启跨进程 XID/BranchType 上下文透传治理（默认 true）
         */
        private boolean enabled = true;

        /**
         * 是否同步透传全局事务分支类型 {@code TX_BRANCH_TYPE}（AT/TCC/XA/SAGA，默认 true）
         */
        private boolean propagateBranchType = true;

        /**
         * 入站 {@code TX_XID} 标头允许的最大合法长度（默认 128，防御恶意畸形超长标头注入）
         */
        private int maxXidLength = SeataConstants.DEFAULT_MAX_XID_LENGTH;

        /**
         * 是否自动为 Spring {@code RestTemplate} 注入出站 XID 透传拦截器（默认 true）
         */
        private boolean restTemplateEnabled = true;

        /**
         * 是否自动为 Spring 6 {@code RestClient} 注入出站 XID 透传拦截器（默认 true）
         */
        private boolean restClientEnabled = true;

        /**
         * 是否在类路径存在 {@code WebClient} 时按需提供响应式出站 XID 透传过滤器（默认 true）
         */
        private boolean webClientEnabled = true;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public boolean isPropagateBranchType() {
            return propagateBranchType;
        }

        public void setPropagateBranchType(boolean propagateBranchType) {
            this.propagateBranchType = propagateBranchType;
        }

        public int getMaxXidLength() {
            return maxXidLength;
        }

        public void setMaxXidLength(int maxXidLength) {
            this.maxXidLength = maxXidLength;
        }

        public boolean isRestTemplateEnabled() {
            return restTemplateEnabled;
        }

        public void setRestTemplateEnabled(boolean restTemplateEnabled) {
            this.restTemplateEnabled = restTemplateEnabled;
        }

        public boolean isRestClientEnabled() {
            return restClientEnabled;
        }

        public void setRestClientEnabled(boolean restClientEnabled) {
            this.restClientEnabled = restClientEnabled;
        }

        public boolean isWebClientEnabled() {
            return webClientEnabled;
        }

        public void setWebClientEnabled(boolean webClientEnabled) {
            this.webClientEnabled = webClientEnabled;
        }
    }

    /**
     * Micrometer 指标遥测配置属性
     */
    public static class MetricsProperties {

        /**
         * 是否开启低基数 Micrometer 分布式事务度量指标（默认 true）
         */
        private boolean enabled = true;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }
    }

    /**
     * K8s 纯内存无阻塞健康探针配置属性
     */
    public static class HealthProperties {

        /**
         * 是否开启纯内存无阻塞 Seata 健康指示器（默认 true）
         */
        private boolean enabled = true;

        /**
         * 探测到降级告警态时是否上报 {@code DOWN}（默认 false：保持 {@code UP + degraded=true} 防 K8s 探针雪崩）
         */
        private boolean downOnDegraded = false;

        /**
         * 累计二阶段提交/回滚失败达到该阈值时触发健康降级预警（默认 1）
         */
        private long failureWarningThreshold = 1L;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public boolean isDownOnDegraded() {
            return downOnDegraded;
        }

        public void setDownOnDegraded(boolean downOnDegraded) {
            this.downOnDegraded = downOnDegraded;
        }

        public long getFailureWarningThreshold() {
            return failureWarningThreshold;
        }

        public void setFailureWarningThreshold(long failureWarningThreshold) {
            this.failureWarningThreshold = failureWarningThreshold;
        }
    }

    /**
     * Actuator 只读全景诊断端点配置属性
     */
    public static class EndpointProperties {

        /**
         * 是否开启 {@code /actuator/atengSeata} 只读全景自省诊断端点（默认 true）
         */
        private boolean enabled = true;

        /**
         * 是否通过 Actuator 原生 {@code PathMapper} 将路径映射为连字符风格 {@code /actuator/ateng-seata}（默认 false，严格尊重用户显式 path-mapping）
         */
        private boolean hyphenatedPath = false;

        /**
         * 诊断端点保留的最近故障与慢事务环形历史事件条数上限（默认 50，最大 1000）
         */
        private int recentEventHistorySize = 50;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public boolean isHyphenatedPath() {
            return hyphenatedPath;
        }

        public void setHyphenatedPath(boolean hyphenatedPath) {
            this.hyphenatedPath = hyphenatedPath;
        }

        public int getRecentEventHistorySize() {
            return recentEventHistorySize;
        }

        public void setRecentEventHistorySize(int recentEventHistorySize) {
            this.recentEventHistorySize = recentEventHistorySize;
        }
    }
}
