package io.github.atengk.cloud.traffic.properties;

import io.github.atengk.cloud.traffic.rule.model.TrafficRuleMergeStrategy;
import org.springframework.boot.context.properties.NestedConfigurationProperty;
import org.springframework.util.unit.DataSize;

import java.io.Serializable;

/**
 * Nacos 动态流量分流规则分级监听配置属性
 *
 * @author Ateng
 * @since 2026-10-29
 */
public class TrafficNacosProperties implements Serializable {

    private static final long serialVersionUID = 1L;

    /**
     * 是否启用 Nacos 动态规则分级监听与原子热更
     */
    private boolean enabled = true;

    /**
     * 规则所在 Nacos 配置分组 (默认 DEFAULT_GROUP)
     */
    private String group = "DEFAULT_GROUP";

    /**
     * 全局通用分流规则 Data ID (默认 traffic-rules.json)
     */
    private String globalDataId = "traffic-rules.json";

    /**
     * 应用专属分流规则 Data ID (缺省时自动解析为 ${spring.application.name}-traffic-rules.json)
     */
    private String appDataId;

    /**
     * 是否优先加载应用专属规则 (true 时 app -> global -> local；false 时 global -> app -> local)
     */
    private boolean preferAppRule = true;

    /**
     * 规则合并策略: OVERWRITE (瀑布覆盖), MERGE (三层合并按优先级排序)
     */
    private TrafficRuleMergeStrategy mergeStrategy = TrafficRuleMergeStrategy.OVERWRITE;

    /**
     * 单个规则配置报文最大允许字节容量 (默认 1MB，防御超大畸形 JSON 引发 OOM)
     */
    private DataSize maxContentSize = DataSize.ofMegabytes(1);

    /**
     * 已有非空规则快照时，是否忽略 Nacos 意外推送的空白/null 内容以保留上次有效快照 (默认 true)
     */
    private boolean ignoreBlankConfig = true;

    /**
     * 已有非空规则快照时，是否允许显式 JSON 空数组 {@code []} 清空当前层规则以平滑回退至下一级规则源 (默认 true；
     * 生产严防误清空场景可设为 false，拦截一切空数组清空)
     */
    private boolean allowEmptyRules = true;

    /**
     * 本地磁盘 Failover 规则快照配置 (推送校验通过后原子落盘纯 JSON，冷启动 Nacos 不可达时自动回放)
     */
    @NestedConfigurationProperty
    private LocalSnapshotProperties localSnapshot = new LocalSnapshotProperties();

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public String getGroup() {
        return group;
    }

    public void setGroup(String group) {
        this.group = group;
    }

    public String getGlobalDataId() {
        return globalDataId;
    }

    public void setGlobalDataId(String globalDataId) {
        this.globalDataId = globalDataId;
    }

    public String getAppDataId() {
        return appDataId;
    }

    public void setAppDataId(String appDataId) {
        this.appDataId = appDataId;
    }

    public boolean isPreferAppRule() {
        return preferAppRule;
    }

    public void setPreferAppRule(boolean preferAppRule) {
        this.preferAppRule = preferAppRule;
    }

    public TrafficRuleMergeStrategy getMergeStrategy() {
        return mergeStrategy;
    }

    public void setMergeStrategy(TrafficRuleMergeStrategy mergeStrategy) {
        this.mergeStrategy = mergeStrategy != null ? mergeStrategy : TrafficRuleMergeStrategy.OVERWRITE;
    }

    public void setMergeStrategy(String mergeStrategy) {
        this.mergeStrategy = TrafficRuleMergeStrategy.fromString(mergeStrategy);
    }

    public DataSize getMaxContentSize() {
        return maxContentSize;
    }

    public void setMaxContentSize(DataSize maxContentSize) {
        this.maxContentSize = maxContentSize != null ? maxContentSize : DataSize.ofMegabytes(1);
    }

    public boolean isIgnoreBlankConfig() {
        return ignoreBlankConfig;
    }

    public void setIgnoreBlankConfig(boolean ignoreBlankConfig) {
        this.ignoreBlankConfig = ignoreBlankConfig;
    }

    public boolean isAllowEmptyRules() {
        return allowEmptyRules;
    }

    public void setAllowEmptyRules(boolean allowEmptyRules) {
        this.allowEmptyRules = allowEmptyRules;
    }

    public LocalSnapshotProperties getLocalSnapshot() {
        return localSnapshot;
    }

    public void setLocalSnapshot(LocalSnapshotProperties localSnapshot) {
        this.localSnapshot = localSnapshot != null ? localSnapshot : new LocalSnapshotProperties();
    }

    /**
     * Nacos 流量规则本地磁盘 Failover 快照配置属性
     */
    public static class LocalSnapshotProperties implements Serializable {

        private static final long serialVersionUID = 1L;

        /**
         * 是否启用本地磁盘 Failover 快照 (默认 true)
         */
        private boolean enabled = true;

        /**
         * 本地快照存储目录 (缺省时自动落盘至 {@code ${java.io.tmpdir}/ateng-traffic-snapshots/${appName}})
         */
        private String directory = "";

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public String getDirectory() {
            return directory;
        }

        public void setDirectory(String directory) {
            this.directory = directory != null ? directory : "";
        }
    }
}
