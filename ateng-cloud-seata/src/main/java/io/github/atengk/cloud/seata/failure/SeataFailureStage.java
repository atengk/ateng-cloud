package io.github.atengk.cloud.seata.failure;

/**
 * Seata 全局事务失败阶段枚举
 *
 * @author Ateng
 * @since 2026-12-27
 */
public enum SeataFailureStage {

    /**
     * 一阶段开启全局事务失败（TC 不可达或建连失败）
     */
    BEGIN("begin"),

    /**
     * 二阶段全局提交失败
     */
    COMMIT("commit"),

    /**
     * 二阶段全局回滚失败
     */
    ROLLBACK("rollback"),

    /**
     * 二阶段持续回滚中（重试尚未收敛）
     */
    ROLLBACKING("rollbacking");

    private final String metricTag;

    SeataFailureStage(String metricTag) {
        this.metricTag = metricTag;
    }

    public String getMetricTag() {
        return metricTag;
    }
}
