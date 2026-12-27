package io.github.atengk.cloud.seata.failure;

/**
 * Seata 全局事务二阶段故障扩展监听 SPI
 * <p>
 * 业务方只需将实现类注册为 Spring Bean，即可在全局事务开启、二阶段提交或回滚失败时收到脱敏结构化回调
 * （例如推送飞书/企微告警或写入人工核对补偿工单）；单个监听器抛出的异常会被框架安全隔离，绝不影响其他监听器与主流程。
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
@FunctionalInterface
public interface SeataFailureListener {

    /**
     * 处理全局事务失败事件
     *
     * @param event 全局事务失败事件
     */
    void onFailure(SeataTransactionFailureEvent event);
}
