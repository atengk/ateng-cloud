package io.github.atengk.cloud.sample.seata.model.vo;

/**
 * 编程式全局事务与钩子协同执行结果视图对象
 *
 * @param orderId             订单 ID
 * @param userId              用户 ID
 * @param commodityCode       商品编码
 * @param stockRemaining      剩余库存
 * @param balanceRemaining    剩余余额
 * @param afterCommitExecuted 是否执行了 afterCommit 回调
 * @param status              执行状态
 * @author Ateng
 * @since 2026-12-27
 */
public record ProgrammaticTxVO(
        Long orderId,
        String userId,
        String commodityCode,
        int stockRemaining,
        int balanceRemaining,
        boolean afterCommitExecuted,
        String status) {
}
