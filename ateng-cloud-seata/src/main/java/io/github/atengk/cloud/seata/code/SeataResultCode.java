package io.github.atengk.cloud.seata.code;

import io.github.atengk.boot.core.code.IResultCode;

/**
 * 分布式事务专属响应状态码枚举
 * <p>
 * 编码段规划遵循 ateng-boot-core ResultCodeSegment.PERSISTENCE_TX 规范 (5000 ~ 5999)。
 * </p>
 *
 * @author Ateng
 * @since 2026-10-29
 */
public enum SeataResultCode implements IResultCode {

    /**
     * 分布式全局事务执行失败
     */
    SEATA_TRANSACTION_FAILED(5101, "分布式全局事务执行失败"),

    /**
     * 分布式全局行锁冲突
     */
    SEATA_LOCK_CONFLICT(5102, "分布式全局行锁竞争冲突"),

    /**
     * 分布式事务协调器 (TC) 不可达或连接中断
     */
    SEATA_TC_UNAVAILABLE(5103, "分布式事务协调器 (TC) 不可达或连接中断"),

    /**
     * 下游调用触发熔断降级，全局事务强制阻断回滚
     */
    SEATA_DEGRADE_BLOCKED(5104, "下游调用触发熔断降级，全局事务强制阻断回滚"),

    /**
     * Spring 单连接事务非法跨库假切源阻断
     */
    SEATA_FALSE_DATASOURCE_SWITCH(5105, "Spring 单连接事务非法跨库假切源阻断"),

    /**
     * 分布式全局事务执行或协调超时
     */
    SEATA_TRANSACTION_TIMEOUT(5106, "分布式全局事务执行超时"),

    /**
     * AT 二阶段回滚镜像校验脏写冲突
     */
    SEATA_DIRTY_WRITE_ROLLBACK_FAILED(5107, "分布式事务回滚脏写校验冲突"),

    /**
     * 分布式事务二阶段提交或回滚失败
     */
    SEATA_TWO_PHASE_FAILED(5108, "分布式事务二阶段提交或回滚失败"),

    /**
     * TCC 分支事务已被业务悬挂拦截
     */
    TCC_FENCE_SUSPENDED(5110, "TCC 分支事务已被业务悬挂拦截"),

    /**
     * TCC 分支事务已被空回滚拦截
     */
    TCC_FENCE_EMPTY_ROLLBACK(5111, "TCC 分支事务已被空回滚拦截"),

    /**
     * TCC 分支事务重复调用已幂等放行
     */
    TCC_FENCE_DUPLICATE_CALL(5112, "TCC 分支事务重复调用已幂等放行"),

    /**
     * TCC 分支事务记录不存在
     */
    TCC_FENCE_RECORD_NOT_EXISTS(5113, "TCC 分支事务记录不存在"),

    /**
     * TCC 分支事务状态不合法
     */
    TCC_FENCE_STATE_ERROR(5114, "TCC 分支事务状态不合法");

    private final Integer code;
    private final String msg;

    SeataResultCode(Integer code, String msg) {
        this.code = code;
        this.msg = msg;
    }

    @Override
    public Integer getCode() {
        return this.code;
    }

    @Override
    public String getMsg() {
        return this.msg;
    }
}
