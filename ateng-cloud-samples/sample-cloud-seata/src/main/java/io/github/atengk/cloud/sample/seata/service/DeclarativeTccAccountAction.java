package io.github.atengk.cloud.sample.seata.service;

import org.apache.seata.rm.tcc.api.BusinessActionContext;
import org.apache.seata.rm.tcc.api.BusinessActionContextParameter;
import org.apache.seata.rm.tcc.api.LocalTCC;
import org.apache.seata.rm.tcc.api.TwoPhaseBusinessAction;

/**
 * 声明式原生 Seata {@code @LocalTCC} + {@code @TwoPhaseBusinessAction(useTCCFence = true)} 账户扣款契约
 * <p>
 * 演示 {@code ateng-cloud-seata} 对 Seata 2.5.0 原生 {@code SpringFenceConfig} 的无缝协同：
 * Jackson 上下文序列化（规避 fastjson 1.x 缺失）、自定义表名同步与原生粗清理任务关闭。
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
@LocalTCC
public interface DeclarativeTccAccountAction {

    /**
     * TCC 一阶段 Try：冻结并预扣用户余额
     *
     * @param actionContext Seata 自动注入的 TCC 业务上下文（调用方传 null）
     * @param userId        用户 ID
     * @param money         扣款金额
     * @return 预扣成功返回 true
     */
    @TwoPhaseBusinessAction(
            name = "sampleDeclarativeTccDebit",
            commitMethod = "commit",
            rollbackMethod = "rollback",
            useTCCFence = true
    )
    boolean prepareDebit(
            BusinessActionContext actionContext,
            @BusinessActionContextParameter(paramName = "userId") String userId,
            @BusinessActionContextParameter(paramName = "money") int money
    );

    /**
     * TCC 二阶段 Confirm：确认扣款
     *
     * @param actionContext TCC 业务上下文
     * @return 确认成功返回 true
     */
    boolean commit(BusinessActionContext actionContext);

    /**
     * TCC 二阶段 Cancel：补回已预扣金额
     *
     * @param actionContext TCC 业务上下文
     * @return 补偿成功返回 true
     */
    boolean rollback(BusinessActionContext actionContext);
}
