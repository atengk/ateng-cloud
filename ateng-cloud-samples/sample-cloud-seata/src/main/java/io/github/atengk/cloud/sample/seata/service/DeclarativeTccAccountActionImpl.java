package io.github.atengk.cloud.sample.seata.service;

import io.github.atengk.boot.core.util.BusinessAssert;
import org.apache.seata.rm.tcc.api.BusinessActionContext;
import org.apache.seata.rm.tcc.api.BusinessActionContextParameter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * 声明式 {@code @LocalTCC} 账户扣款实现（协同 Seata 2.5.0 原生 {@code useTCCFence = true}）
 *
 * @author Ateng
 * @since 2026-12-27
 */
@Service
public class DeclarativeTccAccountActionImpl implements DeclarativeTccAccountAction {

    private static final Logger log = LoggerFactory.getLogger(DeclarativeTccAccountActionImpl.class);

    private final JdbcTemplate jdbcTemplate;

    public DeclarativeTccAccountActionImpl(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    @Override
    @Transactional(rollbackFor = Exception.class)
    public boolean prepareDebit(
            BusinessActionContext actionContext,
            @BusinessActionContextParameter(paramName = "userId") String userId,
            @BusinessActionContextParameter(paramName = "money") int money) {
        log.info("声明式 @LocalTCC 一阶段 Try 预扣款: userId=[{}], money=[{}], xid=[{}]",
                userId, money, actionContext != null ? actionContext.getXid() : "OFFLINE");
        int updated = jdbcTemplate.update(
                "UPDATE account_tbl SET money = money - ? WHERE user_id = ? AND money >= ?",
                money, userId, money
        );
        BusinessAssert.isTrue(updated > 0, "声明式 TCC 余额不足: %s", userId);
        return true;
    }

    @Override
    @Transactional(rollbackFor = Exception.class)
    public boolean commit(BusinessActionContext actionContext) {
        log.info("声明式 @LocalTCC 二阶段 Confirm: xid=[{}], branchId=[{}]",
                actionContext != null ? actionContext.getXid() : "NONE",
                actionContext != null ? actionContext.getBranchId() : null);
        return true;
    }

    @Override
    @Transactional(rollbackFor = Exception.class)
    public boolean rollback(BusinessActionContext actionContext) {
        if (actionContext == null) {
            return true;
        }
        String userId = (String) actionContext.getActionContext("userId");
        Object moneyObj = actionContext.getActionContext("money");
        Integer money = moneyObj instanceof Number num ? num.intValue() : null;
        log.info("声明式 @LocalTCC 二阶段 Cancel 补回余额: userId=[{}], money=[{}], xid=[{}]",
                userId, money, actionContext.getXid());
        if (userId != null && money != null) {
            jdbcTemplate.update("UPDATE account_tbl SET money = money + ? WHERE user_id = ?", money, userId);
        }
        return true;
    }
}
