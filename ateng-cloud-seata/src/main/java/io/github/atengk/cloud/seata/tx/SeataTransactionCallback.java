package io.github.atengk.cloud.seata.tx;

/**
 * 编程式 Seata 全局事务回调接口
 * <p>
 * 配合 {@link SeataTransactionTemplate} 使用，支持抛出受检异常并按回滚规则触发全局事务回滚。
 * </p>
 *
 * @param <T> 业务返回值类型
 * @author Ateng
 * @since 2026-12-27
 */
@FunctionalInterface
public interface SeataTransactionCallback<T> {

    /**
     * 在 Seata 全局事务上下文中执行业务逻辑
     *
     * @return 业务结果
     * @throws Throwable 业务异常或底层异常
     */
    T doInGlobalTransaction() throws Throwable;
}
