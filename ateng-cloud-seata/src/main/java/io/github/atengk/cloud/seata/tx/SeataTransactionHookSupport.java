package io.github.atengk.cloud.seata.tx;

import org.apache.seata.core.context.RootContext;
import org.apache.seata.tm.api.transaction.TransactionHook;
import org.apache.seata.tm.api.transaction.TransactionHookAdapter;
import org.apache.seata.tm.api.transaction.TransactionHookManager;
import org.springframework.lang.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * Seata 全局事务生命周期回调注册门面与嵌套钩子保护工具
 * <p>
 * 解决直接使用原生 {@link TransactionHookManager#registerHook(TransactionHook)} 的两大高频生产隐患：
 * <ol>
 *     <li>无活跃全局事务时静默注册导致 ThreadLocal 泄漏或跨请求误触发 —— 本工具强制执行 Fail-Fast 前置卫语句；</li>
 *     <li>{@code REQUIRES_NEW} 内层全局事务结束时，Seata 原生 {@code TransactionalTemplate.cleanUp()} 会无条件清空
 *         当前线程全部 Hook，导致外层事务注册的 {@code afterCommit}/{@code afterRollback} 丢失 ——
 *         本工具提供对称的 {@link #detachCurrentHooks()} 与 {@link #restoreHooks(List)} 快照保护原语。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public final class SeataTransactionHookSupport {

    private SeataTransactionHookSupport() {
    }

    /**
     * 注册全局事务提交成功后的回调动作（适用于提交后发 MQ、刷缓存、发通知等非事务副作用）
     *
     * @param action 提交成功后执行的回调
     * @throws IllegalStateException 当前线程未处于活跃 Seata 全局事务上下文时抛出
     */
    public static void afterCommit(Runnable action) {
        Objects.requireNonNull(action, "afterCommit 回调 action 不能为空");
        requireActiveGlobalTransaction("afterCommit");
        TransactionHookManager.registerHook(new TransactionHookAdapter() {
            @Override
            public void afterCommit() {
                action.run();
            }
        });
    }

    /**
     * 注册全局事务回滚完成后的回调动作（适用于清理外部临时资源、告警与补偿追踪）
     *
     * @param action 回滚完成后执行的回调
     * @throws IllegalStateException 当前线程未处于活跃 Seata 全局事务上下文时抛出
     */
    public static void afterRollback(Runnable action) {
        Objects.requireNonNull(action, "afterRollback 回调 action 不能为空");
        requireActiveGlobalTransaction("afterRollback");
        TransactionHookManager.registerHook(new TransactionHookAdapter() {
            @Override
            public void afterRollback() {
                action.run();
            }
        });
    }

    /**
     * 注册全局事务结束后的兜底回调动作（无论提交还是回滚均会执行）
     *
     * @param action 事务完成后执行的回调
     * @throws IllegalStateException 当前线程未处于活跃 Seata 全局事务上下文时抛出
     */
    public static void afterCompletion(Runnable action) {
        Objects.requireNonNull(action, "afterCompletion 回调 action 不能为空");
        requireActiveGlobalTransaction("afterCompletion");
        TransactionHookManager.registerHook(new TransactionHookAdapter() {
            @Override
            public void afterCompletion() {
                action.run();
            }
        });
    }

    /**
     * 注册自定义 {@link TransactionHook}（前置校验必须存在活跃全局事务）
     *
     * @param hook 事务钩子实现
     * @throws IllegalStateException 当前线程未处于活跃 Seata 全局事务上下文时抛出
     */
    public static void registerHook(TransactionHook hook) {
        Objects.requireNonNull(hook, "transactionHook 不能为空");
        requireActiveGlobalTransaction("registerHook");
        TransactionHookManager.registerHook(hook);
    }

    /**
     * 摘除并返回当前线程已注册的全部 {@link TransactionHook} 快照
     * <p>
     * 专供 {@code REQUIRES_NEW} 等挂起外层事务的场景使用，防止内层事务触发外层钩子或清空外层钩子。
     * </p>
     *
     * @return 被摘除的外层钩子快照列表（无钩子时返回空列表）
     */
    public static List<TransactionHook> detachCurrentHooks() {
        List<TransactionHook> current = TransactionHookManager.getHooks();
        if (current.isEmpty()) {
            return Collections.emptyList();
        }
        List<TransactionHook> snapshot = new ArrayList<>(current);
        TransactionHookManager.clear();
        return snapshot;
    }

    /**
     * 将此前摘除的外层 {@link TransactionHook} 快照完整还原至当前线程
     *
     * @param hooks 此前通过 {@link #detachCurrentHooks()} 摘除的钩子快照
     */
    public static void restoreHooks(@Nullable List<TransactionHook> hooks) {
        TransactionHookManager.clear();
        if (hooks == null || hooks.isEmpty()) {
            return;
        }
        for (TransactionHook hook : hooks) {
            if (hook != null) {
                TransactionHookManager.registerHook(hook);
            }
        }
    }

    /**
     * 从当前线程钩子列表中精准移除指定内部钩子（保留其他用户注册钩子）
     *
     * @param target 待移除的钩子引用
     */
    public static void removeHookIfPresent(@Nullable TransactionHook target) {
        if (target == null) {
            return;
        }
        List<TransactionHook> current = TransactionHookManager.getHooks();
        if (current.isEmpty()) {
            return;
        }
        boolean found = false;
        List<TransactionHook> retained = new ArrayList<>(current.size());
        for (TransactionHook hook : current) {
            if (hook == target) {
                found = true;
            } else {
                retained.add(hook);
            }
        }
        if (found) {
            restoreHooks(retained);
        }
    }

    private static void requireActiveGlobalTransaction(String operation) {
        if (!RootContext.inGlobalTransaction()) {
            throw new IllegalStateException(
                    "当前线程未处于活跃 Seata 全局事务上下文，禁止注册 " + operation + " 回调（防御 ThreadLocal 钩子泄漏）");
        }
    }
}
