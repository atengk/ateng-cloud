package io.github.atengk.cloud.seata.exception;

import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.cloud.seata.code.SeataResultCode;
import org.apache.seata.common.exception.FrameworkErrorCode;
import org.apache.seata.common.exception.FrameworkException;
import org.apache.seata.core.exception.TransactionException;
import org.apache.seata.core.exception.TransactionExceptionCode;
import org.apache.seata.integration.tx.api.fence.exception.CommonFenceException;
import org.apache.seata.rm.datasource.exec.LockConflictException;
import org.apache.seata.rm.datasource.exec.LockWaitTimeoutException;

import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;

/**
 * Seata 底层驱动异常因果转译器
 * <p>
 * 全覆盖拦截 Seata 客户端在锁竞争、TC 通信、事务超时、AT 回滚脏写、二阶段协调与 TCC Fence 过程中抛出的
 * 底层驱动异常（含 {@link TransactionException}、{@link LockConflictException}、{@link LockWaitTimeoutException}、
 * {@code SQLUndoDirtyException}、{@link CommonFenceException}、{@link FrameworkException}），
 * 统一解耦转译为框架受管的语义化 {@link BusinessException}，并 100% 保留完整原始异常因果链（防循环 cause 死循环）。
 * </p>
 *
 * @author Ateng
 * @since 2026-10-29
 */
public final class SeataExceptionTranslator {

    private SeataExceptionTranslator() {
    }

    /**
     * 将任意异常受控转译为框架受管的 RuntimeException
     *
     * @param throwable 捕获的异常对象
     * @return 转译后的异常（若已为 BusinessException 则原样保留，若为 Seata 驱动异常则转换为语义化 BusinessException）
     */
    public static RuntimeException translate(Throwable throwable) {
        if (throwable == null) {
            return new BusinessException(SeataResultCode.SEATA_TRANSACTION_FAILED, "未知分布式事务异常");
        }

        // 1. 若本身已是受管 BusinessException，直接原样放行，保留原始错误码与因果链
        if (throwable instanceof BusinessException be) {
            return be;
        }

        // 2. 按语义精确度优先检索因果链中的 Seata 专属驱动异常
        Throwable dirtyException = findExceptionByClassName(
                throwable,
                "org.apache.seata.rm.datasource.undo.SQLUndoDirtyException",
                "io.seata.rm.datasource.undo.SQLUndoDirtyException"
        );
        if (dirtyException != null) {
            return new BusinessException(
                    SeataResultCode.SEATA_DIRTY_WRITE_ROLLBACK_FAILED,
                    "分布式事务 AT 回滚前置镜像校验脏写冲突: " + dirtyException.getMessage(),
                    throwable
            );
        }

        LockConflictException lockConflict = findException(throwable, LockConflictException.class);
        if (lockConflict != null) {
            return new BusinessException(
                    SeataResultCode.SEATA_LOCK_CONFLICT,
                    "分布式事务全局行锁冲突: " + lockConflict.getMessage(),
                    throwable
            );
        }

        LockWaitTimeoutException lockWaitTimeout = findException(throwable, LockWaitTimeoutException.class);
        if (lockWaitTimeout != null) {
            return new BusinessException(
                    SeataResultCode.SEATA_LOCK_CONFLICT,
                    "分布式事务全局行锁等待超时: " + lockWaitTimeout.getMessage(),
                    throwable
            );
        }

        CommonFenceException commonFenceException = findException(throwable, CommonFenceException.class);
        if (commonFenceException != null) {
            return translateCommonFenceException(commonFenceException, throwable);
        }

        TransactionException te = findTransactionException(throwable);
        if (te != null) {
            return translateTransactionException(te, throwable);
        }

        FrameworkException fe = findException(throwable, FrameworkException.class);
        if (fe != null) {
            return translateFrameworkException(fe, throwable);
        }

        // 3. 若外层包装异常内部包有业务 BusinessException，保留业务异常本身或外层运行时语义
        if (throwable instanceof RuntimeException re) {
            return re;
        }

        // 4. 受检异常统一包装为受管 BusinessException
        return new BusinessException(SeataResultCode.SEATA_TRANSACTION_FAILED, throwable.getMessage(), throwable);
    }

    /**
     * 精确转译 Seata {@link TransactionException}
     */
    private static BusinessException translateTransactionException(TransactionException te, Throwable rootOrEnclosing) {
        TransactionExceptionCode code = te.getCode();
        Throwable cause = (rootOrEnclosing != null) ? rootOrEnclosing : te;

        if (code == TransactionExceptionCode.LockKeyConflict
                || code == TransactionExceptionCode.LockKeyConflictFailFast
                || code == TransactionExceptionCode.FailedLockGlobalTransaction
                || code == TransactionExceptionCode.LockableCheckFailed) {
            return new BusinessException(
                    SeataResultCode.SEATA_LOCK_CONFLICT,
                    "分布式事务全局行锁冲突: " + te.getMessage(),
                    cause
            );
        }

        if (code == TransactionExceptionCode.TransactionTimeout) {
            return new BusinessException(
                    SeataResultCode.SEATA_TRANSACTION_TIMEOUT,
                    "分布式全局事务执行超时: " + te.getMessage(),
                    cause
            );
        }

        if (code == TransactionExceptionCode.IO
                || code == TransactionExceptionCode.FailedToSendBranchCommitRequest
                || code == TransactionExceptionCode.FailedToSendBranchRollbackRequest
                || code == TransactionExceptionCode.NotRaftLeader
                || code == TransactionExceptionCode.BeginFailed) {
            return new BusinessException(
                    SeataResultCode.SEATA_TC_UNAVAILABLE,
                    "分布式事务协调器 (TC) 连接异常: " + te.getMessage(),
                    cause
            );
        }

        if (code == TransactionExceptionCode.CommitHeuristic
                || code == TransactionExceptionCode.BranchRollbackFailed_Retriable
                || code == TransactionExceptionCode.BranchRollbackFailed_Unretriable
                || code == TransactionExceptionCode.FailedWriteSession
                || code == TransactionExceptionCode.FailedStore) {
            return new BusinessException(
                    SeataResultCode.SEATA_TWO_PHASE_FAILED,
                    "分布式事务二阶段提交或回滚失败: " + te.getMessage(),
                    cause
            );
        }

        return new BusinessException(
                SeataResultCode.SEATA_TRANSACTION_FAILED,
                "分布式全局事务执行失败: " + te.getMessage(),
                cause
        );
    }

    /**
     * 精确转译 Seata {@link FrameworkException}（常见于 TC 断连、无可用服务、Netty 通道不可写）
     */
    private static BusinessException translateFrameworkException(FrameworkException fe, Throwable rootOrEnclosing) {
        FrameworkErrorCode errCode = fe.getErrcode();
        Throwable cause = (rootOrEnclosing != null) ? rootOrEnclosing : fe;

        if (errCode == FrameworkErrorCode.NetConnect
                || errCode == FrameworkErrorCode.NetDisconnect
                || errCode == FrameworkErrorCode.NetRegAppname
                || errCode == FrameworkErrorCode.NetDispatch
                || errCode == FrameworkErrorCode.NetOnMessage
                || errCode == FrameworkErrorCode.getChannelError
                || errCode == FrameworkErrorCode.ChannelNotWritable
                || errCode == FrameworkErrorCode.ChannelIsNotWritable
                || errCode == FrameworkErrorCode.NoAvailableService
                || errCode == FrameworkErrorCode.RegisterRM
                || errCode == FrameworkErrorCode.ThreadPoolFull) {
            return new BusinessException(
                    SeataResultCode.SEATA_TC_UNAVAILABLE,
                    "分布式事务协调器 (TC) 网络不可达或连接中断: " + fe.getMessage(),
                    cause
            );
        }

        return new BusinessException(
                SeataResultCode.SEATA_TRANSACTION_FAILED,
                "分布式事务框架执行异常: " + fe.getMessage(),
                cause
        );
    }

    /**
     * 精确转译 Seata 原生 {@link CommonFenceException}
     */
    private static BusinessException translateCommonFenceException(CommonFenceException cfe, Throwable rootOrEnclosing) {
        FrameworkErrorCode errCode = cfe.getErrcode();
        Throwable cause = (rootOrEnclosing != null) ? rootOrEnclosing : cfe;

        if (errCode == FrameworkErrorCode.DuplicateKeyException) {
            return new BusinessException(
                    SeataResultCode.TCC_FENCE_SUSPENDED,
                    "TCC 分支防卫触发悬挂或主键冲突拦截: " + cfe.getMessage(),
                    cause
            );
        }
        if (errCode == FrameworkErrorCode.RecordNotExists) {
            return new BusinessException(
                    SeataResultCode.TCC_FENCE_RECORD_NOT_EXISTS,
                    "TCC 分支防卫记录不存在: " + cfe.getMessage(),
                    cause
            );
        }
        return new BusinessException(
                SeataResultCode.TCC_FENCE_STATE_ERROR,
                "TCC 分支防卫执行状态异常: " + cfe.getMessage(),
                cause
        );
    }

    /**
     * 在异常调用链中安全检索 {@link TransactionException}
     *
     * @param throwable 异常
     * @return 匹配到的 TransactionException，若未找到则返回 null
     */
    public static TransactionException findTransactionException(Throwable throwable) {
        return findException(throwable, TransactionException.class);
    }

    /**
     * 在异常因果链中防环递归检索指定类型的异常
     *
     * @param throwable  异常根节点
     * @param targetType 目标异常类型
     * @param <T>        异常泛型
     * @return 首个匹配实例，未命中返回 null
     */
    public static <T extends Throwable> T findException(Throwable throwable, Class<T> targetType) {
        if (throwable == null || targetType == null) {
            return null;
        }
        Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
        Throwable current = throwable;
        while (current != null && visited.add(current)) {
            if (targetType.isInstance(current)) {
                return targetType.cast(current);
            }
            current = current.getCause();
        }
        return null;
    }

    /**
     * 按完整类名在异常因果链中防环检索目标异常（用于匹配 Seata 包级私有驱动异常，如 SQLUndoDirtyException）
     *
     * @param throwable  异常根节点
     * @param classNames 候选完整类名
     * @return 首个匹配异常实例，未命中返回 null
     */
    public static Throwable findExceptionByClassName(Throwable throwable, String... classNames) {
        if (throwable == null || classNames == null || classNames.length == 0) {
            return null;
        }
        Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
        Throwable current = throwable;
        while (current != null && visited.add(current)) {
            String currentName = current.getClass().getName();
            for (String candidate : classNames) {
                if (currentName.equals(candidate)) {
                    return current;
                }
            }
            current = current.getCause();
        }
        return null;
    }
}
