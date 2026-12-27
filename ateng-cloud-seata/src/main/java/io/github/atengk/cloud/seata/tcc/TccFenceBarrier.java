package io.github.atengk.cloud.seata.tcc;

import io.github.atengk.cloud.seata.code.SeataResultCode;
import io.github.atengk.cloud.seata.metrics.SeataMetricsManager;
import org.apache.seata.core.context.RootContext;
import org.apache.seata.core.model.BranchType;
import org.apache.seata.rm.tcc.api.BusinessActionContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.lang.Nullable;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.locks.ReentrantLock;

/**
 * TCC Fence 业务防卫屏障组件
 * <p>
 * 依托本地分支事务日志仓储 {@link TccFenceRepository}，在 TCC 两阶段生命周期中
 * 实施原子判定与状态机转换，刚性拦截三大核心边缘异常：
 * <ol>
 *     <li><b>空回滚 (Empty Rollback)</b>：未执行 Try 时接收到 Cancel，原子插入 SUSPENDED 标记并跳过业务回滚；</li>
 *     <li><b>业务悬挂 (Hanging)</b>：Cancel 先于 Try 到达时，拒绝延迟到达的 Try 操作；</li>
 *     <li><b>重复提交与回滚 (Idempotent)</b>：多次重试 Confirm 或 Cancel 幂等放行与静默返回。</li>
 * </ol>
 * 工业级事务原子性与隔离加固：
 * <ul>
 *     <li><b>AT 代理劫持防护</b>：当在活跃全局事务内执行编程式 TCC 屏障时，临时将当前线程
 *         {@link RootContext#bindBranchType(BranchType)} 切换为 {@link BranchType#TCC} 并解绑全局锁标记，
 *         防止 {@code DataSourceProxy} 将 {@code tcc_fence_log} 与 TCC 业务 SQL 误按 AT 模式劫持写入 {@code undo_log}，
 *         并在 {@code finally} 块中 100% 精确还原原始上下文；</li>
 *     <li><b>JDBC 本地事务原子性</b>：装配 {@link PlatformTransactionManager} 与 {@link JdbcTccFenceRepository} 时，
 *         将防卫记录插入/行锁查询（{@code SELECT ... FOR UPDATE}）/状态更新与业务回调包裹在同一个本地事务中，
 *         Confirm/Cancel 采用“行锁 + 先 CAS 更新状态 + 执行业务回调 + 失败自动回滚”闭环，彻底消除跨节点并发双执行与孤儿 TRIED 记录；</li>
 *     <li><b>无事务/内存仓储降级</b>：采用分段 {@link ReentrantLock}（零 {@code synchronized}，防 JDK 21 虚拟线程 Pinning）
 *         串行化同分支并发调用，Try 业务异常时自动补偿删除孤儿 TRIED 记录。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-29
 */
public class TccFenceBarrier {

    private static final Logger log = LoggerFactory.getLogger(TccFenceBarrier.class);

    private static final int STRIPE_LOCK_COUNT = 256;

    private final TccFenceRepository repository;
    @Nullable
    private final TransactionTemplate transactionTemplate;
    @Nullable
    private final SeataMetricsManager metricsManager;
    private final ReentrantLock[] stripeLocks;

    public TccFenceBarrier(TccFenceRepository repository) {
        this(repository, null, null);
    }

    public TccFenceBarrier(
            TccFenceRepository repository,
            @Nullable PlatformTransactionManager transactionManager,
            @Nullable SeataMetricsManager metricsManager) {
        this.repository = Objects.requireNonNull(repository, "TccFenceRepository 必须非空");
        if (transactionManager != null && repository instanceof JdbcTccFenceRepository) {
            TransactionTemplate tpl = new TransactionTemplate(transactionManager);
            tpl.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRED);
            this.transactionTemplate = tpl;
        } else {
            this.transactionTemplate = null;
        }
        this.metricsManager = metricsManager;
        this.stripeLocks = new ReentrantLock[STRIPE_LOCK_COUNT];
        for (int i = 0; i < STRIPE_LOCK_COUNT; i++) {
            this.stripeLocks[i] = new ReentrantLock();
        }
    }

    /**
     * 一阶段 Try 业务防卫执行
     *
     * @param xid            全局事务 ID
     * @param branchId       分支事务 ID
     * @param actionName     TCC 动作名称
     * @param targetCallback 业务一阶段 Try 回调
     * @param <T>            返回值类型
     * @return 业务 Try 执行结果
     * @throws Throwable 业务抛出的异常或防卫拦截异常
     */
    public <T> T prepareFence(String xid, Long branchId, String actionName, TccFenceCallback<T> targetCallback) throws Throwable {
        validateId(xid, branchId);
        Objects.requireNonNull(targetCallback, "targetCallback 必须非空");

        return executeWithTccBranchGuard(() -> {
            if (transactionTemplate != null) {
                return executeInLocalTransaction(() -> doPrepareTransactional(xid, branchId, actionName, targetCallback));
            }
            return executeWithStripeLock(xid, branchId, () -> doPrepareNonTransactional(xid, branchId, actionName, targetCallback));
        });
    }

    /**
     * 一阶段 Try 业务防卫执行（重载支持 BusinessActionContext）
     *
     * @param actionContext  业务上下文
     * @param actionName     TCC 动作名称
     * @param targetCallback 业务一阶段 Try 回调
     * @param <T>            返回值类型
     * @return 业务 Try 执行结果
     * @throws Throwable 业务异常或防卫异常
     */
    public <T> T prepareFence(BusinessActionContext actionContext, String actionName, TccFenceCallback<T> targetCallback) throws Throwable {
        Objects.requireNonNull(actionContext, "BusinessActionContext 必须非空");
        return prepareFence(actionContext.getXid(), actionContext.getBranchId(), actionName, targetCallback);
    }

    /**
     * 二阶段 Confirm 业务防卫执行
     *
     * @param xid            全局事务 ID
     * @param branchId       分支事务 ID
     * @param targetCallback 业务二阶段 Confirm 回调
     * @return 提交成功返回 true
     * @throws Throwable 业务异常或防卫异常
     */
    public boolean commitFence(String xid, Long branchId, TccFenceCallback<Boolean> targetCallback) throws Throwable {
        validateId(xid, branchId);
        Objects.requireNonNull(targetCallback, "targetCallback 必须非空");

        return Boolean.TRUE.equals(executeWithTccBranchGuard(() -> {
            if (transactionTemplate != null) {
                return executeInLocalTransaction(() -> doCommitTransactional(xid, branchId, targetCallback));
            }
            return executeWithStripeLock(xid, branchId, () -> doCommitNonTransactional(xid, branchId, targetCallback));
        }));
    }

    /**
     * 二阶段 Confirm 业务防卫执行（重载支持 BusinessActionContext）
     *
     * @param actionContext  业务上下文
     * @param targetCallback 业务二阶段 Confirm 回调
     * @return 提交成功返回 true
     * @throws Throwable 业务异常或防卫异常
     */
    public boolean commitFence(BusinessActionContext actionContext, TccFenceCallback<Boolean> targetCallback) throws Throwable {
        Objects.requireNonNull(actionContext, "BusinessActionContext 必须非空");
        return commitFence(actionContext.getXid(), actionContext.getBranchId(), targetCallback);
    }

    /**
     * 二阶段 Cancel 业务防卫执行
     *
     * @param xid            全局事务 ID
     * @param branchId       分支事务 ID
     * @param actionName     TCC 动作名称
     * @param targetCallback 业务二阶段 Cancel 回调
     * @return 回滚成功返回 true
     * @throws Throwable 业务异常或防卫异常
     */
    public boolean rollbackFence(String xid, Long branchId, String actionName, TccFenceCallback<Boolean> targetCallback) throws Throwable {
        validateId(xid, branchId);
        Objects.requireNonNull(targetCallback, "targetCallback 必须非空");

        return Boolean.TRUE.equals(executeWithTccBranchGuard(() -> {
            if (transactionTemplate != null) {
                return executeInLocalTransaction(() -> doRollbackTransactional(xid, branchId, actionName, targetCallback));
            }
            return executeWithStripeLock(xid, branchId, () -> doRollbackNonTransactional(xid, branchId, actionName, targetCallback));
        }));
    }

    /**
     * 二阶段 Cancel 业务防卫执行（重载支持 BusinessActionContext）
     *
     * @param actionContext  业务上下文
     * @param targetCallback 业务二阶段 Cancel 回调
     * @return 回滚成功返回 true
     * @throws Throwable 业务异常或防卫异常
     */
    public boolean rollbackFence(BusinessActionContext actionContext, TccFenceCallback<Boolean> targetCallback) throws Throwable {
        Objects.requireNonNull(actionContext, "BusinessActionContext 必须非空");
        return rollbackFence(actionContext.getXid(), actionContext.getBranchId(), actionContext.getActionName(), targetCallback);
    }

    // ==================== 事务型 JDBC 原子执行路径 ====================

    private <T> T doPrepareTransactional(
            String xid, Long branchId, String actionName, TccFenceCallback<T> targetCallback) throws Throwable {
        checkExistingBeforePrepare(xid, branchId, true);
        insertTriedRecordOrFail(xid, branchId, actionName);
        try {
            T result = targetCallback.execute();
            recordMetric("prepare", "success");
            return result;
        } catch (Throwable ex) {
            recordMetric("prepare", "failed");
            throw ex;
        }
    }

    private boolean doCommitTransactional(
            String xid, Long branchId, TccFenceCallback<Boolean> targetCallback) throws Throwable {
        Optional<TccFenceRecord> recordOpt = repository.findByXidAndBranchIdForUpdate(xid, branchId);
        if (recordOpt.isEmpty()) {
            recordMetric("commit", "failed");
            log.error("TCC Fence Confirm 失败：分支事务记录不存在 [{}#{}]", xid, branchId);
            throw new TccFenceException(
                    SeataResultCode.TCC_FENCE_RECORD_NOT_EXISTS,
                    "TCC 分支事务记录不存在，无法执行 Confirm",
                    xid, branchId
            );
        }

        TccFenceRecord record = recordOpt.get();
        if (record.getStatus() == TccFenceStatus.COMMITTED) {
            recordMetric("commit", "duplicate");
            log.info("TCC Fence 检测到重复提交，幂等放行: [{}#{}]", xid, branchId);
            return true;
        }
        if (record.getStatus() != TccFenceStatus.TRIED) {
            recordMetric("commit", "failed");
            log.error("TCC Fence Confirm 失败：分支事务处于不可提交状态 [{}#{}] 状态: [{}]", xid, branchId, record.getStatus());
            throw new TccFenceException(
                    SeataResultCode.TCC_FENCE_STATE_ERROR,
                    "分支事务处于不可提交状态 [" + record.getStatus() + "]，无法执行 Confirm",
                    xid, branchId
            );
        }

        // 在同一本地事务 + FOR UPDATE 行锁内先 CAS 推进状态，再执行业务回调；回调返回 false 或抛异常则整体回滚为 TRIED
        boolean updated = repository.updateStatus(xid, branchId, TccFenceStatus.TRIED, TccFenceStatus.COMMITTED);
        if (!updated) {
            TccFenceRecord current = repository.findByXidAndBranchIdForUpdate(xid, branchId).orElse(null);
            if (current != null && current.getStatus() == TccFenceStatus.COMMITTED) {
                recordMetric("commit", "duplicate");
                return true;
            }
            recordMetric("commit", "failed");
            throw new TccFenceException(
                    SeataResultCode.TCC_FENCE_STATE_ERROR,
                    "TCC Fence Confirm CAS 状态转移失败",
                    xid, branchId
            );
        }

        Boolean result;
        try {
            result = targetCallback.execute();
        } catch (Throwable ex) {
            recordMetric("commit", "failed");
            throw ex;
        }
        if (!Boolean.TRUE.equals(result)) {
            recordMetric("commit", "failed");
            // 返回特定标记以通知外层本地事务回滚（使状态恢复为 TRIED 支持 TC 二阶段重试）
            throw CallbackReturnFalseSignal.INSTANCE;
        }

        recordMetric("commit", "success");
        log.debug("TCC Fence Confirm 原子事务状态转移为 COMMITTED: [{}#{}]", xid, branchId);
        return true;
    }

    private boolean doRollbackTransactional(
            String xid, Long branchId, String actionName, TccFenceCallback<Boolean> targetCallback) throws Throwable {
        Optional<TccFenceRecord> recordOpt = repository.findByXidAndBranchIdForUpdate(xid, branchId);
        if (recordOpt.isEmpty()) {
            TccFenceRecord suspendedRecord = new TccFenceRecord(xid, branchId, actionName, TccFenceStatus.SUSPENDED);
            if (repository.insertRecord(suspendedRecord)) {
                recordMetric("rollback", "empty_rollback");
                log.info("TCC Fence 触发空回滚防卫：成功插入 SUSPENDED 标记，静默跳过业务补偿 [{}#{}]", xid, branchId);
                return true;
            }
            recordOpt = repository.findByXidAndBranchIdForUpdate(xid, branchId);
            if (recordOpt.isEmpty()) {
                recordMetric("rollback", "failed");
                throw new TccFenceException("空回滚并发插入冲突但记录未查询到", xid, branchId);
            }
        }

        TccFenceRecord record = recordOpt.get();
        if (record.getStatus() == TccFenceStatus.ROLLBACKED || record.getStatus() == TccFenceStatus.SUSPENDED) {
            recordMetric("rollback", "duplicate");
            log.info("TCC Fence 检测到重复回滚，幂等放行: [{}#{}] 状态: [{}]", xid, branchId, record.getStatus());
            return true;
        }
        if (record.getStatus() == TccFenceStatus.COMMITTED) {
            recordMetric("rollback", "failed");
            log.error("TCC Fence Cancel 失败：分支事务已提交，严禁执行回滚 [{}#{}]", xid, branchId);
            throw new TccFenceException(
                    SeataResultCode.TCC_FENCE_STATE_ERROR,
                    "分支事务已提交，严禁执行 Cancel 回滚",
                    xid, branchId
            );
        }

        boolean updated = repository.updateStatus(xid, branchId, TccFenceStatus.TRIED, TccFenceStatus.ROLLBACKED);
        if (!updated) {
            TccFenceRecord current = repository.findByXidAndBranchIdForUpdate(xid, branchId).orElse(null);
            if (current != null && (current.getStatus() == TccFenceStatus.ROLLBACKED || current.getStatus() == TccFenceStatus.SUSPENDED)) {
                recordMetric("rollback", "duplicate");
                return true;
            }
            recordMetric("rollback", "failed");
            throw new TccFenceException(
                    SeataResultCode.TCC_FENCE_STATE_ERROR,
                    "TCC Fence Cancel CAS 状态转移失败",
                    xid, branchId
            );
        }

        Boolean result;
        try {
            result = targetCallback.execute();
        } catch (Throwable ex) {
            recordMetric("rollback", "failed");
            throw ex;
        }
        if (!Boolean.TRUE.equals(result)) {
            recordMetric("rollback", "failed");
            throw CallbackReturnFalseSignal.INSTANCE;
        }

        recordMetric("rollback", "success");
        log.debug("TCC Fence Cancel 原子事务状态转移为 ROLLBACKED: [{}#{}]", xid, branchId);
        return true;
    }

    // ==================== 非事务/内存仓储分段锁执行路径 ====================

    private <T> T doPrepareNonTransactional(
            String xid, Long branchId, String actionName, TccFenceCallback<T> targetCallback) throws Throwable {
        checkExistingBeforePrepare(xid, branchId, false);
        insertTriedRecordOrFail(xid, branchId, actionName);
        try {
            T result = targetCallback.execute();
            recordMetric("prepare", "success");
            return result;
        } catch (Throwable ex) {
            // 非事务模式补偿删除孤儿 TRIED 记录，防止业务未落库却残留已 Try 状态
            try {
                repository.deleteRecord(xid, branchId);
            } catch (Throwable cleanupEx) {
                log.warn("TCC Fence Try 失败后补偿清理 TRIED 记录异常 [{}#{}]: {}", xid, branchId, cleanupEx.getMessage());
            }
            recordMetric("prepare", "failed");
            throw ex;
        }
    }

    private boolean doCommitNonTransactional(
            String xid, Long branchId, TccFenceCallback<Boolean> targetCallback) throws Throwable {
        Optional<TccFenceRecord> recordOpt = repository.findByXidAndBranchId(xid, branchId);
        if (recordOpt.isEmpty()) {
            recordMetric("commit", "failed");
            log.error("TCC Fence Confirm 失败：分支事务记录不存在 [{}#{}]", xid, branchId);
            throw new TccFenceException(
                    SeataResultCode.TCC_FENCE_RECORD_NOT_EXISTS,
                    "TCC 分支事务记录不存在，无法执行 Confirm",
                    xid, branchId
            );
        }

        TccFenceRecord record = recordOpt.get();
        if (record.getStatus() == TccFenceStatus.COMMITTED) {
            recordMetric("commit", "duplicate");
            log.info("TCC Fence 检测到重复提交，幂等放行: [{}#{}]", xid, branchId);
            return true;
        }
        if (record.getStatus() != TccFenceStatus.TRIED) {
            recordMetric("commit", "failed");
            log.error("TCC Fence Confirm 失败：分支事务处于不可提交状态 [{}#{}] 状态: [{}]", xid, branchId, record.getStatus());
            throw new TccFenceException(
                    SeataResultCode.TCC_FENCE_STATE_ERROR,
                    "分支事务处于不可提交状态 [" + record.getStatus() + "]，无法执行 Confirm",
                    xid, branchId
            );
        }

        Boolean result;
        try {
            result = targetCallback.execute();
        } catch (Throwable ex) {
            recordMetric("commit", "failed");
            throw ex;
        }
        if (!Boolean.TRUE.equals(result)) {
            recordMetric("commit", "failed");
            return false;
        }

        boolean updated = repository.updateStatus(xid, branchId, TccFenceStatus.TRIED, TccFenceStatus.COMMITTED);
        if (!updated) {
            TccFenceRecord current = repository.findByXidAndBranchId(xid, branchId).orElse(null);
            if (current != null && current.getStatus() == TccFenceStatus.COMMITTED) {
                recordMetric("commit", "duplicate");
                log.info("TCC Fence 并发重复提交检测成功，幂等放行: [{}#{}]", xid, branchId);
                return true;
            }
            recordMetric("commit", "failed");
            throw new TccFenceException(
                    SeataResultCode.TCC_FENCE_STATE_ERROR,
                    "TCC Fence Confirm CAS 状态转移失败",
                    xid, branchId
            );
        }

        recordMetric("commit", "success");
        log.debug("TCC Fence Confirm 状态成功转移为 COMMITTED: [{}#{}]", xid, branchId);
        return true;
    }

    private boolean doRollbackNonTransactional(
            String xid, Long branchId, String actionName, TccFenceCallback<Boolean> targetCallback) throws Throwable {
        Optional<TccFenceRecord> recordOpt = repository.findByXidAndBranchId(xid, branchId);
        if (recordOpt.isEmpty()) {
            TccFenceRecord suspendedRecord = new TccFenceRecord(xid, branchId, actionName, TccFenceStatus.SUSPENDED);
            if (repository.insertRecord(suspendedRecord)) {
                recordMetric("rollback", "empty_rollback");
                log.info("TCC Fence 触发空回滚防卫：成功插入 SUSPENDED 标记，静默跳过业务补偿 [{}#{}]", xid, branchId);
                return true;
            }
            recordOpt = repository.findByXidAndBranchId(xid, branchId);
            if (recordOpt.isEmpty()) {
                recordMetric("rollback", "failed");
                throw new TccFenceException("空回滚并发插入冲突但记录未查询到", xid, branchId);
            }
        }

        TccFenceRecord record = recordOpt.get();
        if (record.getStatus() == TccFenceStatus.ROLLBACKED || record.getStatus() == TccFenceStatus.SUSPENDED) {
            recordMetric("rollback", "duplicate");
            log.info("TCC Fence 检测到重复回滚，幂等放行: [{}#{}] 状态: [{}]", xid, branchId, record.getStatus());
            return true;
        }
        if (record.getStatus() == TccFenceStatus.COMMITTED) {
            recordMetric("rollback", "failed");
            log.error("TCC Fence Cancel 失败：分支事务已提交，严禁执行回滚 [{}#{}]", xid, branchId);
            throw new TccFenceException(
                    SeataResultCode.TCC_FENCE_STATE_ERROR,
                    "分支事务已提交，严禁执行 Cancel 回滚",
                    xid, branchId
            );
        }

        Boolean result;
        try {
            result = targetCallback.execute();
        } catch (Throwable ex) {
            recordMetric("rollback", "failed");
            throw ex;
        }
        if (!Boolean.TRUE.equals(result)) {
            recordMetric("rollback", "failed");
            return false;
        }

        boolean updated = repository.updateStatus(xid, branchId, TccFenceStatus.TRIED, TccFenceStatus.ROLLBACKED);
        if (!updated) {
            TccFenceRecord current = repository.findByXidAndBranchId(xid, branchId).orElse(null);
            if (current != null && (current.getStatus() == TccFenceStatus.ROLLBACKED || current.getStatus() == TccFenceStatus.SUSPENDED)) {
                recordMetric("rollback", "duplicate");
                log.info("TCC Fence 并发重复回滚检测成功，幂等放行: [{}#{}]", xid, branchId);
                return true;
            }
            recordMetric("rollback", "failed");
            throw new TccFenceException(
                    SeataResultCode.TCC_FENCE_STATE_ERROR,
                    "TCC Fence Cancel CAS 状态转移失败",
                    xid, branchId
            );
        }

        recordMetric("rollback", "success");
        log.debug("TCC Fence Cancel 状态成功转移为 ROLLBACKED: [{}#{}]", xid, branchId);
        return true;
    }

    // ==================== 公共判定与上下文隔离辅助 ====================

    private void checkExistingBeforePrepare(String xid, Long branchId, boolean forUpdate) {
        Optional<TccFenceRecord> existingOpt = forUpdate
                ? repository.findByXidAndBranchIdForUpdate(xid, branchId)
                : repository.findByXidAndBranchId(xid, branchId);
        if (existingOpt.isEmpty()) {
            return;
        }
        TccFenceRecord existing = existingOpt.get();
        if (existing.getStatus() == TccFenceStatus.SUSPENDED) {
            recordMetric("prepare", "hanging");
            log.warn("检测到业务悬挂风险：分支事务 [{}#{}] 已先期执行 Cancel 悬挂阻断，拒绝延迟到达的 Try 操作！", xid, branchId);
            throw new TccFenceHangingException(
                    "分支事务已被空回滚标记为悬挂状态，刚性拒绝延迟到达的 Try 操作！",
                    xid, branchId
            );
        }
        if (existing.getStatus() == TccFenceStatus.TRIED) {
            recordMetric("prepare", "duplicate");
            log.warn("分支事务 [{}#{}] 一阶段已执行，拒绝重复 Try", xid, branchId);
            throw new TccFenceException(
                    SeataResultCode.TCC_FENCE_DUPLICATE_CALL,
                    "分支事务一阶段已执行，拒绝重复 Try",
                    xid, branchId
            );
        }
        recordMetric("prepare", "failed");
        log.error("分支事务 [{}#{}] 处于非法终态 [{}]，拒绝 Try", xid, branchId, existing.getStatus());
        throw new TccFenceException(
                SeataResultCode.TCC_FENCE_STATE_ERROR,
                "分支事务处于非法终态 [" + existing.getStatus() + "]，拒绝 Try",
                xid, branchId
        );
    }

    private void insertTriedRecordOrFail(String xid, Long branchId, String actionName) {
        TccFenceRecord newRecord = new TccFenceRecord(xid, branchId, actionName, TccFenceStatus.TRIED);
        boolean inserted = repository.insertRecord(newRecord);
        if (!inserted) {
            TccFenceRecord conflictRecord = repository.findByXidAndBranchId(xid, branchId)
                    .orElseThrow(() -> {
                        recordMetric("prepare", "failed");
                        return new TccFenceException("并发插入冲突但记录未查询到", xid, branchId);
                    });
            if (conflictRecord.getStatus() == TccFenceStatus.SUSPENDED) {
                recordMetric("prepare", "hanging");
                log.warn("并发检测到业务悬挂：分支事务 [{}#{}] 已处于悬挂状态，拦截延迟 Try！", xid, branchId);
                throw new TccFenceHangingException(
                        "分支事务已被空回滚标记为悬挂状态，刚性拒绝延迟到达的 Try 操作！",
                        xid, branchId
                );
            }
            recordMetric("prepare", "duplicate");
            throw new TccFenceException(
                    SeataResultCode.TCC_FENCE_DUPLICATE_CALL,
                    "分支事务并发插入冲突，拒绝重复 Try",
                    xid, branchId
            );
        }
        log.debug("TCC Fence 一阶段 Try 防卫成功插入 TRIED 记录: [{}#{}]", xid, branchId);
    }

    /**
     * 在活跃全局事务中执行编程式 TCC 屏障时，强制切换当前线程分支类型为 TCC 并临时解除 GlobalLockFlag，
     * 防止 AT DataSourceProxy 误拦截 tcc_fence_log 与业务 SQL 生成冗余 undo_log；出口严格对称恢复。
     */
    private <R> R executeWithTccBranchGuard(TccFenceCallback<R> action) throws Throwable {
        boolean inGlobalTx = RootContext.inGlobalTransaction();
        Object rawPrevBranchType = inGlobalTx ? RootContext.entries().get(RootContext.KEY_BRANCH_TYPE) : null;
        boolean hadGlobalLock = RootContext.requireGlobalLock();

        if (inGlobalTx) {
            RootContext.bindBranchType(BranchType.TCC);
        }
        if (hadGlobalLock) {
            RootContext.unbindGlobalLockFlag();
        }
        try {
            return action.execute();
        } finally {
            if (inGlobalTx) {
                restoreBranchType(rawPrevBranchType);
            }
            if (hadGlobalLock) {
                RootContext.bindGlobalLockFlag();
            }
        }
    }

    private static void restoreBranchType(@Nullable Object rawPrevBranchType) {
        if (rawPrevBranchType instanceof BranchType prevBt) {
            RootContext.bindBranchType(prevBt);
            return;
        }
        if (rawPrevBranchType instanceof String prevName && !prevName.isBlank()) {
            try {
                RootContext.bindBranchType(BranchType.get(prevName));
                return;
            } catch (IllegalArgumentException ignored) {
                // 回退至解绑
            }
        }
        RootContext.unbindBranchType();
    }

    private <R> R executeInLocalTransaction(TccFenceCallback<R> action) throws Throwable {
        try {
            return transactionTemplate.execute(status -> {
                try {
                    return action.execute();
                } catch (CallbackReturnFalseSignal signal) {
                    status.setRollbackOnly();
                    throw signal;
                } catch (RuntimeException re) {
                    status.setRollbackOnly();
                    throw re;
                } catch (Error err) {
                    status.setRollbackOnly();
                    throw err;
                } catch (Throwable checked) {
                    status.setRollbackOnly();
                    throw new CheckedThrowableWrapper(checked);
                }
            });
        } catch (CallbackReturnFalseSignal signal) {
            @SuppressWarnings("unchecked")
            R falseResult = (R) Boolean.FALSE;
            return falseResult;
        } catch (CheckedThrowableWrapper wrapper) {
            throw wrapper.getCause();
        }
    }

    private <R> R executeWithStripeLock(String xid, Long branchId, TccFenceCallback<R> action) throws Throwable {
        ReentrantLock lock = stripeLocks[Math.floorMod(Objects.hash(xid, branchId), STRIPE_LOCK_COUNT)];
        lock.lock();
        try {
            return action.execute();
        } finally {
            if (lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }
    }

    private void recordMetric(String phase, String outcome) {
        if (metricsManager != null) {
            metricsManager.recordTccFence(phase, outcome);
        }
    }

    public TccFenceRepository getRepository() {
        return repository;
    }

    public boolean isTransactionalMode() {
        return transactionTemplate != null;
    }

    private void validateId(String xid, Long branchId) {
        if (xid == null || xid.isBlank()) {
            throw new IllegalArgumentException("xid 必须非空");
        }
        if (branchId == null) {
            throw new IllegalArgumentException("branchId 必须非空");
        }
    }

    private static final class CheckedThrowableWrapper extends RuntimeException {
        private CheckedThrowableWrapper(Throwable cause) {
            super(cause);
        }
    }

    private static final class CallbackReturnFalseSignal extends RuntimeException {
        private static final CallbackReturnFalseSignal INSTANCE = new CallbackReturnFalseSignal();

        private CallbackReturnFalseSignal() {
            super(null, null, false, false);
        }
    }
}
