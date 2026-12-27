package io.github.atengk.cloud.seata.tx;

import io.github.atengk.cloud.seata.constant.SeataConstants;
import io.github.atengk.cloud.seata.exception.SeataExceptionTranslator;
import io.github.atengk.cloud.seata.metrics.SeataMetricsManager;
import io.github.atengk.cloud.seata.properties.SeataProperties;
import org.apache.seata.core.context.RootContext;
import org.apache.seata.core.exception.TransactionException;
import org.apache.seata.core.exception.TransactionExceptionCode;
import org.apache.seata.tm.api.FailureHandler;
import org.apache.seata.tm.api.FailureHandlerHolder;
import org.apache.seata.tm.api.GlobalTransaction;
import org.apache.seata.tm.api.GlobalTransactionRole;
import org.apache.seata.tm.api.TransactionalExecutor;
import org.apache.seata.tm.api.TransactionalTemplate;
import org.apache.seata.tm.api.transaction.NoRollbackRule;
import org.apache.seata.tm.api.transaction.Propagation;
import org.apache.seata.tm.api.transaction.RollbackRule;
import org.apache.seata.tm.api.transaction.TransactionHook;
import org.apache.seata.tm.api.transaction.TransactionHookAdapter;
import org.apache.seata.tm.api.transaction.TransactionHookManager;
import org.apache.seata.tm.api.transaction.TransactionInfo;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;

import java.time.Duration;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * 编程式 Seata 全局事务执行模板
 * <p>
 * 面向同类内部自调用（绕过 Spring AOP 代理）、动态分支按需开启全局事务、精确控制事务边界
 * （缩小锁持有窗口）以及 {@code REQUIRES_NEW} 独立子事务等场景，提供受管编程式执行原语：
 * <ul>
 *     <li>默认对 {@link Exception} 及全部子类回滚，消除原生注解默认漏回滚受检异常的隐患；</li>
 *     <li>自动保护外层 {@link TransactionHook} 快照不被 {@code REQUIRES_NEW} 清空；</li>
 *     <li>事务发起后自动将新生成的 {@code XID} 写入 SLF4J {@code MDC[xid]} 并在出口对称还原；</li>
 *     <li>统一对接 {@link FailureHandler}、{@link SeataMetricsManager}、慢事务告警与 {@link SeataExceptionTranslator}。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class SeataTransactionTemplate {

    private static final Logger log = LoggerFactory.getLogger(SeataTransactionTemplate.class);

    private final TransactionalTemplate transactionalTemplate;
    private final SeataProperties seataProperties;
    @Nullable
    private final FailureHandler<GlobalTransaction> failureHandler;
    @Nullable
    private final SeataMetricsManager metricsManager;

    public SeataTransactionTemplate(
            SeataProperties seataProperties,
            @Nullable FailureHandler<GlobalTransaction> failureHandler,
            @Nullable SeataMetricsManager metricsManager) {
        this(new TransactionalTemplate(), seataProperties, failureHandler, metricsManager);
    }

    public SeataTransactionTemplate(
            TransactionalTemplate transactionalTemplate,
            SeataProperties seataProperties,
            @Nullable FailureHandler<GlobalTransaction> failureHandler,
            @Nullable SeataMetricsManager metricsManager) {
        this.transactionalTemplate = Objects.requireNonNull(transactionalTemplate, "transactionalTemplate 不能为空");
        this.seataProperties = seataProperties != null ? seataProperties : new SeataProperties();
        this.failureHandler = failureHandler;
        this.metricsManager = metricsManager;
    }

    /**
     * 使用默认选项（{@code REQUIRED} + {@code rollbackFor=Exception.class}）执行编程式全局事务
     *
     * @param callback 事务内业务回调
     * @param <T>      返回值类型
     * @return 业务执行结果
     */
    public <T> T execute(SeataTransactionCallback<T> callback) {
        return execute(SeataTransactionOptions.defaults(), callback);
    }

    /**
     * 使用指定选项执行编程式全局事务
     *
     * @param options  全局事务执行选项（传空时自动使用默认配置）
     * @param callback 事务内业务回调
     * @param <T>      返回值类型
     * @return 业务执行结果
     */
    @SuppressWarnings("unchecked")
    public <T> T execute(@Nullable SeataTransactionOptions options, SeataTransactionCallback<T> callback) {
        Objects.requireNonNull(callback, "callback 不能为空");
        SeataTransactionOptions effective = options != null ? options : SeataTransactionOptions.defaults();
        TransactionInfo txInfo = buildTransactionInfo(effective);

        boolean hadOuterTx = RootContext.inGlobalTransaction();
        boolean detachOuterHooks = effective.getPropagation() == Propagation.REQUIRES_NEW && hadOuterTx;
        List<TransactionHook> outerHooks = detachOuterHooks ? SeataTransactionHookSupport.detachCurrentHooks() : null;

        String previousMdcXid = MDC.get(SeataConstants.MDC_KEY_XID);
        String entryXid = RootContext.getXID();
        AtomicReference<String> observedXid = new AtomicReference<>(entryXid);
        AtomicReference<String> hookOutcome = new AtomicReference<>();

        // 仅在可能作为 Launcher 发起新全局事务时注册内部 MDC 与结果同步钩子
        boolean mayLaunchNewTx = effective.getPropagation() == Propagation.REQUIRES_NEW
                || (!hadOuterTx && effective.getPropagation() == Propagation.REQUIRED);

        TransactionHook internalHook = null;
        if (mayLaunchNewTx) {
            internalHook = new TransactionHookAdapter() {
                @Override
                public void afterBegin() {
                    String xid = RootContext.getXID();
                    if (StringUtils.hasText(xid)) {
                        observedXid.set(xid);
                        MDC.put(SeataConstants.MDC_KEY_XID, xid);
                    }
                }

                @Override
                public void afterCommit() {
                    hookOutcome.set("committed");
                }

                @Override
                public void afterRollback() {
                    hookOutcome.set("rollbacked");
                }
            };
            TransactionHookManager.registerHook(internalHook);
        }

        long startNanos = System.nanoTime();
        String finalOutcome = null;
        try {
            Object result = transactionalTemplate.execute(new TransactionalExecutor() {
                @Override
                public Object execute() throws Throwable {
                    String activeXid = RootContext.getXID();
                    if (StringUtils.hasText(activeXid)) {
                        observedXid.set(activeXid);
                        if (!activeXid.equals(MDC.get(SeataConstants.MDC_KEY_XID))) {
                            MDC.put(SeataConstants.MDC_KEY_XID, activeXid);
                        }
                    }
                    return callback.doInGlobalTransaction();
                }

                @Override
                public TransactionInfo getTransactionInfo() {
                    return txInfo;
                }
            });
            finalOutcome = hookOutcome.get() != null ? hookOutcome.get() : "committed";
            return (T) result;
        } catch (TransactionalExecutor.ExecutionException ex) {
            Throwable resolved = handleExecutionException(ex);
            finalOutcome = resolveFailureOutcome(ex, resolved);
            if (resolved instanceof Error err) {
                throw err;
            }
            throw SeataExceptionTranslator.translate(resolved);
        } catch (Error err) {
            finalOutcome = "failed";
            throw err;
        } catch (Throwable ex) {
            finalOutcome = isTimeoutThrowable(ex) ? "timeout" : "rollbacked";
            throw SeataExceptionTranslator.translate(ex);
        } finally {
            long elapsedNanos = System.nanoTime() - startNanos;
            restoreMdcXid(previousMdcXid);
            if (detachOuterHooks) {
                SeataTransactionHookSupport.restoreHooks(outerHooks);
            } else if (internalHook != null) {
                SeataTransactionHookSupport.removeHookIfPresent(internalHook);
            }
            if (metricsManager != null && finalOutcome != null) {
                metricsManager.recordTransaction(finalOutcome, elapsedNanos);
            }
            checkSlowTransaction(effective.getName(), observedXid.get(), elapsedNanos);
        }
    }

    /**
     * 无返回值编程式全局事务快捷入口
     *
     * @param action 事务内业务动作
     */
    public void executeWithoutResult(Runnable action) {
        Objects.requireNonNull(action, "action 不能为空");
        execute(SeataTransactionOptions.defaults(), () -> {
            action.run();
            return null;
        });
    }

    /**
     * 指定选项的无返回值编程式全局事务入口
     *
     * @param options 事务选项
     * @param action  事务内业务动作
     */
    public void executeWithoutResult(@Nullable SeataTransactionOptions options, Runnable action) {
        Objects.requireNonNull(action, "action 不能为空");
        execute(options, () -> {
            action.run();
            return null;
        });
    }

    /**
     * 使用 {@code REQUIRES_NEW} 挂起外层事务并开启独立新全局事务（自动保护外层 TransactionHook 不丢失）
     *
     * @param callback 独立全局事务内业务回调
     * @param <T>      返回值类型
     * @return 业务执行结果
     */
    public <T> T executeInNewTransaction(SeataTransactionCallback<T> callback) {
        return execute(SeataTransactionOptions.requiresNew(SeataTransactionOptions.DEFAULT_TX_NAME + ":requires-new"), callback);
    }

    /**
     * 指定事务名开启 {@code REQUIRES_NEW} 独立全局事务
     *
     * @param name     事务名称
     * @param callback 独立全局事务内业务回调
     * @param <T>      返回值类型
     * @return 业务执行结果
     */
    public <T> T executeInNewTransaction(String name, SeataTransactionCallback<T> callback) {
        return execute(SeataTransactionOptions.requiresNew(name), callback);
    }

    private TransactionInfo buildTransactionInfo(SeataTransactionOptions options) {
        Duration effectiveTimeout = options.getTimeout() != null
                ? options.getTimeout()
                : seataProperties.getTx().getDefaultTimeout();
        Duration effectiveRetryInterval = options.getLockRetryInterval() != null
                ? options.getLockRetryInterval()
                : seataProperties.getLock().getRetryInterval();
        int effectiveRetryTimes = options.getLockRetryTimes() != null
                ? options.getLockRetryTimes()
                : seataProperties.getLock().getRetryTimes();

        TransactionInfo txInfo = new TransactionInfo();
        txInfo.setName(options.getName());
        txInfo.setTimeOut((int) effectiveTimeout.toMillis());
        txInfo.setPropagation(options.getPropagation());
        txInfo.setLockRetryInterval((int) effectiveRetryInterval.toMillis());
        txInfo.setLockRetryTimes(effectiveRetryTimes);
        txInfo.setLockStrategyMode(options.getLockStrategyMode());

        Set<RollbackRule> rules = new LinkedHashSet<>();
        for (Class<? extends Throwable> rb : options.getRollbackFor()) {
            rules.add(new RollbackRule(rb));
        }
        for (Class<? extends Throwable> nrb : options.getNoRollbackFor()) {
            rules.add(new NoRollbackRule(nrb));
        }
        txInfo.setRollbackRules(rules);
        return txInfo;
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private Throwable handleExecutionException(TransactionalExecutor.ExecutionException e) {
        GlobalTransaction tx = e.getTransaction();
        if (tx != null && tx.getGlobalTransactionRole() == GlobalTransactionRole.Participant) {
            return e.getOriginalException() != null ? e.getOriginalException() : e;
        }
        FailureHandler handler = resolveFailureHandler();
        TransactionalExecutor.Code code = e.getCode();
        Throwable cause = e.getCause();
        boolean timeout = isTimeoutThrowable(cause);

        if (code == null) {
            return e.getOriginalException() != null ? e.getOriginalException() : e;
        }
        switch (code) {
            case RollbackDone:
                return timeout && cause != null ? cause
                        : (e.getOriginalException() != null ? e.getOriginalException() : e);
            case BeginFailure:
                if (handler != null) {
                    handler.onBeginFailure(tx, cause);
                }
                return cause != null ? cause : e;
            case CommitFailure:
                if (handler != null) {
                    handler.onCommitFailure(tx, cause);
                }
                return cause != null ? cause : e;
            case RollbackFailure:
                if (handler != null) {
                    handler.onRollbackFailure(tx, e.getOriginalException() != null ? e.getOriginalException() : cause);
                }
                return cause != null ? cause
                        : (e.getOriginalException() != null ? e.getOriginalException() : e);
            case Rollbacking:
                if (handler != null) {
                    handler.onRollbacking(tx, e.getOriginalException() != null ? e.getOriginalException() : cause);
                }
                return timeout && cause != null ? cause
                        : (e.getOriginalException() != null ? e.getOriginalException() : e);
            default:
                return e.getOriginalException() != null ? e.getOriginalException() : e;
        }
    }

    @SuppressWarnings("rawtypes")
    @Nullable
    private FailureHandler resolveFailureHandler() {
        if (this.failureHandler != null) {
            return this.failureHandler;
        }
        return FailureHandlerHolder.getFailureHandler();
    }

    private String resolveFailureOutcome(TransactionalExecutor.ExecutionException ex, Throwable resolved) {
        if (isTimeoutThrowable(ex.getCause()) || isTimeoutThrowable(resolved)) {
            return "timeout";
        }
        TransactionalExecutor.Code code = ex.getCode();
        if (code == TransactionalExecutor.Code.RollbackDone) {
            return "rollbacked";
        }
        return "failed";
    }

    private static boolean isTimeoutThrowable(@Nullable Throwable throwable) {
        TransactionException te = SeataExceptionTranslator.findTransactionException(throwable);
        return te != null && te.getCode() == TransactionExceptionCode.TransactionTimeout;
    }

    private static void restoreMdcXid(@Nullable String previousMdcXid) {
        if (previousMdcXid != null) {
            MDC.put(SeataConstants.MDC_KEY_XID, previousMdcXid);
        } else {
            MDC.remove(SeataConstants.MDC_KEY_XID);
        }
    }

    private void checkSlowTransaction(String txName, @Nullable String xid, long elapsedNanos) {
        Duration threshold = seataProperties.getTx().resolveEffectiveSlowThreshold();
        if (threshold == null || threshold.isZero() || threshold.isNegative()) {
            return;
        }
        long thresholdMillis = threshold.toMillis();
        long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(elapsedNanos);
        if (thresholdMillis > 0L && elapsedMillis > thresholdMillis) {
            String effectiveXid = StringUtils.hasText(xid) ? xid : "NONE";
            log.warn("编程式 Seata 全局事务执行耗时超过阈值: name={}, xid={}, elapsedMs={}ms, thresholdMs={}ms",
                    txName, effectiveXid, elapsedMillis, thresholdMillis);
            if (metricsManager != null) {
                metricsManager.recordSlowTransaction(txName, xid, elapsedMillis, thresholdMillis);
            }
        }
    }

    public TransactionalTemplate getTransactionalTemplate() {
        return transactionalTemplate;
    }

    public SeataProperties getSeataProperties() {
        return seataProperties;
    }
}
