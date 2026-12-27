package io.github.atengk.cloud.seata.aspect;

import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.cloud.seata.code.SeataResultCode;
import io.github.atengk.cloud.seata.constant.SeataConstants;
import io.github.atengk.cloud.seata.exception.SeataExceptionTranslator;
import io.github.atengk.cloud.seata.metrics.SeataMetricsManager;
import io.github.atengk.cloud.seata.properties.SeataProperties;
import io.github.atengk.cloud.seata.tx.SeataTransactionHookSupport;
import org.apache.seata.core.context.RootContext;
import org.apache.seata.spring.annotation.GlobalTransactional;
import org.apache.seata.tm.api.transaction.Propagation;
import org.apache.seata.tm.api.transaction.TransactionHook;
import org.apache.seata.tm.api.transaction.TransactionHookAdapter;
import org.apache.seata.tm.api.transaction.TransactionHookManager;
import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.annotation.Around;
import org.aspectj.lang.annotation.Aspect;
import org.aspectj.lang.reflect.MethodSignature;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.aop.support.AopUtils;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.AnnotatedElementUtils;
import org.springframework.lang.Nullable;
import org.springframework.util.ClassUtils;
import org.springframework.util.ReflectionUtils;
import org.springframework.util.StringUtils;

import java.lang.annotation.Annotation;
import java.lang.reflect.Method;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Seata 分布式事务异常因果转译、TM 发起方 MDC 同步与超时监测切面
 * <p>
 * 默认优先级提升至 {@link #DEFAULT_ORDER}（{@code Ordered.HIGHEST_PRECEDENCE + 500}），严格位于 Seata 原生
 * {@code GlobalTransactionalInterceptor}（{@code Integer.MIN_VALUE + 1000}）外层，
 * 确保 TM 事务发起、提交、回滚与超时阶段抛出的底层驱动异常均能被拦截并转译为受管 {@link BusinessException}，
 * 100% 保留因果链；同时针对 {@code @GlobalTransactional}（兼容 {@code org.apache.seata} 与 {@code io.seata} 双包注解）：
 * <ul>
 *     <li>通过内部 {@link TransactionHook} 在 TM 发起事务后自动同步新 {@code XID} 至 SLF4J {@code MDC[xid]} 并在出口还原；</li>
 *     <li>遇到 {@code Propagation.REQUIRES_NEW} 时自动保护外层已注册的 {@link TransactionHook} 快照不被清空；</li>
 *     <li>按 {@code slowThreshold}（缺省复用 {@code defaultTimeout}）监测慢全局事务并上报 {@link SeataMetricsManager}。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-29
 */
@Aspect
public class SeataExceptionTranslationAspect implements Ordered {

    private static final Logger log = LoggerFactory.getLogger(SeataExceptionTranslationAspect.class);

    /**
     * 默认切面执行顺序：位于 Seata 原生 TM 拦截器（Integer.MIN_VALUE + 1000）外层
     */
    public static final int DEFAULT_ORDER = Ordered.HIGHEST_PRECEDENCE + 500;

    private final SeataProperties seataProperties;
    @Nullable
    private final SeataMetricsManager metricsManager;

    private volatile int order = DEFAULT_ORDER;

    public SeataExceptionTranslationAspect() {
        this(null, null);
    }

    public SeataExceptionTranslationAspect(@Nullable SeataProperties seataProperties) {
        this(seataProperties, null);
    }

    public SeataExceptionTranslationAspect(
            @Nullable SeataProperties seataProperties,
            @Nullable SeataMetricsManager metricsManager) {
        this.seataProperties = seataProperties != null ? seataProperties : new SeataProperties();
        this.metricsManager = metricsManager;
    }

    @Around("@annotation(org.apache.seata.spring.annotation.GlobalTransactional) " +
            "|| @within(org.apache.seata.spring.annotation.GlobalTransactional) " +
            "|| @annotation(org.apache.seata.spring.annotation.GlobalLock) " +
            "|| @within(org.apache.seata.spring.annotation.GlobalLock) " +
            "|| @annotation(io.seata.spring.annotation.GlobalTransactional) " +
            "|| @within(io.seata.spring.annotation.GlobalTransactional) " +
            "|| @annotation(io.seata.spring.annotation.GlobalLock) " +
            "|| @within(io.seata.spring.annotation.GlobalLock)")
    public Object translateTransactionalException(ProceedingJoinPoint joinPoint) throws Throwable {
        TxAnnotationMeta txMeta = resolveGlobalTransactionalMeta(joinPoint);
        boolean monitorTx = txMeta.isGlobalTransactional();
        long startNanos = monitorTx ? System.nanoTime() : 0L;
        String entryXid = monitorTx ? RootContext.getXID() : null;
        boolean hadOuterTx = StringUtils.hasText(entryXid);

        boolean detachOuterHooks = monitorTx && txMeta.requiresNew() && hadOuterTx;
        List<TransactionHook> outerHooks = detachOuterHooks ? SeataTransactionHookSupport.detachCurrentHooks() : null;

        String previousMdcXid = monitorTx ? MDC.get(SeataConstants.MDC_KEY_XID) : null;
        AtomicReference<String> observedXid = new AtomicReference<>(entryXid);
        AtomicReference<String> hookOutcome = new AtomicReference<>();

        TransactionHook internalHook = null;
        if (monitorTx && (!hadOuterTx || txMeta.requiresNew()) && txMeta.mayBeginTransaction()) {
            internalHook = new TransactionHookAdapter() {
                @Override
                public void afterBegin() {
                    String activeXid = RootContext.getXID();
                    if (StringUtils.hasText(activeXid)) {
                        observedXid.set(activeXid);
                        MDC.put(SeataConstants.MDC_KEY_XID, activeXid);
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

        String finalOutcome = null;
        try {
            Object result = joinPoint.proceed();
            if (monitorTx) {
                finalOutcome = hookOutcome.get() != null ? hookOutcome.get() : "committed";
            }
            return result;
        } catch (Error error) {
            if (monitorTx) {
                finalOutcome = "failed";
            }
            throw error;
        } catch (Throwable ex) {
            RuntimeException translated = SeataExceptionTranslator.translate(ex);
            if (monitorTx) {
                finalOutcome = resolveThrowableOutcome(hookOutcome.get(), translated);
            }
            throw translated;
        } finally {
            if (monitorTx) {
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
                logSlowTransactionIfExceeded(joinPoint, elapsedNanos, observedXid.get(), entryXid);
            }
        }
    }

    private TxAnnotationMeta resolveGlobalTransactionalMeta(ProceedingJoinPoint joinPoint) {
        if (!(joinPoint.getSignature() instanceof MethodSignature methodSignature)) {
            return TxAnnotationMeta.NONE;
        }
        Method method = methodSignature.getMethod();
        Class<?> targetClass = joinPoint.getTarget() != null
                ? joinPoint.getTarget().getClass()
                : method.getDeclaringClass();
        Method specificMethod = AopUtils.getMostSpecificMethod(method, targetClass);

        // 1. 优先解析标准 org.apache.seata 注解（覆盖方法、类与全部接口层级）
        GlobalTransactional apacheAnno = findAnnotation(specificMethod, method, targetClass, GlobalTransactional.class);
        if (apacheAnno != null) {
            Propagation propagation = apacheAnno.propagation();
            return new TxAnnotationMeta(true, propagation == Propagation.REQUIRES_NEW, mayBegin(propagation));
        }

        // 2. 兼容历史 io.seata.spring.annotation.GlobalTransactional 注解
        io.seata.spring.annotation.GlobalTransactional legacyAnno =
                findAnnotation(specificMethod, method, targetClass, io.seata.spring.annotation.GlobalTransactional.class);
        if (legacyAnno != null) {
            io.seata.tm.api.transaction.Propagation legacyProp = legacyAnno.propagation();
            boolean requiresNew = legacyProp == io.seata.tm.api.transaction.Propagation.REQUIRES_NEW;
            boolean mayBegin = legacyProp == io.seata.tm.api.transaction.Propagation.REQUIRED || requiresNew;
            return new TxAnnotationMeta(true, requiresNew, mayBegin);
        }

        return TxAnnotationMeta.NONE;
    }

    @Nullable
    private <A extends Annotation> A findAnnotation(
            Method specificMethod, Method method, Class<?> targetClass, Class<A> annotationType) {
        A found = AnnotatedElementUtils.findMergedAnnotation(specificMethod, annotationType);
        if (found != null) {
            return found;
        }
        found = AnnotatedElementUtils.findMergedAnnotation(method, annotationType);
        if (found != null) {
            return found;
        }
        found = AnnotatedElementUtils.findMergedAnnotation(targetClass, annotationType);
        if (found != null) {
            return found;
        }
        found = AnnotatedElementUtils.findMergedAnnotation(method.getDeclaringClass(), annotationType);
        if (found != null) {
            return found;
        }
        for (Class<?> iface : ClassUtils.getAllInterfacesForClassAsSet(targetClass)) {
            Method ifaceMethod = ReflectionUtils.findMethod(iface, specificMethod.getName(), specificMethod.getParameterTypes());
            if (ifaceMethod != null) {
                found = AnnotatedElementUtils.findMergedAnnotation(ifaceMethod, annotationType);
                if (found != null) {
                    return found;
                }
            }
            found = AnnotatedElementUtils.findMergedAnnotation(iface, annotationType);
            if (found != null) {
                return found;
            }
        }
        return null;
    }

    private static boolean mayBegin(Propagation propagation) {
        return propagation == Propagation.REQUIRED || propagation == Propagation.REQUIRES_NEW;
    }

    private static String resolveThrowableOutcome(@Nullable String hookOutcome, RuntimeException translated) {
        if (translated instanceof BusinessException be) {
            Integer code = be.getCode();
            if (Objects.equals(SeataResultCode.SEATA_TRANSACTION_TIMEOUT.getCode(), code)) {
                return "timeout";
            }
            if (Objects.equals(SeataResultCode.SEATA_TWO_PHASE_FAILED.getCode(), code)
                    || Objects.equals(SeataResultCode.SEATA_TC_UNAVAILABLE.getCode(), code)
                    || Objects.equals(SeataResultCode.SEATA_DIRTY_WRITE_ROLLBACK_FAILED.getCode(), code)) {
                return "failed";
            }
        }
        return hookOutcome != null ? hookOutcome : "rollbacked";
    }

    private static void restoreMdcXid(@Nullable String previousMdcXid) {
        if (previousMdcXid != null) {
            MDC.put(SeataConstants.MDC_KEY_XID, previousMdcXid);
        } else {
            MDC.remove(SeataConstants.MDC_KEY_XID);
        }
    }

    private void logSlowTransactionIfExceeded(
            ProceedingJoinPoint joinPoint,
            long elapsedNanos,
            @Nullable String observedXid,
            @Nullable String entryXid) {
        SeataProperties.TxProperties txProperties = seataProperties.getTx();
        Duration threshold = txProperties != null ? txProperties.resolveEffectiveSlowThreshold() : null;
        if (threshold == null || threshold.isZero() || threshold.isNegative()) {
            return;
        }
        long thresholdMillis = threshold.toMillis();
        if (thresholdMillis <= 0L) {
            return;
        }
        long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(elapsedNanos);
        if (elapsedMillis > thresholdMillis) {
            String currentXid = RootContext.getXID();
            String effectiveXid = StringUtils.hasText(currentXid) ? currentXid
                    : (StringUtils.hasText(observedXid) ? observedXid : entryXid);
            String methodName = joinPoint.getSignature().toShortString();
            log.warn("Seata 全局事务方法执行耗时超过默认超时阈值: method={}, xid={}, elapsedMs={}ms, thresholdMs={}ms",
                    methodName,
                    effectiveXid != null ? effectiveXid : "NONE",
                    elapsedMillis,
                    thresholdMillis);
            if (metricsManager != null) {
                metricsManager.recordSlowTransaction(methodName, effectiveXid, elapsedMillis, thresholdMillis);
            }
        }
    }

    public SeataProperties getSeataProperties() {
        return seataProperties;
    }

    @Override
    public int getOrder() {
        return order;
    }

    public void setOrder(int order) {
        this.order = order;
    }

    private record TxAnnotationMeta(boolean isGlobalTransactional, boolean requiresNew, boolean mayBeginTransaction) {
        private static final TxAnnotationMeta NONE = new TxAnnotationMeta(false, false, false);
    }
}
