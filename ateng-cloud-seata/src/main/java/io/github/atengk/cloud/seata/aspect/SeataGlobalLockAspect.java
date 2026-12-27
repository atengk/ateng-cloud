package io.github.atengk.cloud.seata.aspect;

import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.cloud.seata.code.SeataResultCode;
import io.github.atengk.cloud.seata.exception.SeataExceptionTranslator;
import io.github.atengk.cloud.seata.metrics.SeataMetricsManager;
import io.github.atengk.cloud.seata.properties.SeataProperties;
import org.apache.seata.core.context.GlobalLockConfigHolder;
import org.apache.seata.core.context.RootContext;
import org.apache.seata.core.model.GlobalLockConfig;
import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.annotation.Around;
import org.aspectj.lang.annotation.Aspect;
import org.aspectj.lang.reflect.MethodSignature;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.AnnotatedElementUtils;
import org.springframework.core.annotation.Order;
import org.springframework.lang.Nullable;

import java.lang.reflect.Method;
import java.util.Objects;

/**
 * 高并发轻量防脏读 @GlobalLock 声明式拦截切面
 * <p>
 * 执行顺序设为 {@link #DEFAULT_ORDER}（{@code Ordered.HIGHEST_PRECEDENCE + 2000}），严格位于 Seata 原生
 * {@code GlobalTransactionalInterceptor}（{@code Integer.MIN_VALUE + 1000}）内层、目标方法外层：
 * 既能在开启 Seata 代理时用 {@link SeataProperties.LockProperties} 兜底补齐注解缺省值（避免原生拦截器写入 {@code (0, -1)} 覆盖增强配置），
 * 也能在离线或独立单测场景直接绑定/解绑 {@link RootContext#bindGlobalLockFlag()}，
 * 并在 {@code finally} 块中 100% 对称还原上下文与上报全局锁遥测指标。
 * </p>
 *
 * @author Ateng
 * @since 2026-10-29
 */
@Aspect
@Order(SeataGlobalLockAspect.DEFAULT_ORDER)
public class SeataGlobalLockAspect implements Ordered {

    private static final Logger log = LoggerFactory.getLogger(SeataGlobalLockAspect.class);

    /**
     * 默认执行顺序：位于 Seata 原生拦截器（Integer.MIN_VALUE + 1000）内层，避免有效重试配置被原生默认值覆盖
     */
    public static final int DEFAULT_ORDER = Ordered.HIGHEST_PRECEDENCE + 2000;

    private final SeataProperties seataProperties;
    @Nullable
    private final SeataMetricsManager metricsManager;

    public SeataGlobalLockAspect(SeataProperties seataProperties) {
        this(seataProperties, null);
    }

    public SeataGlobalLockAspect(
            @Nullable SeataProperties seataProperties,
            @Nullable SeataMetricsManager metricsManager) {
        this.seataProperties = seataProperties != null ? seataProperties : new SeataProperties();
        this.metricsManager = metricsManager;
    }

    @Around("@annotation(org.apache.seata.spring.annotation.GlobalLock) || " +
            "@annotation(io.seata.spring.annotation.GlobalLock) || " +
            "@within(org.apache.seata.spring.annotation.GlobalLock) || " +
            "@within(io.seata.spring.annotation.GlobalLock)")
    public Object handleGlobalLock(ProceedingJoinPoint joinPoint) throws Throwable {
        GlobalLockConfig config = resolveGlobalLockConfig(joinPoint);
        boolean alreadyRequireGlobalLock = RootContext.requireGlobalLock();
        GlobalLockConfig previousConfig = null;
        boolean boundGlobalLockFlag = false;
        boolean configBound = false;

        try {
            if (!alreadyRequireGlobalLock) {
                RootContext.bindGlobalLockFlag();
                boundGlobalLockFlag = true;
                log.debug("绑定 Seata GlobalLock 标记至 RootContext (线程: [{}])", Thread.currentThread().getName());
            }
            previousConfig = GlobalLockConfigHolder.setAndReturnPrevious(config);
            configBound = true;

            Object result = joinPoint.proceed();
            if (metricsManager != null) {
                metricsManager.recordGlobalLock("acquired");
            }
            return result;
        } catch (Throwable ex) {
            if (metricsManager != null) {
                RuntimeException translated = SeataExceptionTranslator.translate(ex);
                boolean conflict = translated instanceof BusinessException be
                        && Objects.equals(SeataResultCode.SEATA_LOCK_CONFLICT.getCode(), be.getCode());
                metricsManager.recordGlobalLock(conflict ? "conflict" : "failed");
            }
            throw ex;
        } finally {
            if (boundGlobalLockFlag) {
                RootContext.unbindGlobalLockFlag();
                log.debug("解绑 Seata GlobalLock 标记 (线程: [{}])", Thread.currentThread().getName());
            }
            if (configBound) {
                if (previousConfig != null) {
                    GlobalLockConfigHolder.setAndReturnPrevious(previousConfig);
                } else {
                    GlobalLockConfigHolder.remove();
                }
            }
        }
    }

    /**
     * 解析方法或类上的 @GlobalLock 注解参数，结合配置属性构建 GlobalLockConfig
     *
     * @param joinPoint AOP 连接点
     * @return GlobalLockConfig 实例
     */
    private GlobalLockConfig resolveGlobalLockConfig(ProceedingJoinPoint joinPoint) {
        int retryInterval = (int) seataProperties.getLock().getRetryInterval().toMillis();
        int retryTimes = seataProperties.getLock().getRetryTimes();

        if (joinPoint.getSignature() instanceof MethodSignature methodSignature) {
            Method method = methodSignature.getMethod();
            Class<?> targetClass = joinPoint.getTarget() != null ? joinPoint.getTarget().getClass() : method.getDeclaringClass();
            Method specificMethod = org.springframework.aop.support.AopUtils.getMostSpecificMethod(method, targetClass);

            // 1. 尝试解析 org.apache.seata.spring.annotation.GlobalLock
            org.apache.seata.spring.annotation.GlobalLock apacheLock =
                    findAnnotation(specificMethod, method, targetClass, org.apache.seata.spring.annotation.GlobalLock.class);
            if (apacheLock != null) {
                if (apacheLock.lockRetryInterval() > 0) {
                    retryInterval = apacheLock.lockRetryInterval();
                }
                if (apacheLock.lockRetryTimes() >= 0) {
                    retryTimes = apacheLock.lockRetryTimes();
                }
            } else {
                // 2. 尝试解析 io.seata.spring.annotation.GlobalLock
                io.seata.spring.annotation.GlobalLock ioLock =
                        findAnnotation(specificMethod, method, targetClass, io.seata.spring.annotation.GlobalLock.class);
                if (ioLock != null) {
                    if (ioLock.lockRetryInterval() > 0) {
                        retryInterval = ioLock.lockRetryInterval();
                    }
                    if (ioLock.lockRetryTimes() >= 0) {
                        retryTimes = ioLock.lockRetryTimes();
                    }
                }
            }
        }

        GlobalLockConfig config = new GlobalLockConfig();
        config.setLockRetryInterval(retryInterval);
        config.setLockRetryTimes(retryTimes);
        return config;
    }

    private <A extends java.lang.annotation.Annotation> A findAnnotation(
            Method specificMethod, Method method, Class<?> targetClass, Class<A> annotationClass) {
        A annotation = AnnotatedElementUtils.findMergedAnnotation(specificMethod, annotationClass);
        if (annotation == null && specificMethod != method) {
            annotation = AnnotatedElementUtils.findMergedAnnotation(method, annotationClass);
        }
        if (annotation == null) {
            annotation = AnnotatedElementUtils.findMergedAnnotation(targetClass, annotationClass);
        }
        return annotation;
    }

    @Override
    public int getOrder() {
        return DEFAULT_ORDER;
    }
}
