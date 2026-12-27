package io.github.atengk.cloud.sentinel.aspect;

import com.alibaba.csp.sentinel.Entry;
import com.alibaba.csp.sentinel.EntryType;
import com.alibaba.csp.sentinel.SphU;
import com.alibaba.csp.sentinel.annotation.SentinelResource;
import com.alibaba.csp.sentinel.annotation.aspectj.SentinelResourceAspect;
import com.alibaba.csp.sentinel.slots.block.BlockException;
import io.github.atengk.cloud.sentinel.policy.SentinelTracePolicy;
import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.annotation.Around;
import org.aspectj.lang.annotation.Aspect;

import java.lang.reflect.Method;

/**
 * 增强型 {@code @SentinelResource} 切面（Symmetric Trace Exemption）
 *
 * <p>继承并无缝接管 Spring Cloud Alibaba 默认 {@link SentinelResourceAspect}，在不改变原生
 * {@code blockHandler}、{@code fallback}、{@code exceptionsToIgnore}、{@code exceptionsToTrace} 契约的前提下：
 * <ul>
 *     <li>若注解显式配置了 {@code exceptionsToIgnore} 命中当前异常，遵循原生行为直接原样透传；</li>
 *     <li>若注解保留默认 {@code exceptionsToTrace = {Throwable.class}}（未显式定向追踪某业务异常子类）且
 *     {@link SentinelTracePolicy#shouldExempt(Throwable)} 判定当前异常应豁免（如普通 {@code BusinessException}、
 *     4xx 客户端错误、客户端断连或全局 {@code ignore-exceptions}），则与 {@code exceptionsToIgnore} 保持对称语义——
 *     跳过 {@code Tracer.trace} 且跳过 {@code fallback}，将异常原样透传给调用方，杜绝普通业务报错污染熔断器或返回假降级值；</li>
 *     <li>若开发者在注解上显式收缩 {@code exceptionsToTrace}（如 {@code exceptionsToTrace = BusinessException.class}），
 *     则完全尊重注解显式声明继续追踪并执行 {@code fallback}。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
@Aspect
public class AtengSentinelResourceAspect extends SentinelResourceAspect {

    private final SentinelTracePolicy tracePolicy;

    public AtengSentinelResourceAspect(SentinelTracePolicy tracePolicy) {
        this.tracePolicy = tracePolicy != null ? tracePolicy : new SentinelTracePolicy(null);
    }

    @Override
    @Around("sentinelResourceAnnotationPointcut()")
    public Object invokeResourceWithSentinel(ProceedingJoinPoint pjp) throws Throwable {
        Method originMethod = resolveMethod(pjp);

        SentinelResource annotation = originMethod.getAnnotation(SentinelResource.class);
        if (annotation == null) {
            throw new IllegalStateException("Wrong state for SentinelResource annotation");
        }

        String resourceName = getResourceName(annotation.value(), originMethod);
        EntryType entryType = annotation.entryType();
        int resourceType = annotation.resourceType();
        Entry entry = null;
        try {
            entry = SphU.entry(resourceName, resourceType, entryType, pjp.getArgs());
            return pjp.proceed();
        } catch (BlockException ex) {
            return handleBlockException(pjp, annotation, ex);
        } catch (Throwable ex) {
            Class<? extends Throwable>[] exceptionsToIgnore = annotation.exceptionsToIgnore();
            // 1. 注解显式声明的忽略名单最高优先级
            if (exceptionsToIgnore.length > 0 && exceptionBelongsTo(ex, exceptionsToIgnore)) {
                throw ex;
            }
            Class<? extends Throwable>[] exceptionsToTrace = annotation.exceptionsToTrace();
            if (exceptionBelongsTo(ex, exceptionsToTrace)) {
                // 2. 当注解保持默认 Throwable.class 通配追踪时，应用统一对称豁免策略（跳过追踪与 fallback 原样透传）
                if (isDefaultWildcardTrace(exceptionsToTrace) && tracePolicy.shouldExempt(ex)) {
                    throw ex;
                }
                traceException(ex);
                return handleFallback(pjp, annotation, ex);
            }
            throw ex;
        } finally {
            if (entry != null) {
                entry.exit(1, pjp.getArgs());
            }
        }
    }

    private static boolean isDefaultWildcardTrace(Class<? extends Throwable>[] exceptionsToTrace) {
        return exceptionsToTrace != null
                && exceptionsToTrace.length == 1
                && Throwable.class.equals(exceptionsToTrace[0]);
    }
}
