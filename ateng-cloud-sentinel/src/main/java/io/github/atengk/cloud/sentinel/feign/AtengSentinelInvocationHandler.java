package io.github.atengk.cloud.sentinel.feign;

import com.alibaba.cloud.sentinel.feign.SentinelContractHolder;
import com.alibaba.csp.sentinel.Entry;
import com.alibaba.csp.sentinel.EntryType;
import com.alibaba.csp.sentinel.SphU;
import com.alibaba.csp.sentinel.Tracer;
import com.alibaba.csp.sentinel.context.ContextUtil;
import com.alibaba.csp.sentinel.slots.block.BlockException;
import feign.Feign;
import feign.InvocationHandlerFactory.MethodHandler;
import feign.MethodMetadata;
import feign.Target;
import io.github.atengk.cloud.sentinel.policy.SentinelTracePolicy;
import org.springframework.cloud.openfeign.FallbackFactory;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * 增强型 OpenFeign Sentinel 调用处理器（Symmetric Trace Exemption）
 *
 * <p>对齐 Spring Cloud Alibaba {@code SentinelInvocationHandler} 的资源命名契约（{@code METHOD:url+path}）与
 * {@code EntryType.OUT} 统计模型，并在异常捕获阶段接入统一 {@link SentinelTracePolicy}：
 * <ul>
 *     <li>自动豁免普通 {@code BusinessException}（含 {@code DecodeException} 嵌套）、客户端 4xx（不含 408/429）与自定义豁免异常，
 *     不再调用 {@link Tracer#traceEntry(Throwable, Entry)} 污染 Feign 熔断器；</li>
 *     <li>保留 {@code 408}、{@code 429}、{@code 5xx} 及网络超时/IO 故障计入熔断统计；</li>
 *     <li>支持通过 {@link #wrapDispatch(Target, Map, FallbackFactory, Map, SentinelTracePolicy)} 将保护逻辑组合到外部
 *     {@code InvocationHandlerFactory}（如 {@code AtengFeignInvocationHandlerFactory}）内部，彻底消除双层代理与
 *     {@code UnsupportedOperationException} 冲突。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class AtengSentinelInvocationHandler implements InvocationHandler {

    private final Target<?> target;
    private final Map<Method, MethodHandler> dispatch;
    private final FallbackFactory<?> fallbackFactory;
    private final Map<Method, Method> fallbackMethodMap;
    private final Map<String, MethodMetadata> metadataMap;
    private final SentinelTracePolicy tracePolicy;

    public AtengSentinelInvocationHandler(
            Target<?> target,
            Map<Method, MethodHandler> dispatch,
            FallbackFactory<?> fallbackFactory,
            Map<String, MethodMetadata> metadataMap,
            SentinelTracePolicy tracePolicy) {
        this.target = Objects.requireNonNull(target, "target must not be null");
        this.dispatch = Objects.requireNonNull(dispatch, "dispatch must not be null");
        this.fallbackFactory = fallbackFactory;
        this.fallbackMethodMap = fallbackFactory != null ? toFallbackMethod(dispatch) : null;
        this.metadataMap = metadataMap;
        this.tracePolicy = tracePolicy != null ? tracePolicy : new SentinelTracePolicy(null);
    }

    /**
     * 将 Sentinel 保护逻辑按方法粒度包裹为新的 {@link MethodHandler} 映射表，供外层 {@code InvocationHandlerFactory}
     *（如 {@code AtengFeignInvocationHandlerFactory}）原生组合，兼得熔断追踪精准豁免与无 fallback 异常剥壳转译
     */
    public static Map<Method, MethodHandler> wrapDispatch(
            Target<?> target,
            Map<Method, MethodHandler> rawDispatch,
            FallbackFactory<?> fallbackFactory,
            Map<String, MethodMetadata> metadataMap,
            SentinelTracePolicy tracePolicy) {
        SentinelTracePolicy safePolicy = tracePolicy != null ? tracePolicy : new SentinelTracePolicy(null);
        Map<Method, Method> fallbackMethods = fallbackFactory != null ? toFallbackMethod(rawDispatch) : null;
        Map<Method, MethodHandler> wrapped = new LinkedHashMap<>(rawDispatch.size());
        for (Map.Entry<Method, MethodHandler> entry : rawDispatch.entrySet()) {
            Method method = entry.getKey();
            MethodHandler rawHandler = entry.getValue();
            if (method.getDeclaringClass() == Object.class) {
                wrapped.put(method, rawHandler);
                continue;
            }
            wrapped.put(method, args -> invokeWithSentinel(
                    target, method, rawHandler, args, fallbackFactory, fallbackMethods, metadataMap, safePolicy));
        }
        return wrapped;
    }

    @Override
    public Object invoke(final Object proxy, final Method method, final Object[] args) throws Throwable {
        if ("equals".equals(method.getName())) {
            try {
                Object otherHandler = args != null && args.length > 0 && args[0] != null
                        ? Proxy.getInvocationHandler(args[0])
                        : null;
                return equals(otherHandler);
            } catch (IllegalArgumentException e) {
                return false;
            }
        } else if ("hashCode".equals(method.getName())) {
            return hashCode();
        } else if ("toString".equals(method.getName())) {
            return toString();
        }

        MethodHandler methodHandler = this.dispatch.get(method);
        return invokeWithSentinel(
                target, method, methodHandler, args, fallbackFactory, fallbackMethodMap, metadataMap, tracePolicy);
    }

    static Object invokeWithSentinel(
            Target<?> target,
            Method method,
            MethodHandler methodHandler,
            Object[] args,
            FallbackFactory<?> fallbackFactory,
            Map<Method, Method> fallbackMethodMap,
            Map<String, MethodMetadata> metadataMap,
            SentinelTracePolicy tracePolicy) throws Throwable {
        if (!(target instanceof Target.HardCodedTarget<?> hardCodedTarget)) {
            return methodHandler.invoke(args);
        }

        String metadataKey = hardCodedTarget.type().getName() + Feign.configKey(hardCodedTarget.type(), method);
        MethodMetadata methodMetadata = resolveMethodMetadata(metadataKey, metadataMap);
        if (methodMetadata == null) {
            return methodHandler.invoke(args);
        }

        String resourceName = methodMetadata.template().method().toUpperCase()
                + ":" + hardCodedTarget.url() + methodMetadata.template().path();
        Entry entry = null;
        boolean enteredContext = false;
        try {
            if (ContextUtil.getContext() == null) {
                ContextUtil.enter(resourceName);
                enteredContext = true;
            }
            entry = SphU.entry(resourceName, EntryType.OUT, 1, args);
            return methodHandler.invoke(args);
        } catch (Throwable ex) {
            // 仅对非 BlockException 且经统一策略判定属于真实下游故障的异常执行 Tracer.traceEntry
            if (!BlockException.isBlockException(ex) && tracePolicy.shouldTrace(ex)) {
                Tracer.traceEntry(ex, entry);
            }
            if (fallbackFactory != null) {
                try {
                    Method fallbackMethod = fallbackMethodMap != null ? fallbackMethodMap.get(method) : method;
                    return fallbackMethod.invoke(fallbackFactory.create(ex), args);
                } catch (IllegalAccessException e) {
                    throw new AssertionError(e);
                } catch (InvocationTargetException e) {
                    throw e.getTargetException();
                }
            }
            throw ex;
        } finally {
            if (entry != null) {
                entry.exit(1, args);
            }
            if (enteredContext) {
                ContextUtil.exit();
            }
        }
    }

    private static MethodMetadata resolveMethodMetadata(String key, Map<String, MethodMetadata> metadataMap) {
        if (metadataMap != null) {
            MethodMetadata metadata = metadataMap.get(key);
            if (metadata != null) {
                return metadata;
            }
        }
        return SentinelContractHolder.METADATA_MAP.get(key);
    }

    @Override
    public boolean equals(Object obj) {
        if (obj instanceof AtengSentinelInvocationHandler other) {
            return target.equals(other.target);
        }
        return false;
    }

    @Override
    public int hashCode() {
        return target.hashCode();
    }

    @Override
    public String toString() {
        return target.toString();
    }

    private static Map<Method, Method> toFallbackMethod(Map<Method, MethodHandler> dispatch) {
        Map<Method, Method> result = new LinkedHashMap<>();
        for (Method method : dispatch.keySet()) {
            method.setAccessible(true);
            result.put(method, method);
        }
        return result;
    }
}
