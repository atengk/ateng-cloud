package io.github.atengk.cloud.dubbo.filter;

import io.github.atengk.boot.core.code.CommonResultCode;
import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.cloud.dubbo.metrics.DubboMetricsManager;
import io.github.atengk.cloud.dubbo.properties.AtengDubboContractProperties;
import io.github.atengk.cloud.dubbo.properties.AtengDubboProperties;
import io.github.atengk.cloud.dubbo.support.DubboAttachmentSupport;
import io.github.atengk.cloud.dubbo.support.DubboContextHeaderSupport;
import io.github.atengk.cloud.dubbo.support.DubboExceptionUtils;
import io.github.atengk.cloud.dubbo.support.DubboPropertiesHolder;
import org.apache.dubbo.common.constants.CommonConstants;
import org.apache.dubbo.common.extension.Activate;
import org.apache.dubbo.rpc.BaseFilter;
import org.apache.dubbo.rpc.Filter;
import org.apache.dubbo.rpc.Invocation;
import org.apache.dubbo.rpc.Invoker;
import org.apache.dubbo.rpc.Result;
import org.apache.dubbo.rpc.RpcException;
import org.apache.dubbo.rpc.RpcInvocation;
import org.apache.dubbo.rpc.support.RpcUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.lang.Nullable;

import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Dubbo 消费端双模契约校验与业务结果自动断言过滤器
 * <p>
 * 1. 当 RPC 接口方法声明返回 {@code Result<?>} 且对端返回业务失败状态 (code != 200) 或空壳 {@code null}（受 {@code assert-non-null-result} 控制）时，
 *    自动转译为携带 {@code traceId} 的受管 {@link BusinessException} 并累加指标；
 * 2. 当 RPC 接口方法声明返回 {@link Optional} 且对端返回 {@code null} 时（受 {@code normalize-null-optional} 控制，默认开启），
 *    自动归一化为 {@link Optional#empty()}，彻底杜绝消费端空指针；
 * 3. 当 RPC 接口方法声明返回非 {@code void} 的 Java 基本类型且对端返回 {@code null} 时，在动态代理拆箱前立即拦截转译为受管 {@link BusinessException}；
 * 4. 支持 {@code contract.exclude-interfaces} 接口排除清单与返回类型并发反射缓存。
 * </p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
@Activate(group = CommonConstants.CONSUMER, order = 1000)
public class DubboContractAssertFilter implements Filter, BaseFilter.Listener {

    private static final Logger log = LoggerFactory.getLogger(DubboContractAssertFilter.class);

    private static final Map<MethodCacheKey, Optional<Class<?>>> RETURN_TYPE_CACHE = new ConcurrentHashMap<>();

    @Override
    public Result invoke(Invoker<?> invoker, Invocation invocation) throws RpcException {
        return invoker.invoke(invocation);
    }

    @Override
    public void onResponse(Result appResponse, Invoker<?> invoker, Invocation invocation) {
        AtengDubboProperties properties = DubboPropertiesHolder.get();
        AtengDubboContractProperties contractProps = properties != null ? properties.getContract() : null;
        if (properties != null && (!properties.isEnabled()
                || (contractProps != null && !contractProps.isEnabled()))) {
            return;
        }

        // 豁免流式调用、泛化调用及接口排除清单
        if (DubboExceptionUtils.isStreamInvocation(invocation)
                || DubboExceptionUtils.isGenericInvocation(invoker, invocation)) {
            return;
        }
        String interfaceName = DubboAttachmentSupport.resolveInterfaceName(invoker);
        if (contractProps != null
                && DubboContextHeaderSupport.matchesInterfacePattern(interfaceName, contractProps.getExcludeInterfaces())) {
            return;
        }

        if (appResponse == null || appResponse.hasException()) {
            return;
        }

        Object value = appResponse.getValue();
        if (value == null) {
            handleNullResponseValue(appResponse, invoker, invocation, contractProps);
            return;
        }

        if (value instanceof io.github.atengk.boot.core.model.Result<?> result && !result.isSuccess()) {
            int code = result.getCode() != null ? result.getCode() : CommonResultCode.INTERNAL_SERVER_ERROR.getCode();
            String msg = result.getMsg() != null ? result.getMsg() : "RPC 远端业务调用失败";
            String traceId = DubboAttachmentSupport.isValidAttachmentValue(result.getTraceId())
                    ? result.getTraceId().trim()
                    : DubboAttachmentSupport.resolveTraceIdOrNull(invocation, true);
            String serviceName = DubboAttachmentSupport.resolveServiceName(invoker);
            String methodName = DubboExceptionUtils.resolveMethodName(invocation);
            recordFailureMetric(serviceName, methodName, "non_200");
            log.warn("[DUBBO-CONTRACT] 消费端拦截到非 200 业务结果: code={}, msg={}, traceId={}, service={}, method={}",
                    code, msg, traceId != null ? traceId : "N/A", serviceName, methodName);
            BusinessException ex = new BusinessException(code, msg);
            if (traceId != null) {
                ex.withTraceId(traceId);
            }
            failWithBusinessException(appResponse, ex);
        }
    }

    @Override
    public void onError(Throwable t, Invoker<?> invoker, Invocation invocation) {
        // 异常链路由异常过滤器与底层 RPC 驱动处理
    }

    private void handleNullResponseValue(Result appResponse,
                                         Invoker<?> invoker,
                                         Invocation invocation,
                                         @Nullable AtengDubboContractProperties contractProps) {
        Class<?> returnType = resolveReturnType(invoker, invocation);
        if (returnType == null) {
            return;
        }

        String serviceName = DubboAttachmentSupport.resolveServiceName(invoker);
        String methodName = DubboExceptionUtils.resolveMethodName(invocation);
        String traceId = DubboAttachmentSupport.resolveTraceIdOrNull(invocation, true);

        // 1. 基本类型返回 null 前置防拆箱 NPE 拦截 (排除 void.class，其 isPrimitive() 为 true)
        if (returnType != void.class && returnType.isPrimitive()) {
            recordFailureMetric(serviceName, methodName, "null_primitive");
            log.warn("[DUBBO-CONTRACT] 消费端拦截到基本类型空返回值防拆箱 NPE: returnType={}, traceId={}, service={}, method={}",
                    returnType.getName(), traceId != null ? traceId : "N/A", serviceName, methodName);
            BusinessException ex = new BusinessException(
                    CommonResultCode.INTERNAL_SERVER_ERROR.getCode(),
                    "RPC 契约违规: 基本类型返回值 [" + returnType.getSimpleName() + "] 不允许为 null"
            );
            if (traceId != null) {
                ex.withTraceId(traceId);
            }
            failWithBusinessException(appResponse, ex);
            return;
        }

        // 2. Optional<T> 返回 null 兜底归一化为 Optional.empty()，杜绝消费端 NPE
        boolean normalizeNullOptional = contractProps == null || contractProps.isNormalizeNullOptional();
        if (normalizeNullOptional && Optional.class.equals(returnType)) {
            if (log.isDebugEnabled()) {
                log.debug("[DUBBO-CONTRACT] 消费端将 null Optional 返回值归一化为 Optional.empty(): service={}, method={}",
                        serviceName, methodName);
            }
            appResponse.setValue(Optional.empty());
            return;
        }

        // 3. Result<T> 空壳返回断言拦截
        boolean assertNonNullResult = contractProps == null || contractProps.isAssertNonNullResult();
        if (assertNonNullResult && io.github.atengk.boot.core.model.Result.class.isAssignableFrom(returnType)) {
            recordFailureMetric(serviceName, methodName, "null_result");
            log.warn("[DUBBO-CONTRACT] 消费端拦截到 Result<?> 空壳返回值: traceId={}, service={}, method={}",
                    traceId != null ? traceId : "N/A", serviceName, methodName);
            BusinessException ex = new BusinessException(
                    CommonResultCode.INTERNAL_SERVER_ERROR.getCode(),
                    "RPC 契约违规: Result<?> 响应对象不允许为 null"
            );
            if (traceId != null) {
                ex.withTraceId(traceId);
            }
            failWithBusinessException(appResponse, ex);
        }
    }

    private void failWithBusinessException(Result appResponse, BusinessException exception) {
        appResponse.setException(exception);
        appResponse.setValue(null);
    }

    @Nullable
    private Class<?> resolveReturnType(Invoker<?> invoker, Invocation invocation) {
        if (invocation instanceof RpcInvocation rpcInvocation && rpcInvocation.getReturnType() != null) {
            return rpcInvocation.getReturnType();
        }
        Class<?> returnType = RpcUtils.getReturnType(invocation);
        if (returnType != null) {
            return returnType;
        }
        if (invoker == null || invoker.getInterface() == null || invocation == null) {
            return null;
        }
        String methodName = RpcUtils.getMethodName(invocation);
        if (methodName == null || methodName.isEmpty() || methodName.startsWith("$")) {
            return null;
        }
        Class<?>[] parameterTypes = invocation.getParameterTypes();
        MethodCacheKey key = new MethodCacheKey(invoker.getInterface(), methodName, parameterTypes);
        return RETURN_TYPE_CACHE.computeIfAbsent(key, k -> {
            try {
                Method method = k.iface.getMethod(k.methodName, k.paramTypes);
                return Optional.of(method.getReturnType());
            } catch (NoSuchMethodException e) {
                log.debug("[DUBBO-CONTRACT] 未能在接口中定位方法返回类型: service={}, method={}",
                        k.iface.getName(), k.methodName);
                return Optional.empty();
            }
        }).orElse(null);
    }

    private static void recordFailureMetric(String serviceName, String methodName, String reason) {
        DubboMetricsManager manager = DubboPropertiesHolder.getMetricsManager();
        if (manager == null) {
            manager = DubboMetricsManager.getActiveInstance();
        }
        if (manager != null) {
            manager.recordContractAssertFailure(serviceName, methodName, reason);
        }
    }

    private static final class MethodCacheKey {
        private final Class<?> iface;
        private final String methodName;
        private final Class<?>[] paramTypes;
        private final int hashCode;

        private MethodCacheKey(Class<?> iface, String methodName, @Nullable Class<?>[] paramTypes) {
            this.iface = iface;
            this.methodName = methodName;
            this.paramTypes = paramTypes != null ? paramTypes : new Class<?>[0];
            this.hashCode = 31 * (31 * iface.hashCode() + methodName.hashCode()) + Arrays.hashCode(this.paramTypes);
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof MethodCacheKey other)) {
                return false;
            }
            return iface == other.iface
                    && methodName.equals(other.methodName)
                    && Arrays.equals(paramTypes, other.paramTypes);
        }

        @Override
        public int hashCode() {
            return hashCode;
        }
    }
}
