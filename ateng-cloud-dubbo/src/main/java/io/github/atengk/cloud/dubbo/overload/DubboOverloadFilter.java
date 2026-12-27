package io.github.atengk.cloud.dubbo.overload;

import io.github.atengk.boot.core.code.CommonResultCode;
import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.cloud.dubbo.support.DubboAttachmentSupport;
import io.github.atengk.cloud.dubbo.support.DubboExceptionUtils;
import io.github.atengk.cloud.dubbo.support.DubboPropertiesHolder;
import org.apache.dubbo.common.constants.CommonConstants;
import org.apache.dubbo.common.extension.Activate;
import org.apache.dubbo.rpc.AsyncRpcResult;
import org.apache.dubbo.rpc.BaseFilter;
import org.apache.dubbo.rpc.Filter;
import org.apache.dubbo.rpc.Invocation;
import org.apache.dubbo.rpc.Invoker;
import org.apache.dubbo.rpc.Result;
import org.apache.dubbo.rpc.RpcException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.lang.Nullable;

import java.util.concurrent.RejectedExecutionException;

/**
 * Dubbo 线程池过载保护与异常转译过滤器
 * <p>
 * 1. 当 RPC 执行链路中发生线程池耗尽拒绝 ({@link RejectedExecutionException} 或包含 "Thread pool is EXHAUSTED") 时，
 *    安全转译为标准受管 {@link BusinessException} (TOO_MANY_REQUESTS / 429) 并回填 {@code traceId}；
 * 2. 消费端若已为目标接口/方法显式配置有效原生 {@code mock} 降级策略，则无条件放行原始 {@link RpcException}，
 *    避免抢占外层 {@code MockClusterInvoker} 的降级回调；
 * 3. 全链路通过 {@link DubboThreadPoolExhaustedException#isCounted()} 与 {@link Invocation} 幂等属性保证同一次过载拒绝严格单一记账。
 * </p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
@Activate(group = {CommonConstants.PROVIDER, CommonConstants.CONSUMER}, order = -9500)
public class DubboOverloadFilter implements Filter, BaseFilter.Listener {

    private static final Logger log = LoggerFactory.getLogger(DubboOverloadFilter.class);

    public static final String OVERLOAD_COUNTED_ATTR = DubboOverloadFilter.class.getName() + ".COUNTED";

    @Override
    public Result invoke(Invoker<?> invoker, Invocation invocation) throws RpcException {
        if (!isOverloadEnabled()) {
            return invoker.invoke(invocation);
        }

        boolean consumerSide = DubboAttachmentSupport.isConsumerSide(invoker);
        boolean mockBypass = consumerSide && DubboExceptionUtils.hasEffectiveMock(invoker, invocation);

        Result result;
        try {
            result = invoker.invoke(invocation);
            if (!mockBypass && result != null && result.hasException()
                    && DubboExceptionUtils.isOverloadException(result.getException())
                    && !(result.getException() instanceof BusinessException)) {
                Throwable overloadEx = result.getException();
                recordOverloadOnce(overloadEx, invocation);
                String traceId = DubboAttachmentSupport.resolveTraceIdOrNull(invocation, consumerSide);
                log.warn("[DUBBO-OVERLOAD] invoke 返回结果捕获线程池过载异常: service={}, method={}, traceId={}, error={}",
                        DubboAttachmentSupport.resolveServiceName(invoker),
                        DubboExceptionUtils.resolveMethodName(invocation),
                        traceId != null ? traceId : "N/A",
                        overloadEx.getMessage());
                return AsyncRpcResult.newDefaultAsyncResult(buildOverloadBusinessException(overloadEx, traceId), invocation);
            }
            return result;
        } catch (RpcException e) {
            if (!mockBypass && DubboExceptionUtils.isOverloadException(e)) {
                recordOverloadOnce(e, invocation);
                String traceId = DubboAttachmentSupport.resolveTraceIdOrNull(invocation, consumerSide);
                log.warn("[DUBBO-OVERLOAD] 同步捕获线程池过载 RpcException: service={}, method={}, traceId={}, error={}",
                        DubboAttachmentSupport.resolveServiceName(invoker),
                        DubboExceptionUtils.resolveMethodName(invocation),
                        traceId != null ? traceId : "N/A",
                        e.getMessage());
                throw buildOverloadBusinessException(e, traceId);
            }
            throw e;
        }
    }

    @Override
    public void onResponse(Result appResponse, Invoker<?> invoker, Invocation invocation) {
        if (!isOverloadEnabled() || appResponse == null || !appResponse.hasException()) {
            return;
        }

        boolean consumerSide = DubboAttachmentSupport.isConsumerSide(invoker);
        if (consumerSide && DubboExceptionUtils.hasEffectiveMock(invoker, invocation)) {
            return;
        }

        Throwable exception = appResponse.getException();
        if (DubboExceptionUtils.isOverloadException(exception) && !(exception instanceof BusinessException)) {
            recordOverloadOnce(exception, invocation);
            String traceId = DubboAttachmentSupport.resolveTraceIdOrNull(invocation, consumerSide);
            log.warn("[DUBBO-OVERLOAD] onResponse 捕获线程池过载异常: service={}, method={}, traceId={}, error={}",
                    DubboAttachmentSupport.resolveServiceName(invoker),
                    DubboExceptionUtils.resolveMethodName(invocation),
                    traceId != null ? traceId : "N/A",
                    exception.getMessage());
            appResponse.setException(buildOverloadBusinessException(exception, traceId));
            appResponse.setValue(null);
        }
    }

    @Override
    public void onError(Throwable t, Invoker<?> invoker, Invocation invocation) {
        if (!isOverloadEnabled()) {
            return;
        }
        if (DubboExceptionUtils.isOverloadException(t)) {
            recordOverloadOnce(t, invocation);
            log.warn("[DUBBO-OVERLOAD] 调用 onError 捕获线程池过载: service={}, method={}, error={}",
                    DubboAttachmentSupport.resolveServiceName(invoker),
                    DubboExceptionUtils.resolveMethodName(invocation),
                    t.getMessage());
        }
    }

    /**
     * 全链路幂等单一记账入口：检查异常链中是否已有已记账的 {@link DubboThreadPoolExhaustedException}
     * 或当前 {@link Invocation} 已标记记账，避免 Handler / Listener / Filter / Triple Handler 重复累加
     *
     * @param throwable  捕获到的过载异常
     * @param invocation 当前 RPC 调用对象（可空）
     * @return true 表示本次调用执行了实际累加，false 表示此前已完成记账被幂等跳过
     */
    public static boolean recordOverloadOnce(@Nullable Throwable throwable, @Nullable Invocation invocation) {
        if (invocation != null && Boolean.TRUE.equals(invocation.get(OVERLOAD_COUNTED_ATTR))) {
            return false;
        }
        DubboThreadPoolExhaustedException exhausted = findExhaustedException(throwable);
        if (exhausted != null) {
            if (invocation != null) {
                invocation.put(OVERLOAD_COUNTED_ATTR, Boolean.TRUE);
            }
            if (exhausted.isCounted() || !exhausted.markCountedIfAbsent()) {
                return false;
            }
            DubboOverloadListener.incrementRejectCount();
            return true;
        }
        if (invocation != null) {
            invocation.put(OVERLOAD_COUNTED_ATTR, Boolean.TRUE);
        }
        DubboOverloadListener.incrementRejectCount();
        return true;
    }

    @Nullable
    private static DubboThreadPoolExhaustedException findExhaustedException(@Nullable Throwable throwable) {
        Throwable current = throwable;
        for (int i = 0; current != null && i < 32; i++) {
            if (current instanceof DubboThreadPoolExhaustedException ex) {
                return ex;
            }
            Throwable next = current.getCause();
            if (next == current) {
                break;
            }
            current = next;
        }
        return null;
    }

    private static BusinessException buildOverloadBusinessException(Throwable cause, @Nullable String traceId) {
        BusinessException be = new BusinessException(
                CommonResultCode.TOO_MANY_REQUESTS,
                "服务端并发线程池已耗尽，触发过载保护限流",
                cause
        );
        return traceId != null ? be.withTraceId(traceId) : be;
    }

    private static boolean isOverloadEnabled() {
        var properties = DubboPropertiesHolder.get();
        return properties == null
                || (properties.isEnabled()
                && (properties.getOverload() == null || properties.getOverload().isEnabled()));
    }
}
