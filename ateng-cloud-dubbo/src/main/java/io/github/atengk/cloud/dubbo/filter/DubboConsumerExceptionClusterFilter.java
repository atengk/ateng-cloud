package io.github.atengk.cloud.dubbo.filter;

import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.cloud.dubbo.metrics.DubboMetricsManager;
import io.github.atengk.cloud.dubbo.support.DubboAttachmentSupport;
import io.github.atengk.cloud.dubbo.support.DubboExceptionUtils;
import io.github.atengk.cloud.dubbo.support.DubboPropertiesHolder;
import org.apache.dubbo.common.constants.CommonConstants;
import org.apache.dubbo.common.extension.Activate;
import org.apache.dubbo.rpc.AsyncRpcResult;
import org.apache.dubbo.rpc.BaseFilter;
import org.apache.dubbo.rpc.Invocation;
import org.apache.dubbo.rpc.Invoker;
import org.apache.dubbo.rpc.Result;
import org.apache.dubbo.rpc.RpcException;
import org.apache.dubbo.rpc.cluster.filter.ClusterFilter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.util.StringUtils;

/**
 * Dubbo 消费端集群层原生 RpcException 按需精细因果转译过滤器
 * <p>
 * 运行于 {@code MockClusterInvoker} 内层、{@code FailoverClusterInvoker} 外层，仅在
 * {@code ateng.cloud.dubbo.exception.translate-consumer-rpc-exception=true} 且当前 {@link Invoker}
 * 未配置有效原生 {@code mock} 参数时激活：
 * 1. 线程池过载 / {@code LIMIT_EXCEED_EXCEPTION} -> {@code 429 TOO_MANY_REQUESTS}；
 * 2. 报文载荷超限 ({@code ExceedPayloadLimitException}) -> {@code 413 PAYLOAD_TOO_LARGE}；
 * 3. 权限拒绝 ({@code AUTHORIZATION_EXCEPTION}) -> {@code 403 FORBIDDEN}；
 * 4. 方法不存在 ({@code METHOD_NOT_FOUND}) -> {@code 404 NOT_FOUND}；
 * 5. 超时异常 ({@code TIMEOUT_EXCEPTION} / {@code TIMEOUT_TERMINATE}) -> {@code 504 GATEWAY_TIMEOUT}；
 * 6. 网络异常 / 禁止访问 / 无可用提供者 -> {@code 503 SERVICE_UNAVAILABLE}；
 * 7. 其他未知 {@link RpcException} -> {@code 500 INTERNAL_SERVER_ERROR}；
 * 100% 保留原始 {@link RpcException} 作为 {@code cause} 并回填 {@code traceId}；已配置有效 {@code mock} 时无条件让路原生降级。
 * </p>
 *
 * @author Ateng
 * @since 2026-11-12
 */
@Activate(group = CommonConstants.CONSUMER, order = -9500)
public class DubboConsumerExceptionClusterFilter implements ClusterFilter, BaseFilter.Listener {

    private static final Logger log = LoggerFactory.getLogger(DubboConsumerExceptionClusterFilter.class);

    @Override
    public Result invoke(Invoker<?> invoker, Invocation invocation) throws RpcException {
        boolean fullTranslation = shouldTranslate(invoker, invocation);
        boolean overloadUnwrapOnly = !fullTranslation && shouldUnwrapOverload(invoker, invocation);
        if (!fullTranslation && !overloadUnwrapOnly) {
            return invoker.invoke(invocation);
        }

        try {
            Result result = invoker.invoke(invocation);
            if (result != null && result.hasException() && result.getException() instanceof RpcException rpcException) {
                BusinessException resolved = fullTranslation
                        ? resolveTranslatedException(rpcException, invoker, invocation)
                        : unwrapOverloadBusinessException(rpcException, invocation);
                if (resolved != null) {
                    return AsyncRpcResult.newDefaultAsyncResult(resolved, invocation);
                }
            }
            return result;
        } catch (RpcException rpcException) {
            BusinessException resolved = fullTranslation
                    ? resolveTranslatedException(rpcException, invoker, invocation)
                    : unwrapOverloadBusinessException(rpcException, invocation);
            if (resolved != null) {
                throw resolved;
            }
            throw rpcException;
        }
    }

    @Override
    public void onResponse(Result appResponse, Invoker<?> invoker, Invocation invocation) {
        if (appResponse == null || !appResponse.hasException()) {
            return;
        }
        if (!(appResponse.getException() instanceof RpcException rpcException)) {
            return;
        }
        boolean fullTranslation = shouldTranslate(invoker, invocation);
        if (fullTranslation) {
            BusinessException translated = resolveTranslatedException(rpcException, invoker, invocation);
            appResponse.setException(translated);
            appResponse.setValue(null);
            return;
        }
        if (shouldUnwrapOverload(invoker, invocation)) {
            BusinessException unwrapped = unwrapOverloadBusinessException(rpcException, invocation);
            if (unwrapped != null) {
                appResponse.setException(unwrapped);
                appResponse.setValue(null);
            }
        }
    }

    @Override
    public void onError(Throwable t, Invoker<?> invoker, Invocation invocation) {
        // 同步与异步异常主流程已在 invoke / onResponse 中受控处理
    }

    private boolean shouldUnwrapOverload(Invoker<?> invoker, Invocation invocation) {
        var properties = DubboPropertiesHolder.get();
        if (properties != null && (!properties.isEnabled()
                || (properties.getOverload() != null && !properties.getOverload().isEnabled()))) {
            return false;
        }
        if (invoker == null
                || DubboAttachmentSupport.isExplicitProviderSide(invoker)
                || DubboExceptionUtils.isStreamInvocation(invocation)
                || DubboExceptionUtils.isGenericInvocation(invoker, invocation)) {
            return false;
        }
        return !DubboExceptionUtils.hasEffectiveMock(invoker, invocation);
    }

    private BusinessException unwrapOverloadBusinessException(RpcException rpcException, Invocation invocation) {
        String traceId = DubboAttachmentSupport.resolveTraceIdOrNull(invocation, true);
        if (rpcException.getCause() instanceof BusinessException innerBe
                && Integer.valueOf(io.github.atengk.boot.core.code.CommonResultCode.TOO_MANY_REQUESTS.getCode())
                        .equals(innerBe.getCode())) {
            if (!StringUtils.hasText(innerBe.getTraceId()) && StringUtils.hasText(traceId)) {
                innerBe.withTraceId(traceId);
            }
            return innerBe;
        }
        if (DubboExceptionUtils.isOverloadException(rpcException)) {
            io.github.atengk.cloud.dubbo.overload.DubboOverloadFilter.recordOverloadOnce(rpcException, invocation);
            BusinessException be = new BusinessException(
                    io.github.atengk.boot.core.code.CommonResultCode.TOO_MANY_REQUESTS,
                    "服务端并发线程池已耗尽，触发过载保护限流",
                    rpcException
            );
            return StringUtils.hasText(traceId) ? be.withTraceId(traceId) : be;
        }
        return null;
    }

    private boolean shouldTranslate(Invoker<?> invoker, Invocation invocation) {
        var properties = DubboPropertiesHolder.get();
        if (properties == null || !properties.isEnabled() || properties.getException() == null) {
            return false;
        }
        var exceptionProps = properties.getException();
        if (!exceptionProps.isEnabled() || !exceptionProps.isTranslateConsumerRpcException()) {
            return false;
        }
        if (invoker == null
                || DubboAttachmentSupport.isExplicitProviderSide(invoker)
                || DubboExceptionUtils.isStreamInvocation(invocation)
                || DubboExceptionUtils.isGenericInvocation(invoker, invocation)) {
            return false;
        }
        return !DubboExceptionUtils.hasEffectiveMock(invoker, invocation);
    }

    private BusinessException resolveTranslatedException(RpcException rpcException, Invoker<?> invoker, Invocation invocation) {
        String traceId = DubboAttachmentSupport.resolveTraceIdOrNull(invocation, true);
        // 保留内层 Filter 抛出后被 FailoverClusterInvoker 包装的受管 BusinessException（含 429 过载与契约断言异常）
        if (rpcException.getCause() instanceof BusinessException innerBusinessException) {
            if (!StringUtils.hasText(innerBusinessException.getTraceId()) && StringUtils.hasText(traceId)) {
                innerBusinessException.withTraceId(traceId);
            }
            return innerBusinessException;
        }
        BusinessException translated = DubboExceptionUtils.translateConsumerRpcException(rpcException, traceId);
        String serviceName = DubboAttachmentSupport.resolveServiceName(invoker);
        String methodName = DubboExceptionUtils.resolveMethodName(invocation);
        DubboMetricsManager manager = DubboPropertiesHolder.getMetricsManager();
        if (manager == null) {
            manager = DubboMetricsManager.getActiveInstance();
        }
        if (manager != null) {
            manager.recordExceptionTranslated(CommonConstants.CONSUMER_SIDE, "consumer_rpc");
        }
        log.warn("[DUBBO-CONSUMER-EXCEPTION] 消费端 RpcException 因果转译: code={}, rpcCode={}, traceId={}, service={}, method={}, msg={}",
                translated.getCode(), rpcException.getCode(), traceId != null ? traceId : "N/A",
                serviceName, methodName, rpcException.getMessage());
        return translated;
    }
}
