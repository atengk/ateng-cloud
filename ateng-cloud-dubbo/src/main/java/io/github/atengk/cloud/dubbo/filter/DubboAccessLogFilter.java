package io.github.atengk.cloud.dubbo.filter;

import io.github.atengk.boot.core.context.TenantContextHolder;
import io.github.atengk.boot.core.context.UserContextHolder;
import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.cloud.dubbo.properties.AtengDubboLoggingProperties;
import io.github.atengk.cloud.dubbo.properties.AtengDubboProperties;
import io.github.atengk.cloud.dubbo.properties.AtengDubboSlowCallProperties;
import io.github.atengk.cloud.dubbo.support.DubboAttachmentSupport;
import io.github.atengk.cloud.dubbo.support.DubboContextHeaderSupport;
import io.github.atengk.cloud.dubbo.support.DubboExceptionUtils;
import io.github.atengk.cloud.dubbo.support.DubboMaskingSupport;
import io.github.atengk.cloud.dubbo.support.DubboPropertiesHolder;
import io.github.atengk.cloud.dubbo.support.DubboTrafficPropagationSupport;
import org.apache.dubbo.common.constants.CommonConstants;
import org.apache.dubbo.common.extension.Activate;
import org.apache.dubbo.rpc.AsyncRpcResult;
import org.apache.dubbo.rpc.BaseFilter;
import org.apache.dubbo.rpc.Filter;
import org.apache.dubbo.rpc.Invocation;
import org.apache.dubbo.rpc.Invoker;
import org.apache.dubbo.rpc.Result;
import org.apache.dubbo.rpc.RpcContext;
import org.apache.dubbo.rpc.RpcException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;
import org.springframework.util.unit.DataSize;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Dubbo 结构化、防爆且敏感字段深度脱敏的 RPC 访问日志过滤器
 * <p>
 * 支持 4 种运行模式（{@code ateng.cloud.dubbo.logging.mode}）：
 * <ul>
 *     <li>{@code OFF}（默认）：零对象分配直接短路透传；</li>
 *     <li>{@code SUMMARY}：记录调用侧、接口、方法、对端地址、耗时、结果、错误码与上下文追踪标识；</li>
 *     <li>{@code FULL}：在摘要基础上追加深度脱敏且有界截断（默认 4KB）的入参与返回值；</li>
 *     <li>{@code ON_ERROR_OR_SLOW}：正常快速调用静默零输出，仅在异常或慢调用时输出摘要及脱敏入参。</li>
 * </ul>
 * 自动豁免 {@code injvm} 与 {@code StreamObserver} 流式调用，跳过 {@code byte[]} / {@code InputStream} / {@code OutputStream} 序列化。
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
@Activate(group = {CommonConstants.CONSUMER, CommonConstants.PROVIDER}, order = -9150)
public class DubboAccessLogFilter implements Filter, BaseFilter.Listener {

    private static final Logger log = LoggerFactory.getLogger(DubboAccessLogFilter.class);

    private static final String ACCESS_LOG_CONTEXT_KEY = DubboAccessLogFilter.class.getName() + ".CONTEXT";
    private static final long DEFAULT_SLOW_THRESHOLD_MS = 3000L;

    @Override
    public Result invoke(Invoker<?> invoker, Invocation invocation) throws RpcException {
        AtengDubboProperties properties = DubboPropertiesHolder.get();
        if (properties != null && !properties.isEnabled()) {
            return invoker.invoke(invocation);
        }

        AtengDubboLoggingProperties loggingProps = properties != null ? properties.getLogging() : null;
        AtengDubboLoggingProperties.Mode mode = loggingProps != null && loggingProps.getMode() != null
                ? loggingProps.getMode()
                : AtengDubboLoggingProperties.Mode.OFF;
        if (mode == AtengDubboLoggingProperties.Mode.OFF) {
            return invoker.invoke(invocation);
        }

        if (DubboAttachmentSupport.isInjvmProtocol(invoker) || DubboExceptionUtils.isStreamInvocation(invocation)) {
            return invoker.invoke(invocation);
        }

        String serviceName = resolveServiceName(invoker, invocation);
        if (!matchesInterfaceFilters(serviceName, loggingProps)) {
            return invoker.invoke(invocation);
        }

        boolean consumerSide = DubboAttachmentSupport.isConsumerSide(invoker);
        boolean capturePayload = mode == AtengDubboLoggingProperties.Mode.FULL
                || mode == AtengDubboLoggingProperties.Mode.ON_ERROR_OR_SLOW;

        AccessLogContext ctx = new AccessLogContext(
                System.nanoTime(),
                mode,
                resolveSlowThresholdMs(properties),
                resolveMaxPayloadChars(loggingProps),
                loggingProps != null ? loggingProps.getSensitiveFields() : List.of(),
                consumerSide ? CommonConstants.CONSUMER_SIDE : CommonConstants.PROVIDER_SIDE,
                serviceName,
                DubboExceptionUtils.resolveMethodName(invocation),
                resolveRemoteAddress(invoker),
                DubboAttachmentSupport.resolveTraceId(invocation, consumerSide),
                safeOrDash(UserContextHolder.getUserId()),
                safeOrDash(TenantContextHolder.getTenantId()),
                resolveTrafficTagForLog(invocation, properties),
                resolveOriginServiceForLog(invocation),
                capturePayload && invocation != null ? invocation.getArguments() : null
        );
        if (invocation != null) {
            invocation.put(ACCESS_LOG_CONTEXT_KEY, ctx);
        }

        try {
            Result result = invoker.invoke(invocation);
            if (isCompletedResult(result)) {
                Throwable ex = result != null && result.hasException() ? result.getException() : null;
                Object value = (result != null && !result.hasException()) ? result.getValue() : null;
                emitLogIfNeeded(ctx, value, ex, invocation);
            }
            return result;
        } catch (Throwable ex) {
            emitLogIfNeeded(ctx, null, ex, invocation);
            throw ex;
        }
    }

    @Override
    public void onResponse(Result appResponse, Invoker<?> invoker, Invocation invocation) {
        if (invocation == null) {
            return;
        }
        Object raw = invocation.get(ACCESS_LOG_CONTEXT_KEY);
        if (raw instanceof AccessLogContext ctx) {
            Throwable ex = appResponse != null && appResponse.hasException() ? appResponse.getException() : null;
            Object value = (appResponse != null && !appResponse.hasException()) ? appResponse.getValue() : null;
            emitLogIfNeeded(ctx, value, ex, invocation);
        }
    }

    @Override
    public void onError(Throwable t, Invoker<?> invoker, Invocation invocation) {
        if (invocation == null) {
            return;
        }
        Object raw = invocation.get(ACCESS_LOG_CONTEXT_KEY);
        if (raw instanceof AccessLogContext ctx) {
            emitLogIfNeeded(ctx, null, t, invocation);
        }
    }

    private void emitLogIfNeeded(AccessLogContext ctx,
                                 @Nullable Object returnValue,
                                 @Nullable Throwable exception,
                                 @Nullable Invocation invocation) {
        if (!ctx.logged.compareAndSet(false, true)) {
            return;
        }
        if (invocation != null && invocation.get(ACCESS_LOG_CONTEXT_KEY) == ctx) {
            invocation.put(ACCESS_LOG_CONTEXT_KEY, null);
        }

        long elapsedMs = Math.max(0L, TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - ctx.startNanos));
        boolean isError = exception != null;
        boolean isSlow = ctx.slowThresholdMs > 0 && elapsedMs >= ctx.slowThresholdMs;

        if (ctx.mode == AtengDubboLoggingProperties.Mode.ON_ERROR_OR_SLOW && !isError && !isSlow) {
            return;
        }

        String outcome = isError ? "error" : "success";
        String errorCode = resolveErrorCode(exception);

        if (ctx.mode == AtengDubboLoggingProperties.Mode.SUMMARY) {
            if (isError || isSlow) {
                log.warn("[DUBBO-ACCESS] side={}, service={}, method={}, remote={}, elapsedMs={}, outcome={}, errorCode={}, traceId={}, userId={}, tenantId={}, trafficTag={}, originService={}",
                        ctx.side, ctx.serviceName, ctx.methodName, ctx.remoteAddress, elapsedMs,
                        outcome, errorCode, ctx.traceId, ctx.userId, ctx.tenantId, ctx.trafficTag, ctx.originService);
            } else {
                log.info("[DUBBO-ACCESS] side={}, service={}, method={}, remote={}, elapsedMs={}, outcome={}, errorCode={}, traceId={}, userId={}, tenantId={}, trafficTag={}, originService={}",
                        ctx.side, ctx.serviceName, ctx.methodName, ctx.remoteAddress, elapsedMs,
                        outcome, errorCode, ctx.traceId, ctx.userId, ctx.tenantId, ctx.trafficTag, ctx.originService);
            }
            return;
        }

        String maskedArgs = DubboMaskingSupport.formatArguments(ctx.arguments, ctx.maxPayloadChars, ctx.sensitiveFields);
        if (ctx.mode == AtengDubboLoggingProperties.Mode.ON_ERROR_OR_SLOW) {
            String errorDetail = isError ? formatErrorDetail(exception, ctx.maxPayloadChars) : "-";
            log.warn("[DUBBO-ACCESS] side={}, service={}, method={}, remote={}, elapsedMs={}, outcome={}, errorCode={}, traceId={}, userId={}, tenantId={}, trafficTag={}, originService={}, args={}, error={}",
                    ctx.side, ctx.serviceName, ctx.methodName, ctx.remoteAddress, elapsedMs,
                    outcome, errorCode, ctx.traceId, ctx.userId, ctx.tenantId, ctx.trafficTag, ctx.originService,
                    maskedArgs, errorDetail);
            return;
        }

        // FULL 模式：脱敏输出入参 + 出参或异常简述
        String maskedResult = isError
                ? formatErrorDetail(exception, ctx.maxPayloadChars)
                : DubboMaskingSupport.formatReturnValue(returnValue, ctx.maxPayloadChars, ctx.sensitiveFields);
        if (isError || isSlow) {
            log.warn("[DUBBO-ACCESS] side={}, service={}, method={}, remote={}, elapsedMs={}, outcome={}, errorCode={}, traceId={}, userId={}, tenantId={}, trafficTag={}, originService={}, args={}, result={}",
                    ctx.side, ctx.serviceName, ctx.methodName, ctx.remoteAddress, elapsedMs,
                    outcome, errorCode, ctx.traceId, ctx.userId, ctx.tenantId, ctx.trafficTag, ctx.originService,
                    maskedArgs, maskedResult);
        } else {
            log.info("[DUBBO-ACCESS] side={}, service={}, method={}, remote={}, elapsedMs={}, outcome={}, errorCode={}, traceId={}, userId={}, tenantId={}, trafficTag={}, originService={}, args={}, result={}",
                    ctx.side, ctx.serviceName, ctx.methodName, ctx.remoteAddress, elapsedMs,
                    outcome, errorCode, ctx.traceId, ctx.userId, ctx.tenantId, ctx.trafficTag, ctx.originService,
                    maskedArgs, maskedResult);
        }
    }

    private static boolean matchesInterfaceFilters(String serviceName, @Nullable AtengDubboLoggingProperties loggingProps) {
        if (loggingProps == null) {
            return true;
        }
        List<String> excludes = loggingProps.getExcludeInterfaces();
        if (excludes != null && !excludes.isEmpty()
                && DubboContextHeaderSupport.matchesInterfacePattern(serviceName, excludes)) {
            return false;
        }
        List<String> includes = loggingProps.getIncludeInterfaces();
        if (includes != null && !includes.isEmpty()) {
            return DubboContextHeaderSupport.matchesInterfacePattern(serviceName, includes);
        }
        return true;
    }

    private static long resolveSlowThresholdMs(@Nullable AtengDubboProperties properties) {
        AtengDubboSlowCallProperties slowCallProps = properties != null ? properties.getSlowCall() : null;
        if (slowCallProps == null) {
            return DEFAULT_SLOW_THRESHOLD_MS;
        }
        if (!slowCallProps.isEnabled()) {
            return 0L;
        }
        Duration threshold = slowCallProps.getThreshold();
        if (threshold == null) {
            return DEFAULT_SLOW_THRESHOLD_MS;
        }
        long millis = threshold.toMillis();
        return millis > 0 ? millis : 0L;
    }

    private static int resolveMaxPayloadChars(@Nullable AtengDubboLoggingProperties loggingProps) {
        DataSize size = loggingProps != null ? loggingProps.getMaxPayloadLength() : null;
        if (size == null || size.toBytes() <= 0) {
            return DubboMaskingSupport.DEFAULT_MAX_PAYLOAD_CHARS;
        }
        long bytes = size.toBytes();
        return (int) Math.min(Integer.MAX_VALUE, Math.max(64L, bytes));
    }

    private static String resolveErrorCode(@Nullable Throwable exception) {
        if (exception == null) {
            return "-";
        }
        if (exception instanceof BusinessException be && be.getCode() != null) {
            return String.valueOf(be.getCode());
        }
        if (exception instanceof RpcException rpcEx) {
            return "RPC_" + rpcEx.getCode();
        }
        return exception.getClass().getSimpleName();
    }

    private static String formatErrorDetail(@Nullable Throwable exception, int maxChars) {
        if (exception == null) {
            return "-";
        }
        String raw = exception.getClass().getSimpleName()
                + (StringUtils.hasText(exception.getMessage()) ? ": " + exception.getMessage() : "");
        return raw.length() <= maxChars ? raw : raw.substring(0, maxChars) + "...[truncated]";
    }

    private static String resolveRemoteAddress(@Nullable Invoker<?> invoker) {
        try {
            String remote = RpcContext.getServiceContext().getRemoteAddressString();
            if (StringUtils.hasText(remote)) {
                return remote;
            }
        } catch (Throwable ignored) {
            // 离线单测无 ServiceContext 地址时安全回退
        }
        if (invoker != null && invoker.getUrl() != null && StringUtils.hasText(invoker.getUrl().getAddress())) {
            return invoker.getUrl().getAddress();
        }
        return "-";
    }

    private static String resolveTrafficTagForLog(@Nullable Invocation invocation,
                                                  @Nullable AtengDubboProperties properties) {
        String headerName = DubboTrafficPropagationSupport.resolveTrafficHeaderName(
                DubboPropertiesHolder.getEnvironment(),
                properties != null ? properties.getTraffic() : null);
        var snapshot = DubboTrafficPropagationSupport.getSnapshot(headerName);
        if (snapshot != null && snapshot.hasTag()) {
            return snapshot.tag();
        }
        String fromInv = null;
        if (StringUtils.hasText(headerName) && !DubboTrafficPropagationSupport.TRAFFIC_TAG.equals(headerName)) {
            fromInv = DubboAttachmentSupport.getInboundAttachment(invocation, headerName);
        }
        if (!StringUtils.hasText(fromInv)) {
            fromInv = DubboAttachmentSupport.getInboundAttachment(invocation, DubboTrafficPropagationSupport.TRAFFIC_TAG);
        }
        return safeOrDash(fromInv);
    }

    private static String resolveOriginServiceForLog(@Nullable Invocation invocation) {
        String fromMdc = DubboContextHeaderSupport.normalize(MDC.get(DubboContextHeaderSupport.ORIGIN_SERVICE));
        if (fromMdc != null) {
            return fromMdc;
        }
        String fromInv = DubboAttachmentSupport.getInboundAttachment(invocation, DubboContextHeaderSupport.ORIGIN_SERVICE);
        return safeOrDash(fromInv);
    }

    private static String safeOrDash(@Nullable String value) {
        String normalized = DubboContextHeaderSupport.normalize(value);
        return normalized != null ? normalized : "-";
    }

    private static String resolveServiceName(Invoker<?> invoker, Invocation invocation) {
        String serviceName = DubboAttachmentSupport.resolveInterfaceName(invoker);
        if (!StringUtils.hasText(serviceName) && invocation != null && StringUtils.hasText(invocation.getServiceName())) {
            serviceName = invocation.getServiceName();
        }
        return StringUtils.hasText(serviceName) ? serviceName : "unknown";
    }

    private static boolean isCompletedResult(@Nullable Result result) {
        if (result instanceof AsyncRpcResult asyncResult) {
            return asyncResult.getResponseFuture() == null || asyncResult.getResponseFuture().isDone();
        }
        return true;
    }

    private static final class AccessLogContext {
        private final long startNanos;
        private final AtengDubboLoggingProperties.Mode mode;
        private final long slowThresholdMs;
        private final int maxPayloadChars;
        private final List<String> sensitiveFields;
        private final String side;
        private final String serviceName;
        private final String methodName;
        private final String remoteAddress;
        private final String traceId;
        private final String userId;
        private final String tenantId;
        private final String trafficTag;
        private final String originService;
        @Nullable
        private final Object[] arguments;
        private final AtomicBoolean logged = new AtomicBoolean(false);

        private AccessLogContext(long startNanos,
                                 AtengDubboLoggingProperties.Mode mode,
                                 long slowThresholdMs,
                                 int maxPayloadChars,
                                 List<String> sensitiveFields,
                                 String side,
                                 String serviceName,
                                 String methodName,
                                 String remoteAddress,
                                 String traceId,
                                 String userId,
                                 String tenantId,
                                 String trafficTag,
                                 String originService,
                                 @Nullable Object[] arguments) {
            this.startNanos = startNanos;
            this.mode = mode;
            this.slowThresholdMs = slowThresholdMs;
            this.maxPayloadChars = maxPayloadChars;
            this.sensitiveFields = sensitiveFields;
            this.side = side;
            this.serviceName = serviceName;
            this.methodName = methodName;
            this.remoteAddress = remoteAddress;
            this.traceId = traceId;
            this.userId = userId;
            this.tenantId = tenantId;
            this.trafficTag = trafficTag;
            this.originService = originService;
            this.arguments = arguments;
        }
    }
}
