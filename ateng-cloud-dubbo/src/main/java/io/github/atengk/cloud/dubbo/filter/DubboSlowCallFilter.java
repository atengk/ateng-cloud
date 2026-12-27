package io.github.atengk.cloud.dubbo.filter;

import io.github.atengk.cloud.dubbo.metrics.DubboMetricsManager;
import io.github.atengk.cloud.dubbo.properties.AtengDubboMetricsProperties;
import io.github.atengk.cloud.dubbo.properties.AtengDubboProperties;
import io.github.atengk.cloud.dubbo.properties.AtengDubboSlowCallProperties;
import io.github.atengk.cloud.dubbo.support.DubboAttachmentSupport;
import io.github.atengk.cloud.dubbo.support.DubboContextHeaderSupport;
import io.github.atengk.cloud.dubbo.support.DubboExceptionUtils;
import io.github.atengk.cloud.dubbo.support.DubboPropertiesHolder;
import io.github.atengk.cloud.dubbo.support.DubboSlowCallMetrics;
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
import org.springframework.util.StringUtils;

import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Dubbo RPC 全量低基数耗时度量与慢调用告警过滤器
 * <p>
 * 1. 自动豁免 {@code injvm} 本地短路调用与 {@code StreamObserver} 长连接流式调用（Stream Passthrough）；
 * 2. 对单次 Unary RPC 同步与异步响应精准计时（包含 {@code onResponse} / {@code onError} 回调阶段），
 *    并在上报后立即清理 {@link Invocation} 槽位杜绝重试复用时丢失二次计时；
 * 3. 当 {@code metrics.record-rpc-timer=true} 时向 {@link DubboMetricsManager} 上报低基数 {@code dubbo.rpc.calls} Timer；
 * 4. 当耗时达到慢调用阈值且未命中 {@code slow-call.exclude-interfaces} 时，输出结构化 {@code WARN} 日志并累加 {@code dubbo.rpc.slow.calls}。
 * </p>
 *
 * @author Ateng
 * @since 2026-11-12
 */
@Activate(group = {CommonConstants.CONSUMER, CommonConstants.PROVIDER}, order = -9200)
public class DubboSlowCallFilter implements Filter, BaseFilter.Listener {

    private static final Logger log = LoggerFactory.getLogger(DubboSlowCallFilter.class);

    private static final String SLOW_CALL_CONTEXT_KEY = DubboSlowCallFilter.class.getName() + ".CONTEXT";
    private static final Duration DEFAULT_THRESHOLD = Duration.ofMillis(3000);

    @Override
    public Result invoke(Invoker<?> invoker, Invocation invocation) throws RpcException {
        AtengDubboProperties properties = DubboPropertiesHolder.get();
        if (properties != null && !properties.isEnabled()) {
            return invoker.invoke(invocation);
        }

        if (DubboAttachmentSupport.isInjvmProtocol(invoker) || DubboExceptionUtils.isStreamInvocation(invocation)) {
            return invoker.invoke(invocation);
        }

        AtengDubboSlowCallProperties slowCallProps = properties != null ? properties.getSlowCall() : null;
        boolean consumerSide = DubboAttachmentSupport.isConsumerSide(invoker);
        String serviceName = resolveServiceName(invoker, invocation);

        boolean timerActive = isRpcTimerActive(properties);
        long thresholdMs = resolvePositiveThresholdMs(slowCallProps);
        boolean slowCallActive = isSlowCallEnabled(slowCallProps)
                && thresholdMs > 0
                && isSideEnabled(slowCallProps, consumerSide)
                && !(slowCallProps != null
                && DubboContextHeaderSupport.matchesInterfacePattern(serviceName, slowCallProps.getExcludeInterfaces()));

        if (!timerActive && !slowCallActive) {
            return invoker.invoke(invocation);
        }

        SlowCallContext ctx = new SlowCallContext(
                System.nanoTime(),
                thresholdMs,
                slowCallActive,
                timerActive,
                consumerSide ? CommonConstants.CONSUMER_SIDE : CommonConstants.PROVIDER_SIDE,
                serviceName,
                DubboExceptionUtils.resolveMethodName(invocation),
                DubboAttachmentSupport.resolveTraceId(invocation, consumerSide)
        );
        if (invocation != null) {
            invocation.put(SLOW_CALL_CONTEXT_KEY, ctx);
        }

        try {
            Result result = invoker.invoke(invocation);
            if (isCompletedResult(result)) {
                String outcome = (result != null && result.hasException()) ? "error" : "success";
                reportCompletion(ctx, outcome, invocation);
            }
            return result;
        } catch (Throwable ex) {
            reportCompletion(ctx, "error", invocation);
            throw ex;
        }
    }

    @Override
    public void onResponse(Result appResponse, Invoker<?> invoker, Invocation invocation) {
        String outcome = (appResponse != null && appResponse.hasException()) ? "error" : "success";
        reportFromInvocation(invocation, outcome);
    }

    @Override
    public void onError(Throwable t, Invoker<?> invoker, Invocation invocation) {
        reportFromInvocation(invocation, "error");
    }

    private void reportFromInvocation(@Nullable Invocation invocation, String outcome) {
        if (invocation == null) {
            return;
        }
        Object raw = invocation.get(SLOW_CALL_CONTEXT_KEY);
        if (raw instanceof SlowCallContext ctx) {
            reportCompletion(ctx, outcome, invocation);
        }
    }

    private void reportCompletion(SlowCallContext ctx, String outcome, @Nullable Invocation invocation) {
        if (!ctx.reported.compareAndSet(false, true)) {
            return;
        }
        // 清理 Invocation 槽位，避免重试复用 Invocation 对象时丢失二次计时
        if (invocation != null && invocation.get(SLOW_CALL_CONTEXT_KEY) == ctx) {
            invocation.put(SLOW_CALL_CONTEXT_KEY, null);
        }

        long elapsedMs = Math.max(0L, TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - ctx.startNanos));

        if (ctx.timerActive) {
            DubboMetricsManager manager = resolveMetricsManager();
            if (manager != null) {
                manager.recordRpcCall(ctx.side, ctx.serviceName, ctx.methodName, outcome, elapsedMs);
            }
        }

        if (ctx.slowCallActive && elapsedMs >= ctx.thresholdMs) {
            log.warn("[DUBBO-SLOW-CALL] RPC 调用耗时过长: side={}, service={}, method={}, outcome={}, elapsedMs={}, thresholdMs={}, traceId={}",
                    ctx.side, ctx.serviceName, ctx.methodName, outcome, elapsedMs, ctx.thresholdMs, ctx.traceId);
            if (DubboMetricsManager.isMicrometerPresent()) {
                DubboSlowCallMetrics.recordSlowCall(ctx.side, ctx.serviceName, ctx.methodName, outcome);
            } else {
                DubboMetricsManager manager = resolveMetricsManager();
                if (manager != null) {
                    manager.recordSlowCall(ctx.side, ctx.serviceName, ctx.methodName, outcome);
                }
            }
        }
    }

    @Nullable
    private static DubboMetricsManager resolveMetricsManager() {
        DubboMetricsManager manager = DubboPropertiesHolder.getMetricsManager();
        return manager != null ? manager : DubboMetricsManager.getActiveInstance();
    }

    private boolean isSlowCallEnabled(@Nullable AtengDubboSlowCallProperties slowCallProps) {
        return slowCallProps == null || slowCallProps.isEnabled();
    }

    private boolean isRpcTimerActive(@Nullable AtengDubboProperties properties) {
        AtengDubboMetricsProperties metricsProps = properties != null ? properties.getMetrics() : null;
        if (metricsProps != null && (!metricsProps.isEnabled() || !metricsProps.isRecordRpcTimer())) {
            return false;
        }
        return resolveMetricsManager() != null;
    }

    private boolean isSideEnabled(@Nullable AtengDubboSlowCallProperties slowCallProps, boolean consumerSide) {
        if (slowCallProps == null) {
            return true;
        }
        return consumerSide ? slowCallProps.isIncludeConsumer() : slowCallProps.isIncludeProvider();
    }

    private long resolvePositiveThresholdMs(@Nullable AtengDubboSlowCallProperties slowCallProps) {
        Duration threshold = slowCallProps != null ? slowCallProps.getThreshold() : DEFAULT_THRESHOLD;
        return threshold != null ? threshold.toMillis() : 0L;
    }

    private boolean isCompletedResult(@Nullable Result result) {
        if (result instanceof AsyncRpcResult asyncResult) {
            return asyncResult.getResponseFuture() == null || asyncResult.getResponseFuture().isDone();
        }
        return true;
    }

    private String resolveServiceName(Invoker<?> invoker, Invocation invocation) {
        String serviceName = DubboAttachmentSupport.resolveInterfaceName(invoker);
        if (!StringUtils.hasText(serviceName) && invocation != null && StringUtils.hasText(invocation.getServiceName())) {
            serviceName = invocation.getServiceName();
        }
        return StringUtils.hasText(serviceName) ? serviceName : "unknown";
    }

    private static final class SlowCallContext {
        private final long startNanos;
        private final long thresholdMs;
        private final boolean slowCallActive;
        private final boolean timerActive;
        private final String side;
        private final String serviceName;
        private final String methodName;
        private final String traceId;
        private final AtomicBoolean reported = new AtomicBoolean(false);

        private SlowCallContext(long startNanos,
                                long thresholdMs,
                                boolean slowCallActive,
                                boolean timerActive,
                                String side,
                                String serviceName,
                                String methodName,
                                String traceId) {
            this.startNanos = startNanos;
            this.thresholdMs = thresholdMs;
            this.slowCallActive = slowCallActive;
            this.timerActive = timerActive;
            this.side = side;
            this.serviceName = serviceName;
            this.methodName = methodName;
            this.traceId = traceId;
        }
    }
}
