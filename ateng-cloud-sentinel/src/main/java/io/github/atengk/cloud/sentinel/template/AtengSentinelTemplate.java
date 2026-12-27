package io.github.atengk.cloud.sentinel.template;

import com.alibaba.csp.sentinel.AsyncEntry;
import com.alibaba.csp.sentinel.Constants;
import com.alibaba.csp.sentinel.Entry;
import com.alibaba.csp.sentinel.EntryType;
import com.alibaba.csp.sentinel.SphU;
import com.alibaba.csp.sentinel.Tracer;
import com.alibaba.csp.sentinel.context.ContextUtil;
import com.alibaba.csp.sentinel.slots.block.BlockException;
import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.cloud.sentinel.code.SentinelResultCode;
import io.github.atengk.cloud.sentinel.endpoint.SentinelBlockCounter;
import io.github.atengk.cloud.sentinel.fallback.SentinelBlockTracked;
import io.github.atengk.cloud.sentinel.policy.SentinelTracePolicy;
import io.github.atengk.cloud.sentinel.util.SentinelServletUtil;
import org.springframework.util.StringUtils;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Sentinel 受管编程式流量防卫门面（Programmatic Defense Facade）
 *
 * <p>面向消息消费、定时任务、异步编排、细粒度内部服务块等非 Web/非 Feign 场景提供对称、安全、零样板的 Sentinel 保护：
 * <ul>
 *     <li><b>同步执行与热点参数</b>：统一封装 {@code SphU.entry} 与 {@code finally} 确定性 {@code entry.exit()}，
 *     支持指定 {@link EntryType}、调用源 {@code origin}、热点参数 {@code params} 与自定义阻断兜底；</li>
 *     <li><b>异步 {@link CompletableFuture} 保护</b>：基于原生 {@code SphU.asyncEntry} 实现异步资源占坑，
 *     在异步完成回调（含异常完成与同步抛错路径）中严格仅退出一次，杜绝并发线程数计数泄漏；</li>
 *     <li><b>统一对称异常豁免</b>：内置 {@link SentinelTracePolicy}，默认不将常规 {@link BusinessException} 计入熔断故障统计；</li>
 *     <li><b>受管阻断转译与防重计数</b>：默认阻断时联动 {@link SentinelBlockCounter} 并抛出实现 {@link SentinelBlockTracked}
 *     的强类型 {@link BusinessException}（保留完整 {@link BlockException} 因果链），防止上层切面重复计数。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class AtengSentinelTemplate {

    private static final String DEFAULT_TEMPLATE_CONTEXT = "ateng_sentinel_template_context";

    private final SentinelTracePolicy tracePolicy;
    private final SentinelBlockCounter blockCounter;

    public AtengSentinelTemplate(SentinelTracePolicy tracePolicy, SentinelBlockCounter blockCounter) {
        this.tracePolicy = tracePolicy != null ? tracePolicy : new SentinelTracePolicy(null);
        this.blockCounter = blockCounter;
    }

    /**
     * 以默认出站类型（{@link EntryType#OUT}）保护同步代码块，被阻断时抛出受管 {@link BusinessException}
     *
     * @param resource Sentinel 资源名称（不能为空白）
     * @param action   受保护业务动作
     * @param <T>      返回值类型
     * @return 业务执行结果
     */
    public <T> T execute(String resource, Supplier<T> action) {
        return execute(resource, EntryType.OUT, null, action, null);
    }

    /**
     * 保护同步代码块，并指定触发阻断时的柔性降级回调
     *
     * @param resource      Sentinel 资源名称
     * @param action        受保护业务动作
     * @param blockFallback 阻断降级回调（为空时默认抛出受管 {@link BusinessException}）
     * @param <T>           返回值类型
     * @return 正常或降级结果
     */
    public <T> T execute(String resource, Supplier<T> action, Function<BlockException, T> blockFallback) {
        return execute(resource, EntryType.OUT, null, action, blockFallback);
    }

    /**
     * 携带热点参数执行受保护同步代码块（支撑 {@code ParamFlowRule} 热点参数限流）
     *
     * @param resource Sentinel 资源名称
     * @param action   受保护业务动作
     * @param params   热点参数数组
     * @param <T>      返回值类型
     * @return 业务执行结果
     */
    public <T> T executeWithParams(String resource, Supplier<T> action, Object... params) {
        return execute(resource, EntryType.OUT, null, action, null, params);
    }

    /**
     * 全参数同步保护入口：支持指定 {@link EntryType}、调用源 {@code origin}、阻断降级回调与热点参数
     *
     * @param resource      Sentinel 资源名称（不能为空白）
     * @param entryType     流量方向（为空默认 {@link EntryType#OUT}）
     * @param origin        调用来源标识（非空且当前线程无上下文时自动建立带 origin 的临时上下文并在出口清理）
     * @param action        受保护业务动作
     * @param blockFallback 阻断降级回调（为空时抛出携带原始因果链的受管 {@link BusinessException}）
     * @param params        可选热点参数
     * @param <T>           返回值类型
     * @return 正常或降级结果
     */
    public <T> T execute(
            String resource,
            EntryType entryType,
            String origin,
            Supplier<T> action,
            Function<BlockException, T> blockFallback,
            Object... params) {
        String safeResource = requireResource(resource);
        Objects.requireNonNull(action, "action must not be null");
        EntryType effectiveType = entryType != null ? entryType : EntryType.OUT;
        Object[] safeParams = params != null ? params : new Object[0];

        boolean enteredContext = enterContextIfNeeded(safeResource, origin);
        Entry entry = null;
        try {
            entry = SphU.entry(safeResource, effectiveType, 1, safeParams);
            return action.get();
        } catch (BlockException blockEx) {
            boolean counted = recordBlock(blockEx, safeResource, origin);
            if (blockFallback != null) {
                return blockFallback.apply(blockEx);
            }
            throw toManagedBlockException(safeResource, blockEx, counted);
        } catch (Throwable ex) {
            if (tracePolicy.shouldTrace(ex)) {
                Tracer.traceEntry(ex, entry);
            }
            throw sneakyRethrow(ex);
        } finally {
            if (entry != null) {
                entry.exit(1, safeParams);
            }
            if (enteredContext) {
                ContextUtil.exit();
            }
        }
    }

    /**
     * 保护无返回值同步代码块
     *
     * @param resource Sentinel 资源名称
     * @param action   受保护无返回值动作
     */
    public void executeVoid(String resource, Runnable action) {
        executeVoid(resource, EntryType.OUT, null, action, null);
    }

    /**
     * 全参数无返回值同步保护入口
     *
     * @param resource      Sentinel 资源名称
     * @param entryType     流量方向
     * @param origin        调用源标识
     * @param action        受保护无返回值动作
     * @param blockFallback 阻断处理回调（为空时抛出受管 {@link BusinessException}）
     * @param params        可选热点参数
     */
    public void executeVoid(
            String resource,
            EntryType entryType,
            String origin,
            Runnable action,
            Consumer<BlockException> blockFallback,
            Object... params) {
        Objects.requireNonNull(action, "action must not be null");
        execute(resource, entryType, origin, () -> {
            action.run();
            return null;
        }, blockFallback != null ? blockEx -> {
            blockFallback.accept(blockEx);
            return null;
        } : null, params);
    }

    /**
     * 基于 Sentinel {@link SphU#asyncEntry} 保护异步 {@link CompletableFuture} 任务
     *
     * @param resource Sentinel 资源名称
     * @param action   返回异步 Future 的业务动作
     * @param <T>      异步结果类型
     * @return 受 Sentinel 完整生命周期守护的 {@link CompletableFuture}
     */
    public <T> CompletableFuture<T> executeAsync(String resource, Supplier<CompletableFuture<T>> action) {
        return executeAsync(resource, EntryType.OUT, null, action, null);
    }

    /**
     * 全参数异步保护入口：支持指定 {@link EntryType}、调用源 {@code origin}、异步阻断降级回调与热点参数
     *
     * @param resource      Sentinel 资源名称
     * @param entryType     流量方向
     * @param origin        调用源标识
     * @param action        返回异步 Future 的业务动作
     * @param blockFallback 阻断降级回调（为空时返回携带受管 {@link BusinessException} 的失败 Future）
     * @param params        可选热点参数
     * @param <T>           异步结果类型
     * @return 受 Sentinel 异步入口保护的 {@link CompletableFuture}
     */
    public <T> CompletableFuture<T> executeAsync(
            String resource,
            EntryType entryType,
            String origin,
            Supplier<CompletableFuture<T>> action,
            Function<BlockException, CompletableFuture<T>> blockFallback,
            Object... params) {
        String safeResource = requireResource(resource);
        Objects.requireNonNull(action, "action must not be null");
        EntryType effectiveType = entryType != null ? entryType : EntryType.OUT;
        Object[] safeParams = params != null ? params : new Object[0];

        boolean enteredContext = enterContextIfNeeded(safeResource, origin);
        AsyncEntry asyncEntry = null;
        AtomicBoolean exited = new AtomicBoolean(false);
        try {
            try {
                asyncEntry = SphU.asyncEntry(safeResource, effectiveType, 1, safeParams);
            } catch (BlockException blockEx) {
                boolean counted = recordBlock(blockEx, safeResource, origin);
                if (blockFallback != null) {
                    CompletableFuture<T> fallbackFuture = blockFallback.apply(blockEx);
                    return fallbackFuture != null ? fallbackFuture : CompletableFuture.completedFuture(null);
                }
                return CompletableFuture.failedFuture(toManagedBlockException(safeResource, blockEx, counted));
            }

            // AsyncEntry 已自动从当前线程 Context 剥离，动作提交完成后在统一 finally 中确定性退出本次临时上下文
            CompletableFuture<T> future = action.get();
            if (future == null) {
                exitAsyncEntryOnce(asyncEntry, exited, safeParams);
                return CompletableFuture.completedFuture(null);
            }
            AsyncEntry capturedEntry = asyncEntry;
            return future.whenComplete((result, ex) -> {
                try {
                    if (ex != null && tracePolicy.shouldTrace(ex)) {
                        Throwable unwrapped = SentinelTracePolicy.unwrapTransparentWrappers(ex);
                        Tracer.traceEntry(unwrapped != null ? unwrapped : ex, capturedEntry);
                    }
                } finally {
                    exitAsyncEntryOnce(capturedEntry, exited, safeParams);
                }
            });
        } catch (Throwable syncEx) {
            if (asyncEntry != null) {
                try {
                    if (tracePolicy.shouldTrace(syncEx)) {
                        Tracer.traceEntry(syncEx, asyncEntry);
                    }
                } finally {
                    exitAsyncEntryOnce(asyncEntry, exited, safeParams);
                }
                return CompletableFuture.failedFuture(syncEx);
            }
            throw sneakyRethrow(syncEx);
        } finally {
            if (enteredContext) {
                ContextUtil.exit();
            }
        }
    }

    private static void exitAsyncEntryOnce(AsyncEntry asyncEntry, AtomicBoolean exited, Object[] params) {
        if (asyncEntry != null && exited.compareAndSet(false, true)) {
            asyncEntry.exit(1, params);
        }
    }

    private static boolean enterContextIfNeeded(String resource, String origin) {
        if (ContextUtil.getContext() != null) {
            return false;
        }
        String safeContextName = Constants.CONTEXT_DEFAULT_NAME.equals(resource)
                ? DEFAULT_TEMPLATE_CONTEXT
                : resource;
        String safeOrigin = StringUtils.hasText(origin) ? origin.trim() : "";
        ContextUtil.enter(safeContextName, safeOrigin);
        return true;
    }

    private boolean recordBlock(BlockException blockEx, String resource, String origin) {
        if (blockCounter == null) {
            return false;
        }
        blockCounter.recordBlock(
                blockEx,
                resource,
                "programmatic",
                SentinelServletUtil.resolveTraceId(),
                StringUtils.hasText(origin) ? origin.trim() : null);
        return true;
    }

    private static BusinessException toManagedBlockException(String resource, BlockException blockEx, boolean counted) {
        SentinelResultCode resultCode = SentinelServletUtil.determineResultCode(blockEx);
        String ruleType = SentinelServletUtil.determineRuleType(resultCode);
        return new TrackedTemplateBlockException(
                resultCode,
                "Sentinel 编程式资源 [" + resource + "] 触发防卫阻断 (" + ruleType + ")",
                blockEx,
                counted);
    }

    private static String requireResource(String resource) {
        if (!StringUtils.hasText(resource)) {
            throw new IllegalArgumentException("Sentinel resource name must not be blank");
        }
        return resource.trim();
    }

    private static RuntimeException sneakyRethrow(Throwable ex) {
        if (ex instanceof RuntimeException runtimeException) {
            return runtimeException;
        }
        if (ex instanceof Error error) {
            throw error;
        }
        return new IllegalStateException("Unexpected checked exception in AtengSentinelTemplate", ex);
    }

    private static final class TrackedTemplateBlockException extends BusinessException implements SentinelBlockTracked {

        private final boolean sourceCounted;

        private TrackedTemplateBlockException(
                SentinelResultCode resultCode,
                String message,
                Throwable cause,
                boolean sourceCounted) {
            super(resultCode, message, cause);
            this.sourceCounted = sourceCounted;
        }

        @Override
        public boolean isSourceCounted() {
            return sourceCounted;
        }
    }
}
