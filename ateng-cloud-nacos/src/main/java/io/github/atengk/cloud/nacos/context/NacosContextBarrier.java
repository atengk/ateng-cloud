package io.github.atengk.cloud.nacos.context;

import io.github.atengk.boot.core.context.AsyncContext;
import io.github.atengk.boot.core.context.AsyncContextSnapshotProvider;
import io.github.atengk.boot.core.context.TenantContextHolder;
import io.github.atengk.boot.core.context.UserContextHolder;
import io.github.atengk.boot.core.util.IdUtil;
import org.slf4j.MDC;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.function.Function;

/**
 * Nacos 全链路上下文隔离屏障 (Context Barrier)
 *
 * <p>基于底座 {@link AsyncContext} 构建确定性快照捕获与 LIFO 逆序恢复防线，覆盖四维核心上下文
 * （MDC 链路追踪、User 身份与 RunAs 栈、Tenant 租户与 ignoreTenant 深度）及全部
 * {@code AsyncContextSnapshotProvider} SPI 扩展维度，提供两种对称执行模式：
 * <ul>
 *     <li><b>同步延续模式</b>（{@link #run} / {@link #call} / {@link #callWithTrace}）：
 *     用于配置热更等可能由业务请求线程同步触发的场景，保留调用方既有用户/租户/MDC 上下文并按需补齐 traceId，出口无损恢复现场；</li>
 *     <li><b>异步洁净隔离模式</b>（{@link #runIsolated} / {@link #callIsolated} / {@link #callIsolatedWithTrace}）：
 *     用于 Nacos SDK 后台回调（配置监听、实例订阅、gRPC 连接事件），进入前先保存工作线程现场并强制清空用户/租户/MDC，
 *     仅注入全新独立 traceId，避免复用线程池残留跨租户污染，出口按严格 LIFO 恢复原线程现场。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-11-11
 */
public final class NacosContextBarrier {

    public static final String MDC_TRACE_ID_KEY = "traceId";

    @Nullable
    private static final Method GET_SNAPSHOT_PROVIDERS_METHOD = resolveGetSnapshotProvidersMethod();

    @Nullable
    private static final Field PROVIDERS_FIELD = GET_SNAPSHOT_PROVIDERS_METHOD == null ? resolveProvidersField() : null;

    private NacosContextBarrier() {
    }

    /**
     * 在同步延续上下文隔离屏障中执行无返回值任务
     *
     * @param action 待执行的任务
     */
    public static void run(Runnable action) {
        run(null, action);
    }

    /**
     * 在同步延续上下文隔离屏障中执行无返回值任务（支持指定 traceId）
     *
     * @param customTraceId 指定的 traceId (若为空则沿用已有或自动生成)
     * @param action        待执行的任务
     */
    public static void run(@Nullable String customTraceId, Runnable action) {
        if (action == null) {
            return;
        }
        call(customTraceId, () -> {
            action.run();
            return null;
        });
    }

    /**
     * 在同步延续上下文隔离屏障中执行带返回值任务
     *
     * @param action 待执行的任务
     * @param <T>    返回值类型
     * @return 任务返回值
     */
    public static <T> T call(Callable<T> action) {
        return call(null, action);
    }

    /**
     * 在同步延续上下文隔离屏障中执行带返回值任务（支持指定 traceId）
     *
     * @param customTraceId 指定的 traceId (若为空则沿用已有或自动生成)
     * @param action        待执行的任务
     * @param <T>           返回值类型
     * @return 任务返回值
     */
    public static <T> T call(@Nullable String customTraceId, Callable<T> action) {
        if (action == null) {
            return null;
        }
        return callWithTrace(customTraceId, traceId -> invokeCallable(action));
    }

    /**
     * 在同步延续上下文隔离屏障中执行任务并将当前激活的 traceId 透传给回调
     *
     * @param action 接收当前激活 traceId 的任务函数
     * @param <T>    返回值类型
     * @return 任务返回值
     */
    public static <T> T callWithTrace(Function<String, T> action) {
        return callWithTrace(null, action);
    }

    /**
     * 在同步延续上下文隔离屏障中执行任务并将当前激活的 traceId 透传给回调（支持指定 traceId）
     *
     * @param customTraceId 指定的 traceId (若为空则沿用已有或自动生成)
     * @param action        接收当前激活 traceId 的任务函数
     * @param <T>           返回值类型
     * @return 任务返回值
     */
    public static <T> T callWithTrace(@Nullable String customTraceId, Function<String, T> action) {
        if (action == null) {
            return null;
        }

        // 1. 通过底座 AsyncContext.capturePrevious() 纯净克隆原线程全维度现场（不触发 SPI 默认值回退污染）
        AsyncContext.ContextSnapshot previous = AsyncContext.capturePrevious();
        String existingTraceId = MDC.get(MDC_TRACE_ID_KEY);
        String activeTraceId = StringUtils.hasText(customTraceId)
                ? customTraceId
                : (StringUtils.hasText(existingTraceId) ? existingTraceId : IdUtil.simpleUUID());

        try {
            if (StringUtils.hasText(customTraceId) || !StringUtils.hasText(existingTraceId)) {
                MDC.put(MDC_TRACE_ID_KEY, activeTraceId);
            }
            return action.apply(activeTraceId);
        } finally {
            // 2. 严格 LIFO 逆序恢复全部维度（Extensions -> Tenant -> User -> MDC）
            previous.restore();
        }
    }

    /**
     * 在异步洁净隔离屏障中执行无返回值任务（清空用户/租户/MDC 后注入全新 traceId，出口无损还原原线程现场）
     *
     * @param action 待执行的异步回调任务
     */
    public static void runIsolated(Runnable action) {
        runIsolated(null, action);
    }

    /**
     * 在异步洁净隔离屏障中执行无返回值任务（支持指定 traceId）
     *
     * @param customTraceId 指定的 traceId（为空时自动生成全新 32 位 traceId）
     * @param action        待执行的异步回调任务
     */
    public static void runIsolated(@Nullable String customTraceId, Runnable action) {
        if (action == null) {
            return;
        }
        callIsolatedWithTrace(customTraceId, traceId -> {
            action.run();
            return null;
        });
    }

    /**
     * 在异步洁净隔离屏障中执行带返回值任务
     *
     * @param action 待执行的异步回调任务
     * @param <T>    返回值类型
     * @return 任务返回值
     */
    public static <T> T callIsolated(Callable<T> action) {
        return callIsolated(null, action);
    }

    /**
     * 在异步洁净隔离屏障中执行带返回值任务（支持指定 traceId）
     *
     * @param customTraceId 指定的 traceId（为空时自动生成全新 32 位 traceId）
     * @param action        待执行的异步回调任务
     * @param <T>           返回值类型
     * @return 任务返回值
     */
    public static <T> T callIsolated(@Nullable String customTraceId, Callable<T> action) {
        if (action == null) {
            return null;
        }
        return callIsolatedWithTrace(customTraceId, traceId -> invokeCallable(action));
    }

    /**
     * 在异步洁净隔离屏障中执行任务并将全新 traceId 透传给回调
     *
     * <p>与同步模式的区别：即使工作线程或同线程回调入口残留了其他租户/用户上下文，
     * 进入回调前均先强制清空，彻底杜绝 Nacos 异步推送误继承业务请求身份或租户标识。</p>
     *
     * @param customTraceId 指定的 traceId（为空时自动生成）
     * @param action        接收当前激活 traceId 的任务函数
     * @param <T>           返回值类型
     * @return 任务返回值
     */
    public static <T> T callIsolatedWithTrace(@Nullable String customTraceId, Function<String, T> action) {
        if (action == null) {
            return null;
        }

        // 1. 捕获原线程现场，确保出口按严格 LIFO 逆序无损复原
        AsyncContext.ContextSnapshot previous = AsyncContext.capturePrevious();
        String activeTraceId = StringUtils.hasText(customTraceId) ? customTraceId : IdUtil.simpleUUID();

        try {
            // 2. 清空工作线程可能残留的核心与全部 SPI 扩展维度业务上下文，构造洁净后台执行沙箱
            MDC.clear();
            UserContextHolder.clear();
            TenantContextHolder.clear();
            clearExtensionSnapshotProviders();
            MDC.put(MDC_TRACE_ID_KEY, activeTraceId);
            return action.apply(activeTraceId);
        } finally {
            // 3. 确定性还原原线程执行前现场
            previous.restore();
        }
    }

    private static void clearExtensionSnapshotProviders() {
        List<AsyncContextSnapshotProvider> providers = resolveRegisteredSnapshotProviders();
        if (providers == null || providers.isEmpty()) {
            return;
        }
        for (AsyncContextSnapshotProvider provider : providers) {
            if (provider != null) {
                try {
                    provider.restore(null);
                } catch (Throwable ignored) {
                    // 单个扩展维度的清理异常不影响隔离主流程，出口仍由 previous.restore() 兜底
                }
            }
        }
    }

    /**
     * 兼容获取底座 AsyncContext 已注册的扩展上下文提供者：
     * 优先调用公开方法 {@code getSnapshotProviders()}，在旧版发布态 {@code ateng-boot-core:1.2.2} 上自动回退读取 {@code PROVIDERS} 列表
     */
    @SuppressWarnings("unchecked")
    private static List<AsyncContextSnapshotProvider> resolveRegisteredSnapshotProviders() {
        try {
            if (GET_SNAPSHOT_PROVIDERS_METHOD != null) {
                Object result = GET_SNAPSHOT_PROVIDERS_METHOD.invoke(null);
                if (result instanceof List<?> list) {
                    return (List<AsyncContextSnapshotProvider>) list;
                }
            } else if (PROVIDERS_FIELD != null) {
                Object result = PROVIDERS_FIELD.get(null);
                if (result instanceof List<?> list) {
                    return (List<AsyncContextSnapshotProvider>) list;
                }
            }
        } catch (Throwable ignored) {
            // 降级跳过，不影响核心四维隔离与 previous.restore() 恢复
        }
        return Collections.emptyList();
    }

    @Nullable
    private static Method resolveGetSnapshotProvidersMethod() {
        try {
            return AsyncContext.class.getMethod("getSnapshotProviders");
        } catch (NoSuchMethodException ex) {
            return null;
        }
    }

    @Nullable
    private static Field resolveProvidersField() {
        try {
            Field field = AsyncContext.class.getDeclaredField("PROVIDERS");
            field.setAccessible(true);
            return field;
        } catch (Throwable ex) {
            return null;
        }
    }

    private static <T> T invokeCallable(Callable<T> action) {
        try {
            return action.call();
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalStateException("NacosContextBarrier action execution failed: " + e.getMessage(), e);
        }
    }
}
