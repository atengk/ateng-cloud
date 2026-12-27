package io.github.atengk.cloud.traffic.context;

import com.alibaba.ttl.TransmittableThreadLocal;
import io.github.atengk.cloud.traffic.constant.TrafficConstants;
import org.slf4j.MDC;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;

import java.util.Objects;
import java.util.function.Supplier;

/**
 * 流量染色与泳道状态线程上下文持有者
 *
 * <p>核心治理语义：
 * 1. 基于 {@link TransmittableThreadLocal} 存储当前线程的流量染色上下文，支持异步多线程池穿透；
 * 2. 具备与 SLF4J MDC 三元组双向联动机制：写入/清理时同步维护 {@code X-Traffic-Tag}、{@code X-Traffic-Lane}、{@code X-Traffic-Rule}；
 * 3. 具备纯只读无副作用 MDC 兜底防线：当 TTL 缺失但 MDC 存在标签时动态合成上下文返回，绝不反向污染工作线程 TTL；
 * 4. 严守确定性生命周期契约：提供 {@link #captureSnapshot()}、{@link #restoreSnapshot(TrafficSnapshot)}、
 *    {@link #openScope(TrafficContext)} 与 {@link #clear()}，确保嵌套切换与过滤器出口 100% 无损恢复。</p>
 *
 * @author Ateng
 * @since 2026-10-29
 */
public final class TrafficContextHolder {

    private static final TransmittableThreadLocal<TrafficContext> CONTEXT_HOLDER = new TransmittableThreadLocal<>();

    private TrafficContextHolder() {
    }

    /**
     * 设置完整的流量染色上下文，并同步三元组至 MDC（为空字段主动清理对应 MDC 键防止新旧混合污染）
     *
     * @param context 流量上下文，为 null 或无有效标签时自动执行清理
     */
    public static void setContext(@Nullable TrafficContext context) {
        if (context == null || !context.hasTag()) {
            clear();
            return;
        }
        CONTEXT_HOLDER.set(context);
        MDC.put(TrafficConstants.MDC_TRAFFIC_TAG, context.getTag());
        syncMdcKey(TrafficConstants.MDC_TRAFFIC_LANE, context.getLaneName());
        syncMdcKey(TrafficConstants.MDC_TRAFFIC_RULE, context.getMatchedRule());
    }

    /**
     * 便捷设置流量标签，并同步至 MDC
     *
     * @param tag 流量标签
     */
    public static void setTag(@Nullable String tag) {
        if (!StringUtils.hasText(tag)) {
            clear();
            return;
        }
        setContext(TrafficContext.of(tag));
    }

    /**
     * 便捷设置流量泳道三元组（Tag / Lane / Rule），并同步至 MDC
     *
     * @param tag         流量染色标签
     * @param laneName    所属泳道名称（可选）
     * @param matchedRule 命中规则标识（可选）
     */
    public static void setTriad(@Nullable String tag, @Nullable String laneName, @Nullable String matchedRule) {
        if (!StringUtils.hasText(tag)) {
            clear();
            return;
        }
        setContext(TrafficContext.of(tag, laneName, matchedRule));
    }

    /**
     * 纯净读取当前线程显式绑定的流量上下文（不触发 MDC 兜底回退，专供异步现场暂存与防污染恢复）
     *
     * @return 当前显式绑定的流量上下文，未绑定时返回 null
     */
    @Nullable
    public static TrafficContext getExplicitContext() {
        TrafficContext context = CONTEXT_HOLDER.get();
        return (context != null && context.hasTag()) ? context : null;
    }

    /**
     * 获取当前线程的流量染色上下文
     *
     * <p>优先读取 TTL；若 TTL 为空则只读探测 SLF4J MDC 合成上下文返回，不向 TTL 反向写入，杜绝工作线程隐式残留。</p>
     *
     * @return 当前流量上下文，无标签时返回 null
     */
    @Nullable
    public static TrafficContext getContext() {
        TrafficContext context = CONTEXT_HOLDER.get();
        if (context != null && context.hasTag()) {
            return context;
        }
        String mdcTag = MDC.get(TrafficConstants.MDC_TRAFFIC_TAG);
        if (StringUtils.hasText(mdcTag)) {
            String trimmedTag = mdcTag.trim();
            String mdcLane = MDC.get(TrafficConstants.MDC_TRAFFIC_LANE);
            String mdcRule = MDC.get(TrafficConstants.MDC_TRAFFIC_RULE);
            if (context != null) {
                return new TrafficContext(
                        trimmedTag,
                        StringUtils.hasText(context.getLaneName()) ? context.getLaneName() : mdcLane,
                        StringUtils.hasText(context.getMatchedRule()) ? context.getMatchedRule() : mdcRule,
                        context.getMetadata());
            }
            return TrafficContext.of(trimmedTag, mdcLane, mdcRule);
        }
        return null;
    }

    /**
     * 获取当前流量染色标签
     *
     * @return 流量标签字符串，无标签时返回 null
     */
    @Nullable
    public static String getTag() {
        TrafficContext context = getContext();
        return context != null ? context.getTag() : null;
    }

    /**
     * 获取当前流量所属泳道名称
     *
     * @return 泳道名称，无则返回 null
     */
    @Nullable
    public static String getLaneName() {
        TrafficContext context = getContext();
        return context != null ? context.getLaneName() : null;
    }

    /**
     * 获取当前命中的分流规则标识
     *
     * @return 规则标识，无则返回 null
     */
    @Nullable
    public static String getMatchedRule() {
        TrafficContext context = getContext();
        return context != null ? context.getMatchedRule() : null;
    }

    /**
     * 清理当前线程的流量上下文与三元组 MDC 标记
     */
    public static void clear() {
        CONTEXT_HOLDER.remove();
        MDC.remove(TrafficConstants.MDC_TRAFFIC_TAG);
        MDC.remove(TrafficConstants.MDC_TRAFFIC_LANE);
        MDC.remove(TrafficConstants.MDC_TRAFFIC_RULE);
    }

    /**
     * 便捷别名清理接口
     */
    public static void remove() {
        clear();
    }

    /**
     * 纯净捕获当前线程的流量上下文与三元组 MDC 现场快照，用于无损嵌套还原
     *
     * @return 当前线程现场快照
     */
    public static TrafficSnapshot captureSnapshot() {
        return new TrafficSnapshot(
                CONTEXT_HOLDER.get(),
                MDC.get(TrafficConstants.MDC_TRAFFIC_TAG),
                MDC.get(TrafficConstants.MDC_TRAFFIC_LANE),
                MDC.get(TrafficConstants.MDC_TRAFFIC_RULE)
        );
    }

    /**
     * 按快照无损恢复当前线程的流量上下文与三元组 MDC 状态
     *
     * @param snapshot 预先通过 {@link #captureSnapshot()} 捕获的快照，为 null 时彻底清理
     */
    public static void restoreSnapshot(@Nullable TrafficSnapshot snapshot) {
        if (snapshot == null) {
            clear();
            return;
        }
        if (snapshot.context() != null && snapshot.context().hasTag()) {
            CONTEXT_HOLDER.set(snapshot.context());
        } else {
            CONTEXT_HOLDER.remove();
        }
        syncMdcKey(TrafficConstants.MDC_TRAFFIC_TAG, snapshot.mdcTag());
        syncMdcKey(TrafficConstants.MDC_TRAFFIC_LANE, snapshot.mdcLane());
        syncMdcKey(TrafficConstants.MDC_TRAFFIC_RULE, snapshot.mdcRule());
    }

    /**
     * 开启确定性流量上下文作用域，配合 {@code try-with-resources} 使用并在关闭时 100% 无损还原前置现场
     *
     * @param context 作用域内生效的流量上下文（null 表示临时切至无标基线）
     * @return 自动关闭作用域句柄
     */
    public static TrafficScope openScope(@Nullable TrafficContext context) {
        TrafficSnapshot previous = captureSnapshot();
        setContext(context);
        return () -> restoreSnapshot(previous);
    }

    /**
     * 开启确定性流量标签作用域，配合 {@code try-with-resources} 使用并在关闭时 100% 无损还原前置现场
     *
     * @param tag 作用域内生效的流量标签（null 或空白表示临时切至无标基线）
     * @return 自动关闭作用域句柄
     */
    public static TrafficScope openScope(@Nullable String tag) {
        return openScope(StringUtils.hasText(tag) ? TrafficContext.of(tag.trim()) : null);
    }

    /**
     * 在指定的流量上下文作用域下安全执行代码块，执行完毕后自动恢复先前的上下文
     *
     * @param context  作用域生效的完整流量上下文
     * @param runnable 执行任务（不能为 null）
     */
    public static void runWithContext(@Nullable TrafficContext context, Runnable runnable) {
        Objects.requireNonNull(runnable, "runnable 不能为空");
        runWithContext(context, () -> {
            runnable.run();
            return null;
        });
    }

    /**
     * 在指定的流量上下文作用域下安全执行带返回值的函数，执行完毕后自动恢复先前的上下文
     *
     * @param context  作用域生效的完整流量上下文
     * @param supplier 执行函数（不能为 null）
     * @param <T>      返回值类型
     * @return 函数返回值
     */
    public static <T> T runWithContext(@Nullable TrafficContext context, Supplier<T> supplier) {
        Objects.requireNonNull(supplier, "supplier 不能为空");
        try (TrafficScope ignored = openScope(context)) {
            return supplier.get();
        }
    }

    /**
     * 在指定的流量标签作用域下安全执行代码块，执行完毕后自动恢复先前的上下文
     *
     * @param tag      作用域生效的流量标签
     * @param runnable 执行任务（不能为 null）
     */
    public static void runWithTag(@Nullable String tag, Runnable runnable) {
        Objects.requireNonNull(runnable, "runnable 不能为空");
        runWithContext(StringUtils.hasText(tag) ? TrafficContext.of(tag.trim()) : null, runnable);
    }

    /**
     * 在指定的流量标签作用域下安全执行带返回值的函数，执行完毕后自动恢复先前的上下文
     *
     * @param tag      作用域生效的流量标签
     * @param supplier 执行函数（不能为 null）
     * @param <T>      返回值类型
     * @return 函数返回值
     */
    public static <T> T runWithTag(@Nullable String tag, Supplier<T> supplier) {
        Objects.requireNonNull(supplier, "supplier 不能为空");
        return runWithContext(StringUtils.hasText(tag) ? TrafficContext.of(tag.trim()) : null, supplier);
    }

    private static void syncMdcKey(String key, @Nullable String value) {
        if (value != null && !value.isBlank()) {
            MDC.put(key, value);
        } else {
            MDC.remove(key);
        }
    }

    /**
     * 线程流量上下文与三元组 MDC 不可变现场快照
     *
     * @param context 显式 TTL 上下文引用
     * @param mdcTag  MDC {@code X-Traffic-Tag} 原始值
     * @param mdcLane MDC {@code X-Traffic-Lane} 原始值
     * @param mdcRule MDC {@code X-Traffic-Rule} 原始值
     */
    public record TrafficSnapshot(@Nullable TrafficContext context,
                                  @Nullable String mdcTag,
                                  @Nullable String mdcLane,
                                  @Nullable String mdcRule) {
    }

    /**
     * 流量上下文作用域自动关闭句柄（免受检异常声明）
     */
    @FunctionalInterface
    public interface TrafficScope extends AutoCloseable {
        @Override
        void close();
    }
}
