package io.github.atengk.cloud.traffic.context;

import io.github.atengk.boot.core.context.AsyncContextSnapshotProvider;

/**
 * 流量上下文异步任务快照提供者
 *
 * <p>深度接入 {@code ateng-boot-core} 的异步线程池装饰器设施 ({@code ContextCopyingTaskDecorator})：
 * 1. {@link #capture()} 捕获调用线程完整流量上下文（含 MDC 兜底）；
 * 2. {@link #capturePrevious()} 纯净捕获工作线程显式现场（含三元组 MDC），杜绝任务结束后残留污染；
 * 3. 覆写 {@link #equals(Object)} / {@link #hashCode()} 防止 SPI 与 Spring Bean 在 {@code AsyncContext} 中双重注册执行两遍。</p>
 *
 * @author Ateng
 * @since 2026-10-29
 */
public class TrafficContextSnapshotProvider implements AsyncContextSnapshotProvider {

    @Override
    public Object capture() {
        return TrafficContextHolder.getContext();
    }

    @Override
    public Object capturePrevious() {
        return TrafficContextHolder.captureSnapshot();
    }

    @Override
    public void apply(Object snapshot) {
        if (snapshot instanceof TrafficContext context) {
            TrafficContextHolder.setContext(context);
        } else if (snapshot instanceof TrafficContextHolder.TrafficSnapshot fullSnapshot) {
            TrafficContextHolder.restoreSnapshot(fullSnapshot);
        } else {
            TrafficContextHolder.clear();
        }
    }

    @Override
    public void restore(Object previous) {
        if (previous instanceof TrafficContextHolder.TrafficSnapshot fullSnapshot) {
            TrafficContextHolder.restoreSnapshot(fullSnapshot);
        } else if (previous instanceof TrafficContext context) {
            TrafficContextHolder.setContext(context);
        } else {
            TrafficContextHolder.clear();
        }
    }

    @Override
    public boolean equals(Object obj) {
        return obj != null && obj.getClass() == getClass();
    }

    @Override
    public int hashCode() {
        return getClass().hashCode();
    }
}
