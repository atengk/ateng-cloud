package io.github.atengk.cloud.sentinel.metrics;

import com.alibaba.csp.sentinel.context.Context;
import com.alibaba.csp.sentinel.node.DefaultNode;
import com.alibaba.csp.sentinel.slotchain.ProcessorSlotEntryCallback;
import com.alibaba.csp.sentinel.slotchain.ProcessorSlotExitCallback;
import com.alibaba.csp.sentinel.slotchain.ResourceWrapper;
import com.alibaba.csp.sentinel.slots.block.BlockException;
import com.alibaba.csp.sentinel.slots.statistic.StatisticSlotCallbackRegistry;
import io.github.atengk.cloud.sentinel.properties.AtengSentinelProperties;
import org.springframework.beans.factory.DisposableBean;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Sentinel {@link StatisticSlotCallbackRegistry} 统计槽回调桥接器
 *
 * <p>以实例唯一 Key 对称注册与反注册 {@link ProcessorSlotEntryCallback} 与 {@link ProcessorSlotExitCallback}，
 * 统一捕获所有入口（WebMVC / Feign / {@code @SentinelResource} / 编程式门面 / HTTP 客户端）的放行、阻断与异常计数，
 * 并在 Spring 容器销毁时对称注销，彻底杜绝多上下文单测与热部署场景下的全局静态回调泄漏。</p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class SentinelSlotMetricsCallback
        implements ProcessorSlotEntryCallback<DefaultNode>, ProcessorSlotExitCallback, DisposableBean {

    private static final AtomicLong INSTANCE_SEQ = new AtomicLong(1);

    private final String callbackKey;
    private final SentinelMetricsManager metricsManager;
    private final AtengSentinelProperties properties;
    private final AtomicBoolean registered = new AtomicBoolean(false);

    public SentinelSlotMetricsCallback(SentinelMetricsManager metricsManager, AtengSentinelProperties properties) {
        this.callbackKey = "ateng-sentinel-slot-metrics-" + INSTANCE_SEQ.getAndIncrement();
        this.metricsManager = metricsManager;
        this.properties = properties != null ? properties : new AtengSentinelProperties();
        register();
    }

    /**
     * 对称向 Sentinel 统计槽注册表挂载当前回调（幂等）
     */
    public void register() {
        if (!registered.compareAndSet(false, true)) {
            return;
        }
        StatisticSlotCallbackRegistry.addEntryCallback(callbackKey, this);
        StatisticSlotCallbackRegistry.addExitCallback(callbackKey, this);
    }

    @Override
    public void onPass(Context context, ResourceWrapper resourceWrapper, DefaultNode param, int count, Object... args) {
        if (metricsManager != null && resourceWrapper != null) {
            metricsManager.recordPass(resourceWrapper.getEntryType());
        }
    }

    @Override
    public void onBlocked(
            BlockException ex,
            Context context,
            ResourceWrapper resourceWrapper,
            DefaultNode param,
            int count,
            Object... args) {
        if (metricsManager != null) {
            metricsManager.recordBlocked(ex, resourceWrapper != null ? resourceWrapper.getEntryType() : null);
        }
    }

    @Override
    public void onExit(Context context, ResourceWrapper resourceWrapper, int count, Object... args) {
        if (metricsManager == null || context == null || context.getCurEntry() == null) {
            return;
        }
        if (context.getCurEntry().getBlockError() == null && context.getCurEntry().getError() != null) {
            metricsManager.recordException(resourceWrapper != null ? resourceWrapper.getEntryType() : null);
        }
    }

    public String getCallbackKey() {
        return callbackKey;
    }

    public boolean isRegistered() {
        return registered.get();
    }

    @Override
    public void destroy() {
        if (!properties.getLifecycle().isCleanupStaticCallbacksOnClose()) {
            return;
        }
        unregister();
    }

    /**
     * 对称注销当前实例注册的全局统计槽回调
     */
    public void unregister() {
        if (!registered.compareAndSet(true, false)) {
            return;
        }
        StatisticSlotCallbackRegistry.removeEntryCallback(callbackKey);
        StatisticSlotCallbackRegistry.removeExitCallback(callbackKey);
    }
}
