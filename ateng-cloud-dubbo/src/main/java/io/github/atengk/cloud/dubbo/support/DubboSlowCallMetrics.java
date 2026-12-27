package io.github.atengk.cloud.dubbo.support;

import io.github.atengk.cloud.dubbo.metrics.DubboMetricsManager;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.MeterBinder;
import org.springframework.util.StringUtils;

import java.util.concurrent.atomic.AtomicReference;

/**
 * Dubbo RPC 慢调用 Micrometer 指标绑定与采集器
 * <p>
 * 对接 Micrometer 观测体系，导出 {@code dubbo.rpc.slow.calls} 计数器，并附带
 * {@code side}、{@code service}、{@code method}（及可选 {@code outcome}）维度标签；
 * 若已装配统一 {@link DubboMetricsManager} 则协同记账，在未引入 Micrometer 或未绑定注册表时安全静默降级。
 * </p>
 *
 * @author Ateng
 * @since 2026-11-12
 */
public class DubboSlowCallMetrics implements MeterBinder {

    /**
     * Dubbo RPC 慢调用计数指标名
     */
    public static final String METRIC_SLOW_CALLS = "dubbo.rpc.slow.calls";

    private static final AtomicReference<MeterRegistry> REGISTRY_REF = new AtomicReference<>();

    @Override
    public void bindTo(MeterRegistry registry) {
        if (registry != null) {
            REGISTRY_REF.set(registry);
            DubboMetricsManager manager = DubboPropertiesHolder.getMetricsManager();
            if (manager != null && !manager.isMeterRegistryAvailable()) {
                manager.bindRegistry(registry);
            }
        }
    }

    /**
     * 累加一次 Dubbo RPC 慢调用计数（向后兼容三参签名）
     *
     * @param side        调用角色 ({@code consumer} 或 {@code provider})
     * @param serviceName 接口全限定名
     * @param methodName  调用方法名
     */
    public static void recordSlowCall(String side, String serviceName, String methodName) {
        recordSlowCall(side, serviceName, methodName, "success");
    }

    /**
     * 累加一次 Dubbo RPC 慢调用计数（含 outcome 结果维度）
     *
     * @param side        调用角色 ({@code consumer} 或 {@code provider})
     * @param serviceName 接口全限定名
     * @param methodName  调用方法名
     * @param outcome     调用结果 ({@code success} / {@code error})
     */
    public static void recordSlowCall(String side, String serviceName, String methodName, String outcome) {
        DubboMetricsManager manager = DubboPropertiesHolder.getMetricsManager();
        if (manager != null) {
            if (!manager.isMeterRegistryAvailable()) {
                MeterRegistry directRegistry = REGISTRY_REF.get();
                if (directRegistry != null) {
                    manager.bindRegistry(directRegistry);
                }
            }
            manager.recordSlowCall(side, serviceName, methodName, outcome);
            return;
        }
        MeterRegistry registry = REGISTRY_REF.get();
        if (registry == null) {
            return;
        }
        Counter.builder(METRIC_SLOW_CALLS)
                .description("Dubbo RPC 慢调用累计次数")
                .tag("side", normalizeTag(side))
                .tag("service", normalizeTag(serviceName))
                .tag("method", normalizeTag(methodName))
                .tag("outcome", normalizeTag(outcome))
                .register(registry)
                .increment();
    }

    /**
     * 重置已绑定的 Micrometer 注册表引用（供离线单元测试隔离清理使用）
     */
    public static void reset() {
        REGISTRY_REF.set(null);
    }

    private static String normalizeTag(String value) {
        return StringUtils.hasText(value) ? value.trim() : "unknown";
    }
}
