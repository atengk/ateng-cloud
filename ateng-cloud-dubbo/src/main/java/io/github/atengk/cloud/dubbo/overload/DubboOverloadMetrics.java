package io.github.atengk.cloud.dubbo.overload;

import io.github.atengk.cloud.dubbo.metrics.DubboMetricsManager;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.MeterBinder;
import org.springframework.lang.Nullable;

import java.util.concurrent.ThreadPoolExecutor;

/**
 * Dubbo 核心线程池状态与过载拒绝指标绑定器 (Micrometer，向后兼容门面)
 * <p>
 * 底层统一收敛委托至 {@link DubboMetricsManager}，保留既有 {@link MeterBinder} 接口及公开方法签名，
 * 彻底修复 {@code MeterBinder.bindTo} 早于服务导出导致真实 Provider/Consumer 线程池漏绑定的时序缺陷。
 * </p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class DubboOverloadMetrics implements MeterBinder {

    @Nullable
    private final DubboMetricsManager delegateManager;

    public DubboOverloadMetrics() {
        this(null);
    }

    public DubboOverloadMetrics(@Nullable DubboMetricsManager delegateManager) {
        this.delegateManager = delegateManager;
    }

    @Override
    public void bindTo(MeterRegistry registry) {
        if (registry == null) {
            return;
        }
        resolveManager(registry).bindRegistry(registry);
    }

    /**
     * 动态探测并向注册表绑定 Dubbo Provider / Consumer 运行期线程池指标
     *
     * @param registry Micrometer 度量注册表
     */
    public void bindDubboExecutors(MeterRegistry registry) {
        if (registry == null) {
            return;
        }
        DubboMetricsManager manager = resolveManager(registry);
        manager.bindRegistry(registry);
        manager.refreshAndBindDubboExecutors();
    }

    /**
     * 手动显式注册一个受管线程池至 Micrometer (支持测试或自定义线程池挂载)
     *
     * @param registry 度量注册表
     * @param poolName 线程池标识名
     * @param executor 线程池对象
     */
    public void registerCustomExecutor(MeterRegistry registry, String poolName, ThreadPoolExecutor executor) {
        if (registry == null || executor == null) {
            return;
        }
        resolveManager(registry).registerCustomExecutor(registry, poolName, executor);
    }

    private DubboMetricsManager resolveManager(MeterRegistry registry) {
        if (delegateManager != null) {
            return delegateManager;
        }
        DubboMetricsManager active = DubboMetricsManager.getActiveInstance();
        if (active != null) {
            return active;
        }
        return new DubboMetricsManager(null, registry);
    }
}
