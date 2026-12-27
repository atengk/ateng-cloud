package io.github.atengk.cloud.sentinel.parser;

/**
 * Sentinel 调用来源基数统计只读契约（Servlet 物理类隔离接口）
 *
 * <p>供非 Servlet 核心层（如 {@code SentinelMetricsManager}、{@code AtengSentinelHealthIndicator} 与
 * {@code SentinelPanoramaEndpoint}）在不加载 {@code jakarta.servlet.http.HttpServletRequest} 的前提下，
 * 零耦合读取当前已追踪来源数、基数上限与溢出归并次数，彻底杜绝纯 Dubbo/MQ 非 Web 宿主触发 {@link NoClassDefFoundError}。</p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public interface OriginCardinalityStats {

    /**
     * 获取当前已追踪的不同调用来源数量
     *
     * @return 已追踪来源数
     */
    int getTrackedOriginCount();

    /**
     * 获取配置的来源基数上限（0 表示关闭上限保护）
     *
     * @return 最大允许追踪的不同来源数
     */
    int getMaxDistinctOrigins();

    /**
     * 获取累计因超出基数上限而归并至溢出桶的次数
     *
     * @return 累计溢出次数
     */
    long getOverflowCount();
}
