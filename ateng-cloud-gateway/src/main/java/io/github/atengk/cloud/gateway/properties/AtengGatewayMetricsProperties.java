package io.github.atengk.cloud.gateway.properties;

/**
 * 网关 Micrometer 可观测指标配置属性
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class AtengGatewayMetricsProperties {

    /**
     * 是否启用网关低基数 Micrometer 指标采集（默认 true；类路径缺失 Micrometer 时自动降级为内存计数快照）
     */
    private boolean enabled = true;

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }
}
