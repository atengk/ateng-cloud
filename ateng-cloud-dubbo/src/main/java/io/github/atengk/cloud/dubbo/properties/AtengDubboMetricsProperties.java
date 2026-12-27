package io.github.atengk.cloud.dubbo.properties;

/**
 * Dubbo 全维度 Micrometer 指标采集配置属性
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class AtengDubboMetricsProperties {

    /**
     * 是否开启 Dubbo 治理指标与 Micrometer 注册（与旧配置 {@code overload.metrics-enabled} 协同兼容），默认 true
     */
    private boolean enabled = true;

    /**
     * 是否采集按 {@code side/service/method/outcome} 低基数打标的 {@code dubbo.rpc.calls} 耗时分布 Timer，默认 true
     */
    private boolean recordRpcTimer = true;

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public boolean isRecordRpcTimer() {
        return recordRpcTimer;
    }

    public void setRecordRpcTimer(boolean recordRpcTimer) {
        this.recordRpcTimer = recordRpcTimer;
    }
}
