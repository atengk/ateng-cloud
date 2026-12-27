package io.github.atengk.cloud.gateway.properties;

/**
 * 网关响应式 Actuator 健康探针配置属性
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class AtengGatewayHealthProperties {

    /**
     * 是否启用网关响应式健康探针 {@code GatewayHealthIndicator}（默认 true）
     */
    private boolean enabled = true;

    /**
     * 当动态路由快照处于降级状态（保留 Last-Known Good Snapshot）时，是否将探针状态翻转为 {@code DOWN}
     * <p>默认 {@code false}：保持 {@code UP} 并附带 {@code degraded=true} 明细，防止 K8s 探针集体摘除引发全网雪崩。</p>
     */
    private boolean downOnRouteDegraded = false;

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public boolean isDownOnRouteDegraded() {
        return downOnRouteDegraded;
    }

    public void setDownOnRouteDegraded(boolean downOnRouteDegraded) {
        this.downOnRouteDegraded = downOnRouteDegraded;
    }
}
