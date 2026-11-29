package io.github.atengk.cloud.gateway.properties;

/**
 * 网关全景运维诊断 Actuator 端点配置属性
 *
 * @author Ateng
 * @since 2026-11-28
 */
public class AtengGatewayEndpointProperties {

    /**
     * 是否启用网关全景只读诊断 Actuator 端点 ({@code GatewayPanoramaEndpoint})，默认开启
     */
    private boolean enabled = true;

    /**
     * 是否通过 Actuator 原生 {@code PathMapper} 将端点路径映射为短横线风格 {@code /actuator/ateng-gateway}（默认 false 保持 {@code /actuator/atengGateway}）
     */
    private boolean hyphenatedPath = false;

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public boolean isHyphenatedPath() {
        return hyphenatedPath;
    }

    public void setHyphenatedPath(boolean hyphenatedPath) {
        this.hyphenatedPath = hyphenatedPath;
    }
}
