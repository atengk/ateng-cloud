package io.github.atengk.cloud.gateway.properties;

import io.github.atengk.cloud.gateway.traffic.enums.GatewayTrafficInvalidTagPolicy;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/**
 * 网关流量染色与金丝雀灰度配置属性
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class AtengGatewayTrafficProperties {

    /**
     * 是否启用流量染色与灰度路由解析
     */
    private boolean enabled = true;

    /**
     * 当灰度实例全部下线时，是否自动平滑降级调度至基线默认实例 (默认 true，杜绝全网 503)
     */
    private boolean fallbackToDefault = true;

    /**
     * 负载均衡实例列表本地缓存生存时间 TTL (默认压缩至 3s，敏捷感知实例上下线)
     */
    private Duration cacheTtl = Duration.ofSeconds(3);

    /**
     * 当前网关节点归属的可用区 (Zone/Region)，用于同机房就近亲和路由
     */
    private String zone;

    /**
     * 是否允许直接接受公网入站请求头 {@code X-Traffic-Tag} 与查询参数 {@code traffic_tag}（默认 true 保持向后兼容；
     * 生产严控零信任场景设为 false，由边缘清洗直接剥离外部染色标头，仅允许服务端自定义 {@code TrafficTagResolver} 动态染色）
     */
    private boolean allowInboundTag = true;

    /**
     * 允许放行的入站流量染色标签白名单（空集合表示放行所有满足 {@code [A-Za-z0-9._-]{1,64}} 的合法标签；非空时仅放行白名单标签）
     */
    private List<String> allowedTags = new ArrayList<>();

    /**
     * 当入站染色标签包含非法字符、超长或未命中 {@link #allowedTags} 时的处置策略（默认 STRIP 剥离降级基线；可选 REJECT 返回 HTTP 400）
     */
    private GatewayTrafficInvalidTagPolicy invalidTagPolicy = GatewayTrafficInvalidTagPolicy.STRIP;

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public boolean isFallbackToDefault() {
        return fallbackToDefault;
    }

    public void setFallbackToDefault(boolean fallbackToDefault) {
        this.fallbackToDefault = fallbackToDefault;
    }

    public Duration getCacheTtl() {
        return cacheTtl;
    }

    public void setCacheTtl(Duration cacheTtl) {
        this.cacheTtl = cacheTtl;
    }

    public String getZone() {
        return zone;
    }

    public void setZone(String zone) {
        this.zone = zone;
    }

    public boolean isAllowInboundTag() {
        return allowInboundTag;
    }

    public void setAllowInboundTag(boolean allowInboundTag) {
        this.allowInboundTag = allowInboundTag;
    }

    public List<String> getAllowedTags() {
        return allowedTags;
    }

    public void setAllowedTags(List<String> allowedTags) {
        this.allowedTags = allowedTags != null ? allowedTags : new ArrayList<>();
    }

    public GatewayTrafficInvalidTagPolicy getInvalidTagPolicy() {
        return invalidTagPolicy;
    }

    public void setInvalidTagPolicy(GatewayTrafficInvalidTagPolicy invalidTagPolicy) {
        this.invalidTagPolicy = invalidTagPolicy != null ? invalidTagPolicy : GatewayTrafficInvalidTagPolicy.STRIP;
    }
}
