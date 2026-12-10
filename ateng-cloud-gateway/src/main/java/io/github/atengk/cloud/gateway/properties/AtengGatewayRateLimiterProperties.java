package io.github.atengk.cloud.gateway.properties;

import io.github.atengk.cloud.gateway.constant.GatewayConstants;

import java.util.ArrayList;
import java.util.List;

/**
 * 网关分布式多维限流配置属性
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class AtengGatewayRateLimiterProperties {

    /**
     * 是否启用网关分布式限流防刷
     */
    private boolean enabled = true;

    /**
     * 请求头限流解析器（{@code headerKeyResolver}）优先读取的目标 HTTP 请求头名称（默认 X-App-Key）
     */
    private String headerName = GatewayConstants.X_APP_KEY;

    /**
     * 目标请求头缺失时的备选候选请求头列表（按声明顺序探测，如 X-App-Id）
     */
    private List<String> headerFallbackNames = new ArrayList<>();

    /**
     * 是否将请求路径组合进请求头限流键（false: 仅 Header 值；true: {@code Header + ":" + Path}）
     */
    private boolean headerIncludePath = false;

    /**
     * 所有配置请求头均缺失或为空白时，是否安全降级回退至客户端真实 IP 限流键（默认 true）
     */
    private boolean headerFallbackToIp = true;

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public String getHeaderName() {
        return headerName;
    }

    public void setHeaderName(String headerName) {
        this.headerName = headerName;
    }

    public List<String> getHeaderFallbackNames() {
        return headerFallbackNames;
    }

    public void setHeaderFallbackNames(List<String> headerFallbackNames) {
        this.headerFallbackNames = headerFallbackNames != null ? headerFallbackNames : new ArrayList<>();
    }

    public boolean isHeaderIncludePath() {
        return headerIncludePath;
    }

    public void setHeaderIncludePath(boolean headerIncludePath) {
        this.headerIncludePath = headerIncludePath;
    }

    public boolean isHeaderFallbackToIp() {
        return headerFallbackToIp;
    }

    public void setHeaderFallbackToIp(boolean headerFallbackToIp) {
        this.headerFallbackToIp = headerFallbackToIp;
    }
}
