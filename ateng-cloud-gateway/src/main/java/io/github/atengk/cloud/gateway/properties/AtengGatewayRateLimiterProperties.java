package io.github.atengk.cloud.gateway.properties;

import io.github.atengk.cloud.gateway.constant.GatewayConstants;

import java.time.Duration;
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

    /**
     * 网关限流触发 HTTP 429 时写入的 {@code Retry-After} 等待时长（默认 1s，至少 1s）
     */
    private Duration retryAfter = Duration.ofSeconds(1);

    /**
     * {@code ApiKeyResolver} 与 {@code HeaderKeyResolver(includePath=true)} 是否自动对 RESTful 动态路径段
     * （纯数字 ID / UUID / 长 Hex 串）执行模板归一化（如 {@code /orders/:id}），防止高基数路径导致 Redis Key OOM 与限流绕过（默认 true）
     */
    private boolean normalizeApiPath = true;

    /**
     * 限流 Key 最大允许字符长度（默认 128，超长安全哈希折叠防止 Redis Key 内存放大）
     */
    private int maxKeyLength = 128;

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

    public Duration getRetryAfter() {
        return retryAfter;
    }

    public void setRetryAfter(Duration retryAfter) {
        this.retryAfter = retryAfter;
    }

    public boolean isNormalizeApiPath() {
        return normalizeApiPath;
    }

    public void setNormalizeApiPath(boolean normalizeApiPath) {
        this.normalizeApiPath = normalizeApiPath;
    }

    public int getMaxKeyLength() {
        return maxKeyLength;
    }

    public void setMaxKeyLength(int maxKeyLength) {
        this.maxKeyLength = maxKeyLength;
    }
}
