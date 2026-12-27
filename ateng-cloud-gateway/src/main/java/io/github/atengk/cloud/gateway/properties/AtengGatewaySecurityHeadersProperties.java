package io.github.atengk.cloud.gateway.properties;

/**
 * 网关出站安全响应头配置（对齐 OWASP ASVS 现代基线与 {@code ateng-boot-web:1.2.2}）
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class AtengGatewaySecurityHeadersProperties {

    /**
     * 是否启用安全响应头自动注入
     */
    private boolean enabled = true;

    /**
     * 防 MIME 类型嗅探混淆标头（默认 nosniff）
     */
    private String contentTypeOptions = "nosniff";

    /**
     * 点击劫持防范 iframe 嵌入标头（SAMEORIGIN | DENY，默认 SAMEORIGIN）
     */
    private String frameOptions = "SAMEORIGIN";

    /**
     * 浏览器 XSS 过滤器标头（默认 "0"，对齐 OWASP 现代基线与 ateng-boot-web 防止旧浏览器 XS-Leaks）
     */
    private String xssProtection = "0";

    /**
     * 严格传输安全 HSTS 标头（默认 max-age=31536000; includeSubDomains）
     */
    private String hsts = "max-age=31536000; includeSubDomains";

    /**
     * 是否严格仅在 HTTPS 安全传输（或经可信代理透传 {@code X-Forwarded-Proto: https}）时下发 HSTS（默认 true，遵循 RFC 6797 §7.2）
     */
    private boolean hstsHttpsOnly = true;

    /**
     * 跨域跳转 Referrer 来源安全策略
     */
    private String referrerPolicy = "strict-origin-when-cross-origin";

    /**
     * 可选内容安全策略 {@code Content-Security-Policy}（默认不注入，按需配置）
     */
    private String contentSecurityPolicy;

    /**
     * 可选浏览器权限策略 {@code Permissions-Policy}（默认不注入，按需配置）
     */
    private String permissionsPolicy;

    /**
     * 可选跨源隔离头 {@code Cross-Origin-Opener-Policy}（如 {@code same-origin}）
     */
    private String crossOriginOpenerPolicy;

    /**
     * 可选跨源隔离头 {@code Cross-Origin-Resource-Policy}（如 {@code same-site}）
     */
    private String crossOriginResourcePolicy;

    /**
     * 可选跨源隔离头 {@code Cross-Origin-Embedder-Policy}（如 {@code require-corp}）
     */
    private String crossOriginEmbedderPolicy;

    /**
     * 是否在出站响应中擦除 {@code Server} 服务端指纹头（默认 true）
     */
    private boolean removeServerHeader = true;

    /**
     * 是否在出站响应中擦除 {@code X-Powered-By} 技术栈指纹头（默认 true）
     */
    private boolean removePoweredByHeader = true;

    /**
     * 是否为 {@code text/event-stream} SSE 流式响应自动补全反向代理防缓冲标头
     * ({@code X-Accel-Buffering: no} 与 {@code Cache-Control: no-cache, no-transform})，默认 true
     */
    private boolean sseAntiBufferingEnabled = true;

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public String getContentTypeOptions() {
        return contentTypeOptions;
    }

    public void setContentTypeOptions(String contentTypeOptions) {
        this.contentTypeOptions = contentTypeOptions;
    }

    public String getFrameOptions() {
        return frameOptions;
    }

    public void setFrameOptions(String frameOptions) {
        this.frameOptions = frameOptions;
    }

    public String getXssProtection() {
        return xssProtection;
    }

    public void setXssProtection(String xssProtection) {
        this.xssProtection = xssProtection;
    }

    public String getHsts() {
        return hsts;
    }

    public void setHsts(String hsts) {
        this.hsts = hsts;
    }

    public boolean isHstsHttpsOnly() {
        return hstsHttpsOnly;
    }

    public void setHstsHttpsOnly(boolean hstsHttpsOnly) {
        this.hstsHttpsOnly = hstsHttpsOnly;
    }

    public String getReferrerPolicy() {
        return referrerPolicy;
    }

    public void setReferrerPolicy(String referrerPolicy) {
        this.referrerPolicy = referrerPolicy;
    }

    public String getContentSecurityPolicy() {
        return contentSecurityPolicy;
    }

    public void setContentSecurityPolicy(String contentSecurityPolicy) {
        this.contentSecurityPolicy = contentSecurityPolicy;
    }

    public String getPermissionsPolicy() {
        return permissionsPolicy;
    }

    public void setPermissionsPolicy(String permissionsPolicy) {
        this.permissionsPolicy = permissionsPolicy;
    }

    public String getCrossOriginOpenerPolicy() {
        return crossOriginOpenerPolicy;
    }

    public void setCrossOriginOpenerPolicy(String crossOriginOpenerPolicy) {
        this.crossOriginOpenerPolicy = crossOriginOpenerPolicy;
    }

    public String getCrossOriginResourcePolicy() {
        return crossOriginResourcePolicy;
    }

    public void setCrossOriginResourcePolicy(String crossOriginResourcePolicy) {
        this.crossOriginResourcePolicy = crossOriginResourcePolicy;
    }

    public String getCrossOriginEmbedderPolicy() {
        return crossOriginEmbedderPolicy;
    }

    public void setCrossOriginEmbedderPolicy(String crossOriginEmbedderPolicy) {
        this.crossOriginEmbedderPolicy = crossOriginEmbedderPolicy;
    }

    public boolean isRemoveServerHeader() {
        return removeServerHeader;
    }

    public void setRemoveServerHeader(boolean removeServerHeader) {
        this.removeServerHeader = removeServerHeader;
    }

    public boolean isRemovePoweredByHeader() {
        return removePoweredByHeader;
    }

    public void setRemovePoweredByHeader(boolean removePoweredByHeader) {
        this.removePoweredByHeader = removePoweredByHeader;
    }

    public boolean isSseAntiBufferingEnabled() {
        return sseAntiBufferingEnabled;
    }

    public void setSseAntiBufferingEnabled(boolean sseAntiBufferingEnabled) {
        this.sseAntiBufferingEnabled = sseAntiBufferingEnabled;
    }
}
