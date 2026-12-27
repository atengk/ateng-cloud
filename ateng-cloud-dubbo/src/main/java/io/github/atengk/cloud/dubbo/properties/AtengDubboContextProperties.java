package io.github.atengk.cloud.dubbo.properties;

import java.util.List;

/**
 * Dubbo 全链路四维上下文透传配置属性
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class AtengDubboContextProperties {

    /**
     * 是否开启四维上下文透传 (MDC traceId, userId, tenantId, ignoreTenant)，默认 true
     */
    private boolean enabled = true;

    /**
     * 是否双向透传 Spring {@code LocaleContextHolder} 语种上下文 ({@code Accept-Language})，默认 true
     */
    private boolean propagateLocale = true;

    /**
     * 消费端出站是否自动注入直接上游调用源服务名 ({@code X-Origin-Service}，取自 {@code spring.application.name})，默认 true
     */
    private boolean propagateOriginService = true;

    /**
     * 入站 {@code X-Ignore-Tenant=true} 三态安全防卫策略：
     * <ul>
     *     <li>{@code null}（默认）：零信任门控模式，仅当本次请求通过 {@code Same-Token} 验真时才允许开启忽略租户；</li>
     *     <li>{@code true}：显式放行入站 {@code X-Ignore-Tenant=true}（仅限受控内网可信环境）；</li>
     *     <li>{@code false}：无条件拒绝任何入站跳过多租户隔离请求。</li>
     * </ul>
     */
    private Boolean allowInboundIgnoreTenant = null;

    /**
     * 允许跨跳续传的自定义业务 Attachment/Header 白名单列表（内置安全键与 {@code dubbo.*} 传输键硬黑名单）
     */
    private List<String> passthroughAttachments = List.of();

    /**
     * 消费端出站跳过内部上下文透传的接口全限定名或通配符列表（防止向第三方外部 RPC 泄露内部上下文）
     */
    private List<String> excludeInterfaces = List.of();

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public boolean isPropagateLocale() {
        return propagateLocale;
    }

    public void setPropagateLocale(boolean propagateLocale) {
        this.propagateLocale = propagateLocale;
    }

    public boolean isPropagateOriginService() {
        return propagateOriginService;
    }

    public void setPropagateOriginService(boolean propagateOriginService) {
        this.propagateOriginService = propagateOriginService;
    }

    public Boolean getAllowInboundIgnoreTenant() {
        return allowInboundIgnoreTenant;
    }

    public void setAllowInboundIgnoreTenant(Boolean allowInboundIgnoreTenant) {
        this.allowInboundIgnoreTenant = allowInboundIgnoreTenant;
    }

    public List<String> getPassthroughAttachments() {
        return passthroughAttachments;
    }

    public void setPassthroughAttachments(List<String> passthroughAttachments) {
        this.passthroughAttachments = AtengDubboLoggingProperties.normalizeList(passthroughAttachments);
    }

    public List<String> getExcludeInterfaces() {
        return excludeInterfaces;
    }

    public void setExcludeInterfaces(List<String> excludeInterfaces) {
        this.excludeInterfaces = AtengDubboLoggingProperties.normalizeList(excludeInterfaces);
    }
}
