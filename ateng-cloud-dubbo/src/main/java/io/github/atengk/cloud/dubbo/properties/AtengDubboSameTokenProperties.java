package io.github.atengk.cloud.dubbo.properties;

import java.util.List;

/**
 * Dubbo 零信任 Same-Token 内部防穿透配置属性
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class AtengDubboSameTokenProperties {

    /**
     * 是否开启 Sa-Token 同源受信凭据透传与校验，默认 true
     */
    private boolean enabled = true;

    /**
     * Provider 端是否强制校验 Same-Token (未携带直接 401 快速失败)，默认 true
     */
    private boolean check = true;

    /**
     * 当 {@code check=true} 但类路径既未引入 Sa-Token 也未提供自定义 {@code DubboSameTokenProvider} 时，
     * 是否执行 Fail-Closed 强拒绝 401；默认 false（启动期打印清晰 WARN 告警并保持可选依赖静默降级）
     */
    private boolean failClosedOnMissingProvider = false;

    /**
     * 豁免 Provider 端 Same-Token 入站强校验的 RPC 接口全限定名或通配符列表
     */
    private List<String> excludeInterfaces = List.of();

    /**
     * 消费端出站跳过自动注入 Same-Token 凭据的 RPC 接口全限定名或通配符列表（防止向外部服务泄露内网受信凭据）
     */
    private List<String> excludeOutboundInterfaces = List.of();

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public boolean isCheck() {
        return check;
    }

    public void setCheck(boolean check) {
        this.check = check;
    }

    public boolean isFailClosedOnMissingProvider() {
        return failClosedOnMissingProvider;
    }

    public void setFailClosedOnMissingProvider(boolean failClosedOnMissingProvider) {
        this.failClosedOnMissingProvider = failClosedOnMissingProvider;
    }

    public List<String> getExcludeInterfaces() {
        return excludeInterfaces;
    }

    public void setExcludeInterfaces(List<String> excludeInterfaces) {
        this.excludeInterfaces = AtengDubboLoggingProperties.normalizeList(excludeInterfaces);
    }

    public List<String> getExcludeOutboundInterfaces() {
        return excludeOutboundInterfaces;
    }

    public void setExcludeOutboundInterfaces(List<String> excludeOutboundInterfaces) {
        this.excludeOutboundInterfaces = AtengDubboLoggingProperties.normalizeList(excludeOutboundInterfaces);
    }
}
