package io.github.atengk.cloud.feign.properties;

import org.springframework.core.Ordered;

import java.util.ArrayList;
import java.util.List;

/**
 * Feign 全链路四维上下文透传与零信任防穿透配置属性
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class AtengFeignContextProperties {

    /**
     * 是否开启全链路上下文传播与治理总开关（控制消费端出站透传拦截器及服务端 Servlet 入站还原/Same-Token 防穿透守卫），默认 true
     */
    private boolean enabled = true;

    /**
     * 是否开启服务端 Servlet 入站上下文自动提取还原与确定性清理，默认 true
     */
    private boolean inboundEnabled = true;

    /**
     * 是否开启服务端入站 Same-Token 零信任防穿透强校验，默认 false
     */
    private boolean checkSameToken = false;

    /**
     * 开启入站 Same-Token 校验时豁免放行的 Ant 风格请求路径白名单
     */
    private List<String> excludePaths = new ArrayList<>(List.of("/actuator/**", "/error", "/favicon.ico"));

    /**
     * 服务端 Servlet 入站上下文过滤器注册优先级（默认排在 TraceFilter 与 TrafficContextFilter 之后）
     */
    private int filterOrder = Ordered.HIGHEST_PRECEDENCE + 100;

    /**
     * 是否允许入站请求通过 {@code X-Ignore-Tenant: true} 跳过多租户隔离（三态安全策略）：
     * <ul>
     *     <li>{@code null}（默认）：自动随 {@link #checkSameToken} 联动，仅当开启 {@code check-same-token=true} 且验真通过时放行，否则安全忽略并输出 WARN 告警；</li>
     *     <li>{@code true}：显式强制允许入站还原忽略租户标记；</li>
     *     <li>{@code false}：显式强制禁止入站还原忽略租户标记（即便开启 {@code check-same-token=true} 亦拒绝）。</li>
     * </ul>
     */
    private Boolean allowInboundIgnoreTenant;

    /**
     * 是否开启 Spring {@code LocaleContextHolder} 与 HTTP {@code Accept-Language} 双向语种透传，默认 true
     */
    private boolean propagateLocale = true;

    /**
     * 是否在出站请求自动注入调用源服务名标头 {@code X-Origin-Service}（联动 Sentinel 溯源流控），默认 true
     */
    private boolean propagateOriginService = true;

    /**
     * 按白名单从当前 Servlet 入站请求透传至下游 Feign 请求的自定义业务标头清单（内置 Hop-by-Hop 传输头硬黑名单防御）
     */
    private List<String> passthroughHeaders = new ArrayList<>();

    /**
     * 豁免出站内部上下文（四维上下文、灰度、XID、调用源、白名单头与 Same-Token）注入的客户端清单（按 contextId 优先、name 回退匹配，适用于外部第三方 HTTP API 防凭据外泄）
     */
    private List<String> excludeClients = new ArrayList<>();

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    /**
     * 是否开启服务端入站上下文自动提取还原与清理
     *
     * @return true 开启，false 关闭
     */
    public boolean isInboundEnabled() {
        return inboundEnabled;
    }

    /**
     * 设置是否开启服务端入站上下文自动提取还原与清理
     *
     * @param inboundEnabled 开关状态
     */
    public void setInboundEnabled(boolean inboundEnabled) {
        this.inboundEnabled = inboundEnabled;
    }

    /**
     * 是否开启服务端入站 Same-Token 零信任强校验
     *
     * @return true 开启，false 关闭
     */
    public boolean isCheckSameToken() {
        return checkSameToken;
    }

    /**
     * 设置是否开启服务端入站 Same-Token 零信任强校验
     *
     * @param checkSameToken 开关状态
     */
    public void setCheckSameToken(boolean checkSameToken) {
        this.checkSameToken = checkSameToken;
    }

    /**
     * 获取入站 Same-Token 校验白名单放行路径列表
     *
     * @return Ant 风格路径白名单列表
     */
    public List<String> getExcludePaths() {
        return excludePaths;
    }

    /**
     * 设置入站 Same-Token 校验白名单放行路径列表
     *
     * @param excludePaths Ant 风格路径白名单列表
     */
    public void setExcludePaths(List<String> excludePaths) {
        this.excludePaths = excludePaths != null ? new ArrayList<>(excludePaths) : new ArrayList<>();
    }

    /**
     * 获取入站上下文过滤器注册优先级
     *
     * @return 过滤器顺序值
     */
    public int getFilterOrder() {
        return filterOrder;
    }

    /**
     * 设置入站上下文过滤器注册优先级
     *
     * @param filterOrder 过滤器顺序值
     */
    public void setFilterOrder(int filterOrder) {
        this.filterOrder = filterOrder;
    }

    /**
     * 获取入站忽略租户头三态放行策略
     *
     * @return {@code null} 表示随 {@code checkSameToken} 自动联动，{@code true} 强制放行，{@code false} 强制拒绝
     */
    public Boolean getAllowInboundIgnoreTenant() {
        return allowInboundIgnoreTenant;
    }

    /**
     * 设置入站忽略租户头三态放行策略
     *
     * @param allowInboundIgnoreTenant 三态放行策略
     */
    public void setAllowInboundIgnoreTenant(Boolean allowInboundIgnoreTenant) {
        this.allowInboundIgnoreTenant = allowInboundIgnoreTenant;
    }

    /**
     * 是否开启双向语种上下文透传
     *
     * @return true 开启，false 关闭
     */
    public boolean isPropagateLocale() {
        return propagateLocale;
    }

    /**
     * 设置是否开启双向语种上下文透传
     *
     * @param propagateLocale 开关状态
     */
    public void setPropagateLocale(boolean propagateLocale) {
        this.propagateLocale = propagateLocale;
    }

    /**
     * 是否自动注入调用源服务名标头 {@code X-Origin-Service}
     *
     * @return true 开启，false 关闭
     */
    public boolean isPropagateOriginService() {
        return propagateOriginService;
    }

    /**
     * 设置是否自动注入调用源服务名标头 {@code X-Origin-Service}
     *
     * @param propagateOriginService 开关状态
     */
    public void setPropagateOriginService(boolean propagateOriginService) {
        this.propagateOriginService = propagateOriginService;
    }

    /**
     * 获取自定义业务标头白名单透传清单
     *
     * @return 标头名称列表
     */
    public List<String> getPassthroughHeaders() {
        return passthroughHeaders;
    }

    /**
     * 设置自定义业务标头白名单透传清单
     *
     * @param passthroughHeaders 标头名称列表
     */
    public void setPassthroughHeaders(List<String> passthroughHeaders) {
        this.passthroughHeaders = passthroughHeaders != null ? new ArrayList<>(passthroughHeaders) : new ArrayList<>();
    }

    /**
     * 获取豁免出站内部上下文与 Same-Token 注入的外部客户端清单
     *
     * @return 客户端标识列表
     */
    public List<String> getExcludeClients() {
        return excludeClients;
    }

    /**
     * 设置豁免出站内部上下文与 Same-Token 注入的外部客户端清单
     *
     * @param excludeClients 客户端标识列表
     */
    public void setExcludeClients(List<String> excludeClients) {
        this.excludeClients = excludeClients != null ? new ArrayList<>(excludeClients) : new ArrayList<>();
    }
}
