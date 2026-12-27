package io.github.atengk.cloud.gateway.properties;

import org.springframework.util.unit.DataSize;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * 网关 Nacos 动态路由配置属性
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class AtengGatewayDynamicRouteProperties {

    /**
     * 是否启用 Nacos 动态路由监听与快照热替换
     */
    private boolean enabled = true;

    /**
     * Nacos 配置 Data ID
     */
    private String dataId = "gateway-routes.json";

    /**
     * Nacos 配置分组 Group
     */
    private String group = "DEFAULT_GROUP";

    /**
     * Nacos 远程配置拉取与连接超时时间 (默认 5s)
     */
    private Duration timeout = Duration.ofSeconds(5);

    /**
     * 当当前有效路由快照非空时，是否允许 Nacos 或主配置推送空数组 {@code []} 清空全网路由（默认 false 触发快照守卫拦截防误清）
     */
    private boolean allowEmptyRoutes = false;

    /**
     * 动态路由配置文本最大允许字节容量（默认 2MB，防超大路由报文引发解析 OOM）
     */
    private DataSize maxContentSize = DataSize.ofMegabytes(2);

    /**
     * 单次动态路由快照允许承载的最大路由条数上限（默认 1000）
     */
    private int maxRouteCount = 1000;

    /**
     * 路由目标 URI 允许的协议 Scheme 白名单（默认 lb/http/https/ws/wss/forward/no，防 file/gopher/ldap 等 SSRF 协议注入）
     */
    private List<String> allowedUriSchemes = new ArrayList<>(Arrays.asList(
            "lb", "http", "https", "ws", "wss", "forward", "no"
    ));

    /**
     * 是否校验动态路由中声明的 Predicate / Filter 工厂名称在当前 Spring 容器中真实存在（默认 true）
     */
    private boolean validateFactoryNames = true;

    /**
     * 是否在动态路由校验阶段直接拒收使用原生 {@code Retry} 过滤器的路由（默认 false 仅打印 WARN 审计日志；严格生产模式设为 true 强制使用 {@code AtengRetry}）
     */
    private boolean rejectRawRetryFilter = false;

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public String getDataId() {
        return dataId;
    }

    public void setDataId(String dataId) {
        this.dataId = dataId;
    }

    public String getGroup() {
        return group;
    }

    public void setGroup(String group) {
        this.group = group;
    }

    public Duration getTimeout() {
        return timeout;
    }

    public void setTimeout(Duration timeout) {
        this.timeout = timeout;
    }

    public boolean isAllowEmptyRoutes() {
        return allowEmptyRoutes;
    }

    public void setAllowEmptyRoutes(boolean allowEmptyRoutes) {
        this.allowEmptyRoutes = allowEmptyRoutes;
    }

    public DataSize getMaxContentSize() {
        return maxContentSize;
    }

    public void setMaxContentSize(DataSize maxContentSize) {
        this.maxContentSize = maxContentSize;
    }

    public int getMaxRouteCount() {
        return maxRouteCount;
    }

    public void setMaxRouteCount(int maxRouteCount) {
        this.maxRouteCount = maxRouteCount;
    }

    public List<String> getAllowedUriSchemes() {
        return allowedUriSchemes;
    }

    public void setAllowedUriSchemes(List<String> allowedUriSchemes) {
        this.allowedUriSchemes = allowedUriSchemes != null ? allowedUriSchemes : new ArrayList<>();
    }

    public boolean isValidateFactoryNames() {
        return validateFactoryNames;
    }

    public void setValidateFactoryNames(boolean validateFactoryNames) {
        this.validateFactoryNames = validateFactoryNames;
    }

    public boolean isRejectRawRetryFilter() {
        return rejectRawRetryFilter;
    }

    public void setRejectRawRetryFilter(boolean rejectRawRetryFilter) {
        this.rejectRawRetryFilter = rejectRawRetryFilter;
    }
}
