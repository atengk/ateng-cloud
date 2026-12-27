package io.github.atengk.cloud.gateway.properties;

import io.github.atengk.cloud.gateway.constant.GatewayConstants;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * 网关多租户入站解析配置属性
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class AtengGatewayTenantProperties {

    /**
     * 是否启用多租户入站安全解析与隔离过滤器
     */
    private boolean enabled = true;

    /**
     * 是否允许开放/白名单未登录接口直接读取客户端传入的 X-Tenant-Id 请求标头
     * <p>默认 false 强制置空，杜绝未授权租户越权；开启后允许特定开放接口传递外部租户标识</p>
     */
    private boolean allowHeader = false;

    /**
     * 允许未登录开放/白名单请求读取入站 X-Tenant-Id 请求标头的 Ant 路径白名单
     * <p>默认空列表；与 {@link #allowHeader} 取并集（OR），仅在 {@link #enabled} 为 {@code true} 时生效。
     * 命中路径仍须经 {@code GatewayTenantFilter} 格式与单值归一化校验后方可透传下游；已登录认证流量不受影响。</p>
     */
    private List<String> allowHeaderPaths = new ArrayList<>();

    /**
     * 多租户标头名称 (默认 X-Tenant-Id)
     */
    private String headerName = GatewayConstants.X_TENANT_ID;

    /**
     * 是否允许平台超级管理员通过请求头受控临时切换目标租户上下文 (默认 false 关闭防越权)
     */
    private boolean allowSuperAdminSwitch = false;

    /**
     * 允许执行跨租户切换的平台租户标识白名单（默认空集合；当 {@link #failClosedWhenPlatformTenantsEmpty} 为 true 时须显式配置平台租户或提供自定义 {@code GatewayTenantSwitchValidator}）
     */
    private List<String> platformTenantIds = new ArrayList<>();

    /**
     * 当 {@link #platformTenantIds} 为空且未注册自定义 {@code GatewayTenantSwitchValidator} 时，是否执行 Fail-Closed 拒绝跨租户切换（默认 true，防止普通租户管理员横向越权）
     */
    private boolean failClosedWhenPlatformTenantsEmpty = true;

    /**
     * 判定为超级管理员的平台级角色编码集合（默认 ["super_admin"]，已移除宽泛通用角色 "admin" 以防普通租户管理员横向越权）
     */
    private List<String> superAdminRoles = new ArrayList<>(Arrays.asList("super_admin"));

    /**
     * 判定为超级管理员的通配权限编码集合（默认 ["*", "*:*:*"]）
     */
    private List<String> superAdminPermissions = new ArrayList<>(Arrays.asList("*", "*:*:*"));

    /**
     * 自定义响应式 {@code GatewayTenantSwitchValidator} 校验器单次调用超时上限（默认 3s，防止外部库/缓存挂起）
     */
    private Duration switchValidateTimeout = Duration.ofSeconds(3);

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public boolean isAllowHeader() {
        return allowHeader;
    }

    public void setAllowHeader(boolean allowHeader) {
        this.allowHeader = allowHeader;
    }

    public List<String> getAllowHeaderPaths() {
        return allowHeaderPaths;
    }

    public void setAllowHeaderPaths(List<String> allowHeaderPaths) {
        this.allowHeaderPaths = allowHeaderPaths != null ? allowHeaderPaths : new ArrayList<>();
    }

    public String getHeaderName() {
        return headerName;
    }

    public void setHeaderName(String headerName) {
        this.headerName = headerName;
    }

    public boolean isAllowSuperAdminSwitch() {
        return allowSuperAdminSwitch;
    }

    public void setAllowSuperAdminSwitch(boolean allowSuperAdminSwitch) {
        this.allowSuperAdminSwitch = allowSuperAdminSwitch;
    }

    public List<String> getPlatformTenantIds() {
        return platformTenantIds;
    }

    public void setPlatformTenantIds(List<String> platformTenantIds) {
        this.platformTenantIds = platformTenantIds != null ? platformTenantIds : new ArrayList<>();
    }

    public boolean isFailClosedWhenPlatformTenantsEmpty() {
        return failClosedWhenPlatformTenantsEmpty;
    }

    public void setFailClosedWhenPlatformTenantsEmpty(boolean failClosedWhenPlatformTenantsEmpty) {
        this.failClosedWhenPlatformTenantsEmpty = failClosedWhenPlatformTenantsEmpty;
    }

    public List<String> getSuperAdminRoles() {
        return superAdminRoles;
    }

    public void setSuperAdminRoles(List<String> superAdminRoles) {
        this.superAdminRoles = superAdminRoles != null ? superAdminRoles : new ArrayList<>();
    }

    public List<String> getSuperAdminPermissions() {
        return superAdminPermissions;
    }

    public void setSuperAdminPermissions(List<String> superAdminPermissions) {
        this.superAdminPermissions = superAdminPermissions != null ? superAdminPermissions : new ArrayList<>();
    }

    public Duration getSwitchValidateTimeout() {
        return switchValidateTimeout;
    }

    public void setSwitchValidateTimeout(Duration switchValidateTimeout) {
        this.switchValidateTimeout = switchValidateTimeout;
    }
}
