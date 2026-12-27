package io.github.atengk.cloud.gateway.properties;

import org.springframework.boot.context.properties.NestedConfigurationProperty;

/**
 * 网关 SpringDoc 微服务接口文档动态聚合配置属性
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class AtengGatewayOpenApiProperties {

    /**
     * 是否启用微服务接口文档动态聚合
     */
    private boolean enabled = true;

    /**
     * 文档统一访问入口路径 (默认 /docs，兼容 /swagger-ui.html 自动重定向)
     */
    private String path = "/docs";

    /**
     * 文档跳转目标路径 (默认 /swagger-ui.html)
     */
    private String targetPath = "/swagger-ui.html";

    /**
     * SA_TOKEN 守卫模式下要求的管理员角色 (默认为空表示仅校验已登录)
     */
    private String requiredRole;

    /**
     * SA_TOKEN 守卫模式下要求的管理员权限标识 (默认为空表示不校验特定权限)
     */
    private String requiredPermission;

    /**
     * 生产安全守卫模式 (默认 DISABLED 安全优先：404 熔断 | BASIC: HTTP Basic Auth | SA_TOKEN: 登录/角色鉴权 | PUBLIC: 开发免密直访)
     */
    private GuardMode guardMode = GuardMode.DISABLED;

    /**
     * SA_TOKEN 守卫模式下绑定的账号体系标识（为空时优先按路径命中 {@code security.login-type-mappings}，否则回退 {@code security.default-login-type}）
     */
    private String loginType;

    /**
     * BASIC 守卫认证通过后，是否物理剥离入站 {@code Authorization: Basic ...} 标头防凭据泄露至下游服务（默认 true）
     */
    private boolean stripBasicAuthorizationHeader = true;

    /**
     * HTTP Basic Auth 挑战认证凭据 (当 guardMode 为 BASIC 时生效)
     */
    @NestedConfigurationProperty
    private BasicAuthProperties basicAuth = new BasicAuthProperties();

    public enum GuardMode {
        /**
         * 生产硬阻断，直接返回 HTTP 404
         */
        DISABLED,
        /**
         * HTTP Basic Auth 弹窗认证挑战
         */
        BASIC,
        /**
         * 校验 Sa-Token 登录态与管理员角色
         */
        SA_TOKEN,
        /**
         * 公开直访 (开发/测试环境免密直连)
         */
        PUBLIC
    }

    public static class BasicAuthProperties {
        /**
         * Basic 认证用户名（生产严禁硬编码弱口令，启用 BASIC 模式时必须显式配置非空用户名）
         */
        private String username;

        /**
         * Basic 认证密码（生产严禁硬编码弱口令，启用 BASIC 模式时必须显式配置非空密码）
         */
        private String password;

        public String getUsername() {
            return username;
        }

        public void setUsername(String username) {
            this.username = username;
        }

        public String getPassword() {
            return password;
        }

        public void setPassword(String password) {
            this.password = password;
        }
    }

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public String getPath() {
        return path;
    }

    public void setPath(String path) {
        this.path = path;
    }

    public String getTargetPath() {
        return targetPath;
    }

    public void setTargetPath(String targetPath) {
        this.targetPath = targetPath;
    }

    public String getRequiredRole() {
        return requiredRole;
    }

    public void setRequiredRole(String requiredRole) {
        this.requiredRole = requiredRole;
    }

    public String getRequiredPermission() {
        return requiredPermission;
    }

    public void setRequiredPermission(String requiredPermission) {
        this.requiredPermission = requiredPermission;
    }

    public GuardMode getGuardMode() {
        return guardMode;
    }

    public void setGuardMode(GuardMode guardMode) {
        this.guardMode = guardMode;
    }

    public String getLoginType() {
        return loginType;
    }

    public void setLoginType(String loginType) {
        this.loginType = loginType;
    }

    public boolean isStripBasicAuthorizationHeader() {
        return stripBasicAuthorizationHeader;
    }

    public void setStripBasicAuthorizationHeader(boolean stripBasicAuthorizationHeader) {
        this.stripBasicAuthorizationHeader = stripBasicAuthorizationHeader;
    }

    public BasicAuthProperties getBasicAuth() {
        return basicAuth;
    }

    public void setBasicAuth(BasicAuthProperties basicAuth) {
        this.basicAuth = basicAuth != null ? basicAuth : new BasicAuthProperties();
    }
}
