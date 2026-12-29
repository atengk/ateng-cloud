package io.github.atengk.cloud.gateway.properties;

import org.springframework.boot.context.properties.NestedConfigurationProperty;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/**
 * 响应式动态路径级 CORS 来源校验配置属性
 *
 * <p>仅当容器中存在自定义 {@code ReactiveCorsOriginProvider} Bean 或显式配置 {@link #rules} 时生效；
 * 未配置且无自定义扩展 Bean 时 100% 退让保持既有的 {@code spring.cloud.gateway.globalcors} 静态配置行为。</p>
 *
 * @author Ateng
 * @since 2026-12-14
 */
public class AtengGatewayCorsProperties {

    /**
     * 是否启用动态路径级 CORS 边缘校验（默认 true；无自定义 Provider 且无 rules 时自动静默退让）
     */
    private boolean enabled = true;

    /**
     * 当动态 CORS 来源解析器抛出异常或超时时是否执行 Fail-Closed 阻断（默认 true，输出 HTTP 503）
     */
    private boolean failClosedOnError = true;

    /**
     * 单次动态 CORS 策略解析的最大等待超时时间（默认 3s，防止外部 Redis/DB 阻塞预检）
     */
    private Duration resolveTimeout = Duration.ofSeconds(3);

    /**
     * 预检响应默认缓存时长（当命中的策略未单独指定 maxAge 时使用，默认 1h）
     */
    private Duration defaultMaxAge = Duration.ofHours(1);

    /**
     * 允许放行的非 {@code http}/{@code https} 自定义安全 Origin 协议名列表（Opt-in 顶层全局上限，默认空集合保持 100% Fail-Closed）
     *
     * <p>用于适配现代桌面壳与混合壳（如 Tauri {@code tauri}、Capacitor {@code capacitor}、Electron {@code app}），
     * 填写纯 RFC 3986 协议名（不含 {@code ://}，大小写不敏感）；永久危险协议黑名单（如 {@code javascript}、{@code file}、{@code data} 等）
     * 无论是否配置均不可绕过。</p>
     */
    private List<String> allowedCustomSchemes = new ArrayList<>();

    /**
     * 低优先级兜底声明式动态路径 CORS 规则列表（自定义 {@code ReactiveCorsOriginProvider} Bean 优先级高于此配置）
     */
    @NestedConfigurationProperty
    private List<CorsRuleProperties> rules = new ArrayList<>();

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public boolean isFailClosedOnError() {
        return failClosedOnError;
    }

    public void setFailClosedOnError(boolean failClosedOnError) {
        this.failClosedOnError = failClosedOnError;
    }

    public Duration getResolveTimeout() {
        return resolveTimeout;
    }

    public void setResolveTimeout(Duration resolveTimeout) {
        this.resolveTimeout = resolveTimeout;
    }

    public Duration getDefaultMaxAge() {
        return defaultMaxAge;
    }

    public void setDefaultMaxAge(Duration defaultMaxAge) {
        this.defaultMaxAge = defaultMaxAge;
    }

    public List<String> getAllowedCustomSchemes() {
        return allowedCustomSchemes;
    }

    public void setAllowedCustomSchemes(List<String> allowedCustomSchemes) {
        this.allowedCustomSchemes = allowedCustomSchemes != null ? allowedCustomSchemes : new ArrayList<>();
    }

    public List<CorsRuleProperties> getRules() {
        return rules;
    }

    public void setRules(List<CorsRuleProperties> rules) {
        this.rules = rules != null ? rules : new ArrayList<>();
    }

    /**
     * 单条声明式路径级 CORS 规则配置项
     */
    public static class CorsRuleProperties {

        /**
         * 匹配的请求路径模式列表（支持 AntPath，如 {@code /.well-known/**}、{@code /oauth2/**}）
         */
        private List<String> pathPatterns = new ArrayList<>();

        /**
         * 是否为公开只读快捷规则（开启后锁定允许任意 Origin、仅限 GET/HEAD 且强制禁止携带凭证，适配 {@code /.well-known/**}）
         */
        private boolean publicReadOnly = false;

        /**
         * 允许的跨站来源列表（支持精确 {@code scheme://host[:port]}，非 {@code http}/{@code https} 来源须同时在顶层
         * {@code allowed-custom-schemes} 中显式放行；非 {@code publicReadOnly} 模式下允许使用 {@code *} 且不可与 {@code allowCredentials=true} 并存）
         */
        private List<String> allowedOrigins = new ArrayList<>();

        /**
         * 允许的 HTTP 方法列表（为空时默认允许 {@code GET, POST, PUT, PATCH, DELETE, OPTIONS, HEAD}）
         */
        private List<String> allowedMethods = new ArrayList<>();

        /**
         * 允许的请求头列表（为空时默认允许 {@code *}）
         */
        private List<String> allowedHeaders = new ArrayList<>();

        /**
         * 允许暴露给浏览器的响应头列表
         */
        private List<String> exposedHeaders = new ArrayList<>();

        /**
         * 是否允许携带跨站凭证（Cookie / Authorization）；严禁与通配来源 {@code *} 并存
         */
        private boolean allowCredentials = false;

        /**
         * 预检响应缓存时长（为空时回落顶层 {@code defaultMaxAge}）
         */
        private Duration maxAge;

        public List<String> getPathPatterns() {
            return pathPatterns;
        }

        public void setPathPatterns(List<String> pathPatterns) {
            this.pathPatterns = pathPatterns != null ? pathPatterns : new ArrayList<>();
        }

        public boolean isPublicReadOnly() {
            return publicReadOnly;
        }

        public void setPublicReadOnly(boolean publicReadOnly) {
            this.publicReadOnly = publicReadOnly;
        }

        public List<String> getAllowedOrigins() {
            return allowedOrigins;
        }

        public void setAllowedOrigins(List<String> allowedOrigins) {
            this.allowedOrigins = allowedOrigins != null ? allowedOrigins : new ArrayList<>();
        }

        public List<String> getAllowedMethods() {
            return allowedMethods;
        }

        public void setAllowedMethods(List<String> allowedMethods) {
            this.allowedMethods = allowedMethods != null ? allowedMethods : new ArrayList<>();
        }

        public List<String> getAllowedHeaders() {
            return allowedHeaders;
        }

        public void setAllowedHeaders(List<String> allowedHeaders) {
            this.allowedHeaders = allowedHeaders != null ? allowedHeaders : new ArrayList<>();
        }

        public List<String> getExposedHeaders() {
            return exposedHeaders;
        }

        public void setExposedHeaders(List<String> exposedHeaders) {
            this.exposedHeaders = exposedHeaders != null ? exposedHeaders : new ArrayList<>();
        }

        public boolean isAllowCredentials() {
            return allowCredentials;
        }

        public void setAllowCredentials(boolean allowCredentials) {
            this.allowCredentials = allowCredentials;
        }

        public Duration getMaxAge() {
            return maxAge;
        }

        public void setMaxAge(Duration maxAge) {
            this.maxAge = maxAge;
        }
    }
}
