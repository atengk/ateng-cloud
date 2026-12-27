package io.github.atengk.cloud.gateway.properties;

import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import org.springframework.boot.context.properties.NestedConfigurationProperty;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * 网关安全防御与鉴权配置属性
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class AtengGatewaySecurityProperties {

    /**
     * 不可被 YAML 覆写清空的零信任核心必洗内部标头集合
     */
    public static final List<String> CORE_SANITIZE_HEADERS = List.of(
            GatewayConstants.X_USER_ID,
            GatewayConstants.X_TENANT_ID,
            GatewayConstants.X_IGNORE_TENANT,
            GatewayConstants.SAME_TOKEN,
            GatewayConstants.SAME_TOKEN_UPPER,
            GatewayConstants.SA_SAME_TOKEN,
            GatewayConstants.SA_SAME_TOKEN_UNDERSCORE,
            GatewayConstants.TX_XID,
            GatewayConstants.TX_XID_HYPHEN,
            GatewayConstants.TX_BRANCH_TYPE,
            GatewayConstants.X_TRAFFIC_LANE,
            GatewayConstants.X_TRAFFIC_RULE,
            GatewayConstants.X_ORIGIN_SERVICE,
            GatewayConstants.X_GATEWAY_CALLER,
            GatewayConstants.X_ORIGINAL_FORWARDED_FOR,
            GatewayConstants.X_SIGN_APP_ID
    );

    /**
     * 安全默认系统白名单（移除了高危全量 /actuator/**，仅放行健康检查、文档资源与站点图标）
     */
    public static final List<String> DEFAULT_SAFE_SYSTEM_WHITELIST = List.of(
            "/actuator/health",
            "/actuator/health/**",
            "/docs/**",
            "/swagger-ui/**",
            "/swagger-ui.html",
            "/v3/api-docs/**",
            "/favicon.ico"
    );

    /**
     * 是否启用安全守卫与鉴权过滤器
     */
    private boolean enabled = true;

    /**
     * 是否启用 URI 规范化与目录穿越防卫过滤器
     */
    private boolean pathValidationEnabled = true;

    /**
     * 是否启用入站敏感标头物理剥离清洗过滤器
     */
    private boolean headerSanitizeEnabled = true;

    /**
     * 入站需强制剥离清洗的敏感标头列表（运行时自动与不可覆盖的 {@link #CORE_SANITIZE_HEADERS} 合并，绝不会因 YAML 覆写丢失核心必洗头）
     */
    private List<String> sanitizeHeaders = new ArrayList<>(CORE_SANITIZE_HEADERS);

    /**
     * 增量追加的入站需剥离敏感标头列表（推荐优先使用本字段向核心必洗集合增量扩展）
     */
    private List<String> extraSanitizeHeaders = new ArrayList<>();

    /**
     * 边缘清洗完成后，是否向下游注入权威网关调用源标头 {@code X-Gateway-Caller}（默认 true，供下游 Sentinel 溯源授权闭环）
     */
    private boolean injectGatewayCaller = true;

    /**
     * 是否启用真实公网客户端 IP 解析过滤器
     */
    private boolean clientIpEnabled = true;

    /**
     * 是否启用 IP 黑白名单过滤守卫
     */
    private boolean ipFilterEnabled = true;

    /**
     * 异步 IP 黑白名单 SPI 解析最大超时时间（默认 3s）
     */
    private Duration ipFilterTimeout = Duration.ofSeconds(3);

    /**
     * 当自定义响应式 IP 黑白名单 SPI 超时或异常时是否执行 Fail-Closed 返回 503（默认 true）
     */
    private boolean ipFilterFailClosed = true;

    /**
     * 是否启用响应式无锁链路追踪 Trace 过滤器
     */
    private boolean traceEnabled = true;

    /**
     * 是否启用 Sa-Token 响应式集中鉴权与同源签名过滤器
     */
    private boolean saTokenEnabled = true;

    /**
     * 是否向下游注入 Sa-Token 内部同源 Same-Token 受信凭据（仅当 saTokenEnabled=true 时生效）
     */
    private boolean sameTokenEnabled = true;

    /**
     * 当签发或刷新 {@code Same-Token} 发生底层异常（如 Redis 不可用）时是否严格 Fail-Closed 返回 HTTP 503（默认 true）
     */
    private boolean sameTokenFailClosed = true;

    /**
     * {@code Same-Token} 进程内短时本地缓存有效期（默认 10s，用于消除单请求多次同步 Redis RTT 与过期轮换风暴；设为 0 禁用本地缓存）
     */
    private Duration sameTokenCacheTtl = Duration.ofSeconds(10);

    /**
     * 是否启用内置安全系统白名单（默认 true，可通过关闭或覆盖 {@link #defaultSystemWhitelist} 精确收口）
     */
    private boolean includeDefaultSystemWhitelist = true;

    /**
     * 可定制的系统级白名单路径列表（默认仅放行 /actuator/health/**、OpenAPI 路径与 /favicon.ico，不再放行全量 /actuator/**）
     */
    private List<String> defaultSystemWhitelist = new ArrayList<>(DEFAULT_SAFE_SYSTEM_WHITELIST);

    /**
     * Sa-Token 鉴权忽略放行的 AntPath 路径列表（如 /auth/**）
     * <p>命中时跳过强制登录拦截，但若请求仍携带有效会话凭据，依然会按登录态透传用户与租户身份。</p>
     */
    private List<String> excludePaths = new ArrayList<>();

    /**
     * 纯匿名通道 AntPath 路径列表（如 /open/**, /public/screen/**）
     * <p>适用于由下游按独立签名/AppKey/只读票据独立鉴权且严禁混入操作员主会话身份的入口：
     * 命中时免登录放行、强制跳过主会话身份与租户提取（忽略顺带携带的 Cookie/Token），仅按开关签发内部同源 Same-Token；
     * 匹配优先级高于 {@code excludePaths}。</p>
     */
    private List<String> anonymousOnlyPaths = new ArrayList<>();

    /**
     * 默认 Sa-Token 账号体系标识（未命中 loginTypeMappings 路由映射时使用，默认 login）
     */
    private String defaultLoginType = "login";

    /**
     * 多账号体系路由映射规则（Key 为账号体系 loginType，如 admin、member；Value 为匹配的 AntPath 路径模式列表，如 /admin/**）
     * <p>命中多条规则时按最具体模式优先仲裁，同特异度保留配置声明顺序。</p>
     */
    private Map<String, List<String>> loginTypeMappings = new LinkedHashMap<>();

    /**
     * 是否启用复合 loginId ({tenantId}{delimiter}{userId}) 自动解包兼容
     * <p>仅当 Session 中缺少 login_user 载荷时受控生效，默认 true。</p>
     */
    private boolean compositeLoginIdEnabled = true;

    /**
     * 复合 loginId 解包分隔符（默认下划线 {@code "_"}，如租户或用户标识本身含下划线可定制为 {@code ":"} 等无歧义分隔符）
     */
    private String compositeLoginIdDelimiter = "_";

    /**
     * 是否在容器存在 Redis 模板且无自定义 {@code SaTokenDao} Bean 时自动装配分布式 Redis {@code SaTokenDao}（默认 true）
     */
    private boolean saTokenRedisDaoEnabled = true;

    /**
     * 异步卸载执行 Sa-Token 鉴权/会话查询与 Redis 操作的单次有界超时时间（默认 3s）
     */
    private Duration saTokenRedisTimeout = Duration.ofSeconds(3);

    /**
     * 前置可信反向代理跳数（未配置 {@link #trustedProxyCidrs} 时从右往左安全解析真实公网客户端 IP，默认 1）
     */
    private int trustedProxyCount = 1;

    /**
     * 前置可信反向代理网段/IP 白名单（支持单 IP 或 CIDR 如 {@code 10.0.0.0/8}、{@code 172.16.0.0/12}、{@code 127.0.0.1}）；
     * 非空时仅当物理对端 IP 命中该白名单才采信代理头，并自右向左剥离所有属于可信代理网段的跳，彻底根治直连 XFF 欺诈
     */
    private List<String> trustedProxyCidrs = new ArrayList<>();

    /**
     * 解析出权威真实客户端 IP 后，是否同步将转发下游的 {@code X-Forwarded-For} 规范化覆写为该权威 IP（默认 true，防止伪造 XFF 污染下游 Sentinel/Traffic）
     */
    private boolean sanitizeForwardedFor = true;

    /**
     * IP 黑名单列表（支持单 IP 如 192.168.1.100 或 CIDR 如 10.0.0.0/8，命中直接 403 阻断）
     */
    private List<String> ipBlacklist = new ArrayList<>();

    /**
     * IP 白名单列表（若配置非空，则仅放行白名单 IP，其它直接 403 阻断）
     */
    private List<String> ipWhitelist = new ArrayList<>();

    /**
     * 是否在 WebSocket 握手请求中从 {@code Sec-WebSocket-Protocol} 首部受控剥离 Bearer Token 凭据片段而不透传下游（默认 false，Opt-in）
     */
    private boolean stripSubprotocolBearer = false;

    /**
     * WebSocket 握手一次性短票据核销配置（默认关闭，按需 Opt-in 开启）
     */
    @NestedConfigurationProperty
    private AtengGatewayWsTicketProperties wsTicket = new AtengGatewayWsTicketProperties();

    /**
     * 获取合并后的不可覆盖有效必洗标头集合（{@link #CORE_SANITIZE_HEADERS} ∪ {@link #sanitizeHeaders} ∪ {@link #extraSanitizeHeaders}）
     *
     * @return 去重且保持声明顺序的不可变清洗标头列表
     */
    public List<String> resolveEffectiveSanitizeHeaders() {
        Set<String> merged = new LinkedHashSet<>(CORE_SANITIZE_HEADERS);
        if (sanitizeHeaders != null) {
            for (String h : sanitizeHeaders) {
                if (h != null && !h.isBlank()) {
                    merged.add(h.trim());
                }
            }
        }
        if (extraSanitizeHeaders != null) {
            for (String h : extraSanitizeHeaders) {
                if (h != null && !h.isBlank()) {
                    merged.add(h.trim());
                }
            }
        }
        return Collections.unmodifiableList(new ArrayList<>(merged));
    }

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public boolean isPathValidationEnabled() {
        return pathValidationEnabled;
    }

    public void setPathValidationEnabled(boolean pathValidationEnabled) {
        this.pathValidationEnabled = pathValidationEnabled;
    }

    public boolean isHeaderSanitizeEnabled() {
        return headerSanitizeEnabled;
    }

    public void setHeaderSanitizeEnabled(boolean headerSanitizeEnabled) {
        this.headerSanitizeEnabled = headerSanitizeEnabled;
    }

    public List<String> getSanitizeHeaders() {
        return sanitizeHeaders;
    }

    public void setSanitizeHeaders(List<String> sanitizeHeaders) {
        this.sanitizeHeaders = sanitizeHeaders != null ? sanitizeHeaders : new ArrayList<>();
    }

    public List<String> getExtraSanitizeHeaders() {
        return extraSanitizeHeaders;
    }

    public void setExtraSanitizeHeaders(List<String> extraSanitizeHeaders) {
        this.extraSanitizeHeaders = extraSanitizeHeaders != null ? extraSanitizeHeaders : new ArrayList<>();
    }

    public boolean isInjectGatewayCaller() {
        return injectGatewayCaller;
    }

    public void setInjectGatewayCaller(boolean injectGatewayCaller) {
        this.injectGatewayCaller = injectGatewayCaller;
    }

    public boolean isClientIpEnabled() {
        return clientIpEnabled;
    }

    public void setClientIpEnabled(boolean clientIpEnabled) {
        this.clientIpEnabled = clientIpEnabled;
    }

    public boolean isIpFilterEnabled() {
        return ipFilterEnabled;
    }

    public void setIpFilterEnabled(boolean ipFilterEnabled) {
        this.ipFilterEnabled = ipFilterEnabled;
    }

    public Duration getIpFilterTimeout() {
        return ipFilterTimeout;
    }

    public void setIpFilterTimeout(Duration ipFilterTimeout) {
        this.ipFilterTimeout = ipFilterTimeout;
    }

    public boolean isIpFilterFailClosed() {
        return ipFilterFailClosed;
    }

    public void setIpFilterFailClosed(boolean ipFilterFailClosed) {
        this.ipFilterFailClosed = ipFilterFailClosed;
    }

    public boolean isTraceEnabled() {
        return traceEnabled;
    }

    public void setTraceEnabled(boolean traceEnabled) {
        this.traceEnabled = traceEnabled;
    }

    public boolean isSaTokenEnabled() {
        return saTokenEnabled;
    }

    public void setSaTokenEnabled(boolean saTokenEnabled) {
        this.saTokenEnabled = saTokenEnabled;
    }

    public boolean isSameTokenEnabled() {
        return sameTokenEnabled;
    }

    public void setSameTokenEnabled(boolean sameTokenEnabled) {
        this.sameTokenEnabled = sameTokenEnabled;
    }

    public boolean isSameTokenFailClosed() {
        return sameTokenFailClosed;
    }

    public void setSameTokenFailClosed(boolean sameTokenFailClosed) {
        this.sameTokenFailClosed = sameTokenFailClosed;
    }

    public Duration getSameTokenCacheTtl() {
        return sameTokenCacheTtl;
    }

    public void setSameTokenCacheTtl(Duration sameTokenCacheTtl) {
        this.sameTokenCacheTtl = sameTokenCacheTtl;
    }

    public boolean isIncludeDefaultSystemWhitelist() {
        return includeDefaultSystemWhitelist;
    }

    public void setIncludeDefaultSystemWhitelist(boolean includeDefaultSystemWhitelist) {
        this.includeDefaultSystemWhitelist = includeDefaultSystemWhitelist;
    }

    public List<String> getDefaultSystemWhitelist() {
        return defaultSystemWhitelist;
    }

    public void setDefaultSystemWhitelist(List<String> defaultSystemWhitelist) {
        this.defaultSystemWhitelist = defaultSystemWhitelist != null ? defaultSystemWhitelist : new ArrayList<>();
    }

    public List<String> getExcludePaths() {
        return excludePaths;
    }

    public void setExcludePaths(List<String> excludePaths) {
        this.excludePaths = excludePaths != null ? excludePaths : new ArrayList<>();
    }

    public List<String> getAnonymousOnlyPaths() {
        return anonymousOnlyPaths;
    }

    public void setAnonymousOnlyPaths(List<String> anonymousOnlyPaths) {
        this.anonymousOnlyPaths = anonymousOnlyPaths != null ? anonymousOnlyPaths : new ArrayList<>();
    }

    public String getDefaultLoginType() {
        return defaultLoginType;
    }

    public void setDefaultLoginType(String defaultLoginType) {
        this.defaultLoginType = defaultLoginType;
    }

    public Map<String, List<String>> getLoginTypeMappings() {
        return loginTypeMappings;
    }

    public void setLoginTypeMappings(Map<String, List<String>> loginTypeMappings) {
        this.loginTypeMappings = loginTypeMappings != null ? loginTypeMappings : new LinkedHashMap<>();
    }

    public boolean isCompositeLoginIdEnabled() {
        return compositeLoginIdEnabled;
    }

    public void setCompositeLoginIdEnabled(boolean compositeLoginIdEnabled) {
        this.compositeLoginIdEnabled = compositeLoginIdEnabled;
    }

    public String getCompositeLoginIdDelimiter() {
        return compositeLoginIdDelimiter;
    }

    public void setCompositeLoginIdDelimiter(String compositeLoginIdDelimiter) {
        this.compositeLoginIdDelimiter = compositeLoginIdDelimiter;
    }

    public boolean isSaTokenRedisDaoEnabled() {
        return saTokenRedisDaoEnabled;
    }

    public void setSaTokenRedisDaoEnabled(boolean saTokenRedisDaoEnabled) {
        this.saTokenRedisDaoEnabled = saTokenRedisDaoEnabled;
    }

    public Duration getSaTokenRedisTimeout() {
        return saTokenRedisTimeout;
    }

    public void setSaTokenRedisTimeout(Duration saTokenRedisTimeout) {
        this.saTokenRedisTimeout = saTokenRedisTimeout;
    }

    public int getTrustedProxyCount() {
        return trustedProxyCount;
    }

    public void setTrustedProxyCount(int trustedProxyCount) {
        this.trustedProxyCount = trustedProxyCount;
    }

    public List<String> getTrustedProxyCidrs() {
        return trustedProxyCidrs;
    }

    public void setTrustedProxyCidrs(List<String> trustedProxyCidrs) {
        this.trustedProxyCidrs = trustedProxyCidrs != null ? trustedProxyCidrs : new ArrayList<>();
    }

    public boolean isSanitizeForwardedFor() {
        return sanitizeForwardedFor;
    }

    public void setSanitizeForwardedFor(boolean sanitizeForwardedFor) {
        this.sanitizeForwardedFor = sanitizeForwardedFor;
    }

    public List<String> getIpBlacklist() {
        return ipBlacklist;
    }

    public void setIpBlacklist(List<String> ipBlacklist) {
        this.ipBlacklist = ipBlacklist != null ? ipBlacklist : new ArrayList<>();
    }

    public List<String> getIpWhitelist() {
        return ipWhitelist;
    }

    public void setIpWhitelist(List<String> ipWhitelist) {
        this.ipWhitelist = ipWhitelist != null ? ipWhitelist : new ArrayList<>();
    }

    public boolean isStripSubprotocolBearer() {
        return stripSubprotocolBearer;
    }

    public void setStripSubprotocolBearer(boolean stripSubprotocolBearer) {
        this.stripSubprotocolBearer = stripSubprotocolBearer;
    }

    public AtengGatewayWsTicketProperties getWsTicket() {
        return wsTicket;
    }

    public void setWsTicket(AtengGatewayWsTicketProperties wsTicket) {
        this.wsTicket = wsTicket != null ? wsTicket : new AtengGatewayWsTicketProperties();
    }
}
