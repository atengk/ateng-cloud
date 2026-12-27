package io.github.atengk.cloud.traffic.properties;

import io.github.atengk.cloud.traffic.constant.TrafficConstants;
import io.github.atengk.cloud.traffic.rule.model.TrafficRule;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.NestedConfigurationProperty;
import org.springframework.core.Ordered;
import org.springframework.util.StringUtils;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * 全链路流量治理与金丝雀灰度配置属性
 *
 * @author Ateng
 * @since 2026-10-29
 */
@ConfigurationProperties(prefix = TrafficConstants.PROPERTIES_PREFIX)
public class AtengTrafficProperties {

    /**
     * 是否启用全链路流量治理与灰度调度
     */
    private boolean enabled = true;

    /**
     * 当前微服务实例所属的灰度泳道标签 (空表示基线节点，供 Nacos 元数据、Dubbo Provider 及健康诊断统一读取)
     */
    private String tag = "";

    /**
     * 流量染色请求头键名
     */
    private String headerName = TrafficConstants.HEADER_TRAFFIC_TAG;

    /**
     * 流量染色 URL Query 参数键名
     */
    private String paramName = TrafficConstants.PARAM_TRAFFIC_TAG;

    /**
     * 是否允许直接接受外部入站流量染色标记总开关 (默认 true；关闭时剥离外部染色标头并继续走动态/静态规则评估)
     */
    private boolean allowInboundTag = true;

    /**
     * 是否允许从入站 HTTP 请求头提取流量染色标签 (默认 true)
     */
    private boolean allowHeaderTag = true;

    /**
     * 是否允许从入站 URL Query 参数提取流量染色标签 (默认 true，生产公网建议设为 false 防止 URL 拼接蹭灰度)
     */
    private boolean allowQueryTag = true;

    /**
     * 目标灰度实例全下线或未命中时，是否平滑降级至基线实例 (杜绝 503 报警)
     */
    private boolean fallbackToDefault = true;

    /**
     * 是否开启金融级严格泳道隔离模式 (未命中灰度实例时直接阻断抛出异常，优先级高于 fallbackToDefault)
     */
    private boolean strictLane = false;

    /**
     * 按下游目标服务名精细化开启严格泳道隔离的 serviceId 集合 (忽略大小写匹配)
     */
    private Set<String> strictLaneServices = new LinkedHashSet<>();

    /**
     * 按流量染色标签精细化开启严格泳道隔离的 tag 集合 (忽略大小写匹配)
     */
    private Set<String> strictLaneTags = new LinkedHashSet<>();

    /**
     * 是否开启跨跳泳道穿透保持语义 (中间服务降级至基线后，后续出站调用依然优先重回灰度泳道)
     */
    private boolean laneContinuity = true;

    /**
     * 入站流量染色过滤器执行顺序 (默认最高优先级后移 50，位于链路追踪 Filter 之后)
     */
    private int filterOrder = Ordered.HIGHEST_PRECEDENCE + 50;

    /**
     * 客户端负载均衡本地服务实例缓存时效 (默认 3 秒，收敛 Spring 默认 35 秒盲区)
     */
    private Duration cacheTtl = Duration.ofSeconds(3);

    /**
     * 允许放行的合法流量染色标签白名单集合 (为空表示不启用白名单校验，全量放行合法格式标签；非空时忽略大小写匹配)
     */
    private Set<String> allowedTags = new LinkedHashSet<>();

    /**
     * 当检测到未授权或格式非法流量染色标签时的安全处置策略 (默认 STRIP: 剥离并降级至基线；REJECT: 阻断抛出 4212 异常)
     */
    private TrafficWhitelistAction whitelistAction = TrafficWhitelistAction.STRIP;

    /**
     * 白名单或格式非法触发 REJECT 阻断时返回的物理 HTTP 状态码 (默认 200 保持统一 Result 契约，可选 400 或 403)
     */
    private int rejectHttpStatus = 200;

    /**
     * 可信反向代理 IP/CIDR 白名单集合 (非空时启用 CIDR Fail-Closed 模式，仅物理对端命中网段时采信代理头解析客户端 IP)
     */
    private List<String> trustedProxyCidrs = new ArrayList<>();

    /**
     * 前置可信反向代理跳数 (仅在 {@link #trustedProxyCidrs} 为空时生效；默认 0 表示 Fail-Closed 不信任代理头，仅取直连 remoteAddr)
     */
    private int trustedProxyCount = 0;

    /**
     * 规则评估提取 USER_ID / TENANT_ID 时，在 ThreadLocal 业务上下文为空时是否允许回退读取请求头 X-User-Id / X-Tenant-Id (默认 true)
     */
    private boolean allowHeaderIdentityFallback = true;

    /**
     * 规则评估提取 USER_ID / TENANT_ID 时，是否允许回退读取 URL Query 参数 userId / tenantId (默认 false，防御 URL 拼接越权)
     */
    private boolean allowQueryIdentityFallback = false;

    /**
     * 响应头流量染色调试回显配置 (默认关闭)
     */
    @NestedConfigurationProperty
    private ResponseEchoProperties responseEcho = new ResponseEchoProperties();

    /**
     * 监控指标低基数防爆上限配置
     */
    @NestedConfigurationProperty
    private MetricsProperties metrics = new MetricsProperties();

    /**
     * K8s 纯内存无阻塞健康探针配置
     */
    @NestedConfigurationProperty
    private HealthProperties health = new HealthProperties();

    /**
     * 响应式网关动态规则桥接配置
     */
    @NestedConfigurationProperty
    private GatewayBridgeProperties gatewayBridge = new GatewayBridgeProperties();

    /**
     * Nacos 动态流量规则分级监听配置
     */
    @NestedConfigurationProperty
    private TrafficNacosProperties nacos = new TrafficNacosProperties();

    /**
     * 本地静态配置的流量分流规则列表 (Hierarchical Rule Resolution 第三级本地兜底源)
     */
    @NestedConfigurationProperty
    private List<TrafficRule> rules = new ArrayList<>();

    /**
     * Actuator 诊断与沙箱端点配置
     */
    @NestedConfigurationProperty
    private TrafficActuatorProperties actuator = new TrafficActuatorProperties();

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public String getTag() {
        return tag;
    }

    public void setTag(String tag) {
        this.tag = tag != null ? tag.trim() : "";
    }

    public String getHeaderName() {
        return headerName;
    }

    public void setHeaderName(String headerName) {
        this.headerName = headerName;
    }

    /**
     * 解析当前生效的流量染色 HTTP 请求头键名（缺省回退至标准常量 {@code X-Traffic-Tag}）
     *
     * @return 规范化后的请求头键名
     */
    public String resolveHeaderName() {
        return headerName != null && !headerName.isBlank()
                ? headerName.trim()
                : TrafficConstants.HEADER_TRAFFIC_TAG;
    }

    public String getParamName() {
        return paramName;
    }

    public void setParamName(String paramName) {
        this.paramName = paramName;
    }

    /**
     * 解析当前生效的流量染色 URL Query 参数键名（缺省回退至标准常量 {@code traffic_tag}）
     *
     * @return 规范化后的查询参数键名
     */
    public String resolveParamName() {
        return paramName != null && !paramName.isBlank()
                ? paramName.trim()
                : TrafficConstants.PARAM_TRAFFIC_TAG;
    }

    public boolean isAllowInboundTag() {
        return allowInboundTag;
    }

    public void setAllowInboundTag(boolean allowInboundTag) {
        this.allowInboundTag = allowInboundTag;
    }

    public boolean isAllowHeaderTag() {
        return allowHeaderTag;
    }

    public void setAllowHeaderTag(boolean allowHeaderTag) {
        this.allowHeaderTag = allowHeaderTag;
    }

    public boolean isAllowQueryTag() {
        return allowQueryTag;
    }

    public void setAllowQueryTag(boolean allowQueryTag) {
        this.allowQueryTag = allowQueryTag;
    }

    public boolean isFallbackToDefault() {
        return fallbackToDefault;
    }

    public void setFallbackToDefault(boolean fallbackToDefault) {
        this.fallbackToDefault = fallbackToDefault;
    }

    public boolean isStrictLane() {
        return strictLane;
    }

    public void setStrictLane(boolean strictLane) {
        this.strictLane = strictLane;
    }

    public Set<String> getStrictLaneServices() {
        return strictLaneServices;
    }

    public void setStrictLaneServices(Set<String> strictLaneServices) {
        this.strictLaneServices = strictLaneServices != null
                ? new LinkedHashSet<>(strictLaneServices)
                : new LinkedHashSet<>();
    }

    public Set<String> getStrictLaneTags() {
        return strictLaneTags;
    }

    public void setStrictLaneTags(Set<String> strictLaneTags) {
        this.strictLaneTags = strictLaneTags != null
                ? new LinkedHashSet<>(strictLaneTags)
                : new LinkedHashSet<>();
    }

    /**
     * 综合判定当前调用是否需要激活严格泳道隔离 (全局 strict-lane、按目标服务名或按流量标签任一命中即生效，忽略大小写)
     *
     * @param serviceId 下游目标服务名 (可为 null)
     * @param tag       当前活跃流量染色标签 (可为 null)
     * @return true 表示命中强隔离，缺失灰度实例时必须 Fail-Fast 阻断；false 表示允许平滑降级
     */
    public boolean isStrictLaneRequired(String serviceId, String tag) {
        if (strictLane) {
            return true;
        }
        if (containsIgnoreCase(strictLaneServices, serviceId)) {
            return true;
        }
        return containsIgnoreCase(strictLaneTags, tag);
    }

    /**
     * 判定指定非基线标签是否在 {@link #allowedTags} 授权白名单中（空集合或仅空白条目视为不限白名单；非空时 trim 并忽略大小写）
     *
     * @param tag 待校验标签
     * @return true 表示允许放行，false 表示未授权
     */
    public boolean isTagAllowed(String tag) {
        if (allowedTags == null || allowedTags.isEmpty()) {
            return true;
        }
        if (!StringUtils.hasText(tag)) {
            return false;
        }
        String target = tag.trim();
        boolean hasEffectiveRule = false;
        for (String candidate : allowedTags) {
            if (!StringUtils.hasText(candidate)) {
                continue;
            }
            hasEffectiveRule = true;
            if (candidate.trim().equalsIgnoreCase(target)) {
                return true;
            }
        }
        return !hasEffectiveRule;
    }

    private static boolean containsIgnoreCase(Set<String> candidates, String value) {
        if (candidates == null || candidates.isEmpty() || value == null || value.isBlank()) {
            return false;
        }
        String target = value.trim();
        for (String candidate : candidates) {
            if (candidate != null && candidate.trim().equalsIgnoreCase(target)) {
                return true;
            }
        }
        return false;
    }

    public boolean isLaneContinuity() {
        return laneContinuity;
    }

    public void setLaneContinuity(boolean laneContinuity) {
        this.laneContinuity = laneContinuity;
    }

    public int getFilterOrder() {
        return filterOrder;
    }

    public void setFilterOrder(int filterOrder) {
        this.filterOrder = filterOrder;
    }

    public Duration getCacheTtl() {
        return cacheTtl;
    }

    public void setCacheTtl(Duration cacheTtl) {
        this.cacheTtl = cacheTtl;
    }

    public Set<String> getAllowedTags() {
        return allowedTags;
    }

    public void setAllowedTags(Set<String> allowedTags) {
        this.allowedTags = allowedTags != null ? new LinkedHashSet<>(allowedTags) : new LinkedHashSet<>();
    }

    public TrafficWhitelistAction getWhitelistAction() {
        return whitelistAction;
    }

    public void setWhitelistAction(TrafficWhitelistAction whitelistAction) {
        this.whitelistAction = whitelistAction != null ? whitelistAction : TrafficWhitelistAction.STRIP;
    }

    public int getRejectHttpStatus() {
        return rejectHttpStatus;
    }

    public void setRejectHttpStatus(int rejectHttpStatus) {
        this.rejectHttpStatus = rejectHttpStatus;
    }

    public List<String> getTrustedProxyCidrs() {
        return trustedProxyCidrs;
    }

    public void setTrustedProxyCidrs(List<String> trustedProxyCidrs) {
        this.trustedProxyCidrs = trustedProxyCidrs != null ? new ArrayList<>(trustedProxyCidrs) : new ArrayList<>();
    }

    public int getTrustedProxyCount() {
        return trustedProxyCount;
    }

    public void setTrustedProxyCount(int trustedProxyCount) {
        this.trustedProxyCount = trustedProxyCount;
    }

    public boolean isAllowHeaderIdentityFallback() {
        return allowHeaderIdentityFallback;
    }

    public void setAllowHeaderIdentityFallback(boolean allowHeaderIdentityFallback) {
        this.allowHeaderIdentityFallback = allowHeaderIdentityFallback;
    }

    public boolean isAllowQueryIdentityFallback() {
        return allowQueryIdentityFallback;
    }

    public void setAllowQueryIdentityFallback(boolean allowQueryIdentityFallback) {
        this.allowQueryIdentityFallback = allowQueryIdentityFallback;
    }

    public ResponseEchoProperties getResponseEcho() {
        return responseEcho;
    }

    public void setResponseEcho(ResponseEchoProperties responseEcho) {
        this.responseEcho = responseEcho != null ? responseEcho : new ResponseEchoProperties();
    }

    public MetricsProperties getMetrics() {
        return metrics;
    }

    public void setMetrics(MetricsProperties metrics) {
        this.metrics = metrics != null ? metrics : new MetricsProperties();
    }

    public HealthProperties getHealth() {
        return health;
    }

    public void setHealth(HealthProperties health) {
        this.health = health != null ? health : new HealthProperties();
    }

    public GatewayBridgeProperties getGatewayBridge() {
        return gatewayBridge;
    }

    public void setGatewayBridge(GatewayBridgeProperties gatewayBridge) {
        this.gatewayBridge = gatewayBridge != null ? gatewayBridge : new GatewayBridgeProperties();
    }

    public TrafficNacosProperties getNacos() {
        return nacos;
    }

    public void setNacos(TrafficNacosProperties nacos) {
        this.nacos = nacos != null ? nacos : new TrafficNacosProperties();
    }

    public List<TrafficRule> getRules() {
        return rules;
    }

    public void setRules(List<TrafficRule> rules) {
        this.rules = rules != null ? new ArrayList<>(rules) : new ArrayList<>();
    }

    /**
     * 解析本地静态分流规则列表，统一过滤空元素并返回不可变只读视图
     *
     * @return 不可变本地静态规则列表 (永不为 null)
     */
    public List<TrafficRule> resolveLocalRules() {
        if (rules == null || rules.isEmpty()) {
            return Collections.emptyList();
        }
        List<TrafficRule> sanitized = new ArrayList<>(rules.size());
        for (TrafficRule rule : rules) {
            if (rule != null) {
                sanitized.add(rule);
            }
        }
        return sanitized.isEmpty() ? Collections.emptyList() : Collections.unmodifiableList(sanitized);
    }

    public TrafficActuatorProperties getActuator() {
        return actuator;
    }

    public void setActuator(TrafficActuatorProperties actuator) {
        this.actuator = actuator != null ? actuator : new TrafficActuatorProperties();
    }

    /**
     * 响应头流量染色调试回显配置
     */
    public static class ResponseEchoProperties {

        /**
         * 是否开启响应头流量三元组调试回显 (默认 false，防止向公网泄露内部泳道与规则信息)
         */
        private boolean enabled = false;

        /**
         * 按需触发调试回显的请求头名称 (为空表示开启 {@link #enabled} 后全量回显；非空如 {@code X-Traffic-Debug} 时，
         * 仅在请求携带该标头且值非空且不为 {@code false}/{@code 0} 时回写响应头)
         */
        private String debugHeaderName = "";

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public String getDebugHeaderName() {
            return debugHeaderName;
        }

        public void setDebugHeaderName(String debugHeaderName) {
            this.debugHeaderName = debugHeaderName != null ? debugHeaderName.trim() : "";
        }
    }

    /**
     * 监控指标低基数上限守卫配置
     */
    public static class MetricsProperties {

        /**
         * 允许注册至 Micrometer 维度的最大不同服务名基数上限 (默认 128，超限归并至 {@code __overflow__})
         */
        private int maxDistinctServices = 128;

        /**
         * 允许注册至 Micrometer 维度的最大不同合法流量标签基数上限 (默认 64，超限归并至 {@code __overflow__})
         */
        private int maxDistinctTags = 64;

        public int getMaxDistinctServices() {
            return maxDistinctServices;
        }

        public void setMaxDistinctServices(int maxDistinctServices) {
            this.maxDistinctServices = maxDistinctServices;
        }

        public int getMaxDistinctTags() {
            return maxDistinctTags;
        }

        public void setMaxDistinctTags(int maxDistinctTags) {
            this.maxDistinctTags = maxDistinctTags;
        }
    }

    /**
     * K8s 纯内存无阻塞健康探针配置
     */
    public static class HealthProperties {

        /**
         * 是否启用 Traffic 健康探针 (默认 true)
         */
        private boolean enabled = true;

        /**
         * 当 Nacos 规则订阅异常、Fail-Safe 拦截或降级至本地快照时，是否将健康状态切为 DOWN (默认 false 保活 UP + degraded=true，防 K8s 探针雪崩)
         */
        private boolean downOnDegraded = false;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public boolean isDownOnDegraded() {
            return downOnDegraded;
        }

        public void setDownOnDegraded(boolean downOnDegraded) {
            this.downOnDegraded = downOnDegraded;
        }
    }

    /**
     * 响应式网关动态规则桥接配置
     */
    public static class GatewayBridgeProperties {

        /**
         * 当检测到 {@code ateng-cloud-gateway} 共存时，是否自动注册桥接 {@code TrafficTagResolver} SPI 接入动态分流规则引擎 (默认 true)
         */
        private boolean enabled = true;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }
    }
}
