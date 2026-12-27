package io.github.atengk.cloud.sentinel.properties;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.NestedConfigurationProperty;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Sentinel 流量防卫底座核心配置属性
 *
 * <p>集中定义 WebMVC 阻断响应、RESTful 路径防爆、可信来源溯源与基数封顶、切面兜底、
 * 三入口对称异常豁免、HTTP 客户端防护、Micrometer 指标、无阻塞健康探针、事件审计与停机治理参数。</p>
 *
 * @author Ateng
 * @since 2026-10-29
 */
@ConfigurationProperties(prefix = "ateng.cloud.sentinel")
public class AtengSentinelProperties {

    /**
     * 是否启用 ateng-cloud-sentinel 流量防卫增强底座
     */
    private boolean enabled = true;

    /**
     * 阻断异常响应对齐配置
     */
    @NestedConfigurationProperty
    private BlockHandlerProperties blockHandler = new BlockHandlerProperties();

    /**
     * RESTful 路径清洗与资源防爆配置
     */
    @NestedConfigurationProperty
    private UrlCleanProperties urlClean = new UrlCleanProperties();

    /**
     * 请求来源解析与基数防爆配置
     */
    @NestedConfigurationProperty
    private OriginParserProperties originParser = new OriginParserProperties();

    /**
     * @SentinelResource 切面异常兜底配置
     */
    @NestedConfigurationProperty
    private BlockAdviceProperties blockAdvice = new BlockAdviceProperties();

    /**
     * 跨入口异常熔断自动追踪与对称豁免配置
     */
    @NestedConfigurationProperty
    private TraceProperties trace = new TraceProperties();

    /**
     * Sentinel 全景健康与规则自省 Actuator 端点配置
     */
    @NestedConfigurationProperty
    private EndpointProperties endpoint = new EndpointProperties();

    /**
     * Spring WebMVC 拦截器上游 Bug 修复配置
     */
    @NestedConfigurationProperty
    private WebInterceptorProperties webInterceptor = new WebInterceptorProperties();

    /**
     * Feign 受管降级工厂与分布式事务防卫配置
     */
    @NestedConfigurationProperty
    private FallbackProperties fallback = new FallbackProperties();

    /**
     * RestClient / RestTemplate 出站流量保护配置
     */
    @NestedConfigurationProperty
    private HttpClientProperties httpClient = new HttpClientProperties();

    /**
     * Micrometer 低基数指标导出配置
     */
    @NestedConfigurationProperty
    private MetricsProperties metrics = new MetricsProperties();

    /**
     * K8s 无阻塞健康检查探针配置
     */
    @NestedConfigurationProperty
    private HealthProperties health = new HealthProperties();

    /**
     * 熔断状态跃迁与阻断审计事件配置
     */
    @NestedConfigurationProperty
    private EventsProperties events = new EventsProperties();

    /**
     * Sentinel 优雅停机与全局静态回调清理配置
     */
    @NestedConfigurationProperty
    private LifecycleProperties lifecycle = new LifecycleProperties();

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public BlockHandlerProperties getBlockHandler() {
        return blockHandler;
    }

    public void setBlockHandler(BlockHandlerProperties blockHandler) {
        this.blockHandler = blockHandler != null ? blockHandler : new BlockHandlerProperties();
    }

    public UrlCleanProperties getUrlClean() {
        return urlClean;
    }

    public void setUrlClean(UrlCleanProperties urlClean) {
        this.urlClean = urlClean != null ? urlClean : new UrlCleanProperties();
    }

    public OriginParserProperties getOriginParser() {
        return originParser;
    }

    public void setOriginParser(OriginParserProperties originParser) {
        this.originParser = originParser != null ? originParser : new OriginParserProperties();
    }

    public BlockAdviceProperties getBlockAdvice() {
        return blockAdvice;
    }

    public void setBlockAdvice(BlockAdviceProperties blockAdvice) {
        this.blockAdvice = blockAdvice != null ? blockAdvice : new BlockAdviceProperties();
    }

    public TraceProperties getTrace() {
        return trace;
    }

    public void setTrace(TraceProperties trace) {
        this.trace = trace != null ? trace : new TraceProperties();
    }

    public EndpointProperties getEndpoint() {
        return endpoint;
    }

    public void setEndpoint(EndpointProperties endpoint) {
        this.endpoint = endpoint != null ? endpoint : new EndpointProperties();
    }

    public WebInterceptorProperties getWebInterceptor() {
        return webInterceptor;
    }

    public void setWebInterceptor(WebInterceptorProperties webInterceptor) {
        this.webInterceptor = webInterceptor != null ? webInterceptor : new WebInterceptorProperties();
    }

    public FallbackProperties getFallback() {
        return fallback;
    }

    public void setFallback(FallbackProperties fallback) {
        this.fallback = fallback != null ? fallback : new FallbackProperties();
    }

    public HttpClientProperties getHttpClient() {
        return httpClient;
    }

    public void setHttpClient(HttpClientProperties httpClient) {
        this.httpClient = httpClient != null ? httpClient : new HttpClientProperties();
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

    public EventsProperties getEvents() {
        return events;
    }

    public void setEvents(EventsProperties events) {
        this.events = events != null ? events : new EventsProperties();
    }

    public LifecycleProperties getLifecycle() {
        return lifecycle;
    }

    public void setLifecycle(LifecycleProperties lifecycle) {
        this.lifecycle = lifecycle != null ? lifecycle : new LifecycleProperties();
    }

    /**
     * 阻断响应码输出模式
     */
    public enum BlockCodeMode {
        /**
         * 输出 Sentinel 细分错误码 (4201~4205)，默认兼容存量契约
         */
        SENTINEL_CODE,
        /**
         * 对齐网关与标准 HTTP 语义状态码 (429 / 503 / 403，且 429 默认附带 Retry-After: 1)
         */
        HTTP_STATUS
    }

    /**
     * 阻断响应处理公共配置基类
     */
    public abstract static class AbstractBlockResponseProperties {

        /**
         * 是否启用处理器
         */
        private boolean enabled = true;

        /**
         * 是否物理对齐 HTTP 状态码 (限流返回 429 Too Many Requests，降级返回 503 Service Unavailable)
         * <p>若设为 false，则物理 HTTP 状态码返回 200 OK，仅在响应体 Result 中体现错误码</p>
         */
        private boolean httpStatusAlign = true;

        /**
         * 阻断响应 JSON {@code Result.code} 输出口径模式（默认 {@link BlockCodeMode#SENTINEL_CODE} 保持 4201~4205 向后兼容；
         * 设为 {@link BlockCodeMode#HTTP_STATUS} 时输出 429/503/403，与网关保持一致）
         */
        private BlockCodeMode codeMode = BlockCodeMode.SENTINEL_CODE;

        /**
         * 阻断响应附带的 Retry-After 退避时长 (为 0 时不输出该响应头，默认 {@link Duration#ZERO}，不允许负值)
         */
        private Duration retryAfter = Duration.ZERO;

        /**
         * 内部标记是否由调用方显式配置过 retryAfter（用于区分未配置与显式配置 0s 禁用）
         */
        private transient boolean retryAfterConfigured = false;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public boolean isHttpStatusAlign() {
            return httpStatusAlign;
        }

        public void setHttpStatusAlign(boolean httpStatusAlign) {
            this.httpStatusAlign = httpStatusAlign;
        }

        public BlockCodeMode getCodeMode() {
            return codeMode;
        }

        public void setCodeMode(BlockCodeMode codeMode) {
            this.codeMode = codeMode != null ? codeMode : BlockCodeMode.SENTINEL_CODE;
        }

        public Duration getRetryAfter() {
            return retryAfter;
        }

        public void setRetryAfter(Duration retryAfter) {
            this.retryAfterConfigured = true;
            this.retryAfter = retryAfter != null ? retryAfter : Duration.ZERO;
        }

        /**
         * 解析最终生效的 Retry-After 退避时长：若用户未显式配置且处于 {@link BlockCodeMode#HTTP_STATUS} 模式的 429 场景，
         * 自动对齐网关默认返回 {@code 1s}
         * <p>参数采用原始整数状态码而非 {@code HttpStatus}，避免在缺失 {@code spring-web} 的纯非 Web 宿主中绑定属性时触发类加载失败。</p>
         *
         * @param targetStatusCode 目标语义 HTTP 状态码（如 {@code 429} / {@code 503} / {@code 403}）
         * @return 生效的 Retry-After 时长
         */
        public Duration resolveEffectiveRetryAfter(int targetStatusCode) {
            if (retryAfter != null && !retryAfter.isNegative() && !retryAfter.isZero()) {
                return retryAfter;
            }
            if (!retryAfterConfigured
                    && codeMode == BlockCodeMode.HTTP_STATUS
                    && targetStatusCode == 429) {
                return Duration.ofSeconds(1);
            }
            return Duration.ZERO;
        }

        /**
         * 获取退避秒数 (兼容数值秒数配置与 {@link Duration} 的整数秒转换)
         */
        public int getRetryAfterSeconds() {
            if (retryAfter == null || retryAfter.isNegative()) {
                return 0;
            }
            long seconds = retryAfter.toSeconds();
            return seconds > Integer.MAX_VALUE ? Integer.MAX_VALUE : (int) seconds;
        }

        /**
         * 设置退避秒数 (兼容 {@code retry-after-seconds} 配置绑定；负值交由启动校验器 Fail-Fast 拦截)
         */
        public void setRetryAfterSeconds(int retryAfterSeconds) {
            this.retryAfterConfigured = true;
            this.retryAfter = Duration.ofSeconds(retryAfterSeconds);
        }

        /**
         * 重置 Retry-After 退避配置至默认未显式配置状态
         */
        public void resetRetryAfter() {
            this.retryAfterConfigured = false;
            this.retryAfter = Duration.ZERO;
        }
    }

    /**
     * 阻断异常响应处理配置
     */
    public static class BlockHandlerProperties extends AbstractBlockResponseProperties {
    }

    /**
     * RESTful 路径清洗配置
     */
    public static class UrlCleanProperties {

        /**
         * 是否启用 Spring MVC RESTful 路径归一化清洗
         */
        private boolean enabled = true;

        /**
         * 路径中纯数字 ID 替换占位符 (默认 "{id}")
         */
        private String numberReplacement = "{id}";

        /**
         * 路径中 UUID 字符串替换占位符 (默认 "{uuid}")
         */
        private String uuidReplacement = "{uuid}";

        /**
         * 路径中 24/32 位纯十六进制哈希 ID 替换占位符 (默认 "{id}")
         */
        private String hexReplacement = "{id}";

        /**
         * 自定义预编译路径收敛正则规则列表 (按声明顺序执行)
         */
        private List<CustomPattern> customPatterns = new ArrayList<>();

        /**
         * 排除白名单路径列表 (支持 AntPathMatcher 语法，匹配路径直接返回空字符串跳过创建资源节点)
         */
        private List<String> excludePatterns = new ArrayList<>(List.of(
                "/actuator/**",
                "/v3/api-docs/**",
                "/swagger-ui/**",
                "/doc.html",
                "/webjars/**",
                "/favicon.ico"
        ));

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public String getNumberReplacement() {
            return numberReplacement;
        }

        public void setNumberReplacement(String numberReplacement) {
            this.numberReplacement = numberReplacement;
        }

        public String getUuidReplacement() {
            return uuidReplacement;
        }

        public void setUuidReplacement(String uuidReplacement) {
            this.uuidReplacement = uuidReplacement;
        }

        public String getHexReplacement() {
            return hexReplacement;
        }

        public void setHexReplacement(String hexReplacement) {
            this.hexReplacement = hexReplacement;
        }

        public List<CustomPattern> getCustomPatterns() {
            return customPatterns;
        }

        public void setCustomPatterns(List<CustomPattern> customPatterns) {
            this.customPatterns = customPatterns != null ? customPatterns : new ArrayList<>();
        }

        public List<String> getExcludePatterns() {
            return excludePatterns;
        }

        public void setExcludePatterns(List<String> excludePatterns) {
            this.excludePatterns = excludePatterns != null ? excludePatterns : new ArrayList<>();
        }

        /**
         * 自定义路径正则清洗规则
         */
        public static class CustomPattern {

            /**
             * 正则表达式模式
             */
            private String pattern;

            /**
             * 命中后的替换文本
             */
            private String replacement = "{custom}";

            public CustomPattern() {
            }

            public CustomPattern(String pattern, String replacement) {
                this.pattern = pattern;
                this.replacement = replacement;
            }

            public String getPattern() {
                return pattern;
            }

            public void setPattern(String pattern) {
                this.pattern = pattern;
            }

            public String getReplacement() {
                return replacement;
            }

            public void setReplacement(String replacement) {
                this.replacement = replacement;
            }
        }
    }

    /**
     * 请求来源解析与基数防爆配置
     */
    public static class OriginParserProperties {

        /**
         * 是否启用多级调用源解析器
         */
        private boolean enabled = true;

        /**
         * 优先提取的服务名请求头名称 (默认 "X-Origin-Service")
         */
        private String originHeader = "X-Origin-Service";

        /**
         * 第二优先级网关透传来源请求头 (默认 "X-Gateway-Caller")
         */
        private String gatewayHeader = "X-Gateway-Caller";

        /**
         * 无来源标识且未启用 IP 保底时的默认回退来源 (默认 "default")
         */
        private String defaultOrigin = "default";

        /**
         * 当请求头缺失时是否回退至远端客户端 IP 作为来源标识 (默认 true，受可信代理校验与基数封顶双重保护)
         */
        private boolean enableClientIpFallback = true;

        /**
         * 前置可信反向代理网段/IP 白名单（支持单 IP 或 CIDR 如 {@code 10.0.0.0/8}、{@code 127.0.0.1}）；
         * 非空时仅当物理对端 IP 命中该白名单才采信代理头，并自右向左剥离所有可信跳
         */
        private List<String> trustedProxyCidrs = new ArrayList<>();

        /**
         * 前置可信反向代理跳数（未配置 {@link #trustedProxyCidrs} 时自右向左剥离代理头提取真实客户端 IP，默认 1；设为 0 则仅采信物理对端 IP）
         */
        private int trustedProxyCount = 1;

        /**
         * 当请求头缺失时是否开启多租户上下文回退溯源 (读取 TenantContextHolder，默认 false)
         */
        private boolean enableTenantFallback = false;

        /**
         * 多租户调用源命名空间前缀 (默认 "tenant:")
         */
        private String tenantPrefix = "tenant:";

        /**
         * 自定义外部来源请求头有序列表（默认空列表，100% 保持原四级解析顺序不变；配置后按顺序提取首个非空白清洗值，如 ["X-App-Key", "X-Partner-Id"]）
         */
        private List<String> originHeaders = new ArrayList<>();

        /**
         * 自定义 {@link #originHeaders} 与内部服务/网关标头的解析优先级位置（默认 BEFORE_INTERNAL 优先于 X-Origin-Service/X-Gateway-Caller）
         */
        private OriginHeadersOrder originHeadersOrder = OriginHeadersOrder.BEFORE_INTERNAL;

        /**
         * 从 {@link #originHeaders} 提取到有效来源标识后默认附加的统一前缀（默认空字符串，可按需配置如 "app:" 防与 IP/服务名碰撞）
         */
        private String originHeaderPrefix = "";

        /**
         * 按请求头名称定制来源前缀映射（Key 为请求头名称不区分大小写，Value 为对应前缀；优先于 {@link #originHeaderPrefix}）
         */
        private Map<String, String> originHeaderPrefixes = new LinkedHashMap<>();

        /**
         * 所有渠道来源解析输出的最大字符长度上限（超长截断防资源监控树膨胀，默认 128，必须为正数）
         */
        private int originMaxLength = 128;

        /**
         * 允许追踪的最大不同来源（origin）基数上限（防止 Sentinel {@code ClusterNode.originCountMap} 无界膨胀引发 OOM，默认 256；0 表示关闭上限）
         */
        private int maxDistinctOrigins = 256;

        /**
         * 当不同来源数量超过 {@link #maxDistinctOrigins} 上限时统一归并的固定溢出桶标识（默认 "__overflow__"）
         */
        private String overflowOrigin = "__overflow__";

        /**
         * 自定义来源请求头列表 {@link #originHeaders} 相对内部来源标头的解析顺位枚举
         */
        public enum OriginHeadersOrder {
            /**
             * 最高优先级：优先于 originHeader 与 gatewayHeader 执行提取（适合网关透传外部 AppKey 等调用标识场景）
             */
            BEFORE_INTERNAL,
            /**
             * 次级优先级：位于 originHeader 与 gatewayHeader 之后、多租户上下文与客户端 IP 之前
             */
            AFTER_INTERNAL
        }

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public String getOriginHeader() {
            return originHeader;
        }

        public void setOriginHeader(String originHeader) {
            this.originHeader = originHeader;
        }

        /**
         * 兼容存量 getter，等同于 {@link #getOriginHeader()}
         */
        public String getHeaderName() {
            return getOriginHeader();
        }

        /**
         * 兼容存量 setter，等同于 {@link #setOriginHeader(String)}
         */
        public void setHeaderName(String headerName) {
            setOriginHeader(headerName);
        }

        public String getGatewayHeader() {
            return gatewayHeader;
        }

        public void setGatewayHeader(String gatewayHeader) {
            this.gatewayHeader = gatewayHeader;
        }

        public String getDefaultOrigin() {
            return defaultOrigin;
        }

        public void setDefaultOrigin(String defaultOrigin) {
            this.defaultOrigin = defaultOrigin;
        }

        public boolean isEnableClientIpFallback() {
            return enableClientIpFallback;
        }

        public void setEnableClientIpFallback(boolean enableClientIpFallback) {
            this.enableClientIpFallback = enableClientIpFallback;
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

        public boolean isEnableTenantFallback() {
            return enableTenantFallback;
        }

        public void setEnableTenantFallback(boolean enableTenantFallback) {
            this.enableTenantFallback = enableTenantFallback;
        }

        public String getTenantPrefix() {
            return tenantPrefix;
        }

        public void setTenantPrefix(String tenantPrefix) {
            this.tenantPrefix = tenantPrefix;
        }

        public List<String> getOriginHeaders() {
            return originHeaders;
        }

        public void setOriginHeaders(List<String> originHeaders) {
            this.originHeaders = originHeaders != null ? new ArrayList<>(originHeaders) : new ArrayList<>();
        }

        public OriginHeadersOrder getOriginHeadersOrder() {
            return originHeadersOrder;
        }

        public void setOriginHeadersOrder(OriginHeadersOrder originHeadersOrder) {
            this.originHeadersOrder = originHeadersOrder != null ? originHeadersOrder : OriginHeadersOrder.BEFORE_INTERNAL;
        }

        public String getOriginHeaderPrefix() {
            return originHeaderPrefix;
        }

        public void setOriginHeaderPrefix(String originHeaderPrefix) {
            this.originHeaderPrefix = originHeaderPrefix != null ? originHeaderPrefix : "";
        }

        public Map<String, String> getOriginHeaderPrefixes() {
            return originHeaderPrefixes;
        }

        public void setOriginHeaderPrefixes(Map<String, String> originHeaderPrefixes) {
            this.originHeaderPrefixes = originHeaderPrefixes != null
                    ? new LinkedHashMap<>(originHeaderPrefixes)
                    : new LinkedHashMap<>();
        }

        public int getOriginMaxLength() {
            return originMaxLength;
        }

        public void setOriginMaxLength(int originMaxLength) {
            this.originMaxLength = originMaxLength;
        }

        public int getMaxDistinctOrigins() {
            return maxDistinctOrigins;
        }

        public void setMaxDistinctOrigins(int maxDistinctOrigins) {
            this.maxDistinctOrigins = maxDistinctOrigins;
        }

        public String getOverflowOrigin() {
            return overflowOrigin;
        }

        public void setOverflowOrigin(String overflowOrigin) {
            this.overflowOrigin = overflowOrigin;
        }
    }

    /**
     * @SentinelResource 切面异常兜底配置
     */
    public static class BlockAdviceProperties extends AbstractBlockResponseProperties {
    }

    /**
     * Sentinel 全景健康与规则自省 Actuator 端点配置
     */
    public static class EndpointProperties {

        /**
         * 是否启用 Sentinel 全景健康与动态规则自省端点 (/actuator/sentinel-panorama)
         */
        private boolean enabled = true;

        /**
         * 是否通过 Actuator 原生 PathMapper 将 {@code sentinelPanorama} 映射为连字符路径 {@code sentinel-panorama}（默认 true）
         */
        private boolean hyphenatedPath = true;

        /**
         * 近期阻断事件有界环形历史队列容量（默认 32；设为 0 表示仅保留最近一条不保留历史列表）
         */
        private int blockHistorySize = 32;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public boolean isHyphenatedPath() {
            return hyphenatedPath;
        }

        public void setHyphenatedPath(boolean hyphenatedPath) {
            this.hyphenatedPath = hyphenatedPath;
        }

        public int getBlockHistorySize() {
            return blockHistorySize;
        }

        public void setBlockHistorySize(int blockHistorySize) {
            this.blockHistorySize = blockHistorySize;
        }
    }

    /**
     * 跨入口异常 Sentinel 熔断自动追踪与对称豁免配置
     */
    public static class TraceProperties {

        /**
         * 是否启用 Web 异常 Sentinel 熔断自动追踪桥接 (默认 true)
         */
        private boolean enabled = true;

        /**
         * 是否将常规 BusinessException 计入 Sentinel 异常熔断统计 (默认 false 豁免)
         */
        private boolean traceBusinessException = false;

        /**
         * 是否将客户端 4xx 异常（不含 408 请求超时与 429 限流）计入异常熔断统计 (默认 false 豁免)
         */
        private boolean traceClientError = false;

        /**
         * 是否将客户端主动断连（如 ClientAbortException / Broken pipe）计入异常熔断统计 (默认 false 豁免)
         */
        private boolean traceClientAbort = false;

        /**
         * 是否启用增强型 {@code @SentinelResource} 切面对称异常豁免 (默认 true)
         */
        private boolean aspectEnabled = true;

        /**
         * 是否启用增强型 OpenFeign Sentinel 构建器以对称豁免普通业务异常与下游 4xx (默认 true)
         */
        private boolean feignEnabled = true;

        /**
         * 额外声明豁免不计入 Sentinel 异常熔断统计的异常类型列表
         */
        private List<Class<? extends Throwable>> ignoreExceptions = new ArrayList<>();

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public boolean isTraceBusinessException() {
            return traceBusinessException;
        }

        public void setTraceBusinessException(boolean traceBusinessException) {
            this.traceBusinessException = traceBusinessException;
        }

        public boolean isTraceClientError() {
            return traceClientError;
        }

        public void setTraceClientError(boolean traceClientError) {
            this.traceClientError = traceClientError;
        }

        public boolean isTraceClientAbort() {
            return traceClientAbort;
        }

        public void setTraceClientAbort(boolean traceClientAbort) {
            this.traceClientAbort = traceClientAbort;
        }

        public boolean isAspectEnabled() {
            return aspectEnabled;
        }

        public void setAspectEnabled(boolean aspectEnabled) {
            this.aspectEnabled = aspectEnabled;
        }

        public boolean isFeignEnabled() {
            return feignEnabled;
        }

        public void setFeignEnabled(boolean feignEnabled) {
            this.feignEnabled = feignEnabled;
        }

        public List<Class<? extends Throwable>> getIgnoreExceptions() {
            return ignoreExceptions;
        }

        public void setIgnoreExceptions(List<Class<? extends Throwable>> ignoreExceptions) {
            this.ignoreExceptions = ignoreExceptions != null ? new ArrayList<>(ignoreExceptions) : new ArrayList<>();
        }
    }

    /**
     * Spring WebMVC 拦截器上游缺陷修复配置
     */
    public static class WebInterceptorProperties {

        /**
         * 是否自动将原生 {@code SentinelWebInterceptor} 升级为修复版 {@code AtengSentinelWebInterceptor}（默认 true）
         */
        private boolean enabled = true;

        /**
         * 是否修复 Sentinel 1.8.8 {@code webmvc_v6x} 遗漏 {@code httpMethodSpecify} 的缺陷（默认 true）
         */
        private boolean fixHttpMethodSpecify = true;

        /**
         * 是否修复 Sentinel 1.8.8 {@code webmvc_v6x} 在配置 {@code context-path} 时击穿 {@code excludePatterns} 的缺陷（默认 true）
         */
        private boolean fixContextPathExclude = true;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public boolean isFixHttpMethodSpecify() {
            return fixHttpMethodSpecify;
        }

        public void setFixHttpMethodSpecify(boolean fixHttpMethodSpecify) {
            this.fixHttpMethodSpecify = fixHttpMethodSpecify;
        }

        public boolean isFixContextPathExclude() {
            return fixContextPathExclude;
        }

        public void setFixContextPathExclude(boolean fixContextPathExclude) {
            this.fixContextPathExclude = fixContextPathExclude;
        }
    }

    /**
     * Feign 受管降级工厂治理配置
     */
    public static class FallbackProperties {

        /**
         * 是否在 {@code AtengFallbackFactory} 中默认开启零依赖 Seata 活跃分布式事务柔性降级防卫（默认 true）
         */
        private boolean seataDefenseEnabled = true;

        public boolean isSeataDefenseEnabled() {
            return seataDefenseEnabled;
        }

        public void setSeataDefenseEnabled(boolean seataDefenseEnabled) {
            this.seataDefenseEnabled = seataDefenseEnabled;
        }
    }

    /**
     * RestClient / RestTemplate 出站 Sentinel 保护配置
     */
    public static class HttpClientProperties {

        /**
         * 是否注册受管 {@code AtengSentinelHttpRequestInterceptor} Bean（默认 true）
         */
        private boolean enabled = true;

        /**
         * 是否自动通过 {@code RestClientCustomizer} / {@code RestTemplateCustomizer} 挂载至全局客户端构建器（默认 false，按需 Opt-in）
         */
        private boolean autoRegister = false;

        /**
         * 出站资源名是否包含 HTTP 方法前缀（如 {@code GET:http://host/orders/{id}}，默认 true）
         */
        private boolean httpMethodSpecify = true;

        /**
         * 出站资源名路径部分是否保留查询参数（默认 false，防止查询参数导致资源树爆炸）
         */
        private boolean includeQueryString = false;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public boolean isAutoRegister() {
            return autoRegister;
        }

        public void setAutoRegister(boolean autoRegister) {
            this.autoRegister = autoRegister;
        }

        public boolean isHttpMethodSpecify() {
            return httpMethodSpecify;
        }

        public void setHttpMethodSpecify(boolean httpMethodSpecify) {
            this.httpMethodSpecify = httpMethodSpecify;
        }

        public boolean isIncludeQueryString() {
            return includeQueryString;
        }

        public void setIncludeQueryString(boolean includeQueryString) {
            this.includeQueryString = includeQueryString;
        }
    }

    /**
     * Micrometer 低基数指标导出配置
     */
    public static class MetricsProperties {

        /**
         * 是否启用字节码类隔离的 Sentinel Micrometer 指标管理器（默认 true）
         */
        private boolean enabled = true;

        /**
         * 是否向 Sentinel {@code StatisticSlotCallbackRegistry} 注册低基数全局通过/阻断回调（默认 true）
         */
        private boolean slotCallbackEnabled = true;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public boolean isSlotCallbackEnabled() {
            return slotCallbackEnabled;
        }

        public void setSlotCallbackEnabled(boolean slotCallbackEnabled) {
            this.slotCallbackEnabled = slotCallbackEnabled;
        }
    }

    /**
     * K8s 无阻塞健康探针与容量预警配置
     */
    public static class HealthProperties {

        /**
         * 是否启用纯内存无阻塞 {@code AtengSentinelHealthIndicator} 接管原生阻塞式探针（默认 true）
         */
        private boolean enabled = true;

        /**
         * 当检测到容量超预警阈值、Nacos 规则订阅异常或发生 Fail-Safe 时是否将健康状态降为 {@code DOWN}（默认 false 保活 {@code UP + degraded=true}）
         */
        private boolean downOnDegraded = false;

        /**
         * Sentinel 资源槽链容量预警比例（占 {@code Constants.MAX_SLOT_CHAIN_SIZE=6000} 的比例，默认 0.80）
         */
        private double resourceCapacityWarningRatio = 0.80d;

        /**
         * Sentinel 调用上下文容量预警比例（占 {@code Constants.MAX_CONTEXT_NAME_SIZE=2000} 的比例，默认 0.80）
         */
        private double contextCapacityWarningRatio = 0.80d;

        /**
         * 已追踪来源（origin）容量预警比例（占 {@code maxDistinctOrigins} 的比例，默认 0.80）
         */
        private double originCapacityWarningRatio = 0.80d;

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

        public double getResourceCapacityWarningRatio() {
            return resourceCapacityWarningRatio;
        }

        public void setResourceCapacityWarningRatio(double resourceCapacityWarningRatio) {
            this.resourceCapacityWarningRatio = resourceCapacityWarningRatio;
        }

        public double getContextCapacityWarningRatio() {
            return contextCapacityWarningRatio;
        }

        public void setContextCapacityWarningRatio(double contextCapacityWarningRatio) {
            this.contextCapacityWarningRatio = contextCapacityWarningRatio;
        }

        public double getOriginCapacityWarningRatio() {
            return originCapacityWarningRatio;
        }

        public void setOriginCapacityWarningRatio(double originCapacityWarningRatio) {
            this.originCapacityWarningRatio = originCapacityWarningRatio;
        }
    }

    /**
     * 熔断状态跃迁与阻断审计事件配置
     */
    public static class EventsProperties {

        /**
         * 是否监听 Sentinel 熔断器状态跃迁并发布 Spring {@code SentinelCircuitBreakerStateChangeEvent}（默认 true）
         */
        private boolean circuitBreakerEnabled = true;

        /**
         * 是否在每次流量阻断时发布 Spring {@code SentinelBlockEvent} 审计事件（默认 false，高 QPS 限流洪峰下按需开启）
         */
        private boolean blockEventEnabled = false;

        public boolean isCircuitBreakerEnabled() {
            return circuitBreakerEnabled;
        }

        public void setCircuitBreakerEnabled(boolean circuitBreakerEnabled) {
            this.circuitBreakerEnabled = circuitBreakerEnabled;
        }

        public boolean isBlockEventEnabled() {
            return blockEventEnabled;
        }

        public void setBlockEventEnabled(boolean blockEventEnabled) {
            this.blockEventEnabled = blockEventEnabled;
        }
    }

    /**
     * 优雅停机与全局回调生命周期治理配置
     */
    public static class LifecycleProperties {

        /**
         * 是否在 JVM 停机阶段优雅关闭 Sentinel {@code CommandCenter} 监听端口与执行器（默认 true）
         */
        private boolean gracefulCommandCenterShutdown = true;

        /**
         * 是否在 Spring 容器销毁时对称注销本上下文注册的全局静态回调（{@code StatisticSlotCallbackRegistry}、{@code EventObserverRegistry} 等，默认 true）
         */
        private boolean cleanupStaticCallbacksOnClose = true;

        public boolean isGracefulCommandCenterShutdown() {
            return gracefulCommandCenterShutdown;
        }

        public void setGracefulCommandCenterShutdown(boolean gracefulCommandCenterShutdown) {
            this.gracefulCommandCenterShutdown = gracefulCommandCenterShutdown;
        }

        public boolean isCleanupStaticCallbacksOnClose() {
            return cleanupStaticCallbacksOnClose;
        }

        public void setCleanupStaticCallbacksOnClose(boolean cleanupStaticCallbacksOnClose) {
            this.cleanupStaticCallbacksOnClose = cleanupStaticCallbacksOnClose;
        }
    }
}
