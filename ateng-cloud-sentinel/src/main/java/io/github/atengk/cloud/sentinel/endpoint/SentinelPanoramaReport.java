package io.github.atengk.cloud.sentinel.endpoint;

import com.fasterxml.jackson.annotation.JsonProperty;
import io.github.atengk.cloud.sentinel.datasource.ManagedNacosRuleDataSource;
import io.github.atengk.cloud.sentinel.event.SentinelCircuitBreakerObserver;

import java.io.Serializable;
import java.util.Collections;
import java.util.List;
import java.util.Map;

/**
 * Sentinel 全景健康与动态规则自省结构化报告对象
 *
 * <p>聚合全维全景生产观测视图：
 * <ul>
 *     <li><b>基础概览</b>：应用名、Sentinel 版本、动态健康态（{@code UP}/{@code DEGRADED}/{@code DISABLED}）、全局开关、告警摘要与时间戳；</li>
 *     <li><b>Nacos 受管规则数据源总览</b>：订阅开关、DataId 前缀契约、脱敏连接参数、实时健康态、本地快照与回写状态、Fail-Safe 脱敏记录；</li>
 *     <li><b>内存动态规则快照</b>：Flow、Degrade、ParamFlow、System、Authority 5 大规则实时数量与明细；</li>
 *     <li><b>Web MVC 与追踪防卫配置快照</b>：RESTful 路径清洗、可信代理溯源、阻断口径模式与跨入口对称豁免配置；</li>
 *     <li><b>阻断事件与指标统计</b>：无锁累加阻断计数、最近事件及有界环形历史队列、运行时指标快照；</li>
 *     <li><b>容量水位与实时熔断态</b>：资源槽链/上下文/来源基数水位及当前处于 {@code OPEN}/{@code HALF_OPEN} 的熔断器明细。</li>
 * </ul>
 * 完整保留全部存量构造器签名以保障向后兼容。
 * </p>
 *
 * @author Ateng
 * @since 2026-10-31
 */
public record SentinelPanoramaReport(
        String status,
        String appName,
        String sentinelVersion,
        long timestamp,
        NacosRulesReport nacosRules,
        InMemoryRulesReport inMemoryRules,
        WebMvcConfigReport webMvcConfig,
        BlockMetricsReport blockMetrics,
        boolean sentinelSwitchOn,
        CapacityReport capacity,
        CircuitBreakersReport circuitBreakers,
        TraceConfigReport traceConfig,
        Map<String, Long> telemetryCounters,
        List<String> warnings
) implements Serializable {

    public SentinelPanoramaReport {
        telemetryCounters = telemetryCounters == null ? Collections.emptyMap() : Map.copyOf(telemetryCounters);
        warnings = warnings == null ? Collections.emptyList() : List.copyOf(warnings);
    }

    /**
     * 兼容存量 8 参数构造器
     */
    public SentinelPanoramaReport(
            String status,
            String appName,
            String sentinelVersion,
            long timestamp,
            NacosRulesReport nacosRules,
            InMemoryRulesReport inMemoryRules,
            WebMvcConfigReport webMvcConfig,
            BlockMetricsReport blockMetrics) {
        this(status, appName, sentinelVersion, timestamp, nacosRules, inMemoryRules, webMvcConfig, blockMetrics,
                true, null, null, null, Collections.emptyMap(), Collections.emptyList());
    }

    /**
     * Nacos 动态规则数据源订阅报告
     */
    public record NacosRulesReport(
            boolean enabled,
            String prefix,
            String groupId,
            String serverAddr,
            String namespace,
            String username,
            String password,
            String accessKey,
            String secretKey,
            boolean subscribed,
            int dataSourceCount,
            List<String> dataSources,
            long failSafeCount,
            String lastFailSafeError,
            boolean allowEmptyRules,
            boolean writableEnabled,
            boolean localSnapshotEnabled,
            boolean allSubscriptionsHealthy,
            boolean usingLocalSnapshot,
            List<ManagedNacosRuleDataSource.RuleSubscriptionStatus> subscriptions
    ) implements Serializable {
        public NacosRulesReport {
            dataSources = dataSources == null ? Collections.emptyList() : List.copyOf(dataSources);
            subscriptions = subscriptions == null ? Collections.emptyList() : List.copyOf(subscriptions);
        }

        /**
         * 兼容存量 14 参数构造器
         */
        public NacosRulesReport(
                boolean enabled,
                String prefix,
                String groupId,
                String serverAddr,
                String namespace,
                String username,
                String password,
                String accessKey,
                String secretKey,
                boolean subscribed,
                int dataSourceCount,
                List<String> dataSources,
                long failSafeCount,
                String lastFailSafeError) {
            this(enabled, prefix, groupId, serverAddr, namespace, username, password, accessKey, secretKey,
                    subscribed, dataSourceCount, dataSources, failSafeCount, lastFailSafeError,
                    false, false, false, subscribed, false, Collections.emptyList());
        }

        /**
         * 兼容存量 12 参数构造器
         */
        public NacosRulesReport(
                boolean enabled,
                String prefix,
                String groupId,
                String serverAddr,
                String namespace,
                String username,
                String password,
                String accessKey,
                String secretKey,
                boolean subscribed,
                int dataSourceCount,
                List<String> dataSources) {
            this(enabled, prefix, groupId, serverAddr, namespace, username, password, accessKey, secretKey,
                    subscribed, dataSourceCount, dataSources, 0L, null);
        }
    }

    /**
     * 内存中生效规则快照报告
     */
    public record InMemoryRulesReport(
            int totalRuleCount,
            int flowRuleCount,
            int degradeRuleCount,
            int paramFlowRuleCount,
            int systemRuleCount,
            int authorityRuleCount,
            List<FlowRuleSnapshot> flowRules,
            List<DegradeRuleSnapshot> degradeRules,
            List<ParamFlowRuleSnapshot> paramFlowRules,
            List<SystemRuleSnapshot> systemRules,
            List<AuthorityRuleSnapshot> authorityRules
    ) implements Serializable {
        public InMemoryRulesReport {
            if (flowRules == null) flowRules = Collections.emptyList();
            if (degradeRules == null) degradeRules = Collections.emptyList();
            if (paramFlowRules == null) paramFlowRules = Collections.emptyList();
            if (systemRules == null) systemRules = Collections.emptyList();
            if (authorityRules == null) authorityRules = Collections.emptyList();
        }
    }

    /**
     * 限流规则快照
     */
    public record FlowRuleSnapshot(
            String resource,
            String limitApp,
            int grade,
            double count,
            int strategy,
            int controlBehavior,
            String refResource,
            int warmUpPeriodSec,
            int maxQueueingTimeMs,
            boolean clusterMode
    ) implements Serializable {}

    /**
     * 熔断降级规则快照
     */
    public record DegradeRuleSnapshot(
            String resource,
            String limitApp,
            int grade,
            double count,
            int timeWindow,
            int minRequestAmount,
            double slowRatioThreshold,
            int statIntervalMs
    ) implements Serializable {}

    /**
     * 热点参数限流规则快照
     */
    public record ParamFlowRuleSnapshot(
            String resource,
            String limitApp,
            int grade,
            int paramIdx,
            double count,
            int controlBehavior,
            int maxQueueingTimeMs,
            long durationInSec,
            boolean clusterMode
    ) implements Serializable {}

    /**
     * 系统保护规则快照
     */
    public record SystemRuleSnapshot(
            double highestSystemLoad,
            double highestCpuUsage,
            double qps,
            long avgRt,
            long maxThread
    ) implements Serializable {}

    /**
     * 授权访问黑白名单规则快照
     */
    public record AuthorityRuleSnapshot(
            String resource,
            String limitApp,
            int strategy
    ) implements Serializable {}

    /**
     * Web MVC 防卫配置快照
     */
    public record WebMvcConfigReport(
            UrlCleanReport urlClean,
            OriginParserReport originParser,
            BlockHandlerReport blockHandler,
            BlockAdviceReport blockAdvice
    ) implements Serializable {}

    /**
     * RESTful 路径归一化清洗配置
     */
    public record UrlCleanReport(
            boolean enabled,
            String numberReplacement,
            String uuidReplacement,
            String hexReplacement,
            int customPatternCount,
            int excludePatternCount,
            List<String> excludePatterns
    ) implements Serializable {
        public UrlCleanReport {
            excludePatterns = excludePatterns == null ? Collections.emptyList() : List.copyOf(excludePatterns);
        }

        /**
         * 兼容存量 5 参数构造器
         */
        public UrlCleanReport(
                boolean enabled,
                String numberReplacement,
                String uuidReplacement,
                int excludePatternCount,
                List<String> excludePatterns) {
            this(enabled, numberReplacement, uuidReplacement, "{id}", 0, excludePatternCount, excludePatterns);
        }
    }

    /**
     * 请求调用来源解析配置
     */
    public record OriginParserReport(
            String originHeader,
            String gatewayHeader,
            String defaultOrigin,
            boolean enableClientIpFallback,
            boolean enableTenantFallback,
            String tenantPrefix,
            List<String> originHeaders,
            String originHeadersOrder,
            String originHeaderPrefix,
            int trustedProxyCount,
            int trustedProxyCidrCount,
            int maxDistinctOrigins,
            String overflowOrigin
    ) implements Serializable {

        public OriginParserReport {
            if (originHeaders == null || originHeaders.isEmpty()) {
                originHeaders = Collections.emptyList();
            } else {
                originHeaders = originHeaders.stream()
                        .filter(h -> h != null && !h.isBlank())
                        .map(String::trim)
                        .toList();
            }
        }

        /**
         * 兼容存量 9 参数构造器
         */
        public OriginParserReport(
                String originHeader,
                String gatewayHeader,
                String defaultOrigin,
                boolean enableClientIpFallback,
                boolean enableTenantFallback,
                String tenantPrefix,
                List<String> originHeaders,
                String originHeadersOrder,
                String originHeaderPrefix) {
            this(originHeader, gatewayHeader, defaultOrigin, enableClientIpFallback,
                    enableTenantFallback, tenantPrefix, originHeaders, originHeadersOrder, originHeaderPrefix,
                    1, 0, 256, "__overflow__");
        }

        /**
         * 兼容存量 6 参数构造器
         */
        public OriginParserReport(
                String originHeader,
                String gatewayHeader,
                String defaultOrigin,
                boolean enableClientIpFallback,
                boolean enableTenantFallback,
                String tenantPrefix) {
            this(originHeader, gatewayHeader, defaultOrigin, enableClientIpFallback,
                    enableTenantFallback, tenantPrefix, Collections.emptyList(), "BEFORE_INTERNAL", "");
        }

        /**
         * 兼容存量 4 参数构造器
         */
        public OriginParserReport(
                String originHeader,
                String gatewayHeader,
                String defaultOrigin,
                boolean enableClientIpFallback) {
            this(originHeader, gatewayHeader, defaultOrigin, enableClientIpFallback, false, "tenant:");
        }
    }

    /**
     * 阻断异常响应处理器配置
     */
    public record BlockHandlerReport(
            boolean enabled,
            boolean httpStatusAlign,
            int retryAfterSeconds,
            String codeMode
    ) implements Serializable {

        /**
         * 兼容存量 3 参数构造器
         */
        public BlockHandlerReport(boolean enabled, boolean httpStatusAlign, int retryAfterSeconds) {
            this(enabled, httpStatusAlign, retryAfterSeconds, "SENTINEL_CODE");
        }

        /**
         * 兼容存量 2 参数构造器
         */
        public BlockHandlerReport(boolean enabled, boolean httpStatusAlign) {
            this(enabled, httpStatusAlign, 0, "SENTINEL_CODE");
        }
    }

    /**
     * @SentinelResource 切面兜底异常配置
     */
    public record BlockAdviceReport(
            boolean enabled,
            boolean httpStatusAlign,
            int retryAfterSeconds,
            String codeMode
    ) implements Serializable {

        /**
         * 兼容存量 3 参数构造器
         */
        public BlockAdviceReport(boolean enabled, boolean httpStatusAlign, int retryAfterSeconds) {
            this(enabled, httpStatusAlign, retryAfterSeconds, "SENTINEL_CODE");
        }

        /**
         * 兼容存量 2 参数构造器
         */
        public BlockAdviceReport(boolean enabled, boolean httpStatusAlign) {
            this(enabled, httpStatusAlign, 0, "SENTINEL_CODE");
        }
    }

    /**
     * 阻断事件统计（含最近一次事件与有界环形历史队列）
     */
    public record BlockMetricsReport(
            @JsonProperty("blockedTotal")
            long blockedTotal,
            long flowCount,
            long degradeCount,
            long paramFlowCount,
            long systemCount,
            long authorityCount,
            long otherCount,
            SentinelBlockCounter.BlockEventSnapshot lastBlockEvent,
            List<SentinelBlockCounter.BlockEventSnapshot> recentBlockEvents
    ) implements Serializable {

        public BlockMetricsReport {
            recentBlockEvents = recentBlockEvents == null ? Collections.emptyList() : List.copyOf(recentBlockEvents);
        }

        /**
         * 兼容存量 8 参数构造器
         */
        public BlockMetricsReport(
                long blockedTotal,
                long flowCount,
                long degradeCount,
                long paramFlowCount,
                long systemCount,
                long authorityCount,
                long otherCount,
                SentinelBlockCounter.BlockEventSnapshot lastBlockEvent) {
            this(blockedTotal, flowCount, degradeCount, paramFlowCount, systemCount, authorityCount, otherCount,
                    lastBlockEvent, Collections.emptyList());
        }

        /**
         * 兼容存量 getter 与序列化，等同于 {@link #blockedTotal()}
         */
        @JsonProperty("totalBlocked")
        public long totalBlocked() {
            return blockedTotal;
        }
    }

    /**
     * Sentinel 运行时内部容量与来源基数水位报告
     */
    public record CapacityReport(
            int resourceCount,
            int maxResourceCount,
            double resourceUsageRatio,
            int contextCount,
            int maxContextCount,
            double contextUsageRatio,
            int trackedOriginCount,
            int maxDistinctOrigins,
            long originOverflowCount
    ) implements Serializable {}

    /**
     * 实时熔断器状态快照汇总
     */
    public record CircuitBreakersReport(
            int openCount,
            int halfOpenCount,
            List<SentinelCircuitBreakerObserver.CircuitBreakerStateSnapshot> activeBreakers
    ) implements Serializable {
        public CircuitBreakersReport {
            activeBreakers = activeBreakers == null ? Collections.emptyList() : List.copyOf(activeBreakers);
        }
    }

    /**
     * 跨入口对称异常豁免配置快照
     */
    public record TraceConfigReport(
            boolean enabled,
            boolean traceBusinessException,
            boolean traceClientError,
            boolean traceClientAbort,
            boolean aspectEnabled,
            boolean feignEnabled,
            int ignoreExceptionCount
    ) implements Serializable {}
}
