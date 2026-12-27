package io.github.atengk.cloud.sentinel.endpoint;

import com.alibaba.csp.sentinel.Constants;
import com.alibaba.csp.sentinel.CtSph;
import com.alibaba.csp.sentinel.context.ContextUtil;
import com.alibaba.csp.sentinel.slots.block.authority.AuthorityRule;
import com.alibaba.csp.sentinel.slots.block.authority.AuthorityRuleManager;
import com.alibaba.csp.sentinel.slots.block.degrade.DegradeRule;
import com.alibaba.csp.sentinel.slots.block.degrade.DegradeRuleManager;
import com.alibaba.csp.sentinel.slots.block.flow.FlowRule;
import com.alibaba.csp.sentinel.slots.block.flow.FlowRuleManager;
import com.alibaba.csp.sentinel.slots.block.flow.param.ParamFlowRule;
import com.alibaba.csp.sentinel.slots.block.flow.param.ParamFlowRuleManager;
import com.alibaba.csp.sentinel.slots.system.SystemRule;
import com.alibaba.csp.sentinel.slots.system.SystemRuleManager;
import io.github.atengk.cloud.sentinel.datasource.ManagedNacosRuleDataSource;
import io.github.atengk.cloud.sentinel.datasource.SentinelNacosRuleSubscriber;
import io.github.atengk.cloud.sentinel.event.SentinelCircuitBreakerObserver;
import io.github.atengk.cloud.sentinel.metrics.SentinelMetricsManager;
import io.github.atengk.cloud.sentinel.parser.OriginCardinalityStats;
import io.github.atengk.cloud.sentinel.properties.AtengSentinelNacosRuleProperties;
import io.github.atengk.cloud.sentinel.properties.AtengSentinelProperties;
import io.github.atengk.cloud.sentinel.util.SentinelMaskingUtil;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.actuate.endpoint.annotation.Endpoint;
import org.springframework.boot.actuate.endpoint.annotation.ReadOperation;
import org.springframework.core.env.Environment;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

/**
 * Sentinel 全景健康与规则自省 Actuator 端点
 *
 * <p>暴露路径：{@code /actuator/sentinelPanorama} 与 {@code /actuator/sentinel-panorama}。
 * 遵循非阻塞无锁架构，所有指标读取自内存原子快照与只读规则管理器，微秒级极速响应，零外部网络 IO 与锁竞争；
 * 动态计算 {@code UP}/{@code DEGRADED}/{@code DISABLED} 状态并对所有敏感凭据与错误摘要严格脱敏。</p>
 *
 * @author Ateng
 * @since 2026-10-31
 */
@Endpoint(id = "sentinelPanorama")
public class SentinelPanoramaEndpoint {

    private final ObjectProvider<AtengSentinelProperties> propertiesProvider;
    private final ObjectProvider<SentinelNacosRuleSubscriber> subscriberProvider;
    private final ObjectProvider<SentinelBlockCounter> counterProvider;
    private final Environment environment;
    private final ObjectProvider<? extends OriginCardinalityStats> originStatsProvider;
    private final ObjectProvider<SentinelCircuitBreakerObserver> circuitBreakerObserverProvider;
    private final ObjectProvider<SentinelMetricsManager> metricsManagerProvider;

    /**
     * 兼容存量 4 参数构造器
     */
    public SentinelPanoramaEndpoint(
            ObjectProvider<AtengSentinelProperties> propertiesProvider,
            ObjectProvider<SentinelNacosRuleSubscriber> subscriberProvider,
            ObjectProvider<SentinelBlockCounter> counterProvider,
            Environment environment) {
        this(propertiesProvider, subscriberProvider, counterProvider, environment, null, null, null);
    }

    /**
     * 完整构造全景自省端点（附带来源基数统计、实时熔断监听与无锁遥测指标快照）
     */
    public SentinelPanoramaEndpoint(
            ObjectProvider<AtengSentinelProperties> propertiesProvider,
            ObjectProvider<SentinelNacosRuleSubscriber> subscriberProvider,
            ObjectProvider<SentinelBlockCounter> counterProvider,
            Environment environment,
            ObjectProvider<? extends OriginCardinalityStats> originStatsProvider,
            ObjectProvider<SentinelCircuitBreakerObserver> circuitBreakerObserverProvider,
            ObjectProvider<SentinelMetricsManager> metricsManagerProvider) {
        this.propertiesProvider = propertiesProvider;
        this.subscriberProvider = subscriberProvider;
        this.counterProvider = counterProvider;
        this.environment = environment;
        this.originStatsProvider = originStatsProvider;
        this.circuitBreakerObserverProvider = circuitBreakerObserverProvider;
        this.metricsManagerProvider = metricsManagerProvider;
    }

    /**
     * 生成并输出 Sentinel 全维全景诊断报告
     *
     * @return 结构化诊断报告
     */
    @ReadOperation
    public SentinelPanoramaReport report() {
        AtengSentinelProperties props = resolveProperties();
        String appName = environment != null
                ? environment.getProperty("spring.application.name", "unknown")
                : "unknown";
        String version = Constants.SENTINEL_VERSION != null ? Constants.SENTINEL_VERSION : "1.8.x";
        long now = System.currentTimeMillis();
        boolean switchOn = Constants.ON;

        // 1. Nacos 动态规则数据源总览 (含凭据与错误摘要全量脱敏)
        SentinelPanoramaReport.NacosRulesReport nacosReport = buildNacosReport();

        // 2. 内存规则快照
        SentinelPanoramaReport.InMemoryRulesReport inMemoryReport = buildInMemoryReport();

        // 3. Web MVC 与追踪防卫配置快照
        SentinelPanoramaReport.WebMvcConfigReport webMvcReport = buildWebMvcReport(props);
        SentinelPanoramaReport.TraceConfigReport traceReport = buildTraceReport(props);

        // 4. 阻断事件与环形历史统计快照
        SentinelPanoramaReport.BlockMetricsReport metricsReport = buildMetricsReport();

        // 5. 容量水位、熔断器实时态与遥测计数器
        SentinelPanoramaReport.CapacityReport capacityReport = buildCapacityReport();
        SentinelPanoramaReport.CircuitBreakersReport cbReport = buildCircuitBreakersReport();
        Map<String, Long> telemetryCounters = buildTelemetryCounters();

        // 6. 动态推导健康状态（DISABLED / DEGRADED / UP）与告警明细
        List<String> warnings = evaluateWarnings(props, switchOn, nacosReport, capacityReport, cbReport);
        String status = resolveStatus(switchOn, warnings, nacosReport, capacityReport);

        return new SentinelPanoramaReport(
                status,
                appName,
                version,
                now,
                nacosReport,
                inMemoryReport,
                webMvcReport,
                metricsReport,
                switchOn,
                capacityReport,
                cbReport,
                traceReport,
                telemetryCounters,
                warnings
        );
    }

    private AtengSentinelProperties resolveProperties() {
        AtengSentinelProperties props = propertiesProvider != null ? propertiesProvider.getIfAvailable() : null;
        return props != null ? props : new AtengSentinelProperties();
    }

    private String resolveStatus(
            boolean switchOn,
            List<String> warnings,
            SentinelPanoramaReport.NacosRulesReport nacosReport,
            SentinelPanoramaReport.CapacityReport capacityReport) {
        if (!switchOn) {
            return "DISABLED";
        }
        if (nacosReport.enabled() && (!nacosReport.allSubscriptionsHealthy()
                || nacosReport.usingLocalSnapshot()
                || nacosReport.failSafeCount() > 0)) {
            return "DEGRADED";
        }
        if (!warnings.isEmpty()) {
            return "DEGRADED";
        }
        return "UP";
    }

    private List<String> evaluateWarnings(
            AtengSentinelProperties props,
            boolean switchOn,
            SentinelPanoramaReport.NacosRulesReport nacosReport,
            SentinelPanoramaReport.CapacityReport capacityReport,
            SentinelPanoramaReport.CircuitBreakersReport cbReport) {
        List<String> warnings = new ArrayList<>();
        AtengSentinelProperties.HealthProperties healthProps = props.getHealth();
        if (!switchOn) {
            warnings.add("Sentinel global switch (Constants.ON) is disabled");
        }
        if (capacityReport.resourceUsageRatio() >= healthProps.getResourceCapacityWarningRatio()) {
            warnings.add(String.format("Resource slot chain usage high: %d/%d",
                    capacityReport.resourceCount(), capacityReport.maxResourceCount()));
        }
        if (capacityReport.contextUsageRatio() >= healthProps.getContextCapacityWarningRatio()) {
            warnings.add(String.format("Context entrance usage high: %d/%d",
                    capacityReport.contextCount(), capacityReport.maxContextCount()));
        }
        if (capacityReport.maxDistinctOrigins() > 0) {
            double originRatio = (double) capacityReport.trackedOriginCount() / capacityReport.maxDistinctOrigins();
            if (originRatio >= healthProps.getOriginCapacityWarningRatio()) {
                warnings.add(String.format("Tracked origin cardinality high: %d/%d (overflows=%d)",
                        capacityReport.trackedOriginCount(), capacityReport.maxDistinctOrigins(),
                        capacityReport.originOverflowCount()));
            }
        }
        if (nacosReport.enabled()) {
            if (!nacosReport.allSubscriptionsHealthy()) {
                warnings.add("Nacos rule subscriptions partially or fully unhealthy");
            }
            if (nacosReport.usingLocalSnapshot()) {
                warnings.add("Nacos rule engine is serving from local failover snapshot");
            }
            if (nacosReport.failSafeCount() > 0) {
                warnings.add("Nacos rule Fail-Safe triggered: count=" + nacosReport.failSafeCount());
            }
        }
        if (cbReport.openCount() > 0) {
            warnings.add("Circuit breakers currently OPEN: " + cbReport.openCount());
        }
        return warnings;
    }

    private SentinelPanoramaReport.NacosRulesReport buildNacosReport() {
        SentinelNacosRuleSubscriber subscriber = subscriberProvider != null ? subscriberProvider.getIfAvailable() : null;
        if (subscriber == null) {
            return new SentinelPanoramaReport.NacosRulesReport(
                    false, null, null, null, null, null, null, null, null, false, 0,
                    Collections.emptyList(), 0L, null, false, false, false, true, false, Collections.emptyList()
            );
        }

        AtengSentinelNacosRuleProperties nacosProps = subscriber.getProperties();
        boolean enabled = nacosProps != null && nacosProps.isEnabled();
        String prefix = subscriber.getResolvedDataIdPrefix();
        String groupId = nacosProps != null ? nacosProps.getGroupId() : null;
        String serverAddr = subscriber.getEffectiveServerAddr();
        String namespace = subscriber.getEffectiveNamespace();

        String rawUsername = nacosProps != null ? nacosProps.resolveUsername(subscriber.getEnvironment()) : null;
        String rawPassword = nacosProps != null ? nacosProps.resolvePassword(subscriber.getEnvironment()) : null;
        String rawAk = nacosProps != null ? nacosProps.resolveAccessKey(subscriber.getEnvironment()) : null;
        String rawSk = nacosProps != null ? nacosProps.resolveSecretKey(subscriber.getEnvironment()) : null;

        String password = SentinelMaskingUtil.maskSecret(rawPassword);
        String accessKey = SentinelMaskingUtil.maskSecret(rawAk);
        String secretKey = SentinelMaskingUtil.maskSecret(rawSk);

        boolean subscribed = !subscriber.getDataSources().isEmpty();
        int dsCount = subscriber.getDataSources().size();

        List<String> dataSources = new ArrayList<>();
        if (enabled && prefix != null && nacosProps != null) {
            if (nacosProps.getFlow().isEnabled()) {
                dataSources.add(prefix + nacosProps.getFlow().getDataIdSuffix());
            }
            if (nacosProps.getDegrade().isEnabled()) {
                dataSources.add(prefix + nacosProps.getDegrade().getDataIdSuffix());
            }
            if (nacosProps.getParamFlow().isEnabled()) {
                dataSources.add(prefix + nacosProps.getParamFlow().getDataIdSuffix());
            }
            if (nacosProps.getSystem().isEnabled()) {
                dataSources.add(prefix + nacosProps.getSystem().getDataIdSuffix());
            }
            if (nacosProps.getAuthority().isEnabled()) {
                dataSources.add(prefix + nacosProps.getAuthority().getDataIdSuffix());
            }
        }

        String maskedFailSafeError = SentinelMaskingUtil.maskSensitiveText(subscriber.getLastFailSafeError(), 512);
        List<ManagedNacosRuleDataSource.RuleSubscriptionStatus> statuses = subscriber.getSubscriptionStatuses();

        return new SentinelPanoramaReport.NacosRulesReport(
                enabled,
                prefix,
                groupId,
                serverAddr,
                namespace,
                rawUsername,
                password,
                accessKey,
                secretKey,
                subscribed,
                dsCount,
                dataSources,
                subscriber.getFailSafeCount(),
                maskedFailSafeError,
                nacosProps != null && nacosProps.isAllowEmptyRules(),
                subscriber.isWritableRegistered(),
                nacosProps != null && nacosProps.getLocalSnapshot().isEnabled(),
                subscriber.isAllSubscriptionsHealthy(),
                subscriber.isAnyUsingLocalSnapshot(),
                statuses
        );
    }

    private SentinelPanoramaReport.InMemoryRulesReport buildInMemoryReport() {
        List<FlowRule> rawFlowRules = FlowRuleManager.getRules();
        List<SentinelPanoramaReport.FlowRuleSnapshot> flowRules = Collections.emptyList();
        if (rawFlowRules != null && !rawFlowRules.isEmpty()) {
            flowRules = rawFlowRules.stream()
                    .map(r -> new SentinelPanoramaReport.FlowRuleSnapshot(
                            r.getResource(),
                            r.getLimitApp(),
                            r.getGrade(),
                            r.getCount(),
                            r.getStrategy(),
                            r.getControlBehavior(),
                            r.getRefResource(),
                            r.getWarmUpPeriodSec(),
                            r.getMaxQueueingTimeMs(),
                            r.isClusterMode()
                    )).toList();
        }

        List<DegradeRule> rawDegradeRules = DegradeRuleManager.getRules();
        List<SentinelPanoramaReport.DegradeRuleSnapshot> degradeRules = Collections.emptyList();
        if (rawDegradeRules != null && !rawDegradeRules.isEmpty()) {
            degradeRules = rawDegradeRules.stream()
                    .map(r -> new SentinelPanoramaReport.DegradeRuleSnapshot(
                            r.getResource(),
                            r.getLimitApp(),
                            r.getGrade(),
                            r.getCount(),
                            r.getTimeWindow(),
                            r.getMinRequestAmount(),
                            r.getSlowRatioThreshold(),
                            r.getStatIntervalMs()
                    )).toList();
        }

        List<ParamFlowRule> rawParamRules = ParamFlowRuleManager.getRules();
        List<SentinelPanoramaReport.ParamFlowRuleSnapshot> paramRules = Collections.emptyList();
        if (rawParamRules != null && !rawParamRules.isEmpty()) {
            paramRules = rawParamRules.stream()
                    .map(r -> new SentinelPanoramaReport.ParamFlowRuleSnapshot(
                            r.getResource(),
                            r.getLimitApp(),
                            r.getGrade(),
                            r.getParamIdx() != null ? r.getParamIdx() : 0,
                            r.getCount(),
                            r.getControlBehavior(),
                            r.getMaxQueueingTimeMs(),
                            r.getDurationInSec(),
                            r.isClusterMode()
                    )).toList();
        }

        List<SystemRule> rawSystemRules = SystemRuleManager.getRules();
        List<SentinelPanoramaReport.SystemRuleSnapshot> systemRules = Collections.emptyList();
        if (rawSystemRules != null && !rawSystemRules.isEmpty()) {
            systemRules = rawSystemRules.stream()
                    .map(r -> new SentinelPanoramaReport.SystemRuleSnapshot(
                            r.getHighestSystemLoad(),
                            r.getHighestCpuUsage(),
                            r.getQps(),
                            r.getAvgRt(),
                            r.getMaxThread()
                    )).toList();
        }

        List<AuthorityRule> rawAuthorityRules = AuthorityRuleManager.getRules();
        List<SentinelPanoramaReport.AuthorityRuleSnapshot> authorityRules = Collections.emptyList();
        if (rawAuthorityRules != null && !rawAuthorityRules.isEmpty()) {
            authorityRules = rawAuthorityRules.stream()
                    .map(r -> new SentinelPanoramaReport.AuthorityRuleSnapshot(
                            r.getResource(),
                            r.getLimitApp(),
                            r.getStrategy()
                    )).toList();
        }

        int total = flowRules.size() + degradeRules.size() + paramRules.size() + systemRules.size() + authorityRules.size();

        return new SentinelPanoramaReport.InMemoryRulesReport(
                total,
                flowRules.size(),
                degradeRules.size(),
                paramRules.size(),
                systemRules.size(),
                authorityRules.size(),
                flowRules,
                degradeRules,
                paramRules,
                systemRules,
                authorityRules
        );
    }

    private SentinelPanoramaReport.WebMvcConfigReport buildWebMvcReport(AtengSentinelProperties props) {
        AtengSentinelProperties.UrlCleanProperties urlClean = props.getUrlClean();
        List<String> excludePatterns = urlClean.getExcludePatterns() != null ? urlClean.getExcludePatterns() : Collections.emptyList();
        int customPatternCount = urlClean.getCustomPatterns() != null ? urlClean.getCustomPatterns().size() : 0;
        SentinelPanoramaReport.UrlCleanReport cleanReport = new SentinelPanoramaReport.UrlCleanReport(
                urlClean.isEnabled(),
                urlClean.getNumberReplacement(),
                urlClean.getUuidReplacement(),
                urlClean.getHexReplacement(),
                customPatternCount,
                excludePatterns.size(),
                excludePatterns
        );

        AtengSentinelProperties.OriginParserProperties originParser = props.getOriginParser();
        String originHeadersOrder = originParser.getOriginHeadersOrder() != null
                ? originParser.getOriginHeadersOrder().name()
                : AtengSentinelProperties.OriginParserProperties.OriginHeadersOrder.BEFORE_INTERNAL.name();
        int cidrCount = originParser.getTrustedProxyCidrs() != null ? originParser.getTrustedProxyCidrs().size() : 0;
        SentinelPanoramaReport.OriginParserReport originReport = new SentinelPanoramaReport.OriginParserReport(
                originParser.getOriginHeader(),
                originParser.getGatewayHeader(),
                originParser.getDefaultOrigin(),
                originParser.isEnableClientIpFallback(),
                originParser.isEnableTenantFallback(),
                originParser.getTenantPrefix(),
                originParser.getOriginHeaders(),
                originHeadersOrder,
                originParser.getOriginHeaderPrefix(),
                originParser.getTrustedProxyCount(),
                cidrCount,
                originParser.getMaxDistinctOrigins(),
                originParser.getOverflowOrigin()
        );

        SentinelPanoramaReport.BlockHandlerReport handlerReport = new SentinelPanoramaReport.BlockHandlerReport(
                props.getBlockHandler().isEnabled(),
                props.getBlockHandler().isHttpStatusAlign(),
                props.getBlockHandler().getRetryAfterSeconds(),
                props.getBlockHandler().getCodeMode().name()
        );

        SentinelPanoramaReport.BlockAdviceReport adviceReport = new SentinelPanoramaReport.BlockAdviceReport(
                props.getBlockAdvice().isEnabled(),
                props.getBlockAdvice().isHttpStatusAlign(),
                props.getBlockAdvice().getRetryAfterSeconds(),
                props.getBlockAdvice().getCodeMode().name()
        );

        return new SentinelPanoramaReport.WebMvcConfigReport(cleanReport, originReport, handlerReport, adviceReport);
    }

    private SentinelPanoramaReport.TraceConfigReport buildTraceReport(AtengSentinelProperties props) {
        AtengSentinelProperties.TraceProperties trace = props.getTrace();
        int ignoreCount = trace.getIgnoreExceptions() != null ? trace.getIgnoreExceptions().size() : 0;
        return new SentinelPanoramaReport.TraceConfigReport(
                trace.isEnabled(),
                trace.isTraceBusinessException(),
                trace.isTraceClientError(),
                trace.isTraceClientAbort(),
                trace.isAspectEnabled(),
                trace.isFeignEnabled(),
                ignoreCount
        );
    }

    private SentinelPanoramaReport.BlockMetricsReport buildMetricsReport() {
        SentinelBlockCounter counter = counterProvider != null ? counterProvider.getIfAvailable() : null;
        if (counter == null) {
            return new SentinelPanoramaReport.BlockMetricsReport(
                    0, 0, 0, 0, 0, 0, 0, null, Collections.emptyList()
            );
        }

        return new SentinelPanoramaReport.BlockMetricsReport(
                counter.getBlockedTotal(),
                counter.getFlowCount(),
                counter.getDegradeCount(),
                counter.getParamFlowCount(),
                counter.getSystemCount(),
                counter.getAuthorityCount(),
                counter.getOtherCount(),
                counter.getLastBlockEvent(),
                counter.getRecentBlockEvents()
        );
    }

    private SentinelPanoramaReport.CapacityReport buildCapacityReport() {
        int resourceCount = CtSph.entrySize();
        int maxResources = Constants.MAX_SLOT_CHAIN_SIZE;
        double resourceRatio = maxResources > 0 ? roundRatio((double) resourceCount / maxResources) : 0.0d;

        int contextCount = ContextUtil.contextSize();
        int maxContexts = Constants.MAX_CONTEXT_NAME_SIZE;
        double contextRatio = maxContexts > 0 ? roundRatio((double) contextCount / maxContexts) : 0.0d;

        OriginCardinalityStats originStats = originStatsProvider != null ? originStatsProvider.getIfAvailable() : null;
        int trackedOrigins = originStats != null ? originStats.getTrackedOriginCount() : 0;
        int maxOrigins = originStats != null ? originStats.getMaxDistinctOrigins() : 0;
        long overflowCount = originStats != null ? originStats.getOverflowCount() : 0L;

        return new SentinelPanoramaReport.CapacityReport(
                resourceCount,
                maxResources,
                resourceRatio,
                contextCount,
                maxContexts,
                contextRatio,
                trackedOrigins,
                maxOrigins,
                overflowCount
        );
    }

    private SentinelPanoramaReport.CircuitBreakersReport buildCircuitBreakersReport() {
        SentinelCircuitBreakerObserver observer = circuitBreakerObserverProvider != null
                ? circuitBreakerObserverProvider.getIfAvailable() : null;
        if (observer == null) {
            return new SentinelPanoramaReport.CircuitBreakersReport(0, 0, Collections.emptyList());
        }
        return new SentinelPanoramaReport.CircuitBreakersReport(
                observer.getOpenCount(),
                observer.getHalfOpenCount(),
                observer.getActiveCircuitBreakers()
        );
    }

    private Map<String, Long> buildTelemetryCounters() {
        SentinelMetricsManager metricsManager = metricsManagerProvider != null
                ? metricsManagerProvider.getIfAvailable() : null;
        return metricsManager != null ? metricsManager.snapshotCounters() : Collections.emptyMap();
    }

    private static double roundRatio(double ratio) {
        return Math.round(ratio * 10000.0d) / 10000.0d;
    }
}
