package io.github.atengk.cloud.feign.actuator;

import io.github.atengk.cloud.feign.metrics.FeignMetricsManager;
import io.github.atengk.cloud.feign.preheat.AtengFeignPreheatListener;
import io.github.atengk.cloud.feign.properties.AtengFeignClientProperties;
import io.github.atengk.cloud.feign.properties.AtengFeignProperties;
import io.github.atengk.cloud.feign.properties.AtengFeignRetryProperties;
import io.github.atengk.cloud.feign.support.FeignTargetSupport;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.actuate.endpoint.annotation.Endpoint;
import org.springframework.boot.actuate.endpoint.annotation.ReadOperation;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;

import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Feign 客户端全景只读运维诊断端点
 * <p>
 * 暴露路径为 {@code /actuator/feignClients}，仅提供只读自省能力（严格脱敏、零凭据暴露）：
 * <ul>
 *     <li>全局治理配置摘要（HC5 连接池参数、重定向防护、上下文安全开关、载荷防爆上限、日志脱敏与编解码配置）；</li>
 *     <li>HC5 连接池总水位与分路由实时统计（{@code leased} / {@code available} / {@code pending} / {@code max}）；</li>
 *     <li>治理事件计数快照（慢调用、重试、业务解包异常、载荷防爆、Same-Token 拒绝）；</li>
 *     <li>启动期预热结果与耗时明细；</li>
 *     <li>所有已注册 {@code @FeignClient} 的有效合并隔离配置全景表。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
@Endpoint(id = "feignClients")
public class FeignClientsEndpoint {

    private final AtengFeignProperties properties;
    @Nullable
    private final ObjectProvider<FeignMetricsManager> metricsManagerProvider;
    @Nullable
    private final ObjectProvider<AtengFeignPreheatListener> preheatListenerProvider;

    public FeignClientsEndpoint(AtengFeignProperties properties,
                                @Nullable ObjectProvider<FeignMetricsManager> metricsManagerProvider,
                                @Nullable ObjectProvider<AtengFeignPreheatListener> preheatListenerProvider) {
        this.properties = properties;
        this.metricsManagerProvider = metricsManagerProvider;
        this.preheatListenerProvider = preheatListenerProvider;
    }

    /**
     * 读取 Feign 全局治理态势、连接池实时水位、预热详情与全部已注册客户端的有效配置快照
     *
     * @return 只读诊断信息映射
     */
    @ReadOperation
    public Map<String, Object> diagnostics() {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("enabled", properties.isEnabled());
        result.put("loggerLevel", properties.getLoggerLevel() != null ? properties.getLoggerLevel().name() : "BASIC");
        result.put("slowCallThreshold", formatDuration(properties.getSlowCallThreshold()));
        result.put("translateNetworkExceptions", properties.isTranslateNetworkExceptions());

        result.put("httpclient", buildHttpClientSummary());
        result.put("adaptiveUnwrap", buildAdaptiveUnwrapSummary());
        result.put("retry", buildRetrySummary());
        result.put("context", buildContextSummary());
        result.put("payload", buildPayloadSummary());
        result.put("compression", buildCompressionSummary());
        result.put("logging", buildLoggingSummary());
        result.put("codec", buildCodecSummary());

        FeignMetricsManager metricsManager = metricsManagerProvider != null ? metricsManagerProvider.getIfAvailable() : null;
        if (metricsManager != null) {
            result.put("connectionPool", metricsManager.getConnectionPoolSnapshot());
            result.put("governanceCounters", metricsManager.getGovernanceCountersSnapshot());
        }

        AtengFeignPreheatListener preheatListener = preheatListenerProvider != null ? preheatListenerProvider.getIfAvailable() : null;
        if (preheatListener != null) {
            Map<String, Object> preheatInfo = new LinkedHashMap<>();
            preheatInfo.put("preheated", preheatListener.isPreheated());
            preheatInfo.put("preheatedCount", preheatListener.getPreheatedCount());
            preheatInfo.put("totalElapsedMs", preheatListener.getTotalElapsedMs());
            List<Map<String, Object>> details = new ArrayList<>();
            for (AtengFeignPreheatListener.PreheatRecord rec : preheatListener.getRecords()) {
                Map<String, Object> item = new LinkedHashMap<>();
                item.put("clientName", rec.clientName());
                item.put("success", rec.success());
                item.put("durationMs", rec.durationMs());
                if (rec.error() != null) {
                    item.put("error", rec.error());
                }
                details.add(item);
            }
            preheatInfo.put("details", details);
            result.put("preheat", preheatInfo);
        }

        result.put("clients", buildRegisteredClientsSummary());
        return Collections.unmodifiableMap(result);
    }

    private Map<String, Object> buildHttpClientSummary() {
        var hc = properties.getHttpclient();
        Map<String, Object> map = new LinkedHashMap<>();
        if (hc == null) {
            map.put("enabled", false);
            return map;
        }
        map.put("enabled", hc.isEnabled());
        map.put("maxConnections", hc.getMaxConnections());
        map.put("maxConnectionsPerRoute", hc.getMaxConnectionsPerRoute());
        map.put("timeToLive", formatDuration(hc.getTimeToLive()));
        map.put("maxIdleTime", formatDuration(hc.getMaxIdleTime()));
        map.put("evictIdleConnectionsInterval", formatDuration(hc.getEvictIdleConnectionsInterval()));
        map.put("evictExpiredConnections", hc.isEvictExpiredConnections());
        map.put("defaultKeepAlive", formatDuration(hc.getDefaultKeepAlive()));
        map.put("connectionTimeout", formatDuration(hc.getConnectionTimeout()));
        map.put("connectionRequestTimeout", formatDuration(hc.getConnectionRequestTimeout()));
        map.put("socketTimeout", formatDuration(hc.getSocketTimeout()));
        map.put("disableAutomaticRetries", hc.isDisableAutomaticRetries());
        map.put("poolConcurrencyPolicy", hc.getPoolConcurrencyPolicy() != null ? hc.getPoolConcurrencyPolicy().name() : "LAX");
        map.put("poolReusePolicy", hc.getPoolReusePolicy() != null ? hc.getPoolReusePolicy().name() : "LIFO");
        map.put("followRedirects", hc.isFollowRedirects());
        map.put("disableSslValidation", hc.isDisableSslValidation());
        return map;
    }

    private Map<String, Object> buildAdaptiveUnwrapSummary() {
        var unwrap = properties.getAdaptiveUnwrap();
        Map<String, Object> map = new LinkedHashMap<>();
        if (unwrap == null) {
            map.put("enabled", true);
            return map;
        }
        map.put("enabled", unwrap.isEnabled());
        map.put("strictEnvelopeMatch", unwrap.isStrictEnvelopeMatch());
        map.put("extraEnvelopeFields", unwrap.getExtraEnvelopeFields() != null
                ? List.copyOf(unwrap.getExtraEnvelopeFields()) : List.of());
        map.put("excludeClients", unwrap.getExcludeClients() != null
                ? List.copyOf(unwrap.getExcludeClients()) : List.of());
        return map;
    }

    private Map<String, Object> buildRetrySummary() {
        var retry = properties.getRetry();
        Map<String, Object> map = new LinkedHashMap<>();
        if (retry == null) {
            map.put("enabled", true);
            return map;
        }
        map.put("enabled", retry.isEnabled());
        map.put("period", formatDuration(retry.getPeriod()));
        map.put("maxPeriod", formatDuration(retry.getMaxPeriod()));
        map.put("maxAttempts", retry.getMaxAttempts());
        return map;
    }

    private Map<String, Object> buildContextSummary() {
        var ctx = properties.getContext();
        Map<String, Object> map = new LinkedHashMap<>();
        if (ctx == null) {
            map.put("enabled", false);
            return map;
        }
        map.put("enabled", ctx.isEnabled());
        map.put("inboundEnabled", ctx.isInboundEnabled());
        map.put("checkSameToken", ctx.isCheckSameToken());
        map.put("allowInboundIgnoreTenant", ctx.getAllowInboundIgnoreTenant() != null
                ? String.valueOf(ctx.getAllowInboundIgnoreTenant())
                : "auto(same-token-gated)");
        map.put("propagateLocale", ctx.isPropagateLocale());
        map.put("propagateOriginService", ctx.isPropagateOriginService());
        map.put("passthroughHeadersCount", ctx.getPassthroughHeaders() != null ? ctx.getPassthroughHeaders().size() : 0);
        map.put("excludeClients", ctx.getExcludeClients() != null ? List.copyOf(ctx.getExcludeClients()) : List.of());
        map.put("filterOrder", ctx.getFilterOrder());
        return map;
    }

    private Map<String, Object> buildPayloadSummary() {
        var payload = properties.getPayload();
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("maxResponseSizeBytes", payload != null && payload.getMaxResponseSize() != null
                ? payload.getMaxResponseSize().toBytes() : FeignTargetSupport.DEFAULT_MAX_RESPONSE_SIZE_BYTES);
        map.put("maxErrorBodySizeBytes", payload != null && payload.getMaxErrorBodySize() != null
                ? payload.getMaxErrorBodySize().toBytes() : FeignTargetSupport.DEFAULT_MAX_ERROR_BODY_SIZE_BYTES);
        return map;
    }

    private Map<String, Object> buildCompressionSummary() {
        var comp = properties.getCompression();
        Map<String, Object> map = new LinkedHashMap<>();
        if (comp == null) {
            return map;
        }
        map.put("requestEnabled", comp.isRequestEnabled());
        map.put("responseEnabled", comp.isResponseEnabled());
        map.put("minRequestSizeBytes", comp.getMinRequestSize() != null ? comp.getMinRequestSize().toBytes() : 2048L);
        map.put("mimeTypes", comp.getMimeTypes() != null ? List.copyOf(comp.getMimeTypes()) : List.of());
        return map;
    }

    private Map<String, Object> buildLoggingSummary() {
        var logging = properties.getLogging();
        Map<String, Object> map = new LinkedHashMap<>();
        if (logging == null) {
            return map;
        }
        map.put("maxBodyLengthBytes", logging.getMaxBodyLength() != null ? logging.getMaxBodyLength().toBytes() : 4096L);
        map.put("maskQueryParams", logging.isMaskQueryParams());
        map.put("maskBodyFields", logging.isMaskBodyFields());
        map.put("customSensitiveHeadersCount", logging.getSensitiveHeaders() != null ? logging.getSensitiveHeaders().size() : 0);
        return map;
    }

    private Map<String, Object> buildCodecSummary() {
        var codec = properties.getCodec();
        Map<String, Object> map = new LinkedHashMap<>();
        if (codec == null) {
            return map;
        }
        map.put("formatTemporal", codec.isFormatTemporal());
        map.put("dateTimePattern", codec.getDateTimePattern());
        map.put("datePattern", codec.getDatePattern());
        map.put("timePattern", codec.getTimePattern());
        map.put("formatBaseEnum", codec.isFormatBaseEnum());
        return map;
    }

    private List<Map<String, Object>> buildRegisteredClientsSummary() {
        List<Map<String, Object>> result = new ArrayList<>();
        Set<String> coveredNames = new LinkedHashSet<>();

        for (FeignTargetSupport.ResolvedClientIdentity identity : FeignTargetSupport.getRegisteredClientsSnapshot().values()) {
            List<String> candidates = FeignTargetSupport.resolveCandidateNames(
                    identity.clientType(), identity.contextId(), identity.name());
            String primary = FeignTargetSupport.resolvePrimaryClientName(candidates);
            if (primary != null) {
                coveredNames.add(primary);
            }
            if (identity.name() != null) {
                coveredNames.add(identity.name());
            }
            result.add(buildEffectiveClientEntry(
                    identity.clientType().getName(),
                    identity.contextId(),
                    identity.name(),
                    identity.url(),
                    candidates));
        }

        if (properties.getClients() != null) {
            for (String configuredKey : properties.getClients().keySet()) {
                if (!coveredNames.contains(configuredKey)) {
                    result.add(buildEffectiveClientEntry(null, configuredKey, configuredKey, null, List.of(configuredKey)));
                }
            }
        }
        return result;
    }

    private Map<String, Object> buildEffectiveClientEntry(@Nullable String interfaceClass,
                                                          @Nullable String contextId,
                                                          @Nullable String serviceName,
                                                          @Nullable String rawUrl,
                                                          List<String> candidates) {
        Map<String, Object> entry = new LinkedHashMap<>();
        if (interfaceClass != null) {
            entry.put("interface", interfaceClass);
        }
        entry.put("contextId", contextId);
        entry.put("name", serviceName);
        boolean directUrl = StringUtils.hasText(rawUrl);
        entry.put("discoveryMode", directUrl ? "direct-url" : "service-discovery");
        if (directUrl) {
            entry.put("targetEndpoint", sanitizeEndpointUrl(rawUrl));
        }

        Duration connectTimeout = FeignTargetSupport.resolveClientSetting(properties, candidates, AtengFeignClientProperties::getConnectTimeout);
        if (connectTimeout == null && properties.getHttpclient() != null) {
            connectTimeout = properties.getHttpclient().getConnectionTimeout();
        }
        Duration readTimeout = FeignTargetSupport.resolveClientSetting(properties, candidates, AtengFeignClientProperties::getReadTimeout);
        if (readTimeout == null && properties.getHttpclient() != null) {
            readTimeout = properties.getHttpclient().getSocketTimeout();
        }
        feign.Logger.Level loggerLevel = FeignTargetSupport.resolveClientSetting(properties, candidates, AtengFeignClientProperties::getLoggerLevel);
        if (loggerLevel == null) {
            loggerLevel = properties.getLoggerLevel();
        }
        AtengFeignRetryProperties retryProps = FeignTargetSupport.resolveClientSetting(properties, candidates, AtengFeignClientProperties::getRetry);
        if (retryProps == null) {
            retryProps = properties.getRetry();
        }

        entry.put("connectTimeout", formatDuration(connectTimeout));
        entry.put("readTimeout", formatDuration(readTimeout));
        entry.put("followRedirects", FeignTargetSupport.resolveClientFollowRedirects(properties, candidates));
        entry.put("adaptiveUnwrap", FeignTargetSupport.resolveClientAdaptiveUnwrap(properties, candidates));
        entry.put("propagateContext", FeignTargetSupport.resolveClientPropagateContext(properties, candidates));
        entry.put("propagateSameToken", FeignTargetSupport.resolveClientPropagateSameToken(properties, candidates));
        entry.put("requestCompression", FeignTargetSupport.resolveClientRequestCompression(properties, candidates));
        entry.put("maxResponseSizeBytes", FeignTargetSupport.resolveMaxResponseSizeBytes(properties, candidates));
        entry.put("slowCallThreshold", formatDuration(FeignTargetSupport.resolveSlowCallThreshold(properties, candidates)));
        entry.put("loggerLevel", loggerLevel != null ? loggerLevel.name() : "BASIC");

        if (retryProps != null) {
            Map<String, Object> retryMap = new LinkedHashMap<>();
            retryMap.put("enabled", retryProps.isEnabled());
            retryMap.put("maxAttempts", retryProps.getMaxAttempts());
            retryMap.put("period", formatDuration(retryProps.getPeriod()));
            retryMap.put("maxPeriod", formatDuration(retryProps.getMaxPeriod()));
            entry.put("retry", retryMap);
        }
        return entry;
    }

    /**
     * 脱敏直连 URL，剥离潜在的 userInfo（用户名密码）与查询串参数，仅保留 scheme/host/port/path
     */
    private static String sanitizeEndpointUrl(String rawUrl) {
        try {
            URI uri = URI.create(rawUrl.trim());
            if (uri.getScheme() != null && uri.getHost() != null) {
                StringBuilder sb = new StringBuilder();
                sb.append(uri.getScheme()).append("://").append(uri.getHost());
                if (uri.getPort() > 0) {
                    sb.append(':').append(uri.getPort());
                }
                if (StringUtils.hasText(uri.getPath())) {
                    sb.append(uri.getPath());
                }
                return sb.toString();
            }
        } catch (IllegalArgumentException ignored) {
        }
        int qIdx = rawUrl.indexOf('?');
        return qIdx >= 0 ? rawUrl.substring(0, qIdx) : rawUrl;
    }

    private static String formatDuration(@Nullable Duration duration) {
        if (duration == null) {
            return "unset";
        }
        return duration.toMillis() + "ms";
    }
}
