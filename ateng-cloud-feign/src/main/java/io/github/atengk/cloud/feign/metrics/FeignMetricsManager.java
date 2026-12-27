package io.github.atengk.cloud.feign.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.hc.client5.http.HttpRoute;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManager;
import org.apache.hc.client5.http.io.HttpClientConnectionManager;
import org.apache.hc.core5.pool.PoolStats;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.LongAdder;

/**
 * Feign 全维度可观测指标与 HC5 连接池水位管理器
 * <p>
 * 对标生产级微服务可观测规范，向 Micrometer / Prometheus 导出低基数治理标尺，并在无 {@link MeterRegistry} 时平滑降级保持内存只读快照可用：
 * <ul>
 *     <li>{@code ateng.feign.hc5.pool.leased} (Gauge)：HC5 连接池当前正在租用中的活跃连接数</li>
 *     <li>{@code ateng.feign.hc5.pool.available} (Gauge)：HC5 连接池当前空闲可用连接数</li>
 *     <li>{@code ateng.feign.hc5.pool.pending} (Gauge)：等待获取连接的排队请求数（连接池耗尽黄金预警指标）</li>
 *     <li>{@code ateng.feign.hc5.pool.max} (Gauge)：HC5 连接池全局最大连接数上限</li>
 *     <li>{@code ateng.feign.slow.calls.total} (Counter)：慢调用触发次数（标签：{@code client}、{@code method}、{@code outcome}）</li>
 *     <li>{@code ateng.feign.retries.total} (Counter)：防雪崩建连弹性重试触发与耗尽次数（标签：{@code client}、{@code method}、{@code outcome}）</li>
 *     <li>{@code ateng.feign.unwrap.errors.total} (Counter)：双模自适应解包捕获的非 200 业务异常与错误解码次数（标签：{@code client}、{@code code}）</li>
 *     <li>{@code ateng.feign.payload.guard.rejected.total} (Counter)：载荷防爆拦截或错误体截断次数（标签：{@code client}、{@code stage}）</li>
 *     <li>{@code ateng.feign.same_token.rejected.total} (Counter)：入站零信任 Same-Token 校验拒绝次数（标签：{@code reason}）</li>
 * </ul>
 * 所有 Tag 均严格限定为受控低基数维度，严禁写入动态 URL 路径参数或原始异常文案。
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class FeignMetricsManager {

    private static final Logger log = LoggerFactory.getLogger(FeignMetricsManager.class);

    public static final String METRIC_HC5_POOL_LEASED = "ateng.feign.hc5.pool.leased";
    public static final String METRIC_HC5_POOL_AVAILABLE = "ateng.feign.hc5.pool.available";
    public static final String METRIC_HC5_POOL_PENDING = "ateng.feign.hc5.pool.pending";
    public static final String METRIC_HC5_POOL_MAX = "ateng.feign.hc5.pool.max";
    public static final String METRIC_SLOW_CALLS_TOTAL = "ateng.feign.slow.calls.total";
    public static final String METRIC_RETRIES_TOTAL = "ateng.feign.retries.total";
    public static final String METRIC_UNWRAP_ERRORS_TOTAL = "ateng.feign.unwrap.errors.total";
    public static final String METRIC_PAYLOAD_GUARD_REJECTED_TOTAL = "ateng.feign.payload.guard.rejected.total";
    public static final String METRIC_SAME_TOKEN_REJECTED_TOTAL = "ateng.feign.same_token.rejected.total";

    private static final int MAX_TAG_LENGTH = 96;

    @Nullable
    private final MeterRegistry meterRegistry;
    @Nullable
    private final PoolingHttpClientConnectionManager poolingConnectionManager;

    private final LongAdder slowCallsCount = new LongAdder();
    private final LongAdder retriesCount = new LongAdder();
    private final LongAdder unwrapErrorsCount = new LongAdder();
    private final LongAdder payloadGuardRejectedCount = new LongAdder();
    private final LongAdder sameTokenRejectedCount = new LongAdder();

    public FeignMetricsManager(@Nullable MeterRegistry meterRegistry,
                               @Nullable HttpClientConnectionManager connectionManager) {
        this.meterRegistry = meterRegistry;
        this.poolingConnectionManager = (connectionManager instanceof PoolingHttpClientConnectionManager pcm) ? pcm : null;
        if (this.meterRegistry != null && this.poolingConnectionManager != null) {
            registerPoolGauges(this.meterRegistry, this.poolingConnectionManager);
        }
    }

    private void registerPoolGauges(MeterRegistry registry, PoolingHttpClientConnectionManager pcm) {
        Gauge.builder(METRIC_HC5_POOL_LEASED, pcm, cm -> safeTotalStats(cm).getLeased())
                .description("Number of leased active connections in Feign HC5 connection pool")
                .register(registry);
        Gauge.builder(METRIC_HC5_POOL_AVAILABLE, pcm, cm -> safeTotalStats(cm).getAvailable())
                .description("Number of idle available connections in Feign HC5 connection pool")
                .register(registry);
        Gauge.builder(METRIC_HC5_POOL_PENDING, pcm, cm -> safeTotalStats(cm).getPending())
                .description("Number of pending requests awaiting a connection in Feign HC5 connection pool")
                .register(registry);
        Gauge.builder(METRIC_HC5_POOL_MAX, pcm, cm -> safeTotalStats(cm).getMax())
                .description("Maximum total connections allowed in Feign HC5 connection pool")
                .register(registry);
        log.debug("ateng-cloud Feign HC5 connection pool Micrometer gauges registered.");
    }

    /**
     * 记录一次慢调用告警事件
     *
     * @param client  客户端标识（contextId 或 name）
     * @param method  静态方法签名（如 {@code OrderClient#get(Long)}）
     * @param outcome 执行结果枚举（{@code success} / {@code error} / {@code io_error}）
     */
    public void recordSlowCall(String client, String method, String outcome) {
        slowCallsCount.increment();
        if (meterRegistry != null) {
            Counter.builder(METRIC_SLOW_CALLS_TOTAL)
                    .description("Total count of Feign slow calls exceeding slow-call-threshold")
                    .tag("client", sanitizeTag(client))
                    .tag("method", sanitizeTag(method))
                    .tag("outcome", sanitizeTag(outcome))
                    .register(meterRegistry)
                    .increment();
        }
    }

    /**
     * 记录一次防雪崩建连弹性重试事件
     *
     * @param client  客户端标识
     * @param method  HTTP 方法或调用标识（如 {@code GET}）
     * @param outcome 结果枚举（{@code scheduled} / {@code exhausted}）
     */
    public void recordRetry(String client, String method, String outcome) {
        retriesCount.increment();
        if (meterRegistry != null) {
            Counter.builder(METRIC_RETRIES_TOTAL)
                    .description("Total count of Feign connect-timeout elastic retries")
                    .tag("client", sanitizeTag(client))
                    .tag("method", sanitizeTag(method))
                    .tag("outcome", sanitizeTag(outcome))
                    .register(meterRegistry)
                    .increment();
        }
    }

    /**
     * 记录一次自适应解包非 200 业务异常或 HTTP 错误转译事件
     *
     * @param client 客户端标识
     * @param code   业务状态码或 HTTP 状态码
     */
    public void recordUnwrapError(String client, int code) {
        unwrapErrorsCount.increment();
        if (meterRegistry != null) {
            Counter.builder(METRIC_UNWRAP_ERRORS_TOTAL)
                    .description("Total count of Feign adaptive unwrap business errors and HTTP error translations")
                    .tag("client", sanitizeTag(client))
                    .tag("code", String.valueOf(code))
                    .register(meterRegistry)
                    .increment();
        }
    }

    /**
     * 记录一次载荷防爆阻断或错误体有界截断事件
     *
     * @param client 客户端标识
     * @param stage  拦截阶段枚举（{@code content_length} / {@code stream_body} / {@code error_truncated} / {@code logger_skipped}）
     */
    public void recordPayloadGuardRejected(String client, String stage) {
        payloadGuardRejectedCount.increment();
        if (meterRegistry != null) {
            Counter.builder(METRIC_PAYLOAD_GUARD_REJECTED_TOTAL)
                    .description("Total count of Feign payload guard rejections and bounded truncations")
                    .tag("client", sanitizeTag(client))
                    .tag("stage", sanitizeTag(stage))
                    .register(meterRegistry)
                    .increment();
        }
    }

    /**
     * 记录一次服务端入站零信任 Same-Token 校验拒绝事件
     *
     * @param reason 拒绝原因枚举（{@code missing} / {@code no_provider} / {@code invalid} / {@code provider_error}）
     */
    public void recordSameTokenRejected(String reason) {
        sameTokenRejectedCount.increment();
        if (meterRegistry != null) {
            Counter.builder(METRIC_SAME_TOKEN_REJECTED_TOTAL)
                    .description("Total count of Feign inbound Same-Token zero-trust rejections")
                    .tag("reason", sanitizeTag(reason))
                    .register(meterRegistry)
                    .increment();
        }
    }

    /**
     * 读取 HC5 连接池实时总统计与分路由统计快照（供诊断端点使用）
     *
     * @return 连接池统计映射，未装配 HC5 池时返回 {@code enabled=false}
     */
    public Map<String, Object> getConnectionPoolSnapshot() {
        Map<String, Object> snapshot = new LinkedHashMap<>();
        if (poolingConnectionManager == null) {
            snapshot.put("enabled", false);
            return snapshot;
        }
        snapshot.put("enabled", true);
        int maxTotal = poolingConnectionManager.getMaxTotal();
        snapshot.put("concurrencyPolicy", maxTotal > 0 ? "STRICT" : "LAX");
        snapshot.put("maxTotal", maxTotal);
        snapshot.put("defaultMaxPerRoute", poolingConnectionManager.getDefaultMaxPerRoute());

        PoolStats total = safeTotalStats(poolingConnectionManager);
        Map<String, Object> totalMap = new LinkedHashMap<>();
        totalMap.put("leased", total.getLeased());
        totalMap.put("available", total.getAvailable());
        totalMap.put("pending", total.getPending());
        totalMap.put("max", total.getMax());
        snapshot.put("total", totalMap);

        Map<String, Object> routesMap = new LinkedHashMap<>();
        try {
            Set<HttpRoute> routes = poolingConnectionManager.getRoutes();
            if (routes != null) {
                for (HttpRoute route : routes) {
                    PoolStats routeStats = poolingConnectionManager.getStats(route);
                    if (routeStats != null) {
                        Map<String, Object> item = new LinkedHashMap<>();
                        item.put("leased", routeStats.getLeased());
                        item.put("available", routeStats.getAvailable());
                        item.put("pending", routeStats.getPending());
                        item.put("max", routeStats.getMax());
                        routesMap.put(route.getTargetHost().toHostString(), item);
                    }
                }
            }
        } catch (Exception ex) {
            log.debug("Failed to inspect HC5 per-route pool stats: {}", ex.getMessage());
        }
        snapshot.put("routes", Collections.unmodifiableMap(routesMap));
        return Collections.unmodifiableMap(snapshot);
    }

    /**
     * 读取治理事件汇总计数快照（供诊断端点与单元测试使用）
     *
     * @return 不可变指标计数映射
     */
    public Map<String, Long> getGovernanceCountersSnapshot() {
        Map<String, Long> counters = new LinkedHashMap<>();
        counters.put("slowCalls", slowCallsCount.sum());
        counters.put("retries", retriesCount.sum());
        counters.put("unwrapErrors", unwrapErrorsCount.sum());
        counters.put("payloadGuardRejected", payloadGuardRejectedCount.sum());
        counters.put("sameTokenRejected", sameTokenRejectedCount.sum());
        return Collections.unmodifiableMap(counters);
    }

    public boolean isMeterRegistryAvailable() {
        return meterRegistry != null;
    }

    private static PoolStats safeTotalStats(PoolingHttpClientConnectionManager cm) {
        try {
            PoolStats stats = cm.getTotalStats();
            return stats != null ? stats : new PoolStats(0, 0, 0, 0);
        } catch (Exception ex) {
            return new PoolStats(0, 0, 0, 0);
        }
    }

    private static String sanitizeTag(String raw) {
        if (!StringUtils.hasText(raw)) {
            return "unknown";
        }
        String trimmed = raw.trim();
        return trimmed.length() <= MAX_TAG_LENGTH ? trimmed : trimmed.substring(0, MAX_TAG_LENGTH);
    }
}
