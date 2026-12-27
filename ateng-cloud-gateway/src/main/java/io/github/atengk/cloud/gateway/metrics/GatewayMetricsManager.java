package io.github.atengk.cloud.gateway.metrics;

import io.github.atengk.cloud.gateway.properties.AtengGatewayProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.lang.Nullable;
import org.springframework.util.ClassUtils;
import org.springframework.util.StringUtils;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;

/**
 * 响应式网关全维度可观测指标与治理事件统一管理器（类隔离零强依赖 Micrometer）
 *
 * <p>对标 {@code ateng-cloud-nacos}（{@code NacosMetricsManager}）、{@code ateng-cloud-feign}（{@code FeignMetricsManager}）
 * 与 {@code ateng-cloud-dubbo}（{@code DubboMetricsManager}）：
 * <ol>
 *     <li>类路径存在 Micrometer {@code MeterRegistry} 且启用指标开关时，经由静态内部类桥梁注册严格低基数计数器与耗时分布；</li>
 *     <li>类路径缺失 Micrometer 时零 {@link NoClassDefFoundError} 平滑降级，持续维护无锁 {@link LongAdder} 内存计数快照供
 *     {@code /actuator/atengGateway} 全景诊断端点微秒级读取；</li>
 *     <li>所有标签均强制有界收敛与枚举化，杜绝动态路径、用户 ID 或原始 IP 进入 Micrometer 标签导致时间序列爆炸。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class GatewayMetricsManager {

    private static final Logger log = LoggerFactory.getLogger(GatewayMetricsManager.class);

    public static final String METRIC_REQUESTS_TOTAL = "ateng.gateway.requests.total";
    public static final String METRIC_REQUEST_DURATION = "ateng.gateway.request.duration";
    public static final String METRIC_SLOW_REQUESTS = "ateng.gateway.slow.requests";
    public static final String METRIC_SECURITY_BLOCKED = "ateng.gateway.security.blocked";
    public static final String METRIC_AUTH_REJECTED = "ateng.gateway.auth.rejected";
    public static final String METRIC_SIGN_REJECTED = "ateng.gateway.sign.rejected";
    public static final String METRIC_CRYPTO_FAILED = "ateng.gateway.crypto.failed";
    public static final String METRIC_RATE_LIMITED = "ateng.gateway.rate.limited";
    public static final String METRIC_ROUTE_REFRESH = "ateng.gateway.route.refresh";
    public static final String METRIC_EXCEPTION_TRANSLATED = "ateng.gateway.exception.translated";

    private static final int MAX_TAG_LENGTH = 64;

    private static final boolean MICROMETER_PRESENT = ClassUtils.isPresent(
            "io.micrometer.core.instrument.MeterRegistry", GatewayMetricsManager.class.getClassLoader());

    private static final AtomicReference<GatewayMetricsManager> ACTIVE_INSTANCE = new AtomicReference<>();

    @Nullable
    private final AtengGatewayProperties properties;
    private final AtomicReference<Object> registryRef = new AtomicReference<>();

    private final LongAdder totalRequests = new LongAdder();
    private final LongAdder slowRequests = new LongAdder();
    private final LongAdder clientErrorResponses = new LongAdder();
    private final LongAdder serverErrorResponses = new LongAdder();
    private final LongAdder securityBlocked = new LongAdder();
    private final LongAdder authRejected = new LongAdder();
    private final LongAdder signRejected = new LongAdder();
    private final LongAdder cryptoFailed = new LongAdder();
    private final LongAdder rateLimited = new LongAdder();
    private final LongAdder routeRefreshSuccess = new LongAdder();
    private final LongAdder routeRefreshFailed = new LongAdder();
    private final LongAdder exceptionTranslated = new LongAdder();

    public GatewayMetricsManager(@Nullable AtengGatewayProperties properties) {
        this(properties, null);
    }

    public GatewayMetricsManager(@Nullable AtengGatewayProperties properties, @Nullable Object meterRegistry) {
        this.properties = properties;
        ACTIVE_INSTANCE.set(this);
        if (meterRegistry != null) {
            bindRegistry(meterRegistry);
        }
    }

    /**
     * 获取当前激活的全局指标管理器（供无 Bean 注入的单测或静态辅助路径按需上报）
     */
    @Nullable
    public static GatewayMetricsManager getActiveInstance() {
        return ACTIVE_INSTANCE.get();
    }

    /**
     * 清理静态激活引用（供单测隔离使用）
     */
    public static void clearActiveInstance(@Nullable GatewayMetricsManager expected) {
        if (expected == null) {
            ACTIVE_INSTANCE.set(null);
        } else {
            ACTIVE_INSTANCE.compareAndSet(expected, null);
        }
    }

    /**
     * 判断类路径是否存在 Micrometer
     */
    public static boolean isMicrometerPresent() {
        return MICROMETER_PRESENT;
    }

    /**
     * 是否已绑定有效 {@code MeterRegistry}
     */
    public boolean isRegistryBound() {
        return isMetricsEnabled() && registryRef.get() != null;
    }

    /**
     * 将本管理器绑定至 Micrometer {@code MeterRegistry}（参数声明为 {@link Object} 保证类隔离）
     */
    public void bindRegistry(@Nullable Object meterRegistry) {
        if (!MICROMETER_PRESENT || meterRegistry == null || !isMetricsEnabled()) {
            return;
        }
        if (MicrometerBridge.isMeterRegistry(meterRegistry)) {
            registryRef.set(meterRegistry);
        }
    }

    private boolean isMetricsEnabled() {
        return properties == null || properties.getMetrics() == null || properties.getMetrics().isEnabled();
    }

    /**
     * 记录网关请求完成指标与慢请求统计
     *
     * @param method     HTTP 方法（已归一低基数）
     * @param statusCode HTTP 状态码
     * @param durationMs 耗时（毫秒）
     * @param slow       是否命中慢请求阈值
     */
    public void recordRequest(String method, int statusCode, long durationMs, boolean slow) {
        totalRequests.increment();
        if (statusCode >= 400 && statusCode < 500) {
            clientErrorResponses.increment();
        } else if (statusCode >= 500) {
            serverErrorResponses.increment();
        }
        if (slow) {
            slowRequests.increment();
        }
        Object registry = getActiveRegistry();
        if (registry == null) {
            return;
        }
        String safeMethod = sanitizeTag(method, "UNKNOWN");
        String outcome = resolveOutcome(statusCode);
        String statusClass = resolveStatusClass(statusCode);
        try {
            MicrometerBridge.incrementCounter(registry, METRIC_REQUESTS_TOTAL,
                    "method", safeMethod, "status_class", statusClass, "outcome", outcome);
            MicrometerBridge.recordTimer(registry, METRIC_REQUEST_DURATION, Math.max(0L, durationMs),
                    "method", safeMethod, "outcome", outcome);
            if (slow) {
                MicrometerBridge.incrementCounter(registry, METRIC_SLOW_REQUESTS,
                        "method", safeMethod, "status_class", statusClass);
            }
        } catch (Throwable ex) {
            log.debug("记录网关请求指标失败（已旁路隔离）: {}", ex.getMessage());
        }
    }

    /**
     * 记录边缘安全防卫拦截事件（path / ip / cors / openapi / tenant / traffic）
     */
    public void recordSecurityBlocked(String category, int statusCode) {
        securityBlocked.increment();
        Object registry = getActiveRegistry();
        if (registry == null) {
            return;
        }
        try {
            MicrometerBridge.incrementCounter(registry, METRIC_SECURITY_BLOCKED,
                    "category", sanitizeTag(category, "other"),
                    "status", String.valueOf(statusCode));
        } catch (Throwable ex) {
            log.debug("记录安全拦截指标失败（已旁路隔离）: {}", ex.getMessage());
        }
    }

    /**
     * 记录集中鉴权/WS 短票据/Same-Token 拒绝事件
     */
    public void recordAuthRejected(String reason, int statusCode) {
        authRejected.increment();
        Object registry = getActiveRegistry();
        if (registry == null) {
            return;
        }
        try {
            MicrometerBridge.incrementCounter(registry, METRIC_AUTH_REJECTED,
                    "reason", sanitizeTag(reason, "unauthorized"),
                    "status", String.valueOf(statusCode));
        } catch (Throwable ex) {
            log.debug("记录鉴权拒绝指标失败（已旁路隔离）: {}", ex.getMessage());
        }
    }

    /**
     * 记录 API 签名验签或防重放拦截事件
     */
    public void recordSignRejected(String reason, int statusCode) {
        signRejected.increment();
        Object registry = getActiveRegistry();
        if (registry == null) {
            return;
        }
        try {
            MicrometerBridge.incrementCounter(registry, METRIC_SIGN_REJECTED,
                    "reason", sanitizeTag(reason, "invalid_sign"),
                    "status", String.valueOf(statusCode));
        } catch (Throwable ex) {
            log.debug("记录签名拦截指标失败（已旁路隔离）: {}", ex.getMessage());
        }
    }

    /**
     * 记录边缘混合加解密失败事件
     */
    public void recordCryptoFailed(String phase, int statusCode) {
        cryptoFailed.increment();
        Object registry = getActiveRegistry();
        if (registry == null) {
            return;
        }
        try {
            MicrometerBridge.incrementCounter(registry, METRIC_CRYPTO_FAILED,
                    "phase", sanitizeTag(phase, "decrypt"),
                    "status", String.valueOf(statusCode));
        } catch (Throwable ex) {
            log.debug("记录加解密失败指标失败（已旁路隔离）: {}", ex.getMessage());
        }
    }

    /**
     * 记录网关限流触发事件（HTTP 429 或空键 403）
     */
    public void recordRateLimited(int statusCode) {
        rateLimited.increment();
        Object registry = getActiveRegistry();
        if (registry == null) {
            return;
        }
        try {
            MicrometerBridge.incrementCounter(registry, METRIC_RATE_LIMITED,
                    "status", String.valueOf(statusCode));
        } catch (Throwable ex) {
            log.debug("记录限流指标失败（已旁路隔离）: {}", ex.getMessage());
        }
    }

    /**
     * 记录动态路由刷新结果（nacos / main）
     */
    public void recordRouteRefresh(String source, boolean success) {
        if (success) {
            routeRefreshSuccess.increment();
        } else {
            routeRefreshFailed.increment();
        }
        Object registry = getActiveRegistry();
        if (registry == null) {
            return;
        }
        try {
            MicrometerBridge.incrementCounter(registry, METRIC_ROUTE_REFRESH,
                    "source", sanitizeTag(source, "nacos"),
                    "result", success ? "success" : "failed");
        } catch (Throwable ex) {
            log.debug("记录动态路由刷新指标失败（已旁路隔离）: {}", ex.getMessage());
        }
    }

    /**
     * 记录全局异常转译事件
     */
    public void recordExceptionTranslated(String category, int statusCode) {
        exceptionTranslated.increment();
        Object registry = getActiveRegistry();
        if (registry == null) {
            return;
        }
        try {
            MicrometerBridge.incrementCounter(registry, METRIC_EXCEPTION_TRANSLATED,
                    "category", sanitizeTag(category, "unknown"),
                    "status", String.valueOf(statusCode));
        } catch (Throwable ex) {
            log.debug("记录异常转译指标失败（已旁路隔离）: {}", ex.getMessage());
        }
    }

    /**
     * 导出无锁只读治理计数快照（供 {@code /actuator/atengGateway} 全景端点展示）
     */
    public Map<String, Long> snapshotCounters() {
        Map<String, Long> map = new LinkedHashMap<>(12);
        map.put("totalRequests", totalRequests.sum());
        map.put("slowRequests", slowRequests.sum());
        map.put("clientErrorResponses", clientErrorResponses.sum());
        map.put("serverErrorResponses", serverErrorResponses.sum());
        map.put("securityBlocked", securityBlocked.sum());
        map.put("authRejected", authRejected.sum());
        map.put("signRejected", signRejected.sum());
        map.put("cryptoFailed", cryptoFailed.sum());
        map.put("rateLimited", rateLimited.sum());
        map.put("routeRefreshSuccess", routeRefreshSuccess.sum());
        map.put("routeRefreshFailed", routeRefreshFailed.sum());
        map.put("exceptionTranslated", exceptionTranslated.sum());
        return Collections.unmodifiableMap(map);
    }

    @Nullable
    private Object getActiveRegistry() {
        if (!MICROMETER_PRESENT || !isMetricsEnabled()) {
            return null;
        }
        return registryRef.get();
    }

    private static String resolveOutcome(int statusCode) {
        if (statusCode >= 200 && statusCode < 300) {
            return "SUCCESS";
        }
        if (statusCode >= 300 && statusCode < 400) {
            return "REDIRECTION";
        }
        if (statusCode >= 400 && statusCode < 500) {
            return "CLIENT_ERROR";
        }
        if (statusCode >= 500) {
            return "SERVER_ERROR";
        }
        return "OTHER";
    }

    private static String resolveStatusClass(int statusCode) {
        int series = statusCode / 100;
        if (series >= 1 && series <= 5) {
            return series + "xx";
        }
        return "other";
    }

    private static String sanitizeTag(@Nullable String raw, String fallback) {
        if (!StringUtils.hasText(raw)) {
            return fallback;
        }
        String trimmed = raw.trim();
        if (trimmed.length() > MAX_TAG_LENGTH) {
            trimmed = trimmed.substring(0, MAX_TAG_LENGTH);
        }
        return trimmed;
    }

    /**
     * 静态内部类物理隔离 Micrometer 类型引用，缺失 Micrometer 依赖时绝不触发类加载
     */
    private static final class MicrometerBridge {

        static boolean isMeterRegistry(Object candidate) {
            return candidate instanceof io.micrometer.core.instrument.MeterRegistry;
        }

        static void incrementCounter(Object registryObj, String name, String... tags) {
            io.micrometer.core.instrument.MeterRegistry registry =
                    (io.micrometer.core.instrument.MeterRegistry) registryObj;
            io.micrometer.core.instrument.Counter.builder(name)
                    .tags(tags)
                    .register(registry)
                    .increment();
        }

        static void recordTimer(Object registryObj, String name, long durationMs, String... tags) {
            io.micrometer.core.instrument.MeterRegistry registry =
                    (io.micrometer.core.instrument.MeterRegistry) registryObj;
            io.micrometer.core.instrument.Timer.builder(name)
                    .tags(tags)
                    .register(registry)
                    .record(durationMs, TimeUnit.MILLISECONDS);
        }
    }
}
