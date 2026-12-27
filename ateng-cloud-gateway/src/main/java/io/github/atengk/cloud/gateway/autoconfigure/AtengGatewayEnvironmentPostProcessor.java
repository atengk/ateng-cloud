package io.github.atengk.cloud.gateway.autoconfigure;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.convert.DurationStyle;
import org.springframework.boot.env.EnvironmentPostProcessor;
import org.springframework.core.Ordered;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.core.env.MapPropertySource;
import org.springframework.util.StringUtils;
import org.springframework.util.unit.DataSize;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

/**
 * 网关客户端负载均衡、Netty 连接池保活、载荷防爆与优雅停机基线环境后置处理器
 *
 * <p>核心治理语义：
 * <ol>
 *     <li>当 {@code ateng.cloud.gateway.enabled=false} 时彻底短路退让，绝不篡改 Nacos 或全局 LoadBalancer 属性；</li>
 *     <li>预设 {@code spring.cloud.loadbalancer.cache.ttl=3s}、{@code spring.codec.max-in-memory-size=2MB}、
 *     Netty 连接池空闲驱逐（{@code max-idle-time=20s} / {@code max-life-time=60s} / {@code eviction-interval=10s} / {@code acquire-timeout=5000ms}）、
 *     {@code server.shutdown=graceful} 及 WebSocket 单帧上限基线；</li>
 *     <li>以最低优先级挂载 {@link MapPropertySource}，确保应用 {@code application.yml} 显式配置始终优先。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-29
 */
public class AtengGatewayEnvironmentPostProcessor implements EnvironmentPostProcessor, Ordered {

    public static final String PROPERTY_SOURCE_NAME = "atengGatewayDefaultProperties";
    public static final String DEFAULT_CACHE_TTL = "3s";
    public static final String DEFAULT_MAX_IN_MEMORY_SIZE = "2MB";
    public static final String DEFAULT_CONNECT_TIMEOUT = "3s";
    public static final String DEFAULT_RESPONSE_TIMEOUT = "10s";
    public static final String DEFAULT_POOL_MAX_IDLE_TIME = "20s";
    public static final String DEFAULT_POOL_MAX_LIFE_TIME = "60s";
    public static final String DEFAULT_POOL_EVICTION_INTERVAL = "10s";
    public static final String DEFAULT_POOL_ACQUIRE_TIMEOUT = "5s";
    public static final String DEFAULT_SHUTDOWN_TIMEOUT = "30s";
    public static final String DEFAULT_WS_MAX_FRAME_PAYLOAD_LENGTH = "512KB";
    public static final String DEFAULT_WS_PROXY_PING = "true";

    @Override
    public void postProcessEnvironment(ConfigurableEnvironment environment, SpringApplication application) {
        if (environment == null) {
            return;
        }

        // 1. 网关总开关关闭时完全退让，严禁误伤 Nacos / LoadBalancer / 全局 WebFlux 基线
        boolean gatewayEnabled = environment.getProperty("ateng.cloud.gateway.enabled", Boolean.class, Boolean.TRUE);
        if (!gatewayEnabled) {
            return;
        }

        Map<String, Object> defaults = new HashMap<>(16);

        // 2. LoadBalancer 3s 缓存时效与可用区亲和对齐
        String cacheTtlRaw = firstNonBlank(environment.getProperty("ateng.cloud.gateway.traffic.cache-ttl"), DEFAULT_CACHE_TTL);
        Duration cacheTtl = parsePositiveDuration(cacheTtlRaw, "ateng.cloud.gateway.traffic.cache-ttl");
        defaults.put("spring.cloud.loadbalancer.cache.ttl", formatDuration(cacheTtl));

        String gatewayZone = environment.getProperty("ateng.cloud.gateway.traffic.zone");
        if (StringUtils.hasText(gatewayZone)) {
            defaults.put("spring.cloud.loadbalancer.zone", gatewayZone.trim());
        }

        // 3. Netty 2MB 堆外载荷硬防爆护栏对齐 spring.codec.max-in-memory-size
        String maxInMemoryRaw = firstNonBlank(environment.getProperty("ateng.cloud.gateway.max-in-memory-size"), DEFAULT_MAX_IN_MEMORY_SIZE);
        resolvePositiveIntBytes(DataSize.parse(maxInMemoryRaw), maxInMemoryRaw, "ateng.cloud.gateway.max-in-memory-size");
        defaults.put("spring.codec.max-in-memory-size", maxInMemoryRaw);

        // 4. 下游 Netty HttpClient 连接超时、响应超时与连接池空闲驱逐基线（治理 PrematureCloseException）
        String connectTimeoutRaw = firstNonBlank(environment.getProperty("ateng.cloud.gateway.connect-timeout"), DEFAULT_CONNECT_TIMEOUT);
        Duration connectTimeout = parsePositiveDuration(connectTimeoutRaw, "ateng.cloud.gateway.connect-timeout");
        defaults.put("spring.cloud.gateway.httpclient.connect-timeout",
                String.valueOf(resolvePositiveIntMillis(connectTimeout, connectTimeoutRaw, "ateng.cloud.gateway.connect-timeout")));

        String responseTimeoutRaw = firstNonBlank(environment.getProperty("ateng.cloud.gateway.response-timeout"), DEFAULT_RESPONSE_TIMEOUT);
        parseNonNegativeDuration(responseTimeoutRaw, "ateng.cloud.gateway.response-timeout");
        defaults.put("spring.cloud.gateway.httpclient.response-timeout", responseTimeoutRaw);

        String maxIdleRaw = firstNonBlank(environment.getProperty("ateng.cloud.gateway.http-client-pool.max-idle-time"), DEFAULT_POOL_MAX_IDLE_TIME);
        parsePositiveDuration(maxIdleRaw, "ateng.cloud.gateway.http-client-pool.max-idle-time");
        defaults.put("spring.cloud.gateway.httpclient.pool.max-idle-time", maxIdleRaw);

        String maxLifeRaw = firstNonBlank(environment.getProperty("ateng.cloud.gateway.http-client-pool.max-life-time"), DEFAULT_POOL_MAX_LIFE_TIME);
        parsePositiveDuration(maxLifeRaw, "ateng.cloud.gateway.http-client-pool.max-life-time");
        defaults.put("spring.cloud.gateway.httpclient.pool.max-life-time", maxLifeRaw);

        String evictionRaw = firstNonBlank(environment.getProperty("ateng.cloud.gateway.http-client-pool.eviction-interval"), DEFAULT_POOL_EVICTION_INTERVAL);
        parsePositiveDuration(evictionRaw, "ateng.cloud.gateway.http-client-pool.eviction-interval");
        defaults.put("spring.cloud.gateway.httpclient.pool.eviction-interval", evictionRaw);

        String acquireRaw = firstNonBlank(environment.getProperty("ateng.cloud.gateway.http-client-pool.acquire-timeout"), DEFAULT_POOL_ACQUIRE_TIMEOUT);
        Duration acquireTimeout = parsePositiveDuration(acquireRaw, "ateng.cloud.gateway.http-client-pool.acquire-timeout");
        defaults.put("spring.cloud.gateway.httpclient.pool.acquire-timeout", String.valueOf(acquireTimeout.toMillis()));

        // 5. WebSocket 单帧容量与代理心跳配置对齐
        String maxFramePayloadRaw = firstNonBlank(
                environment.getProperty("ateng.cloud.gateway.websocket.max-frame-payload-length"),
                DEFAULT_WS_MAX_FRAME_PAYLOAD_LENGTH);
        int maxFrameBytes = resolveMaxFramePayloadBytes(DataSize.parse(maxFramePayloadRaw), maxFramePayloadRaw);
        defaults.put("spring.cloud.gateway.httpclient.websocket.max-frame-payload-length", String.valueOf(maxFrameBytes));

        String proxyPingRaw = environment.getProperty("ateng.cloud.gateway.websocket.proxy-ping");
        defaults.put("spring.cloud.gateway.httpclient.websocket.proxy-ping",
                StringUtils.hasText(proxyPingRaw) ? proxyPingRaw.trim() : DEFAULT_WS_PROXY_PING);

        // 6. 优雅停机无损排空基线（最低优先级，应用可按需覆写）
        boolean gracefulShutdown = environment.getProperty("ateng.cloud.gateway.graceful-shutdown-enabled", Boolean.class, Boolean.TRUE);
        if (gracefulShutdown) {
            defaults.put("server.shutdown", "graceful");
            String shutdownTimeoutRaw = firstNonBlank(
                    environment.getProperty("ateng.cloud.gateway.shutdown-timeout"),
                    DEFAULT_SHUTDOWN_TIMEOUT);
            parsePositiveDuration(shutdownTimeoutRaw, "ateng.cloud.gateway.shutdown-timeout");
            defaults.put("spring.lifecycle.timeout-per-shutdown-phase", shutdownTimeoutRaw);
        }

        // 7. 网关客户端子上下文由 GrayLoadBalancerClientConfiguration 复合责任链接管，解耦 Nacos 默认独立提供者
        defaults.put("ateng.cloud.nacos.loadbalancer.client-supplier-enabled", "false");

        // 8. 挂载至最低优先级，确保应用 application.yml 与显式配置绝对优先生效
        MapPropertySource defaultPropertySource = new MapPropertySource(PROPERTY_SOURCE_NAME, defaults);
        if (environment.getPropertySources().contains(PROPERTY_SOURCE_NAME)) {
            environment.getPropertySources().replace(PROPERTY_SOURCE_NAME, defaultPropertySource);
        } else {
            environment.getPropertySources().addLast(defaultPropertySource);
        }
    }

    /**
     * 校验并转换 WebSocket 单帧最大允许字节数（正整数且不超过 Integer.MAX_VALUE）
     */
    public static int resolveMaxFramePayloadBytes(DataSize maxFramePayloadLength, String rawValue) {
        return resolvePositiveIntBytes(maxFramePayloadLength, rawValue, "ateng.cloud.gateway.websocket.max-frame-payload-length");
    }

    /**
     * 校验并转换正整数容量的字节数（1 ~ Integer.MAX_VALUE）
     */
    public static int resolvePositiveIntBytes(DataSize size, String rawValue, String propertyName) {
        long bytes = size != null ? size.toBytes() : -1L;
        if (bytes <= 0L || bytes > Integer.MAX_VALUE) {
            throw new IllegalArgumentException(
                    propertyName + " 必须为正数且不超过 Integer.MAX_VALUE 字节: " + (rawValue != null ? rawValue : bytes));
        }
        return (int) bytes;
    }

    /**
     * 校验并转换正整数毫秒超时（1 ~ Integer.MAX_VALUE）
     */
    public static int resolvePositiveIntMillis(Duration duration, String rawValue, String propertyName) {
        long millis = duration != null ? duration.toMillis() : -1L;
        if (millis <= 0L || millis > Integer.MAX_VALUE) {
            throw new IllegalArgumentException(
                    propertyName + " 必须为正数且不超过 Integer.MAX_VALUE 毫秒: " + (rawValue != null ? rawValue : millis));
        }
        return (int) millis;
    }

    private static Duration parsePositiveDuration(String raw, String propertyName) {
        Duration duration = DurationStyle.detectAndParse(raw);
        if (duration.isZero() || duration.isNegative()) {
            throw new IllegalArgumentException(propertyName + " 必须为正数时长: " + raw);
        }
        return duration;
    }

    private static Duration parseNonNegativeDuration(String raw, String propertyName) {
        Duration duration = DurationStyle.detectAndParse(raw);
        if (duration.isNegative()) {
            throw new IllegalArgumentException(propertyName + " 不能为负数时长: " + raw);
        }
        return duration;
    }

    private static String formatDuration(Duration duration) {
        long millis = duration.toMillis();
        if (millis % 1000L == 0L) {
            return (millis / 1000L) + "s";
        }
        return millis + "ms";
    }

    private static String firstNonBlank(String candidate, String fallback) {
        return StringUtils.hasText(candidate) ? candidate.trim() : fallback;
    }

    @Override
    public int getOrder() {
        return Ordered.LOWEST_PRECEDENCE;
    }
}
