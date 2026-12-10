package io.github.atengk.cloud.gateway.autoconfigure;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.env.EnvironmentPostProcessor;
import org.springframework.core.Ordered;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.core.env.MapPropertySource;
import org.springframework.util.StringUtils;
import org.springframework.util.unit.DataSize;

import java.util.HashMap;
import java.util.Map;

/**
 * 网关客户端负载均衡与高可用基线环境后置处理器
 *
 * <p>核心治理语义：
 * 为响应式网关注入默认 Spring Cloud LoadBalancer 缓存时效基线属性：
 * 预设 {@code spring.cloud.loadbalancer.cache.ttl=3s}（从原生 35 秒收敛至 3 秒，消除停机摘流盲区）；
 * 若用户在 {@code ateng.cloud.gateway.traffic.cache-ttl} 中配置了自定义时效，自动对齐转换；
 * 挂载至最低优先级，确保用户在 {@code application.yml} 中的显式配置具有最高优先级并平滑生效。</p>
 *
 * @author Ateng
 * @since 2026-10-29
 */
public class AtengGatewayEnvironmentPostProcessor implements EnvironmentPostProcessor, Ordered {

    public static final String PROPERTY_SOURCE_NAME = "atengGatewayDefaultProperties";
    public static final String DEFAULT_CACHE_TTL = "3s";
    public static final String DEFAULT_RESPONSE_TIMEOUT = "10s";
    public static final String DEFAULT_WS_MAX_FRAME_PAYLOAD_LENGTH = "512KB";
    public static final String DEFAULT_WS_PROXY_PING = "true";

    @Override
    public void postProcessEnvironment(ConfigurableEnvironment environment, SpringApplication application) {
        String cacheTtl = environment.getProperty("ateng.cloud.gateway.traffic.cache-ttl");
        if (!StringUtils.hasText(cacheTtl)) {
            cacheTtl = DEFAULT_CACHE_TTL;
        }

        Map<String, Object> defaults = new HashMap<>();
        defaults.put("spring.cloud.loadbalancer.cache.ttl", cacheTtl);

        String gatewayZone = environment.getProperty("ateng.cloud.gateway.traffic.zone");
        if (StringUtils.hasText(gatewayZone)) {
            defaults.put("spring.cloud.loadbalancer.zone", gatewayZone.trim());
        }

        // 将网关响应超时基线与 WebSocket 帧容量/心跳配置对齐至 Spring Cloud Gateway 原生参数
        boolean gatewayEnabled = environment.getProperty("ateng.cloud.gateway.enabled", Boolean.class, Boolean.TRUE);
        if (gatewayEnabled) {
            String responseTimeout = environment.getProperty("ateng.cloud.gateway.response-timeout");
            if (!StringUtils.hasText(responseTimeout)) {
                responseTimeout = DEFAULT_RESPONSE_TIMEOUT;
            }
            defaults.put("spring.cloud.gateway.httpclient.response-timeout", responseTimeout.trim());

            String maxFramePayloadRaw = environment.getProperty("ateng.cloud.gateway.websocket.max-frame-payload-length");
            if (!StringUtils.hasText(maxFramePayloadRaw)) {
                maxFramePayloadRaw = DEFAULT_WS_MAX_FRAME_PAYLOAD_LENGTH;
            }
            int maxFrameBytes = resolveMaxFramePayloadBytes(DataSize.parse(maxFramePayloadRaw.trim()), maxFramePayloadRaw);
            defaults.put("spring.cloud.gateway.httpclient.websocket.max-frame-payload-length",
                    String.valueOf(maxFrameBytes));

            String proxyPingRaw = environment.getProperty("ateng.cloud.gateway.websocket.proxy-ping");
            defaults.put("spring.cloud.gateway.httpclient.websocket.proxy-ping",
                    StringUtils.hasText(proxyPingRaw) ? proxyPingRaw.trim() : DEFAULT_WS_PROXY_PING);
        }

        // 网关客户端子上下文由 GrayLoadBalancerClientConfiguration 复合责任链接管，解耦 Nacos 默认独立提供者
        defaults.put("ateng.cloud.nacos.loadbalancer.client-supplier-enabled", "false");

        // 挂载至最低优先级，确保用户的 application.yml 与显式配置绝对优先生效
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
    static int resolveMaxFramePayloadBytes(DataSize maxFramePayloadLength, String rawValue) {
        long bytes = maxFramePayloadLength != null ? maxFramePayloadLength.toBytes() : -1L;
        if (bytes <= 0 || bytes > Integer.MAX_VALUE) {
            throw new IllegalArgumentException(
                    "ateng.cloud.gateway.websocket.max-frame-payload-length 必须为正数且不超过 Integer.MAX_VALUE 字节: "
                            + (rawValue != null ? rawValue : bytes));
        }
        return (int) bytes;
    }

    @Override
    public int getOrder() {
        return Ordered.LOWEST_PRECEDENCE;
    }
}
