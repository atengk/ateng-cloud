package io.github.atengk.cloud.gateway.properties;

import java.time.Duration;

/**
 * 网关 Netty 下游 HTTP 客户端连接池保活与驱逐基线配置属性
 *
 * <p>默认注入与生产反代/微服务 Keep-Alive 对齐的空闲驱逐与生命周期上限，从源头显著降低
 * {@code PrematureCloseException} 与半开连接异常；所有参数以最低优先级写入环境，用户显式配置
 * {@code spring.cloud.gateway.httpclient.pool.*} 始终优先生效。</p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class AtengGatewayHttpClientPoolProperties {

    /**
     * 连接在池中允许保持空闲的最大时长（默认 20s，低于常规服务端 60s Keep-Alive 以主动驱逐防半开）
     */
    private Duration maxIdleTime = Duration.ofSeconds(20);

    /**
     * 连接最大总存活时长（默认 60s，促进长连接在滚动发布场景下平滑轮换）
     */
    private Duration maxLifeTime = Duration.ofSeconds(60);

    /**
     * 后台定时扫描驱逐过期/空闲连接的周期（默认 10s）
     */
    private Duration evictionInterval = Duration.ofSeconds(10);

    /**
     * 从连接池获取可用连接的最大等待超时（默认 5s，防止池满时无限悬挂）
     */
    private Duration acquireTimeout = Duration.ofSeconds(5);

    public Duration getMaxIdleTime() {
        return maxIdleTime;
    }

    public void setMaxIdleTime(Duration maxIdleTime) {
        this.maxIdleTime = maxIdleTime;
    }

    public Duration getMaxLifeTime() {
        return maxLifeTime;
    }

    public void setMaxLifeTime(Duration maxLifeTime) {
        this.maxLifeTime = maxLifeTime;
    }

    public Duration getEvictionInterval() {
        return evictionInterval;
    }

    public void setEvictionInterval(Duration evictionInterval) {
        this.evictionInterval = evictionInterval;
    }

    public Duration getAcquireTimeout() {
        return acquireTimeout;
    }

    public void setAcquireTimeout(Duration acquireTimeout) {
        this.acquireTimeout = acquireTimeout;
    }
}
