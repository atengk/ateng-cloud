package io.github.atengk.cloud.feign.properties;

import org.apache.hc.core5.pool.PoolConcurrencyPolicy;
import org.apache.hc.core5.pool.PoolReusePolicy;

import java.time.Duration;

/**
 * Apache HttpClient 5 高并发连接池传输配置属性
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class AtengFeignHttpClientProperties {

    /**
     * 是否启用 HC5 连接池传输底座，默认 true
     */
    private boolean enabled = true;

    /**
     * 全局最大连接数上限，默认 200。
     * <p>
     * 在 {@link PoolConcurrencyPolicy#STRICT} 模式下由 {@code StrictConnPool} 强制生效；
     * 在默认的 {@link PoolConcurrencyPolicy#LAX} 无全局锁模式下，HC5 {@code LaxConnPool} 按路由执行
     * {@link #maxConnectionsPerRoute} 并发限流，{@code getMaxTotal()} 返回 {@code 0}。
     * </p>
     */
    private int maxConnections = 200;

    /**
     * 每个路由（目标微服务）的最大并发连接数上限，默认 50
     */
    private int maxConnectionsPerRoute = 50;

    /**
     * 连接最大存活时间（TTL），默认 900 秒
     */
    private Duration timeToLive = Duration.ofSeconds(900);

    /**
     * 网络连接握手超时时间，默认 2000 毫秒
     */
    private Duration connectionTimeout = Duration.ofMillis(2000);

    /**
     * 从连接池获取连接等待超时时间，默认 3000 毫秒
     */
    private Duration connectionRequestTimeout = Duration.ofMillis(3000);

    /**
     * 数据套接字读取超时时间，默认 5000 毫秒
     */
    private Duration socketTimeout = Duration.ofMillis(5000);

    /**
     * 连接池空闲物理连接最大存活时限，超过该时间未被使用的连接将被后台线程主动驱逐，默认 60 秒
     */
    private Duration maxIdleTime = Duration.ofSeconds(60);

    /**
     * 后台线程主动扫描并驱逐空闲与失效连接的时间间隔，默认 60 秒。
     * <p>
     * 注意：在 Apache HttpClient 5 驱动中，空闲驱逐调度周期由 {@link #maxIdleTime} 统一驱动；
     * 若未显式配置 {@link #maxIdleTime} 时，将回退读取该属性作为驱逐时限，保障配置弹性。
     */
    private Duration evictIdleConnectionsInterval = Duration.ofSeconds(60);

    /**
     * 是否在后台主动定时驱逐超过总存活时限（TTL）的失效物理连接，默认 true
     */
    private boolean evictExpiredConnections = true;

    /**
     * 是否禁用 Apache HttpClient 5 内置自动重试策略（DefaultHttpRequestRetryStrategy），默认 true。
     * <p>
     * 严防 HC5 在 429/503 或连接抖动时绕过 {@code AtengFeignRetryer} 对非幂等写请求静默发起二次重试，
     * 同时杜绝 HC5 与 Feign 形成嵌套双层重试放大。
     * </p>
     */
    private boolean disableAutomaticRetries = true;

    /**
     * 连接池并发控制策略，默认 {@link PoolConcurrencyPolicy#LAX}（消除高并发场景全局锁竞争）
     */
    private PoolConcurrencyPolicy poolConcurrencyPolicy = PoolConcurrencyPolicy.LAX;

    /**
     * 连接池复用策略，默认 {@link PoolReusePolicy#LIFO}（热连接集中复用，冷连接自然超时驱逐）
     */
    private PoolReusePolicy poolReusePolicy = PoolReusePolicy.LIFO;

    /**
     * 是否自动跟随 HTTP 3xx 重定向，默认 false（防范跨服务 301/302 重定向泄露 Same-Token/Authorization 凭据）
     */
    private boolean followRedirects = false;

    /**
     * 对端未返回 Keep-Alive 响应头时的默认连接保活上限，默认 60 秒（防范对端无限保活导致半开连接）
     */
    private Duration defaultKeepAlive = Duration.ofSeconds(60);

    /**
     * 是否禁用 HTTPS 证书链与主机名校验（仅限内网受控自签测试环境按需开启），默认 false
     */
    private boolean disableSslValidation = false;

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public int getMaxConnections() {
        return maxConnections;
    }

    public void setMaxConnections(int maxConnections) {
        this.maxConnections = maxConnections;
    }

    public int getMaxConnectionsPerRoute() {
        return maxConnectionsPerRoute;
    }

    public void setMaxConnectionsPerRoute(int maxConnectionsPerRoute) {
        this.maxConnectionsPerRoute = maxConnectionsPerRoute;
    }

    public Duration getTimeToLive() {
        return timeToLive;
    }

    public void setTimeToLive(Duration timeToLive) {
        this.timeToLive = timeToLive;
    }

    public Duration getConnectionTimeout() {
        return connectionTimeout;
    }

    public void setConnectionTimeout(Duration connectionTimeout) {
        this.connectionTimeout = connectionTimeout;
    }

    public Duration getConnectionRequestTimeout() {
        return connectionRequestTimeout;
    }

    public void setConnectionRequestTimeout(Duration connectionRequestTimeout) {
        this.connectionRequestTimeout = connectionRequestTimeout;
    }

    public Duration getSocketTimeout() {
        return socketTimeout;
    }

    public void setSocketTimeout(Duration socketTimeout) {
        this.socketTimeout = socketTimeout;
    }

    public Duration getMaxIdleTime() {
        return maxIdleTime;
    }

    public void setMaxIdleTime(Duration maxIdleTime) {
        this.maxIdleTime = maxIdleTime;
    }

    public Duration getEvictIdleConnectionsInterval() {
        return evictIdleConnectionsInterval;
    }

    public void setEvictIdleConnectionsInterval(Duration evictIdleConnectionsInterval) {
        this.evictIdleConnectionsInterval = evictIdleConnectionsInterval;
    }

    public boolean isEvictExpiredConnections() {
        return evictExpiredConnections;
    }

    public void setEvictExpiredConnections(boolean evictExpiredConnections) {
        this.evictExpiredConnections = evictExpiredConnections;
    }

    /**
     * 是否禁用 HC5 内置自动重试策略
     *
     * @return true 表示禁用 HC5 隐式自动重试
     */
    public boolean isDisableAutomaticRetries() {
        return disableAutomaticRetries;
    }

    /**
     * 设置是否禁用 HC5 内置自动重试策略
     *
     * @param disableAutomaticRetries 是否禁用
     */
    public void setDisableAutomaticRetries(boolean disableAutomaticRetries) {
        this.disableAutomaticRetries = disableAutomaticRetries;
    }

    /**
     * 获取 HC5 连接池并发策略
     *
     * @return 并发策略（默认 LAX）
     */
    public PoolConcurrencyPolicy getPoolConcurrencyPolicy() {
        return poolConcurrencyPolicy;
    }

    /**
     * 设置 HC5 连接池并发策略
     *
     * @param poolConcurrencyPolicy 并发策略
     */
    public void setPoolConcurrencyPolicy(PoolConcurrencyPolicy poolConcurrencyPolicy) {
        this.poolConcurrencyPolicy = poolConcurrencyPolicy;
    }

    /**
     * 获取 HC5 连接池复用策略
     *
     * @return 复用策略（默认 LIFO）
     */
    public PoolReusePolicy getPoolReusePolicy() {
        return poolReusePolicy;
    }

    /**
     * 设置 HC5 连接池复用策略
     *
     * @param poolReusePolicy 复用策略
     */
    public void setPoolReusePolicy(PoolReusePolicy poolReusePolicy) {
        this.poolReusePolicy = poolReusePolicy;
    }

    /**
     * 是否自动跟随 HTTP 3xx 重定向
     *
     * @return true 跟随，false 禁止（默认 false）
     */
    public boolean isFollowRedirects() {
        return followRedirects;
    }

    /**
     * 设置是否自动跟随 HTTP 3xx 重定向
     *
     * @param followRedirects 是否跟随重定向
     */
    public void setFollowRedirects(boolean followRedirects) {
        this.followRedirects = followRedirects;
    }

    /**
     * 获取无 Keep-Alive 响应头时的兜底连接保活时间
     *
     * @return 默认保活时长（默认 60s）
     */
    public Duration getDefaultKeepAlive() {
        return defaultKeepAlive;
    }

    /**
     * 设置无 Keep-Alive 响应头时的兜底连接保活时间
     *
     * @param defaultKeepAlive 默认保活时长
     */
    public void setDefaultKeepAlive(Duration defaultKeepAlive) {
        this.defaultKeepAlive = defaultKeepAlive;
    }

    /**
     * 是否禁用 SSL 证书校验
     *
     * @return true 禁用，false 开启严格校验（默认 false）
     */
    public boolean isDisableSslValidation() {
        return disableSslValidation;
    }

    /**
     * 设置是否禁用 SSL 证书校验
     *
     * @param disableSslValidation 是否禁用
     */
    public void setDisableSslValidation(boolean disableSslValidation) {
        this.disableSslValidation = disableSslValidation;
    }
}
