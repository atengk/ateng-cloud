package io.github.atengk.cloud.feign.properties;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.NestedConfigurationProperty;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Feign 客户端核心治理与通信配置属性
 *
 * @author Ateng
 * @since 2026-10-28
 */
@ConfigurationProperties(prefix = "ateng.cloud.feign")
public class AtengFeignProperties {

    /**
     * 是否开启 ateng-cloud-feign 核心治理特性，默认 true
     */
    private boolean enabled = true;

    /**
     * Apache HttpClient 5 高并发连接池传输层配置
     */
    @NestedConfigurationProperty
    private AtengFeignHttpClientProperties httpclient = new AtengFeignHttpClientProperties();

    /**
     * 双模自适应契约解包引擎配置
     */
    @NestedConfigurationProperty
    private AtengFeignAdaptiveUnwrapProperties adaptiveUnwrap = new AtengFeignAdaptiveUnwrapProperties();

    /**
     * 全链路四维上下文透传与零信任防穿透配置
     */
    @NestedConfigurationProperty
    private AtengFeignContextProperties context = new AtengFeignContextProperties();

    /**
     * 防雪崩弹性重试纪律配置
     */
    @NestedConfigurationProperty
    private AtengFeignRetryProperties retry = new AtengFeignRetryProperties();

    /**
     * 客户端启动期饥饿预热配置
     */
    @NestedConfigurationProperty
    private AtengFeignPreheatProperties preheat = new AtengFeignPreheatProperties();

    /**
     * 响应载荷硬防爆与内存安全配置
     */
    @NestedConfigurationProperty
    private AtengFeignPayloadProperties payload = new AtengFeignPayloadProperties();

    /**
     * GZIP 传输压缩配置
     */
    @NestedConfigurationProperty
    private AtengFeignCompressionProperties compression = new AtengFeignCompressionProperties();

    /**
     * 安全日志脱敏与响应体防爆截断配置
     */
    @NestedConfigurationProperty
    private AtengFeignLoggingProperties logging = new AtengFeignLoggingProperties();

    /**
     * 参数编码与契约格式化配置
     */
    @NestedConfigurationProperty
    private AtengFeignCodecProperties codec = new AtengFeignCodecProperties();

    /**
     * 单 Client 独立隔离配置映射，Key 为 Feign 客户端的 contextId 或 name
     */
    private Map<String, AtengFeignClientProperties> clients = new LinkedHashMap<>();

    /**
     * 全局 Feign 请求响应日志打印级别，生产默认 BASIC
     */
    private feign.Logger.Level loggerLevel = feign.Logger.Level.BASIC;

    /**
     * 全局慢调用告警阈值（强类型 Duration，默认 2s；设为 0 或负数时关闭全局慢调用告警）
     */
    private Duration slowCallThreshold = Duration.ofSeconds(2);

    /**
     * 是否开启网络层异常（RetryableException）与未转译 FeignException 的自动因果转译，默认 false（保持原生 RetryableException 兼容熔断统计）
     */
    private boolean translateNetworkExceptions = false;

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public AtengFeignHttpClientProperties getHttpclient() {
        return httpclient;
    }

    public void setHttpclient(AtengFeignHttpClientProperties httpclient) {
        this.httpclient = httpclient;
    }

    public AtengFeignAdaptiveUnwrapProperties getAdaptiveUnwrap() {
        return adaptiveUnwrap;
    }

    public void setAdaptiveUnwrap(AtengFeignAdaptiveUnwrapProperties adaptiveUnwrap) {
        this.adaptiveUnwrap = adaptiveUnwrap;
    }

    public AtengFeignContextProperties getContext() {
        return context;
    }

    public void setContext(AtengFeignContextProperties context) {
        this.context = context;
    }

    public AtengFeignRetryProperties getRetry() {
        return retry;
    }

    public void setRetry(AtengFeignRetryProperties retry) {
        this.retry = retry;
    }

    public AtengFeignPreheatProperties getPreheat() {
        return preheat;
    }

    public void setPreheat(AtengFeignPreheatProperties preheat) {
        this.preheat = preheat;
    }

    public AtengFeignPayloadProperties getPayload() {
        return payload;
    }

    public void setPayload(AtengFeignPayloadProperties payload) {
        this.payload = payload;
    }

    public AtengFeignCompressionProperties getCompression() {
        return compression;
    }

    public void setCompression(AtengFeignCompressionProperties compression) {
        this.compression = compression;
    }

    /**
     * 获取安全日志脱敏与体截断配置
     *
     * @return 日志配置属性
     */
    public AtengFeignLoggingProperties getLogging() {
        return logging;
    }

    /**
     * 设置安全日志脱敏与体截断配置
     *
     * @param logging 日志配置属性
     */
    public void setLogging(AtengFeignLoggingProperties logging) {
        this.logging = logging;
    }

    /**
     * 获取参数编码与契约格式化配置
     *
     * @return 编解码配置属性
     */
    public AtengFeignCodecProperties getCodec() {
        return codec;
    }

    /**
     * 设置参数编码与契约格式化配置
     *
     * @param codec 编解码配置属性
     */
    public void setCodec(AtengFeignCodecProperties codec) {
        this.codec = codec;
    }

    public Map<String, AtengFeignClientProperties> getClients() {
        return clients;
    }

    public void setClients(Map<String, AtengFeignClientProperties> clients) {
        this.clients = clients;
    }

    public feign.Logger.Level getLoggerLevel() {
        return loggerLevel;
    }

    public void setLoggerLevel(feign.Logger.Level loggerLevel) {
        this.loggerLevel = loggerLevel;
    }

    /**
     * 获取全局慢调用告警阈值
     *
     * @return 慢调用告警阈值（为 null、0 或负数时表示关闭）
     */
    public Duration getSlowCallThreshold() {
        return slowCallThreshold;
    }

    /**
     * 设置全局慢调用告警阈值
     *
     * @param slowCallThreshold 慢调用告警阈值
     */
    public void setSlowCallThreshold(Duration slowCallThreshold) {
        this.slowCallThreshold = slowCallThreshold;
    }

    /**
     * 判断是否开启网络层与未转译 Feign 异常的因果转译
     *
     * @return true 表示自动转译为携带原始 cause 的 BusinessException
     */
    public boolean isTranslateNetworkExceptions() {
        return translateNetworkExceptions;
    }

    /**
     * 设置是否开启网络层与未转译 Feign 异常的因果转译
     *
     * @param translateNetworkExceptions 是否开启异常因果转译
     */
    public void setTranslateNetworkExceptions(boolean translateNetworkExceptions) {
        this.translateNetworkExceptions = translateNetworkExceptions;
    }
}
