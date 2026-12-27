package io.github.atengk.cloud.feign.logger;

import feign.Logger;
import io.github.atengk.cloud.feign.metrics.FeignMetricsManager;
import io.github.atengk.cloud.feign.properties.AtengFeignProperties;
import org.slf4j.LoggerFactory;
import org.springframework.cloud.openfeign.FeignLoggerFactory;
import org.springframework.lang.Nullable;

/**
 * 生产级安全脱敏 Feign 日志工厂
 * <p>
 * 替换 Spring Cloud OpenFeign 默认日志工厂，为每一个 FeignClient 实例
 * 生产挂载机密安全脱敏、日志防爆截断与慢调用告警能力的 {@link AtengFeignLogger}。
 * </p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class AtengFeignLoggerFactory implements FeignLoggerFactory {

    private final AtengFeignProperties properties;
    @Nullable
    private final FeignMetricsManager metricsManager;

    public AtengFeignLoggerFactory() {
        this(null, null);
    }

    public AtengFeignLoggerFactory(AtengFeignProperties properties) {
        this(properties, null);
    }

    public AtengFeignLoggerFactory(AtengFeignProperties properties, @Nullable FeignMetricsManager metricsManager) {
        this.properties = properties;
        this.metricsManager = metricsManager;
    }

    @Override
    public Logger create(Class<?> type) {
        org.slf4j.Logger slf4jLogger = LoggerFactory.getLogger(type != null ? type : AtengFeignLogger.class);
        return new AtengFeignLogger(slf4jLogger, type, properties, metricsManager, false);
    }
}
