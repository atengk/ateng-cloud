package io.github.atengk.cloud.sentinel.env;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.env.EnvironmentPostProcessor;
import org.springframework.core.Ordered;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.env.MutablePropertySources;
import org.springframework.util.ClassUtils;

import java.util.HashMap;
import java.util.Map;

/**
 * Sentinel 运行环境后置处理器
 * <p>
 * 自动探测 classpath 中的 OpenFeign，默认激活 {@code feign.sentinel.enabled=true}，
 * 防御因开发者遗漏配置导致熔断保护失效。全部属性均以最低优先级挂载，确保 {@code application.yml} 与命令行参数绝对优先；
 * Actuator 连字符路径映射（{@code sentinelPanorama -> sentinel-panorama}）统一交由
 * {@code AtengSentinelActuatorAutoConfiguration} 中的原生 {@code PathMapper} 承载并受
 * {@code ateng.cloud.sentinel.endpoint.hyphenated-path} 控制，避免与用户显式配置冲突。
 *
 * @author Ateng
 * @since 2026-10-29
 */
public class AtengSentinelEnvironmentPostProcessor implements EnvironmentPostProcessor, Ordered {

    public static final String PROPERTY_SOURCE_NAME = "atengSentinelDefaultProperties";
    public static final String ATENG_SENTINEL_ENABLED = "ateng.cloud.sentinel.enabled";
    public static final String FEIGN_SENTINEL_ENABLED = "feign.sentinel.enabled";
    public static final String FEIGN_CLIENT_CLASS = "org.springframework.cloud.openfeign.FeignClient";
    public static final String ACTUATOR_ENDPOINT_CLASS = "org.springframework.boot.actuate.endpoint.annotation.Endpoint";
    public static final String PATH_MAPPING_SENTINEL_PANORAMA = "management.endpoints.web.path-mapping.sentinelPanorama";

    @Override
    public void postProcessEnvironment(ConfigurableEnvironment environment, SpringApplication application) {
        ClassLoader classLoader = (application != null && application.getClassLoader() != null)
                ? application.getClassLoader()
                : ClassUtils.getDefaultClassLoader();

        boolean sentinelEnabled = environment.getProperty(ATENG_SENTINEL_ENABLED, Boolean.class, Boolean.TRUE);
        if (!sentinelEnabled) {
            return;
        }

        Map<String, Object> defaultProperties = new HashMap<>(2);
        if (ClassUtils.isPresent(FEIGN_CLIENT_CLASS, classLoader)) {
            defaultProperties.put(FEIGN_SENTINEL_ENABLED, "true");
        }

        if (!defaultProperties.isEmpty()) {
            MutablePropertySources propertySources = environment.getPropertySources();
            MapPropertySource propertySource = new MapPropertySource(PROPERTY_SOURCE_NAME, defaultProperties);
            if (propertySources.contains(PROPERTY_SOURCE_NAME)) {
                propertySources.replace(PROPERTY_SOURCE_NAME, propertySource);
            } else {
                propertySources.addLast(propertySource);
            }
        }
    }

    @Override
    public int getOrder() {
        return Ordered.LOWEST_PRECEDENCE;
    }
}
