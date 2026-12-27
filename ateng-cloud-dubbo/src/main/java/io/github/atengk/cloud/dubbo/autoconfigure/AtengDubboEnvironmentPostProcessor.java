package io.github.atengk.cloud.dubbo.autoconfigure;

import io.github.atengk.cloud.dubbo.support.DubboPropertiesHolder;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.env.EnvironmentPostProcessor;
import org.springframework.core.Ordered;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.core.env.MapPropertySource;

import java.time.Duration;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;

/**
 * Dubbo 生产级安全基线环境后置处理器
 * <p>
 * 1. 当 {@code ateng.cloud.dubbo.enabled=false} 时，立即将 {@link DubboPropertiesHolder} 置为禁用态并直接退让，
 *    绝不向 Spring Environment 注入任何默认属性，杜绝非 Spring 托管 SPI 组件逃逸执行；
 * 2. 为 Dubbo 3.3 优雅停机注入官方真实读取键 {@code dubbo.service.shutdown.wait}（同步兼容旧键
 *    {@code dubbo.application.shutwait} 与 {@code dubbo.application.shut-down.wait}），默认 15000ms；
 * 3. 默认对齐 {@code dubbo.application.qos-enable=false}（支持通过 {@code ateng.cloud.dubbo.application.qos-enable}
 *    或原生 {@code dubbo.application.qos-enable} 覆盖），消除 22222 端口冲突与内网暴露面；
 * 4. 所有默认属性均以最低优先级（{@code addLast}）挂载，确保用户在 {@code application.yml} 或命令行中的原生配置绝对优先。
 * </p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class AtengDubboEnvironmentPostProcessor implements EnvironmentPostProcessor, Ordered {

    public static final String PROPERTY_SOURCE_NAME = "atengDubboDefaultProperties";

    /**
     * Dubbo 3.3 {@code ConfigurationUtils.getServerShutdownTimeout} 官方读取键
     */
    public static final String DUBBO_SERVICE_SHUTDOWN_WAIT_KEY = "dubbo.service.shutdown.wait";

    private static final long DEFAULT_SHUTDOWN_WAIT_MILLIS = 15000L;

    @Override
    public void postProcessEnvironment(ConfigurableEnvironment environment, SpringApplication application) {
        if (environment == null) {
            return;
        }
        DubboPropertiesHolder.setEnvironment(environment);

        Boolean enabled = environment.getProperty("ateng.cloud.dubbo.enabled", Boolean.class, Boolean.TRUE);
        if (Boolean.FALSE.equals(enabled)) {
            DubboPropertiesHolder.setDisabled();
            return;
        }

        String shutWait = environment.getProperty("ateng.cloud.dubbo.application.shut-wait");
        if (shutWait == null) {
            shutWait = environment.getProperty("ateng.cloud.dubbo.application.shutwait");
        }
        long waitMillis = parseDurationMillis(shutWait, DEFAULT_SHUTDOWN_WAIT_MILLIS);
        if (waitMillis < 0) {
            throw new IllegalArgumentException(
                    "非法配置 ateng.cloud.dubbo.application.shut-wait=" + shutWait + "：优雅停机等待时长不能小于 0");
        }

        Boolean qosEnable = environment.getProperty("ateng.cloud.dubbo.application.qos-enable", Boolean.class, Boolean.FALSE);

        Map<String, Object> defaults = new HashMap<>(4);
        String waitStr = String.valueOf(waitMillis);
        defaults.put(DUBBO_SERVICE_SHUTDOWN_WAIT_KEY, waitStr);
        defaults.put("dubbo.application.shut-down.wait", waitStr);
        defaults.put("dubbo.application.shutwait", waitStr);
        defaults.put("dubbo.application.qos-enable", String.valueOf(Boolean.TRUE.equals(qosEnable)));

        // 挂载至最低优先级，确保用户的 application.yml 与原生 dubbo.* 显式配置绝对优先生效
        environment.getPropertySources().addLast(new MapPropertySource(PROPERTY_SOURCE_NAME, defaults));
    }

    private static long parseDurationMillis(String value, long defaultValue) {
        if (value == null || value.isBlank()) {
            return defaultValue;
        }
        String trimmed = value.trim().toLowerCase(Locale.ROOT);
        try {
            if (trimmed.startsWith("pt") || trimmed.startsWith("-pt")) {
                return Duration.parse(value.trim()).toMillis();
            } else if (trimmed.endsWith("ms")) {
                return Long.parseLong(trimmed.substring(0, trimmed.length() - 2).trim());
            } else if (trimmed.endsWith("s")) {
                return Long.parseLong(trimmed.substring(0, trimmed.length() - 1).trim()) * 1000L;
            } else if (trimmed.endsWith("m")) {
                return Long.parseLong(trimmed.substring(0, trimmed.length() - 1).trim()) * 60_000L;
            } else {
                return Long.parseLong(trimmed);
            }
        } catch (Exception e) {
            throw new IllegalArgumentException(
                    "非法配置 ateng.cloud.dubbo.application.shut-wait=" + value + "：无法解析为合法时长（支持 ms/s/m/ISO-8601 或毫秒整数）", e);
        }
    }

    @Override
    public int getOrder() {
        return Ordered.LOWEST_PRECEDENCE;
    }
}
