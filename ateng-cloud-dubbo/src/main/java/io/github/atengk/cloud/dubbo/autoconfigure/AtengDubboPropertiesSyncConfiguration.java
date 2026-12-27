package io.github.atengk.cloud.dubbo.autoconfigure;

import io.github.atengk.cloud.dubbo.support.DubboPropertiesHolder;
import org.apache.dubbo.config.AbstractConfig;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.AutoConfigureBefore;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.core.env.Environment;
import org.springframework.lang.Nullable;

/**
 * Dubbo 总开关与运行环境无条件同步配置
 * <p>
 * 无论 {@code ateng.cloud.dubbo.enabled} 为 {@code true} 还是 {@code false}，均在容器启动最早期同步
 * {@link Environment} 与全局开关状态至 {@link DubboPropertiesHolder}，彻底防止在
 * {@code ateng.cloud.dubbo.enabled=false}（包括 {@code ApplicationContextRunner} 未运行
 * {@link AtengDubboEnvironmentPostProcessor} 的场景）下 Dubbo SPI Filter / ClusterFilter / ExceptionHandler 发生逃逸执行。
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
@AutoConfiguration
@AutoConfigureBefore(AtengDubboAutoConfiguration.class)
@ConditionalOnClass(AbstractConfig.class)
public class AtengDubboPropertiesSyncConfiguration {

    public AtengDubboPropertiesSyncConfiguration(@Nullable Environment environment) {
        if (environment != null) {
            DubboPropertiesHolder.setEnvironment(environment);
            Boolean enabled = environment.getProperty("ateng.cloud.dubbo.enabled", Boolean.class, Boolean.TRUE);
            if (Boolean.FALSE.equals(enabled)) {
                DubboPropertiesHolder.setDisabled();
            }
        }
    }
}
