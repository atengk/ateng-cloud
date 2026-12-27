package io.github.atengk.cloud.dubbo.autoconfigure;

import io.github.atengk.cloud.dubbo.actuator.DubboServicesEndpoint;
import io.github.atengk.cloud.dubbo.metrics.DubboMetricsManager;
import io.github.atengk.cloud.dubbo.properties.AtengDubboProperties;
import io.github.atengk.cloud.dubbo.support.DubboNacosCoexistenceDiagnostics;
import org.apache.dubbo.config.AbstractConfig;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.actuate.autoconfigure.endpoint.condition.ConditionalOnAvailableEndpoint;
import org.springframework.boot.actuate.endpoint.annotation.Endpoint;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.AutoConfigureAfter;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;

/**
 * Dubbo Actuator 治理诊断端点 ({@code /actuator/dubboServices}) 条件自动装配
 * <p>
 * 仅当类路径存在 Spring Boot Actuator ({@link Endpoint}) 且 {@code ateng.cloud.dubbo.enabled=true} 时激活，
 * 零强依赖，无 Actuator 模块时静默跳过。
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
@AutoConfiguration
@AutoConfigureAfter(AtengDubboAutoConfiguration.class)
@ConditionalOnClass({Endpoint.class, AbstractConfig.class})
@ConditionalOnProperty(prefix = "ateng.cloud.dubbo", name = "enabled", havingValue = "true", matchIfMissing = true)
public class AtengDubboActuatorAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnAvailableEndpoint(endpoint = DubboServicesEndpoint.class)
    public DubboServicesEndpoint dubboServicesEndpoint(
            AtengDubboProperties properties,
            ObjectProvider<DubboMetricsManager> metricsManagerProvider,
            ObjectProvider<DubboNacosCoexistenceDiagnostics> coexistenceDiagnosticsProvider) {
        return new DubboServicesEndpoint(
                properties,
                metricsManagerProvider.getIfAvailable(),
                coexistenceDiagnosticsProvider.getIfAvailable()
        );
    }
}
