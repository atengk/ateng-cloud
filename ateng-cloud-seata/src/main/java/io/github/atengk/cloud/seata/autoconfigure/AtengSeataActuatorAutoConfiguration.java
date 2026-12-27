package io.github.atengk.cloud.seata.autoconfigure;

import io.github.atengk.cloud.seata.constant.SeataConstants;
import io.github.atengk.cloud.seata.endpoint.SeataPanoramaEndpoint;
import io.github.atengk.cloud.seata.health.AtengSeataHealthIndicator;
import io.github.atengk.cloud.seata.metrics.SeataMetricsManager;
import io.github.atengk.cloud.seata.properties.SeataProperties;
import org.apache.seata.spring.annotation.GlobalTransactionScanner;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.actuate.endpoint.EndpointId;
import org.springframework.boot.actuate.endpoint.annotation.Endpoint;
import org.springframework.boot.actuate.endpoint.web.PathMapper;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import org.springframework.util.StringUtils;

import java.util.Collections;
import java.util.Map;

/**
 * Seata 分布式事务 Actuator 只读全景诊断端点与 K8s 纯内存无阻塞健康探针自动装配类
 * <p>
 * 严格声明在 {@link AtengSeataAutoConfiguration} 之后、{@code WebEndpointAutoConfiguration} 之前装配，
 * 确保可选连字符路径映射 {@link PathMapper}（{@code atengSeata -> ateng-seata}）在端点发现前生效，
 * 且完全受控于 {@code management.endpoints.web.exposure.include} 与 {@code ateng.cloud.seata.endpoint/health.*} 开关。
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
@AutoConfiguration(
        afterName = "io.github.atengk.cloud.seata.autoconfigure.AtengSeataAutoConfiguration",
        beforeName = "org.springframework.boot.actuate.autoconfigure.endpoint.web.WebEndpointAutoConfiguration"
)
@ConditionalOnClass(Endpoint.class)
@EnableConfigurationProperties(SeataProperties.class)
@ConditionalOnProperty(prefix = SeataConstants.PROPERTIES_PREFIX, name = "enabled", havingValue = "true", matchIfMissing = true)
public class AtengSeataActuatorAutoConfiguration {

    /**
     * 注册 Seata 只读全景诊断端点（{@code @Endpoint(id = "atengSeata")}）
     */
    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnProperty(prefix = SeataConstants.PROPERTIES_PREFIX + ".endpoint", name = "enabled", havingValue = "true", matchIfMissing = true)
    public SeataPanoramaEndpoint seataPanoramaEndpoint(
            ObjectProvider<SeataProperties> propertiesProvider,
            ObjectProvider<SeataMetricsManager> metricsManagerProvider,
            ObjectProvider<GlobalTransactionScanner> scannerProvider,
            Environment environment) {
        return new SeataPanoramaEndpoint(propertiesProvider, metricsManagerProvider, scannerProvider, environment);
    }

    /**
     * 注册 Seata 纯内存无阻塞 K8s 健康检查指示器
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(HealthIndicator.class)
    @ConditionalOnProperty(prefix = SeataConstants.PROPERTIES_PREFIX + ".health", name = "enabled", havingValue = "true", matchIfMissing = true)
    static class SeataHealthIndicatorConfiguration {

        @Bean(name = "atengSeataHealthIndicator")
        @ConditionalOnMissingBean(AtengSeataHealthIndicator.class)
        public AtengSeataHealthIndicator atengSeataHealthIndicator(
                ObjectProvider<SeataProperties> propertiesProvider,
                ObjectProvider<SeataMetricsManager> metricsManagerProvider,
                ObjectProvider<GlobalTransactionScanner> scannerProvider,
                Environment environment) {
            return new AtengSeataHealthIndicator(propertiesProvider, metricsManagerProvider, scannerProvider, environment);
        }
    }

    /**
     * 可选通过 Actuator 原生 {@link PathMapper} 将 {@code atengSeata} 映射为 {@code ateng-seata}
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass({PathMapper.class, EndpointId.class})
    @ConditionalOnProperty(prefix = SeataConstants.PROPERTIES_PREFIX + ".endpoint", name = "enabled", havingValue = "true", matchIfMissing = true)
    static class SeataEndpointPathMapperConfiguration {

        private static final EndpointId SEATA_ENDPOINT_ID = EndpointId.of(SeataConstants.ENDPOINT_ID);

        @Bean(name = "atengSeataEndpointPathMapper")
        @ConditionalOnMissingBean(name = "atengSeataEndpointPathMapper")
        @ConditionalOnProperty(prefix = SeataConstants.PROPERTIES_PREFIX + ".endpoint", name = "hyphenated-path", havingValue = "true", matchIfMissing = false)
        public PathMapper atengSeataEndpointPathMapper(Environment environment) {
            return endpointId -> {
                if (!SEATA_ENDPOINT_ID.equals(endpointId)) {
                    return null;
                }
                if (hasExplicitPathMapping(environment)) {
                    return null;
                }
                return SeataConstants.ENDPOINT_HYPHENATED_PATH;
            };
        }

        private static boolean hasExplicitPathMapping(Environment environment) {
            if (environment == null) {
                return false;
            }
            Map<String, String> configuredMappings = Binder.get(environment)
                    .bind("management.endpoints.web.path-mapping", Bindable.mapOf(String.class, String.class))
                    .orElse(Collections.emptyMap());
            for (Map.Entry<String, String> entry : configuredMappings.entrySet()) {
                String rawKey = entry.getKey();
                String mappedPath = entry.getValue();
                if (!StringUtils.hasText(rawKey) || !StringUtils.hasText(mappedPath)) {
                    continue;
                }
                try {
                    if (SEATA_ENDPOINT_ID.equals(EndpointId.fromPropertyValue(rawKey))) {
                        return true;
                    }
                } catch (IllegalArgumentException ignored) {
                    // 忽略非标准端点键
                }
            }
            return false;
        }
    }
}
