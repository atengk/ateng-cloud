package io.github.atengk.cloud.sentinel.autoconfigure;

import com.alibaba.cloud.sentinel.endpoint.SentinelHealthIndicator;
import com.alibaba.csp.sentinel.slots.block.BlockException;
import io.github.atengk.cloud.sentinel.datasource.SentinelNacosRuleSubscriber;
import io.github.atengk.cloud.sentinel.endpoint.SentinelBlockCounter;
import io.github.atengk.cloud.sentinel.endpoint.SentinelPanoramaEndpoint;
import io.github.atengk.cloud.sentinel.event.SentinelCircuitBreakerObserver;
import io.github.atengk.cloud.sentinel.health.AtengSentinelHealthIndicator;
import io.github.atengk.cloud.sentinel.metrics.SentinelMetricsManager;
import io.github.atengk.cloud.sentinel.parser.OriginCardinalityStats;
import io.github.atengk.cloud.sentinel.properties.AtengSentinelProperties;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.actuate.autoconfigure.health.ConditionalOnEnabledHealthIndicator;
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
 * Sentinel Actuator 全景自省端点、原生连字符路径映射与 K8s 无阻塞健康探针自动装配
 *
 * <p>显式声明在 {@code WebEndpointAutoConfiguration} 与 Spring Cloud Alibaba
 * {@code SentinelEndpointAutoConfiguration} 之前装配：
 * <ul>
 *     <li>确保连字符 {@link PathMapper}（{@code sentinelPanorama -> sentinel-panorama}）在端点发现器构造前生效，并尊重用户显式配置；</li>
 *     <li>通过 {@link AtengSentinelHealthIndicator} 继承并接管上游阻塞式 {@link SentinelHealthIndicator}，杜绝探针网络 I/O 雪崩。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
@AutoConfiguration(
        after = {AtengSentinelAutoConfiguration.class, AtengSentinelNacosRuleAutoConfiguration.class},
        beforeName = {
                "org.springframework.boot.actuate.autoconfigure.endpoint.web.WebEndpointAutoConfiguration",
                "com.alibaba.cloud.sentinel.endpoint.SentinelEndpointAutoConfiguration"
        }
)
@ConditionalOnClass({BlockException.class, Endpoint.class})
@ConditionalOnProperty(prefix = "ateng.cloud.sentinel", name = "enabled", havingValue = "true", matchIfMissing = true)
@EnableConfigurationProperties(AtengSentinelProperties.class)
public class AtengSentinelActuatorAutoConfiguration {

    /**
     * 注册 Sentinel 全景健康与动态规则自省端点（{@code /actuator/sentinel-panorama}）
     */
    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnProperty(prefix = "ateng.cloud.sentinel.endpoint", name = "enabled", havingValue = "true", matchIfMissing = true)
    public SentinelPanoramaEndpoint sentinelPanoramaEndpoint(
            ObjectProvider<AtengSentinelProperties> propertiesProvider,
            ObjectProvider<SentinelNacosRuleSubscriber> subscriberProvider,
            ObjectProvider<SentinelBlockCounter> counterProvider,
            Environment environment,
            ObjectProvider<OriginCardinalityStats> originStatsProvider,
            ObjectProvider<SentinelCircuitBreakerObserver> circuitBreakerObserverProvider,
            ObjectProvider<SentinelMetricsManager> metricsManagerProvider) {
        return new SentinelPanoramaEndpoint(
                propertiesProvider,
                subscriberProvider,
                counterProvider,
                environment,
                originStatsProvider,
                circuitBreakerObserverProvider,
                metricsManagerProvider);
    }

    /**
     * 注册 K8s 安全纯内存无阻塞健康探针，接管 Spring Cloud Alibaba 阻塞式 {@link SentinelHealthIndicator}
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass({HealthIndicator.class, SentinelHealthIndicator.class})
    @ConditionalOnProperty(prefix = "ateng.cloud.sentinel.health", name = "enabled", havingValue = "true", matchIfMissing = true)
    static class SentinelHealthIndicatorConfiguration {

        @Bean(name = "sentinelHealthIndicator")
        @ConditionalOnMissingBean(SentinelHealthIndicator.class)
        @ConditionalOnEnabledHealthIndicator("sentinel")
        public AtengSentinelHealthIndicator atengSentinelHealthIndicator(
                ObjectProvider<AtengSentinelProperties> propertiesProvider,
                ObjectProvider<SentinelNacosRuleSubscriber> subscriberProvider,
                ObjectProvider<OriginCardinalityStats> originStatsProvider,
                ObjectProvider<SentinelCircuitBreakerObserver> circuitBreakerObserverProvider) {
            return new AtengSentinelHealthIndicator(
                    propertiesProvider,
                    subscriberProvider,
                    originStatsProvider,
                    circuitBreakerObserverProvider);
        }
    }

    /**
     * 原生 Actuator {@link PathMapper}：将 {@code sentinelPanorama} 映射为连字符路径 {@code sentinel-panorama}
     *（严格尊重用户显式配置的 {@code management.endpoints.web.path-mapping}）
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass({PathMapper.class, EndpointId.class})
    @ConditionalOnProperty(prefix = "ateng.cloud.sentinel.endpoint", name = "enabled", havingValue = "true", matchIfMissing = true)
    static class SentinelEndpointPathMapperConfiguration {

        private static final EndpointId SENTINEL_PANORAMA_ID = EndpointId.of("sentinelPanorama");

        @Bean(name = "atengSentinelPanoramaPathMapper")
        @ConditionalOnMissingBean(name = "atengSentinelPanoramaPathMapper")
        @ConditionalOnProperty(prefix = "ateng.cloud.sentinel.endpoint", name = "hyphenated-path", havingValue = "true", matchIfMissing = true)
        public PathMapper atengSentinelPanoramaPathMapper(Environment environment) {
            return endpointId -> {
                if (!SENTINEL_PANORAMA_ID.equals(endpointId)) {
                    return null;
                }
                if (hasExplicitPathMapping(environment)) {
                    return null;
                }
                return "sentinel-panorama";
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
                    if (SENTINEL_PANORAMA_ID.equals(EndpointId.fromPropertyValue(rawKey))) {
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
