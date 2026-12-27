package io.github.atengk.cloud.traffic.autoconfigure;

import io.github.atengk.cloud.traffic.actuator.TrafficEndpoint;
import io.github.atengk.cloud.traffic.constant.TrafficConstants;
import io.github.atengk.cloud.traffic.health.AtengTrafficHealthIndicator;
import io.github.atengk.cloud.traffic.health.AtengTrafficReactiveHealthIndicator;
import io.github.atengk.cloud.traffic.metrics.TrafficMetricsManager;
import io.github.atengk.cloud.traffic.properties.AtengTrafficProperties;
import io.github.atengk.cloud.traffic.rule.hash.StickyHashPartitioner;
import io.github.atengk.cloud.traffic.rule.matcher.TrafficPredicateMatcher;
import io.github.atengk.cloud.traffic.rule.matcher.TrafficRuleMatcher;
import io.github.atengk.cloud.traffic.rule.provider.TrafficRuleProvider;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.actuate.endpoint.annotation.Endpoint;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.boot.actuate.health.ReactiveHealthIndicator;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.AutoConfigureAfter;
import org.springframework.boot.autoconfigure.condition.AnyNestedCondition;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnNotWebApplication;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Conditional;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import reactor.core.publisher.Mono;

/**
 * 流量治理 Actuator 诊断端点与 K8s 双栈纯内存无阻塞健康探针独立自动装配
 *
 * <p>物理拆分自核心装配类，彻底隔离 Spring Boot Actuator 可选依赖：
 * <ul>
 *     <li>类路径缺失 Actuator 时零类加载异常；</li>
 *     <li>Servlet / 非 Web 环境注册 {@link AtengTrafficHealthIndicator}，WebFlux 环境注册 {@link AtengTrafficReactiveHealthIndicator}，
 *     均以 {@code trafficHealthIndicator} 暴露至 {@code /actuator/health}。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
@AutoConfiguration
@AutoConfigureAfter({AtengTrafficNacosAutoConfiguration.class, AtengTrafficAutoConfiguration.class})
@ConditionalOnProperty(prefix = TrafficConstants.PROPERTIES_PREFIX, name = "enabled", havingValue = "true", matchIfMissing = true)
@EnableConfigurationProperties(AtengTrafficProperties.class)
public class AtengTrafficActuatorAutoConfiguration {

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(Endpoint.class)
    @ConditionalOnProperty(prefix = "ateng.cloud.traffic.actuator", name = "enabled", havingValue = "true", matchIfMissing = true)
    static class TrafficEndpointConfiguration {

        @Bean
        @ConditionalOnMissingBean
        public TrafficEndpoint trafficEndpoint(
                AtengTrafficProperties properties,
                ObjectProvider<TrafficRuleProvider> ruleProvider,
                ObjectProvider<TrafficRuleMatcher> ruleMatcherProvider,
                ObjectProvider<StickyHashPartitioner> stickyHashPartitionerProvider,
                ObjectProvider<TrafficPredicateMatcher> predicateMatcherProvider,
                ObjectProvider<TrafficMetricsManager> metricsManagerProvider,
                Environment environment) {
            return new TrafficEndpoint(
                    properties,
                    ruleProvider.getIfAvailable(),
                    ruleMatcherProvider.getIfAvailable(),
                    stickyHashPartitionerProvider.getIfAvailable(),
                    predicateMatcherProvider.getIfAvailable(),
                    metricsManagerProvider.getIfAvailable(),
                    environment
            );
        }
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(HealthIndicator.class)
    @Conditional(ServletOrNonWebCondition.class)
    @ConditionalOnProperty(prefix = "ateng.cloud.traffic.health", name = "enabled", havingValue = "true", matchIfMissing = true)
    static class TrafficBlockingHealthConfiguration {

        @Bean(name = "trafficHealthIndicator")
        @ConditionalOnMissingBean(name = "trafficHealthIndicator")
        public AtengTrafficHealthIndicator trafficHealthIndicator(
                ObjectProvider<AtengTrafficProperties> propertiesProvider,
                ObjectProvider<TrafficRuleProvider> ruleProvider,
                ObjectProvider<TrafficMetricsManager> metricsManagerProvider,
                Environment environment) {
            return new AtengTrafficHealthIndicator(propertiesProvider, ruleProvider, metricsManagerProvider, environment);
        }
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass({ReactiveHealthIndicator.class, Mono.class})
    @ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.REACTIVE)
    @ConditionalOnProperty(prefix = "ateng.cloud.traffic.health", name = "enabled", havingValue = "true", matchIfMissing = true)
    static class TrafficReactiveHealthConfiguration {

        @Bean(name = "trafficHealthIndicator")
        @ConditionalOnMissingBean(name = "trafficHealthIndicator")
        public AtengTrafficReactiveHealthIndicator trafficHealthIndicator(
                ObjectProvider<AtengTrafficProperties> propertiesProvider,
                ObjectProvider<TrafficRuleProvider> ruleProvider,
                ObjectProvider<TrafficMetricsManager> metricsManagerProvider,
                Environment environment) {
            return new AtengTrafficReactiveHealthIndicator(propertiesProvider, ruleProvider, metricsManagerProvider, environment);
        }
    }

    static final class ServletOrNonWebCondition extends AnyNestedCondition {

        ServletOrNonWebCondition() {
            super(ConfigurationPhase.REGISTER_BEAN);
        }

        @ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.SERVLET)
        static class OnServletWeb {
        }

        @ConditionalOnNotWebApplication
        static class OnNonWeb {
        }
    }
}
