package io.github.atengk.cloud.traffic.autoconfigure;

import io.github.atengk.cloud.traffic.constant.TrafficConstants;
import io.github.atengk.cloud.traffic.loadbalancer.AtengTrafficLoadBalancerClientConfiguration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.AutoConfigureAfter;
import org.springframework.boot.autoconfigure.AutoConfigureBefore;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.cloud.loadbalancer.annotation.LoadBalancerClients;
import org.springframework.cloud.loadbalancer.cache.LoadBalancerCacheProperties;
import org.springframework.cloud.loadbalancer.config.LoadBalancerCacheAutoConfiguration;
import org.springframework.cloud.loadbalancer.core.ServiceInstanceListSupplier;
import org.springframework.cloud.loadbalancer.support.LoadBalancerClientFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.core.env.Environment;
import org.springframework.core.env.PropertySource;
import org.springframework.util.StringUtils;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 全链路流量治理 Spring Cloud LoadBalancer 复合责任链自动装配
 *
 * <p>核心装配时序不变量：
 * <ol>
 *     <li>在 {@link LoadBalancerCacheAutoConfiguration} 与 {@code AtengNacosLoadBalancerAutoConfiguration} 之前装配，
 *     优先由复合责任链接管客户端上下文，并在父容器通过 {@code static BeanPostProcessor} 对齐全局 {@link LoadBalancerCacheProperties} TTL；</li>
 *     <li>在 {@code AtengGatewayAutoConfiguration} 之后执行，当响应式网关已激活时自动退让，避免责任链竞争；</li>
 *     <li>默认向微服务东西向 Feign / RestTemplate / RestClient / WebClient 客户端注入可路由健康防线、版本隔离、机房亲和与预热加权调度。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-29
 */
@AutoConfiguration
@AutoConfigureBefore(
        value = LoadBalancerCacheAutoConfiguration.class,
        name = "io.github.atengk.cloud.nacos.loadbalancer.AtengNacosLoadBalancerAutoConfiguration"
)
@AutoConfigureAfter(name = "io.github.atengk.cloud.gateway.autoconfigure.AtengGatewayAutoConfiguration")
@ConditionalOnClass({ServiceInstanceListSupplier.class, LoadBalancerClientFactory.class})
@ConditionalOnMissingBean(type = "io.github.atengk.cloud.gateway.autoconfigure.AtengGatewayAutoConfiguration")
@ConditionalOnProperty(prefix = TrafficConstants.PROPERTIES_PREFIX, name = "enabled", havingValue = "true", matchIfMissing = true)
@LoadBalancerClients(defaultConfiguration = AtengTrafficLoadBalancerClientConfiguration.class)
public class AtengTrafficLoadBalancerAutoConfiguration {

    private static final Logger log = LoggerFactory.getLogger(AtengTrafficLoadBalancerAutoConfiguration.class);

    public AtengTrafficLoadBalancerAutoConfiguration() {
        log.info("[ateng-cloud-traffic] 全链路流量灰度 LoadBalancer 复合责任链已激活 (Routable Health Guard + Three-Tier Routing Chain active).");
    }

    /**
     * 在父容器就地收敛全局 {@link LoadBalancerCacheProperties} 缓存 TTL（默认 3s，尊重用户显式配置的 {@code spring.cloud.loadbalancer.cache.ttl}）
     *
     * <p>采用 {@code static BeanPostProcessor} 仅注入 {@link Environment}，确保父容器 {@code LoadBalancerCacheManager}
     * 真正以 {@code ateng.cloud.traffic.cache-ttl}（默认 3s）创建 Caffeine/Default 缓存实例，同时避免重复 Bean 定义或过早实例化告警。</p>
     */
    @Bean
    @ConditionalOnClass(LoadBalancerCacheProperties.class)
    @ConditionalOnMissingBean(name = "atengTrafficLoadBalancerCacheTtlPostProcessor")
    public static BeanPostProcessor atengTrafficLoadBalancerCacheTtlPostProcessor(Environment environment) {
        AtomicBoolean logged = new AtomicBoolean(false);
        return new BeanPostProcessor() {
            @Override
            public Object postProcessAfterInitialization(Object bean, String beanName) {
                if (bean instanceof LoadBalancerCacheProperties cacheProperties) {
                    if (!hasExplicitUserSpringCacheTtl(environment)) {
                        Duration targetTtl = environment != null
                                ? Binder.get(environment)
                                        .bind("ateng.cloud.traffic.cache-ttl", Duration.class)
                                        .orElse(Duration.ofSeconds(3))
                                : Duration.ofSeconds(3);
                        if (targetTtl != null && !targetTtl.isZero() && !targetTtl.isNegative()) {
                            cacheProperties.setTtl(targetTtl);
                            if (logged.compareAndSet(false, true)) {
                                log.info("[ateng-cloud-traffic] Aligned Spring Cloud LoadBalancer cache TTL to {} (override via spring.cloud.loadbalancer.cache.ttl)", targetTtl);
                            }
                        }
                    }
                }
                return bean;
            }
        };
    }

    private static boolean hasExplicitUserSpringCacheTtl(Environment environment) {
        if (environment == null) {
            return false;
        }
        if (environment instanceof ConfigurableEnvironment configurableEnv) {
            for (PropertySource<?> ps : configurableEnv.getPropertySources()) {
                if (AtengTrafficEnvironmentPostProcessor.PROPERTY_SOURCE_NAME.equals(ps.getName())) {
                    continue;
                }
                Object value = ps.getProperty("spring.cloud.loadbalancer.cache.ttl");
                if (value != null && StringUtils.hasText(String.valueOf(value))) {
                    return true;
                }
            }
            return false;
        }
        return StringUtils.hasText(environment.getProperty("spring.cloud.loadbalancer.cache.ttl"));
    }
}
