package io.github.atengk.cloud.nacos.loadbalancer;

import io.github.atengk.cloud.nacos.config.AtengNacosAutoConfiguration;
import io.github.atengk.cloud.nacos.properties.AtengNacosProperties;
import io.github.atengk.cloud.nacos.spi.InstanceWeightCalculator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.boot.autoconfigure.AutoConfiguration;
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
import org.springframework.core.env.Environment;
import org.springframework.util.StringUtils;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Nacos 客户端负载均衡治理增强自动装配
 *
 * <p>当类路径存在 Spring Cloud LoadBalancer 且 {@code ateng.cloud.nacos.loadbalancer.enabled=true} 时激活：
 * <ul>
 *     <li>默认向全量微服务客户端注入非 HTTP Dubbo 过滤、同机房就近亲和与启动预热平滑加权调度支持；</li>
 *     <li>通过非侵入 {@link BeanPostProcessor} 在未显式配置 {@code spring.cloud.loadbalancer.cache.ttl} 时，
 *     将 {@link LoadBalancerCacheProperties} 的缓存 TTL 收敛为 {@code ateng.cloud.nacos.loadbalancer.cache-ttl}（默认 3s），
 *     消除 Spring Cloud 默认 35s 实例变更滞后窗口，且不产生重复 Bean 定义。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
@AutoConfiguration(after = AtengNacosAutoConfiguration.class, before = LoadBalancerCacheAutoConfiguration.class)
@ConditionalOnClass({ServiceInstanceListSupplier.class, LoadBalancerClientFactory.class})
@ConditionalOnProperty(prefix = "ateng.cloud.nacos.loadbalancer", name = "enabled", havingValue = "true", matchIfMissing = true)
@LoadBalancerClients(defaultConfiguration = AtengNacosLoadBalancerClientConfiguration.class)
public class AtengNacosLoadBalancerAutoConfiguration {

    private static final Logger log = LoggerFactory.getLogger(AtengNacosLoadBalancerAutoConfiguration.class);

    public AtengNacosLoadBalancerAutoConfiguration() {
        log.info("[ateng-cloud-nacos] Nacos client loadbalancer autoconfiguration activated (Zone Affinity & Startup Preheating enabled).");
    }

    /**
     * 对齐 Spring Cloud LoadBalancer 客户端实例缓存 TTL 默认值（默认 3s，显式配置 spring.cloud.loadbalancer.cache.ttl 时优先尊重后者）
     *
     * <p>采用 {@code static BeanPostProcessor} 仅注入 {@link Environment}，在
     * {@code ConfigurationPropertiesBindingPostProcessor} 完成绑定后就地收敛 TTL，
     * 避免与 {@link LoadBalancerCacheAutoConfiguration} 的 {@code @EnableConfigurationProperties} 产生重复 Bean 冲突，
     * 同时杜绝 BeanPostProcessor 过早实例化告警。</p>
     */
    @Bean
    @ConditionalOnClass(LoadBalancerCacheProperties.class)
    @ConditionalOnMissingBean(name = "atengNacosLoadBalancerCacheTtlPostProcessor")
    public static BeanPostProcessor atengNacosLoadBalancerCacheTtlPostProcessor(Environment environment) {
        AtomicBoolean logged = new AtomicBoolean(false);
        return new BeanPostProcessor() {
            @Override
            public Object postProcessAfterInitialization(Object bean, String beanName) {
                if (bean instanceof LoadBalancerCacheProperties cacheProperties) {
                    boolean explicitSpringTtl = environment != null
                            && StringUtils.hasText(environment.getProperty("spring.cloud.loadbalancer.cache.ttl"));
                    if (!explicitSpringTtl) {
                        Duration targetTtl = environment != null
                                ? Binder.get(environment)
                                        .bind("ateng.cloud.nacos.loadbalancer.cache-ttl", Duration.class)
                                        .orElse(Duration.ofSeconds(3))
                                : Duration.ofSeconds(3);
                        if (targetTtl != null && !targetTtl.isZero() && !targetTtl.isNegative()) {
                            cacheProperties.setTtl(targetTtl);
                            if (logged.compareAndSet(false, true)) {
                                log.info("[ateng-cloud-nacos] Aligned Spring Cloud LoadBalancer cache TTL to {} (override via spring.cloud.loadbalancer.cache.ttl)", targetTtl);
                            } else {
                                log.debug("[ateng-cloud-nacos] Re-aligned Spring Cloud LoadBalancer cache TTL to {}", targetTtl);
                            }
                        }
                    }
                }
                return bean;
            }
        };
    }

    /**
     * 注册节点自适应系统资源（CPU/内存负载）平滑加权计算器
     *
     * @param properties Nacos 配置属性
     * @return AdaptiveInstanceWeightCalculator
     */
    @Bean
    @ConditionalOnMissingBean(InstanceWeightCalculator.class)
    @ConditionalOnProperty(prefix = "ateng.cloud.nacos.loadbalancer.adaptive-weight", name = "enabled", havingValue = "true")
    public InstanceWeightCalculator adaptiveInstanceWeightCalculator(AtengNacosProperties properties) {
        return new AdaptiveInstanceWeightCalculator(properties);
    }
}
