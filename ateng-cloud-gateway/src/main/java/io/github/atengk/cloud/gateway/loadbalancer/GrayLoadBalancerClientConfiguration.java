package io.github.atengk.cloud.gateway.loadbalancer;

import io.github.atengk.cloud.gateway.properties.AtengGatewayProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewayTrafficProperties;
import io.github.atengk.cloud.nacos.loadbalancer.NacosWarmupLoadBalancer;
import io.github.atengk.cloud.nacos.loadbalancer.NonHttpDubboServiceInstanceListSupplier;
import io.github.atengk.cloud.nacos.loadbalancer.ZonePreferenceServiceInstanceListSupplier;
import io.github.atengk.cloud.nacos.properties.AtengNacosProperties;
import io.github.atengk.cloud.nacos.spi.InstanceWeightCalculator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.BeanFactoryUtils;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.cloud.client.ServiceInstance;
import org.springframework.cloud.client.discovery.ReactiveDiscoveryClient;
import org.springframework.cloud.loadbalancer.config.LoadBalancerZoneConfig;
import org.springframework.cloud.loadbalancer.core.ReactorLoadBalancer;
import org.springframework.cloud.loadbalancer.core.RoundRobinLoadBalancer;
import org.springframework.cloud.loadbalancer.core.ServiceInstanceListSupplier;
import org.springframework.cloud.loadbalancer.core.ServiceInstanceListSupplierBuilder;
import org.springframework.cloud.loadbalancer.support.LoadBalancerClientFactory;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import org.springframework.util.ClassUtils;
import org.springframework.util.StringUtils;

/**
 * 响应式网关复合负载均衡责任链与客户端子上下文装配配置
 *
 * <p>核心治理语义与拓扑顺序不变量：
 * <ol>
 *     <li>复合责任链严格按：{@code DiscoveryClient} ➔ {@code [Caching(尊重 cache.enabled)]} ➔ {@code NonHttpDubboFilter}
 *     ➔ {@code RoutableHealthFilter(剔除僵尸节点+重试死节点避让)} ➔ {@code Gray} ➔ {@code ZonePreference}
 *     ➔ {@code NacosWarmupLoadBalancer} 嵌套；</li>
 *     <li>可路由健康过滤严格前置在灰度过滤之前，确保灰度池仅存不健康/零权重节点时平滑触发基线降级；</li>
 *     <li>缓存 TTL 统一由父容器 {@code static BeanPostProcessor} 就地对齐全局 {@code LoadBalancerCacheProperties}，
 *     避免在每服务子上下文重复注册覆盖属性 Bean；</li>
 *     <li>无 Nacos 依赖时亦支持基于 {@code ateng.cloud.gateway.traffic.zone} 激活标准可用区亲和路由。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
@Configuration(proxyBeanMethods = false)
public class GrayLoadBalancerClientConfiguration {

    private static final Logger log = LoggerFactory.getLogger(GrayLoadBalancerClientConfiguration.class);

    private static final String NACOS_NON_HTTP_DUBBO_SUPPLIER_CLASS =
            "io.github.atengk.cloud.nacos.loadbalancer.NonHttpDubboServiceInstanceListSupplier";
    private static final String NACOS_ZONE_PREFERENCE_SUPPLIER_CLASS =
            "io.github.atengk.cloud.nacos.loadbalancer.ZonePreferenceServiceInstanceListSupplier";
    private static final String NACOS_WARMUP_LOADBALANCER_CLASS =
            "io.github.atengk.cloud.nacos.loadbalancer.NacosWarmupLoadBalancer";

    @Bean
    @ConditionalOnMissingBean
    public ServiceInstanceListSupplier serviceInstanceListSupplier(
            ConfigurableApplicationContext context,
            ObjectProvider<AtengGatewayProperties> propertiesProvider) {
        AtengGatewayProperties gatewayProps = propertiesProvider.getIfAvailable();
        AtengGatewayTrafficProperties trafficProperties = (gatewayProps != null && gatewayProps.getTraffic() != null)
                ? gatewayProps.getTraffic()
                : new AtengGatewayTrafficProperties();

        // 1. 底层发现与受控缓存层（显式尊重 spring.cloud.loadbalancer.cache.enabled=false）
        ServiceInstanceListSupplierBuilder builder = ServiceInstanceListSupplier.builder();
        if (hasReactiveDiscoveryClient(context)) {
            builder.withDiscoveryClient();
        } else {
            builder.withBlockingDiscoveryClient();
        }
        boolean cacheEnabled = context.getEnvironment()
                .getProperty("spring.cloud.loadbalancer.cache.enabled", Boolean.class, true);
        if (cacheEnabled) {
            builder.withCaching();
        }
        ServiceInstanceListSupplier baseSupplier = builder.build(context);

        // 2. 协议剥离前置级：过滤 Nacos 同名服务下非 HTTP 的纯 Dubbo 应用级实例
        ServiceInstanceListSupplier httpOnlySupplier = decorateWithNonHttpDubboFilter(baseSupplier, context);

        // 3. 可路由健康与重试死节点避让前置级：剔除 healthy=false / weight<=0 僵尸节点，确保灰度准确感知降级
        ServiceInstanceListSupplier healthySupplier = new RoutableHealthServiceInstanceListSupplier(httpOnlySupplier);

        // 4. 业务隔离级：金丝雀灰度过滤 (按 X-Traffic-Tag 锁定版本池，未染色走基线，灰度全下线降级)
        ServiceInstanceListSupplier graySupplier = new GrayServiceInstanceListSupplier(healthySupplier, trafficProperties);

        // 5. 拓扑亲和级：在版本隔离池内优先筛选同机房健康实例，本机房全宕平滑跨区容灾
        return decorateWithZonePreference(graySupplier, context, trafficProperties);
    }

    private ServiceInstanceListSupplier decorateWithNonHttpDubboFilter(
            ServiceInstanceListSupplier delegate,
            ConfigurableApplicationContext context) {
        if (isNacosClassPresent(context, NACOS_NON_HTTP_DUBBO_SUPPLIER_CLASS)) {
            return NacosNonHttpDubboFilterSupplierHelper.wrap(delegate, context);
        }
        return delegate;
    }

    private boolean hasReactiveDiscoveryClient(ConfigurableApplicationContext context) {
        try {
            String[] names = BeanFactoryUtils.beanNamesForTypeIncludingAncestors(
                    context, ReactiveDiscoveryClient.class);
            return names != null && names.length > 0;
        } catch (Throwable ex) {
            log.trace("[ateng-cloud-gateway] Probing ReactiveDiscoveryClient failed, falling back to false: {}", ex.getMessage());
            return false;
        }
    }

    private ServiceInstanceListSupplier decorateWithZonePreference(
            ServiceInstanceListSupplier delegate,
            ConfigurableApplicationContext context,
            AtengGatewayTrafficProperties trafficProperties) {
        if (isNacosClassPresent(context, NACOS_ZONE_PREFERENCE_SUPPLIER_CLASS)) {
            return NacosZonePreferenceSupplierHelper.wrap(delegate, context);
        }
        LoadBalancerZoneConfig zoneConfig = context.getBeanProvider(LoadBalancerZoneConfig.class).getIfAvailable();
        if (zoneConfig != null && StringUtils.hasText(zoneConfig.getZone())) {
            return new org.springframework.cloud.loadbalancer.core.ZonePreferenceServiceInstanceListSupplier(delegate, zoneConfig);
        }
        if (trafficProperties != null && StringUtils.hasText(trafficProperties.getZone())) {
            LoadBalancerZoneConfig fallbackZoneConfig = new LoadBalancerZoneConfig(trafficProperties.getZone().trim());
            return new org.springframework.cloud.loadbalancer.core.ZonePreferenceServiceInstanceListSupplier(delegate, fallbackZoneConfig);
        }
        return delegate;
    }

    @Bean
    @ConditionalOnMissingBean
    public ReactorLoadBalancer<ServiceInstance> reactorLoadBalancer(
            ConfigurableApplicationContext context,
            Environment environment,
            LoadBalancerClientFactory loadBalancerClientFactory) {
        String name = environment.getProperty(LoadBalancerClientFactory.PROPERTY_NAME);
        if (isNacosClassPresent(context, NACOS_WARMUP_LOADBALANCER_CLASS)) {
            log.debug("[ateng-cloud-gateway] 接入 NacosWarmupLoadBalancer 平滑预热与自适应加权选择器 [serviceId={}]", name);
            return NacosWarmupLoadBalancerHelper.create(
                    name,
                    loadBalancerClientFactory.getLazyProvider(name, ServiceInstanceListSupplier.class),
                    context
            );
        }
        return new RoundRobinLoadBalancer(
                loadBalancerClientFactory.getLazyProvider(name, ServiceInstanceListSupplier.class),
                name
        );
    }

    private static boolean isNacosClassPresent(ConfigurableApplicationContext context, String className) {
        ClassLoader classLoader = context != null && context.getClassLoader() != null
                ? context.getClassLoader()
                : GrayLoadBalancerClientConfiguration.class.getClassLoader();
        return ClassUtils.isPresent(className, classLoader);
    }

    private static class NacosNonHttpDubboFilterSupplierHelper {
        static ServiceInstanceListSupplier wrap(ServiceInstanceListSupplier delegate,
                                                ConfigurableApplicationContext context) {
            AtengNacosProperties nacosProps = context.getBeanProvider(AtengNacosProperties.class).getIfAvailable();
            return new NonHttpDubboServiceInstanceListSupplier(delegate, nacosProps, context.getEnvironment());
        }
    }

    private static class NacosZonePreferenceSupplierHelper {
        static ServiceInstanceListSupplier wrap(ServiceInstanceListSupplier delegate,
                                                ConfigurableApplicationContext context) {
            AtengNacosProperties nacosProps = context.getBeanProvider(AtengNacosProperties.class).getIfAvailable();
            return new ZonePreferenceServiceInstanceListSupplier(delegate, nacosProps, context.getEnvironment());
        }
    }

    private static class NacosWarmupLoadBalancerHelper {
        static ReactorLoadBalancer<ServiceInstance> create(
                String serviceId,
                ObjectProvider<ServiceInstanceListSupplier> supplierProvider,
                ConfigurableApplicationContext context) {
            AtengNacosProperties nacosProps = context.getBeanProvider(AtengNacosProperties.class).getIfAvailable();
            ObjectProvider<InstanceWeightCalculator> weightCalculatorProvider = context.getBeanProvider(InstanceWeightCalculator.class);
            return new NacosWarmupLoadBalancer(serviceId, supplierProvider, nacosProps, weightCalculatorProvider);
        }
    }
}
