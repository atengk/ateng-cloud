package io.github.atengk.cloud.traffic.loadbalancer;

import io.github.atengk.cloud.nacos.loadbalancer.NacosWarmupLoadBalancer;
import io.github.atengk.cloud.nacos.loadbalancer.NonHttpDubboServiceInstanceListSupplier;
import io.github.atengk.cloud.nacos.loadbalancer.ZonePreferenceServiceInstanceListSupplier;
import io.github.atengk.cloud.nacos.properties.AtengNacosProperties;
import io.github.atengk.cloud.nacos.spi.InstanceWeightCalculator;
import io.github.atengk.cloud.traffic.metrics.TrafficMetricsManager;
import io.github.atengk.cloud.traffic.properties.AtengTrafficProperties;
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
 * 微服务全链路流量治理复合负载均衡客户端子上下文配置
 *
 * <p>核心治理语义与拓扑顺序不变量：
 * <ol>
 *     <li>复合责任链严格按 {@code DiscoveryClient} ➔ {@code Caching}（父容器 TTL 收敛至 3s） ➔
 *     {@code NonHttpDubboFilter}（可选） ➔ {@code TrafficRoutableHealth}（Routable Health Guard） ➔
 *     {@code TrafficTag} ➔ {@code ZonePreference} ➔ {@code NacosWarmupLoadBalancer / RoundRobinLoadBalancer} 嵌套；</li>
 *     <li>协议剥离与可路由健康防线前置：先剔除纯 Dubbo RPC 实例，再剔除不健康/禁用/零权重僵尸节点，
 *     彻底杜绝灰度池仅剩僵尸节点时跳过基线降级或 4210 而在加权层触发 503；</li>
 *     <li>客户端实例缓存 TTL 由父容器 {@code AtengTrafficLoadBalancerAutoConfiguration} 的
 *     {@code static BeanPostProcessor} 就地对齐全局 {@code LoadBalancerCacheProperties}，避免子上下文注册无效副本；</li>
 *     <li>采用静态内部辅助类安全隔离 Nacos 可选依赖，无 Nacos 依赖时平滑退化且零 ClassLoading 异常。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-29
 */
@Configuration(proxyBeanMethods = false)
public class AtengTrafficLoadBalancerClientConfiguration {

    private static final Logger log = LoggerFactory.getLogger(AtengTrafficLoadBalancerClientConfiguration.class);

    private static final String NACOS_NON_HTTP_DUBBO_SUPPLIER_CLASS =
            "io.github.atengk.cloud.nacos.loadbalancer.NonHttpDubboServiceInstanceListSupplier";
    private static final String NACOS_ZONE_PREFERENCE_SUPPLIER_CLASS =
            "io.github.atengk.cloud.nacos.loadbalancer.ZonePreferenceServiceInstanceListSupplier";
    private static final String NACOS_WARMUP_LOADBALANCER_CLASS =
            "io.github.atengk.cloud.nacos.loadbalancer.NacosWarmupLoadBalancer";

    @Bean
    @org.springframework.context.annotation.Primary
    @ConditionalOnMissingBean
    public ServiceInstanceListSupplier serviceInstanceListSupplier(
            ConfigurableApplicationContext context,
            ObjectProvider<AtengTrafficProperties> propertiesProvider) {
        AtengTrafficProperties trafficProperties = propertiesProvider.getIfAvailable();
        if (trafficProperties == null) {
            trafficProperties = new AtengTrafficProperties();
        }

        // 1. 底层服务发现与可选缓存层（父容器全局 CacheManager TTL 已对齐至 3s）
        ServiceInstanceListSupplierBuilder builder = ServiceInstanceListSupplier.builder();
        if (hasReactiveDiscoveryClient(context)) {
            builder.withDiscoveryClient();
        } else {
            builder.withBlockingDiscoveryClient();
        }
        boolean cacheEnabled = context.getEnvironment().getProperty("spring.cloud.loadbalancer.cache.enabled", Boolean.class, true);
        if (cacheEnabled) {
            builder.withCaching();
        }
        ServiceInstanceListSupplier cachingSupplier = builder.build(context);

        // 2. 前置协议剥离级（L0）：过滤 Nacos 同名服务下非 HTTP 的纯 Dubbo 应用级实例
        ServiceInstanceListSupplier httpOnlySupplier = decorateWithNonHttpDubboFilter(cachingSupplier, context);

        // 3. 可路由健康防线（L0.5）：前置剔除不健康、禁用与零权重僵尸节点，并支持重试避让
        ServiceInstanceListSupplier routableHealthSupplier =
                new TrafficRoutableHealthServiceInstanceListSupplier(httpOnlySupplier);

        // 4. 业务灰度版本隔离级（L1）：按 X-Traffic-Tag 锁定版本池，未染色走基线，全下线按策略平滑降级或 4210 阻断
        TrafficMetricsManager metricsManager = null;
        try {
            metricsManager = context.getBeanProvider(TrafficMetricsManager.class).getIfAvailable();
        } catch (Throwable ex) {
            log.trace("[ateng-cloud-traffic] LoadBalancer 子上下文获取 TrafficMetricsManager 回退: {}", ex.getMessage());
        }
        ServiceInstanceListSupplier trafficSupplier =
                new TrafficTagServiceInstanceListSupplier(routableHealthSupplier, trafficProperties, metricsManager);

        // 5. 拓扑机房亲和级（L2）：在版本隔离池内优先筛选同机房健康实例，本机房全宕平滑跨区容灾
        return decorateWithZonePreference(trafficSupplier, context);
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
            log.trace("[ateng-cloud-traffic] Probing ReactiveDiscoveryClient failed, falling back to false: {}", ex.getMessage());
            return false;
        }
    }

    private ServiceInstanceListSupplier decorateWithZonePreference(
            ServiceInstanceListSupplier delegate,
            ConfigurableApplicationContext context) {
        if (isNacosClassPresent(context, NACOS_ZONE_PREFERENCE_SUPPLIER_CLASS)) {
            return NacosZonePreferenceSupplierHelper.wrap(delegate, context);
        }
        LoadBalancerZoneConfig zoneConfig = context.getBeanProvider(LoadBalancerZoneConfig.class).getIfAvailable();
        if (zoneConfig != null && StringUtils.hasText(zoneConfig.getZone())) {
            return new org.springframework.cloud.loadbalancer.core.ZonePreferenceServiceInstanceListSupplier(delegate, zoneConfig);
        }
        return delegate;
    }

    /**
     * 实例选择与平滑预热加权轮询级（L3）
     */
    @Bean
    @ConditionalOnMissingBean
    public ReactorLoadBalancer<ServiceInstance> reactorLoadBalancer(
            ConfigurableApplicationContext context,
            Environment environment,
            LoadBalancerClientFactory loadBalancerClientFactory) {
        String name = environment.getProperty(LoadBalancerClientFactory.PROPERTY_NAME);
        if (isNacosClassPresent(context, NACOS_WARMUP_LOADBALANCER_CLASS)) {
            log.debug("[ateng-cloud-traffic] 接入 NacosWarmupLoadBalancer 平滑预热加权选择器 [serviceId={}]", name);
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
                : AtengTrafficLoadBalancerClientConfiguration.class.getClassLoader();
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
