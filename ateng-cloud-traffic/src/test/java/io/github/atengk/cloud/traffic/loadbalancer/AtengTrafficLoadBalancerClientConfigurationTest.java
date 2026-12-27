package io.github.atengk.cloud.traffic.loadbalancer;

import io.github.atengk.cloud.nacos.loadbalancer.NacosWarmupLoadBalancer;
import io.github.atengk.cloud.nacos.loadbalancer.NonHttpDubboServiceInstanceListSupplier;
import io.github.atengk.cloud.nacos.loadbalancer.ZonePreferenceServiceInstanceListSupplier;
import io.github.atengk.cloud.nacos.properties.AtengNacosProperties;
import io.github.atengk.cloud.traffic.autoconfigure.AtengTrafficLoadBalancerAutoConfiguration;
import io.github.atengk.cloud.traffic.exception.TrafficRoutingException;
import io.github.atengk.cloud.traffic.properties.AtengTrafficProperties;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.FilteredClassLoader;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.cloud.client.DefaultServiceInstance;
import org.springframework.cloud.client.ServiceInstance;
import org.springframework.cloud.client.discovery.DiscoveryClient;
import org.springframework.cloud.client.discovery.simple.SimpleDiscoveryClient;
import org.springframework.cloud.client.discovery.simple.SimpleDiscoveryProperties;
import org.springframework.cloud.client.loadbalancer.DefaultRequest;
import org.springframework.cloud.loadbalancer.cache.LoadBalancerCacheProperties;
import org.springframework.cloud.loadbalancer.config.LoadBalancerCacheAutoConfiguration;
import org.springframework.cloud.loadbalancer.core.ReactorLoadBalancer;
import org.springframework.cloud.loadbalancer.core.RoundRobinLoadBalancer;
import org.springframework.cloud.loadbalancer.core.ServiceInstanceListSupplier;
import org.springframework.cloud.loadbalancer.support.LoadBalancerClientFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 负载均衡客户端子上下文自动装配单元测试
 *
 * @author Ateng
 * @since 2026-10-29
 */
class AtengTrafficLoadBalancerClientConfigurationTest {

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withUserConfiguration(TestDiscoveryConfig.class, AtengTrafficLoadBalancerClientConfiguration.class)
            .withPropertyValues(
                    "spring.cloud.loadbalancer.client.name=test-service",
                    "loadbalancer.client.name=test-service"
            );

    @Test
    @DisplayName("测试客户端子上下文正确装配复合责任链（ZonePreference -> TrafficTag -> RoutableHealth -> NonHttpDubbo）与轮询选择器")
    void testClientContextBeans() {
        contextRunner.run(context -> {
            assertThat(context).hasSingleBean(ServiceInstanceListSupplier.class);
            ServiceInstanceListSupplier supplier = context.getBean(ServiceInstanceListSupplier.class);
            // 验证责任链结构：ZonePreference -> TrafficTag -> TrafficRoutableHealth -> NonHttpDubbo -> Caching
            assertThat(supplier).isInstanceOf(ZonePreferenceServiceInstanceListSupplier.class);
            ZonePreferenceServiceInstanceListSupplier zoneSupplier = (ZonePreferenceServiceInstanceListSupplier) supplier;
            assertThat(zoneSupplier.getDelegate()).isInstanceOf(TrafficTagServiceInstanceListSupplier.class);
            TrafficTagServiceInstanceListSupplier trafficSupplier = (TrafficTagServiceInstanceListSupplier) zoneSupplier.getDelegate();
            assertThat(trafficSupplier.getDelegate()).isInstanceOf(TrafficRoutableHealthServiceInstanceListSupplier.class);
            TrafficRoutableHealthServiceInstanceListSupplier healthSupplier =
                    (TrafficRoutableHealthServiceInstanceListSupplier) trafficSupplier.getDelegate();
            assertThat(healthSupplier.getDelegate()).isInstanceOf(NonHttpDubboServiceInstanceListSupplier.class);

            assertThat(context).hasSingleBean(ReactorLoadBalancer.class);
            assertThat(context.getBean(ReactorLoadBalancer.class)).isInstanceOf(NacosWarmupLoadBalancer.class);
            // 子上下文不再注册无效的 LoadBalancerCacheProperties 副本，由父容器 BeanPostProcessor 统一收敛
            assertThat(context).doesNotHaveBean(LoadBalancerCacheProperties.class);
        });
    }

    @Test
    @DisplayName("测试父容器 BeanPostProcessor 对齐全局 LoadBalancerCacheProperties 默认 3s 与自定义 TTL 且尊重显式 Spring 配置")
    void testCustomCacheTtlBinding() {
        ApplicationContextRunner parentRunner = new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(
                        AtengTrafficLoadBalancerAutoConfiguration.class,
                        LoadBalancerCacheAutoConfiguration.class
                ));

        parentRunner.run(context -> {
            LoadBalancerCacheProperties cacheProps = context.getBean(LoadBalancerCacheProperties.class);
            assertThat(cacheProps.getTtl()).isEqualTo(Duration.ofSeconds(3));
        });

        parentRunner.withPropertyValues("ateng.cloud.traffic.cache-ttl=10s").run(context -> {
            LoadBalancerCacheProperties cacheProps = context.getBean(LoadBalancerCacheProperties.class);
            assertThat(cacheProps.getTtl()).isEqualTo(Duration.ofSeconds(10));
        });

        parentRunner.withPropertyValues(
                "ateng.cloud.traffic.cache-ttl=10s",
                "spring.cloud.loadbalancer.cache.ttl=25s"
        ).run(context -> {
            LoadBalancerCacheProperties cacheProps = context.getBean(LoadBalancerCacheProperties.class);
            assertThat(cacheProps.getTtl()).isEqualTo(Duration.ofSeconds(25));
        });
    }

    @Test
    @DisplayName("全灰度 HTTP 与未染色纯 Dubbo 实例共存：前置剥离 Dubbo 实例，基线与强隔离语义零误判")
    void testGrayHttpAndUntaggedDubboCoexistenceAndStrictLane() {
        ServiceInstance grayHttp = new DefaultServiceInstance(
                "http-gray-v2", "test-service", "10.0.0.10", 8080, false,
                Map.of(
                        "preserved.register.source", "SPRING_CLOUD",
                        "tag", "v2",
                        "zone", "zone-a",
                        "nacos.weight", "1.0",
                        "nacos.healthy", "true"
                ));
        ServiceInstance untaggedDubbo = new DefaultServiceInstance(
                "dubbo-triple", "test-service", "10.0.0.20", 50051, false,
                Map.of(
                        "dubbo.endpoints", "[{\"port\":50051,\"protocol\":\"tri\"}]",
                        "dubbo.metadata.revision", "rev-1",
                        "zone", "zone-a",
                        "nacos.weight", "1.0",
                        "nacos.healthy", "true"
                ));

        DiscoveryClient mixedDiscoveryClient = stubDiscoveryClient("test-service", List.of(grayHttp, untaggedDubbo));

        new ApplicationContextRunner()
                .withUserConfiguration(AtengTrafficLoadBalancerClientConfiguration.class)
                .withBean(DiscoveryClient.class, () -> mixedDiscoveryClient)
                .withBean(LoadBalancerClientFactory.class,
                        () -> new LoadBalancerClientFactory(new org.springframework.cloud.client.loadbalancer.LoadBalancerClientsProperties()))
                .withBean(AtengTrafficProperties.class, AtengTrafficProperties::new)
                .withBean(AtengNacosProperties.class, AtengNacosProperties::new)
                .withPropertyValues(
                        "spring.cloud.loadbalancer.client.name=test-service",
                        "loadbalancer.client.name=test-service",
                        "spring.cloud.loadbalancer.zone=zone-a"
                )
                .run(context -> {
                    ServiceInstanceListSupplier supplier = context.getBean(ServiceInstanceListSupplier.class);
                    // 未染色基线请求：前置已剔除 Dubbo 实例，不误选为基线节点
                    List<ServiceInstance> baselineResult = supplier.get(new DefaultRequest<>()).blockFirst();
                    assertThat(baselineResult)
                            .extracting(ServiceInstance::getInstanceId)
                            .containsExactly("http-gray-v2");

                    // 灰度请求命中 v2 HTTP 实例
                    List<ServiceInstance> grayResult = supplier.get(new DefaultRequest<>("v2")).blockFirst();
                    assertThat(grayResult)
                            .extracting(ServiceInstance::getInstanceId)
                            .containsExactly("http-gray-v2");
                });

        // 仅存在纯 Dubbo 实例且启用严格泳道隔离 -> 前置清空后触发 4210 Fail-Fast 阻断
        DiscoveryClient onlyDubboClient = stubDiscoveryClient("test-service", List.of(untaggedDubbo));
        AtengTrafficProperties strictTrafficProps = new AtengTrafficProperties();
        strictTrafficProps.setStrictLane(true);

        new ApplicationContextRunner()
                .withUserConfiguration(AtengTrafficLoadBalancerClientConfiguration.class)
                .withBean(DiscoveryClient.class, () -> onlyDubboClient)
                .withBean(LoadBalancerClientFactory.class,
                        () -> new LoadBalancerClientFactory(new org.springframework.cloud.client.loadbalancer.LoadBalancerClientsProperties()))
                .withBean(AtengTrafficProperties.class, () -> strictTrafficProps)
                .withPropertyValues(
                        "spring.cloud.loadbalancer.client.name=test-service",
                        "loadbalancer.client.name=test-service",
                        "spring.cloud.loadbalancer.zone=zone-a"
                )
                .run(context -> {
                    ServiceInstanceListSupplier supplier = context.getBean(ServiceInstanceListSupplier.class);
                    assertThatThrownBy(() -> supplier.get(new DefaultRequest<>("v2")).blockFirst())
                            .isInstanceOf(TrafficRoutingException.class);
                });

        // 显式关闭排除开关时回退不过滤
        new ApplicationContextRunner()
                .withUserConfiguration(AtengTrafficLoadBalancerClientConfiguration.class)
                .withBean(DiscoveryClient.class, () -> onlyDubboClient)
                .withBean(LoadBalancerClientFactory.class,
                        () -> new LoadBalancerClientFactory(new org.springframework.cloud.client.loadbalancer.LoadBalancerClientsProperties()))
                .withBean(AtengTrafficProperties.class, AtengTrafficProperties::new)
                .withPropertyValues(
                        "spring.cloud.loadbalancer.client.name=test-service",
                        "loadbalancer.client.name=test-service",
                        "spring.cloud.loadbalancer.zone=zone-a",
                        "ateng.cloud.nacos.loadbalancer.exclude-non-http-dubbo-instances=false"
                )
                .run(context -> {
                    ServiceInstanceListSupplier supplier = context.getBean(ServiceInstanceListSupplier.class);
                    assertThat(supplier.get(new DefaultRequest<>()).blockFirst())
                            .extracting(ServiceInstance::getInstanceId)
                            .containsExactly("dubbo-triple");
                });
    }

    @Test
    @DisplayName("类路径缺失 ateng-cloud-nacos 依赖时三层责任链仍可零异常装配并回退 RoundRobinLoadBalancer")
    void testGracefulDegradationWithoutNacosDependency() {
        new ApplicationContextRunner()
                .withClassLoader(new FilteredClassLoader("io.github.atengk.cloud.nacos"))
                .withUserConfiguration(TestDiscoveryConfig.class, AtengTrafficLoadBalancerClientConfiguration.class)
                .withPropertyValues(
                        "spring.cloud.loadbalancer.client.name=test-service",
                        "loadbalancer.client.name=test-service"
                )
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(ServiceInstanceListSupplier.class);
                    assertThat(context.getBean(ServiceInstanceListSupplier.class))
                            .isInstanceOf(TrafficTagServiceInstanceListSupplier.class);
                    assertThat(context).hasSingleBean(ReactorLoadBalancer.class);
                    assertThat(context.getBean(ReactorLoadBalancer.class))
                            .isInstanceOf(RoundRobinLoadBalancer.class);
                });
    }

    private static DiscoveryClient stubDiscoveryClient(String targetServiceId, List<ServiceInstance> instances) {
        return new DiscoveryClient() {
            @Override
            public String description() {
                return "stub-discovery-client";
            }

            @Override
            public List<ServiceInstance> getInstances(String serviceId) {
                return targetServiceId.equals(serviceId) ? instances : List.of();
            }

            @Override
            public List<String> getServices() {
                return List.of(targetServiceId);
            }
        };
    }

    @Configuration(proxyBeanMethods = false)
    static class TestDiscoveryConfig {

        @Bean
        public DiscoveryClient discoveryClient() {
            return new SimpleDiscoveryClient(new SimpleDiscoveryProperties());
        }

        @Bean
        public LoadBalancerClientFactory loadBalancerClientFactory() {
            return new LoadBalancerClientFactory(new org.springframework.cloud.client.loadbalancer.LoadBalancerClientsProperties());
        }

        @Bean
        public AtengTrafficProperties atengTrafficProperties() {
            return new AtengTrafficProperties();
        }
    }
}
