package io.github.atengk.cloud.gateway.loadbalancer;

import io.github.atengk.cloud.gateway.properties.AtengGatewayProperties;
import io.github.atengk.cloud.nacos.loadbalancer.AtengNacosLoadBalancerClientConfiguration;
import io.github.atengk.cloud.nacos.loadbalancer.NacosWarmupLoadBalancer;
import io.github.atengk.cloud.nacos.loadbalancer.NonHttpDubboServiceInstanceListSupplier;
import io.github.atengk.cloud.nacos.loadbalancer.ZonePreferenceServiceInstanceListSupplier;
import io.github.atengk.cloud.nacos.properties.AtengNacosProperties;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.FilteredClassLoader;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.cloud.client.DefaultServiceInstance;
import org.springframework.cloud.client.ServiceInstance;
import org.springframework.cloud.client.discovery.ReactiveDiscoveryClient;
import org.springframework.cloud.client.loadbalancer.DefaultRequest;
import org.springframework.cloud.loadbalancer.cache.LoadBalancerCacheProperties;
import org.springframework.cloud.loadbalancer.core.ReactorLoadBalancer;
import org.springframework.cloud.loadbalancer.core.RoundRobinLoadBalancer;
import org.springframework.cloud.loadbalancer.core.ServiceInstanceListSupplier;
import org.springframework.cloud.loadbalancer.support.LoadBalancerClientFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import reactor.core.publisher.Flux;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

/**
 * {@link GrayLoadBalancerClientConfiguration} 客户端子上下文装配与消减竞态单元测试
 *
 * @author Ateng
 * @since 2026-10-29
 */
class GrayLoadBalancerClientConfigurationTest {

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withUserConfiguration(
                    TestParentMockConfig.class,
                    GrayLoadBalancerClientConfiguration.class
            )
            .withPropertyValues(
                    "spring.cloud.loadbalancer.client.name=test-service",
                    "spring.cloud.loadbalancer.zone=zone-a"
            );

    @Test
    @DisplayName("默认装配：网关客户端子上下文自动创建复合责任链提供者与 3s 缓存属性")
    void testDefaultChildContextBeans() {
        runner.run(context -> {
            assertThat(context).hasSingleBean(LoadBalancerCacheProperties.class);
            LoadBalancerCacheProperties cacheProperties = context.getBean(LoadBalancerCacheProperties.class);
            assertThat(cacheProperties.getTtl()).isEqualTo(Duration.ofSeconds(3));

            assertThat(context).hasSingleBean(ServiceInstanceListSupplier.class);
            ServiceInstanceListSupplier supplier = context.getBean(ServiceInstanceListSupplier.class);
            // 顶层应为 ZonePreferenceServiceInstanceListSupplier
            assertThat(supplier).isInstanceOf(ZonePreferenceServiceInstanceListSupplier.class);

            ZonePreferenceServiceInstanceListSupplier zoneSupplier = (ZonePreferenceServiceInstanceListSupplier) supplier;
            assertThat(zoneSupplier.resolveTargetZone()).isEqualTo("zone-a");
            // 第二层为 GrayServiceInstanceListSupplier，前置委托层为 NonHttpDubboServiceInstanceListSupplier
            assertThat(zoneSupplier.getDelegate()).isInstanceOf(GrayServiceInstanceListSupplier.class);
            GrayServiceInstanceListSupplier graySupplier = (GrayServiceInstanceListSupplier) zoneSupplier.getDelegate();
            assertThat(graySupplier.getDelegate()).isInstanceOf(NonHttpDubboServiceInstanceListSupplier.class);

            // 选择器为 NacosWarmupLoadBalancer
            assertThat(context).hasSingleBean(ReactorLoadBalancer.class);
            ReactorLoadBalancer<?> loadBalancer = context.getBean(ReactorLoadBalancer.class);
            assertThat(loadBalancer).isInstanceOf(NacosWarmupLoadBalancer.class);
        });
    }

    @Test
    @DisplayName("消减竞态：同时引入 AtengNacosLoadBalancerClientConfiguration 时平滑组合无 Bean 冲突")
    void testCoexistenceWithNacosClientConfiguration() {
        new ApplicationContextRunner()
                .withUserConfiguration(
                        TestParentMockConfig.class,
                        AtengNacosLoadBalancerClientConfiguration.class,
                        GrayLoadBalancerClientConfiguration.class
                )
                .withPropertyValues(
                        "spring.cloud.loadbalancer.client.name=order-service",
                        "spring.cloud.loadbalancer.zone=zone-b",
                        "ateng.cloud.nacos.loadbalancer.client-supplier-enabled=false"
                )
                .run(context -> {
                    // 严格断言：消除互斥抢占，ServiceInstanceListSupplier 依然唯一且由网关复合责任链接管
                    assertThat(context).hasSingleBean(ServiceInstanceListSupplier.class);
                    ServiceInstanceListSupplier supplier = context.getBean(ServiceInstanceListSupplier.class);
                    assertThat(supplier).isInstanceOf(ZonePreferenceServiceInstanceListSupplier.class);
                    ZonePreferenceServiceInstanceListSupplier zoneSupplier = (ZonePreferenceServiceInstanceListSupplier) supplier;
                    assertThat(zoneSupplier.getDelegate()).isInstanceOf(GrayServiceInstanceListSupplier.class);

                    // 选择器依然唯一且为 NacosWarmupLoadBalancer
                    assertThat(context).hasSingleBean(ReactorLoadBalancer.class);
                    assertThat(context.getBean(ReactorLoadBalancer.class)).isInstanceOf(NacosWarmupLoadBalancer.class);

                    // 缓存 TTL 依然收敛为 3s
                    assertThat(context).hasSingleBean(LoadBalancerCacheProperties.class);
                    assertThat(context.getBean(LoadBalancerCacheProperties.class).getTtl()).isEqualTo(Duration.ofSeconds(3));
                });
    }

    @Test
    @DisplayName("全灰度 HTTP 与未染色纯 Dubbo 实例共存：前置过滤剥离 Dubbo，基线流量绝不误选 Dubbo 实例")
    void testGrayHttpAndUntaggedDubboCoexistenceNeverSelectsDubboAsBaseline() {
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

        ReactiveDiscoveryClient discoveryClient = stubReactiveDiscoveryClient("test-service", List.of(grayHttp, untaggedDubbo));

        new ApplicationContextRunner()
                .withUserConfiguration(GrayLoadBalancerClientConfiguration.class)
                .withBean(AtengGatewayProperties.class, AtengGatewayProperties::new)
                .withBean(AtengNacosProperties.class, AtengNacosProperties::new)
                .withBean(ReactiveDiscoveryClient.class, () -> discoveryClient)
                .withBean(LoadBalancerClientFactory.class, () -> mock(LoadBalancerClientFactory.class))
                .withPropertyValues(
                        "spring.cloud.loadbalancer.client.name=test-service",
                        "loadbalancer.client.name=test-service",
                        "spring.cloud.loadbalancer.zone=zone-a"
                )
                .run(context -> {
                    ServiceInstanceListSupplier supplier = context.getBean(ServiceInstanceListSupplier.class);
                    // 1. 未染色基线请求：前置已剔除纯 Dubbo 实例，Gray 层保底返回仅有的 HTTP 实例而非 Dubbo
                    List<ServiceInstance> baselineResult = supplier.get(new DefaultRequest<>()).blockFirst();
                    assertThat(baselineResult)
                            .extracting(ServiceInstance::getInstanceId)
                            .containsExactly("http-gray-v2");

                    // 2. 携带 v2 灰度标签请求：正常选中灰度 HTTP 实例
                    List<ServiceInstance> grayResult = supplier.get(new DefaultRequest<>("v2")).blockFirst();
                    assertThat(grayResult)
                            .extracting(ServiceInstance::getInstanceId)
                            .containsExactly("http-gray-v2");
                });
    }

    @Test
    @DisplayName("仅存在纯 Dubbo 实例时 Fail-Closed 返回空；关闭过滤开关时允许保留回退")
    void testOnlyDubboFailClosedAndExcludeSwitchOff() {
        ServiceInstance untaggedDubbo = new DefaultServiceInstance(
                "dubbo-triple", "test-service", "10.0.0.20", 50051, false,
                Map.of(
                        "dubbo.metadata-service.url-params", "{\"protocol\":\"tri\"}",
                        "zone", "zone-a",
                        "nacos.weight", "1.0",
                        "nacos.healthy", "true"
                ));
        ReactiveDiscoveryClient discoveryClient = stubReactiveDiscoveryClient("test-service", List.of(untaggedDubbo));

        // 默认开启防线 -> 返回空列表
        new ApplicationContextRunner()
                .withUserConfiguration(GrayLoadBalancerClientConfiguration.class)
                .withBean(AtengGatewayProperties.class, AtengGatewayProperties::new)
                .withBean(AtengNacosProperties.class, AtengNacosProperties::new)
                .withBean(ReactiveDiscoveryClient.class, () -> discoveryClient)
                .withBean(LoadBalancerClientFactory.class, () -> mock(LoadBalancerClientFactory.class))
                .withPropertyValues(
                        "spring.cloud.loadbalancer.client.name=test-service",
                        "loadbalancer.client.name=test-service",
                        "spring.cloud.loadbalancer.zone=zone-a"
                )
                .run(context -> {
                    ServiceInstanceListSupplier supplier = context.getBean(ServiceInstanceListSupplier.class);
                    assertThat(supplier.get(new DefaultRequest<>()).blockFirst()).isEmpty();
                });

        // 未注册 AtengNacosProperties Bean，但通过 Environment 关闭开关 -> 回退不过滤
        new ApplicationContextRunner()
                .withUserConfiguration(GrayLoadBalancerClientConfiguration.class)
                .withBean(AtengGatewayProperties.class, AtengGatewayProperties::new)
                .withBean(ReactiveDiscoveryClient.class, () -> discoveryClient)
                .withBean(LoadBalancerClientFactory.class, () -> mock(LoadBalancerClientFactory.class))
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
    @DisplayName("类路径缺失 ateng-cloud-nacos 依赖时网关负载均衡仍可零异常安全装配并回退 RoundRobinLoadBalancer")
    void testGracefulDegradationWithoutNacosDependency() {
        new ApplicationContextRunner()
                .withClassLoader(new FilteredClassLoader("io.github.atengk.cloud.nacos"))
                .withUserConfiguration(TestParentWithoutNacosConfig.class, GrayLoadBalancerClientConfiguration.class)
                .withPropertyValues(
                        "spring.cloud.loadbalancer.client.name=test-service",
                        "loadbalancer.client.name=test-service"
                )
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(ServiceInstanceListSupplier.class);
                    assertThat(context.getBean(ServiceInstanceListSupplier.class))
                            .isInstanceOf(GrayServiceInstanceListSupplier.class);
                    assertThat(context).hasSingleBean(ReactorLoadBalancer.class);
                    assertThat(context.getBean(ReactorLoadBalancer.class))
                            .isInstanceOf(RoundRobinLoadBalancer.class);
                });
    }

    private static ReactiveDiscoveryClient stubReactiveDiscoveryClient(String targetServiceId, List<ServiceInstance> instances) {
        return new ReactiveDiscoveryClient() {
            @Override
            public String description() {
                return "stub-reactive-discovery-client";
            }

            @Override
            public Flux<ServiceInstance> getInstances(String serviceId) {
                return targetServiceId.equals(serviceId) ? Flux.fromIterable(instances) : Flux.empty();
            }

            @Override
            public Flux<String> getServices() {
                return Flux.just(targetServiceId);
            }
        };
    }

    @Configuration(proxyBeanMethods = false)
    static class TestParentWithoutNacosConfig {
        @Bean
        public AtengGatewayProperties atengGatewayProperties() {
            return new AtengGatewayProperties();
        }

        @Bean
        public ReactiveDiscoveryClient reactiveDiscoveryClient() {
            return mock(ReactiveDiscoveryClient.class);
        }

        @Bean
        public LoadBalancerClientFactory loadBalancerClientFactory() {
            return mock(LoadBalancerClientFactory.class);
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class TestParentMockConfig {
        @Bean
        public AtengGatewayProperties atengGatewayProperties() {
            return new AtengGatewayProperties();
        }

        @Bean
        public AtengNacosProperties atengNacosProperties() {
            return new AtengNacosProperties();
        }

        @Bean
        public ReactiveDiscoveryClient reactiveDiscoveryClient() {
            return mock(ReactiveDiscoveryClient.class);
        }

        @Bean
        public LoadBalancerClientFactory loadBalancerClientFactory() {
            return mock(LoadBalancerClientFactory.class);
        }
    }
}
