package io.github.atengk.cloud.nacos.loadbalancer;

import io.github.atengk.cloud.nacos.properties.AtengNacosProperties;
import org.springframework.cloud.client.ServiceInstance;
import org.springframework.cloud.client.loadbalancer.Request;
import org.springframework.cloud.loadbalancer.core.DelegatingServiceInstanceListSupplier;
import org.springframework.cloud.loadbalancer.core.ServiceInstanceListSupplier;
import org.springframework.core.env.Environment;
import org.springframework.lang.Nullable;
import reactor.core.publisher.Flux;

import java.util.Collections;
import java.util.List;

/**
 * Spring Cloud LoadBalancer 非 HTTP 纯 Dubbo 应用级实例前置过滤提供者
 *
 * <p>挂载于 {@code Caching} 与灰度隔离层之间，确保全灰度 HTTP 实例与未染色 Dubbo 实例共存场景下，
 * 上游灰度与机房选择器不会将纯 Dubbo RPC 节点误判为 HTTP 基线实例。</p>
 *
 * @author Ateng
 * @since 2026-11-29
 */
public class NonHttpDubboServiceInstanceListSupplier extends DelegatingServiceInstanceListSupplier {

    private final AtengNacosProperties properties;
    private final Environment environment;

    public NonHttpDubboServiceInstanceListSupplier(ServiceInstanceListSupplier delegate,
                                                   @Nullable AtengNacosProperties properties) {
        this(delegate, properties, null);
    }

    public NonHttpDubboServiceInstanceListSupplier(ServiceInstanceListSupplier delegate,
                                                   @Nullable AtengNacosProperties properties,
                                                   @Nullable Environment environment) {
        super(delegate);
        this.properties = properties;
        this.environment = environment;
    }

    @Override
    public Flux<List<ServiceInstance>> get() {
        return getDelegate().get().map(this::filterInstances);
    }

    @Override
    public Flux<List<ServiceInstance>> get(Request request) {
        return getDelegate().get(request).map(this::filterInstances);
    }

    /**
     * 根据防线配置过滤非 HTTP 的纯 Dubbo 应用级实例
     *
     * @param instances 原始候选实例列表
     * @return 过滤后的实例列表（保证非 null）
     */
    public List<ServiceInstance> filterInstances(@Nullable List<ServiceInstance> instances) {
        if (instances == null || instances.isEmpty()) {
            return Collections.emptyList();
        }
        if (!NonHttpDubboInstanceGuard.isExcludeEnabled(properties, environment)) {
            return instances;
        }
        return NonHttpDubboInstanceGuard.filterHttpInstances(instances, getServiceId());
    }
}
