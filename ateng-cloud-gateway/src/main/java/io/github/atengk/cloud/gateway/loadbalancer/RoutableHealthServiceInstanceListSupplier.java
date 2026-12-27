package io.github.atengk.cloud.gateway.loadbalancer;

import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.cloud.client.ServiceInstance;
import org.springframework.cloud.client.loadbalancer.Request;
import org.springframework.cloud.client.loadbalancer.RequestData;
import org.springframework.cloud.client.loadbalancer.RequestDataContext;
import org.springframework.cloud.loadbalancer.core.DelegatingServiceInstanceListSupplier;
import org.springframework.cloud.loadbalancer.core.ServiceInstanceListSupplier;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;
import reactor.core.publisher.Flux;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * 响应式网关可路由健康实例前置过滤器与重试死节点避让装饰器
 *
 * <p>严格置于 {@link GrayServiceInstanceListSupplier} 之前执行：
 * <ol>
 *     <li><b>剔除不健康与零权重僵尸节点</b>：过滤 Nacos 元数据中 {@code nacos.healthy=false} 或
 *     {@code nacos.weight<=0} 的实例，彻底消除“灰度池中仅存僵尸灰度节点导致灰度无法降级回基线”的严重缺陷；</li>
 *     <li><b>跨实例重试避让死节点</b>：读取 {@code AtengRetry} 写入请求属性 {@link GatewayConstants#ATTR_RETRY_EXCLUDED_INSTANCES}
 *     的已失败节点集合，优先剔除已建连失败实例，若全量实例均已失败则平滑回退保留健康池避免误伤。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class RoutableHealthServiceInstanceListSupplier extends DelegatingServiceInstanceListSupplier {

    private static final Logger log = LoggerFactory.getLogger(RoutableHealthServiceInstanceListSupplier.class);

    public RoutableHealthServiceInstanceListSupplier(ServiceInstanceListSupplier delegate) {
        super(delegate);
    }

    @Override
    public Flux<List<ServiceInstance>> get() {
        return getDelegate().get().map(instances -> filterRoutable(instances, null));
    }

    @Override
    public Flux<List<ServiceInstance>> get(Request request) {
        Set<String> excluded = extractExcludedInstances(request);
        return getDelegate().get(request).map(instances -> filterRoutable(instances, excluded));
    }

    /**
     * 过滤掉不健康/零权重实例，并按需避让本次重试已失败节点
     */
    public List<ServiceInstance> filterRoutable(@Nullable List<ServiceInstance> instances,
                                                @Nullable Set<String> excludedInstances) {
        if (instances == null || instances.isEmpty()) {
            return Collections.emptyList();
        }
        List<ServiceInstance> healthy = instances.stream()
                .filter(RoutableHealthServiceInstanceListSupplier::isRoutableHealthy)
                .toList();
        if (healthy.isEmpty()) {
            log.warn("[GatewayLB] 目标服务 [{}] 当前无健康且正权重的可路由实例 (rawCount={})",
                    getServiceId(), instances.size());
            return Collections.emptyList();
        }
        if (excludedInstances == null || excludedInstances.isEmpty() || healthy.size() == 1) {
            return Collections.unmodifiableList(healthy);
        }
        List<ServiceInstance> remaining = healthy.stream()
                .filter(inst -> !isExcluded(inst, excludedInstances))
                .toList();
        if (!remaining.isEmpty()) {
            log.debug("[GatewayLB] 重试已避让失败实例 [serviceId={}, excluded={}, remaining={}]",
                    getServiceId(), excludedInstances, remaining.size());
            return Collections.unmodifiableList(remaining);
        }
        return Collections.unmodifiableList(healthy);
    }

    /**
     * 判断单个服务实例是否健康且具备正权重
     */
    public static boolean isRoutableHealthy(@Nullable ServiceInstance instance) {
        if (instance == null) {
            return false;
        }
        Map<String, String> metadata = instance.getMetadata();
        if (metadata == null || metadata.isEmpty()) {
            return true;
        }
        String healthyStr = metadata.get("nacos.healthy");
        if (StringUtils.hasText(healthyStr) && "false".equalsIgnoreCase(healthyStr.trim())) {
            return false;
        }
        String weightStr = metadata.get("nacos.weight");
        if (StringUtils.hasText(weightStr)) {
            try {
                double weight = Double.parseDouble(weightStr.trim());
                if (weight <= 0.0d || Double.isNaN(weight)) {
                    return false;
                }
            } catch (NumberFormatException ignored) {
                // 非法权重文本按默认健康处理
            }
        }
        return true;
    }

    /**
     * 生成服务实例用于重试避让的稳定唯一键
     */
    public static String instanceKey(ServiceInstance instance) {
        if (instance == null) {
            return "";
        }
        if (StringUtils.hasText(instance.getInstanceId())) {
            return instance.getInstanceId().trim();
        }
        return instance.getHost() + ":" + instance.getPort();
    }

    private static boolean isExcluded(ServiceInstance instance, Set<String> excludedInstances) {
        String key = instanceKey(instance);
        if (StringUtils.hasText(key) && excludedInstances.contains(key)) {
            return true;
        }
        String hostPort = instance.getHost() + ":" + instance.getPort();
        return excludedInstances.contains(hostPort);
    }

    @SuppressWarnings("unchecked")
    @Nullable
    private static Set<String> extractExcludedInstances(@Nullable Request<?> request) {
        if (request == null || !(request.getContext() instanceof RequestDataContext dataContext)) {
            return null;
        }
        RequestData clientRequest = dataContext.getClientRequest();
        if (clientRequest == null || clientRequest.getAttributes() == null) {
            return null;
        }
        Object attr = clientRequest.getAttributes().get(GatewayConstants.ATTR_RETRY_EXCLUDED_INSTANCES);
        if (attr instanceof Set<?> set && !set.isEmpty()) {
            return (Set<String>) set;
        }
        return null;
    }
}
