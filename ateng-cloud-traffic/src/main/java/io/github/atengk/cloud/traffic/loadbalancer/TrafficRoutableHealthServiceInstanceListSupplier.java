package io.github.atengk.cloud.traffic.loadbalancer;

import io.github.atengk.cloud.traffic.constant.TrafficConstants;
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

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Spring Cloud LoadBalancer 可路由健康防线（Routable Health Guard）
 *
 * <p>位于协议剥离层（{@code NonHttpDubboServiceInstanceListSupplier}）之后、灰度标签隔离层
 * （{@link TrafficTagServiceInstanceListSupplier}）之前，提前剔除以下不可路由僵尸节点：
 * <ul>
 *     <li>{@code nacos.healthy = "false"}（不健康实例）；</li>
 *     <li>{@code nacos.enabled = "false"} 或 {@code enabled = "false"}（人工下线/禁用实例）；</li>
 *     <li>{@code nacos.weight <= 0} / {@code NaN} / {@code Infinity} 或非法非数值权重（零权重摘流实例）。</li>
 * </ul>
 * 同时支持按请求属性 {@link TrafficConstants#ATTR_RETRY_EXCLUDED_INSTANCES} 执行重试失败实例避让
 * （若避让后健康池为空，则平滑回退至完整健康池，杜绝因单次重试耗尽引发无节点可用）。</p>
 *
 * <p><b>核心架构价值</b>：当目标灰度池仅剩零权重或不健康僵尸节点时，本层将其前置清除，使下一层
 * {@link TrafficTagServiceInstanceListSupplier} 立即判定灰度池为空并正确触发平滑降级至健康基线
 * 或严格泳道 {@code 4210} 阻断，彻底根治「僵尸节点骗过灰度层后在加权层被滤空引发 503」故障。</p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class TrafficRoutableHealthServiceInstanceListSupplier extends DelegatingServiceInstanceListSupplier {

    private static final Logger log = LoggerFactory.getLogger(TrafficRoutableHealthServiceInstanceListSupplier.class);

    private static final String META_NACOS_HEALTHY = "nacos.healthy";
    private static final String META_NACOS_WEIGHT = "nacos.weight";
    private static final String META_NACOS_ENABLED = "nacos.enabled";
    private static final String META_ENABLED = "enabled";

    public TrafficRoutableHealthServiceInstanceListSupplier(ServiceInstanceListSupplier delegate) {
        super(delegate);
    }

    @Override
    public Flux<List<ServiceInstance>> get() {
        return getDelegate().get().map(instances -> filterRoutable(instances, null));
    }

    @Override
    public Flux<List<ServiceInstance>> get(Request request) {
        Set<String> excludedIds = extractExcludedInstances(request);
        return getDelegate().get(request).map(instances -> filterRoutable(instances, excludedIds));
    }

    /**
     * 过滤不可路由僵尸节点并应用可选的失败实例避让集合
     *
     * @param instances   上游实例列表
     * @param excludedIds 可选重试避让实例标识集合（匹配 {@code instanceId} 或 {@code host:port}）
     * @return 可路由健康实例列表（永不为 null）
     */
    public List<ServiceInstance> filterRoutable(@Nullable List<ServiceInstance> instances,
                                                @Nullable Set<String> excludedIds) {
        if (instances == null || instances.isEmpty()) {
            return Collections.emptyList();
        }

        // 1. 前置剔除不健康、禁用与零权重/异常权重僵尸节点
        List<ServiceInstance> healthy = new ArrayList<>(instances.size());
        for (ServiceInstance instance : instances) {
            if (isRoutableInstance(instance)) {
                healthy.add(instance);
            }
        }
        if (healthy.isEmpty()) {
            return Collections.emptyList();
        }

        // 2. 应用可选重试失败实例避让（全量命中避让时平滑保底返回健康全集）
        if (excludedIds != null && !excludedIds.isEmpty()) {
            List<ServiceInstance> preferred = new ArrayList<>(healthy.size());
            for (ServiceInstance instance : healthy) {
                if (!isExcluded(instance, excludedIds)) {
                    preferred.add(instance);
                }
            }
            if (!preferred.isEmpty()) {
                return Collections.unmodifiableList(preferred);
            }
        }

        return Collections.unmodifiableList(healthy);
    }

    /**
     * 判断单个服务实例是否具备可路由健康态
     *
     * @param instance 服务实例
     * @return true 表示健康可承接流量，false 表示僵尸节点应前置剔除
     */
    public static boolean isRoutableInstance(@Nullable ServiceInstance instance) {
        if (instance == null) {
            return false;
        }
        Map<String, String> meta = instance.getMetadata();
        if (meta == null || meta.isEmpty()) {
            return true;
        }

        String healthyFlag = meta.get(META_NACOS_HEALTHY);
        if (StringUtils.hasText(healthyFlag) && "false".equalsIgnoreCase(healthyFlag.trim())) {
            return false;
        }

        String nacosEnabled = meta.get(META_NACOS_ENABLED);
        if (StringUtils.hasText(nacosEnabled) && "false".equalsIgnoreCase(nacosEnabled.trim())) {
            return false;
        }

        String enabled = meta.get(META_ENABLED);
        if (StringUtils.hasText(enabled) && "false".equalsIgnoreCase(enabled.trim())) {
            return false;
        }

        String weightStr = meta.get(META_NACOS_WEIGHT);
        if (StringUtils.hasText(weightStr)) {
            try {
                double weight = Double.parseDouble(weightStr.trim());
                if (!Double.isFinite(weight) || weight <= 0.0d) {
                    return false;
                }
            } catch (NumberFormatException ex) {
                if (log.isDebugEnabled()) {
                    log.debug("[TrafficRoutableHealth] 实例 nacos.weight 数值非法，按不可路由处理 [instanceId={}, weight='{}']",
                            instance.getInstanceId(), weightStr);
                }
                return false;
            }
        }

        return true;
    }

    private static boolean isExcluded(ServiceInstance instance, Set<String> excludedIds) {
        String instanceId = instance.getInstanceId();
        if (StringUtils.hasText(instanceId) && excludedIds.contains(instanceId.trim())) {
            return true;
        }
        String hostPort = instance.getHost() + ":" + instance.getPort();
        return excludedIds.contains(hostPort);
    }

    @Nullable
    private static Set<String> extractExcludedInstances(@Nullable Request<?> request) {
        if (request == null || !(request.getContext() instanceof RequestDataContext dataContext)) {
            return null;
        }
        RequestData clientRequest = dataContext.getClientRequest();
        if (clientRequest == null || clientRequest.getAttributes() == null) {
            return null;
        }
        Object attr = clientRequest.getAttributes().get(TrafficConstants.ATTR_RETRY_EXCLUDED_INSTANCES);
        if (attr == null) {
            return null;
        }
        Set<String> result = new HashSet<>();
        if (attr instanceof Collection<?> col) {
            for (Object item : col) {
                if (item != null && StringUtils.hasText(String.valueOf(item))) {
                    result.add(String.valueOf(item).trim());
                }
            }
        } else if (attr instanceof String s && StringUtils.hasText(s)) {
            for (String token : s.split(",")) {
                if (StringUtils.hasText(token)) {
                    result.add(token.trim());
                }
            }
        }
        return result.isEmpty() ? null : result;
    }
}
