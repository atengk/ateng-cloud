package io.github.atengk.cloud.traffic.loadbalancer;

import io.github.atengk.cloud.traffic.constant.TrafficConstants;
import io.github.atengk.cloud.traffic.context.TrafficContext;
import io.github.atengk.cloud.traffic.context.TrafficContextHolder;
import io.github.atengk.cloud.traffic.exception.TrafficRoutingException;
import io.github.atengk.cloud.traffic.metrics.TrafficMetricsManager;
import io.github.atengk.cloud.traffic.properties.AtengTrafficProperties;
import io.github.atengk.cloud.traffic.util.TrafficSanitizer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.cloud.client.ServiceInstance;
import org.springframework.cloud.client.loadbalancer.Request;
import org.springframework.cloud.client.loadbalancer.RequestData;
import org.springframework.cloud.client.loadbalancer.RequestDataContext;
import org.springframework.cloud.loadbalancer.core.DelegatingServiceInstanceListSupplier;
import org.springframework.cloud.loadbalancer.core.ServiceInstanceListSupplier;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;
import reactor.core.publisher.Flux;
import reactor.util.context.ContextView;

import java.util.Collections;
import java.util.List;
import java.util.Map;

/**
 * Spring Cloud LoadBalancer 东西向服务间调用流量染色与灰度版本隔离选择器
 *
 * <p>核心治理语义与选路标签解析优先级：
 * <ol>
 *     <li><b>标签提取优先级</b>：① 出站 {@link Request} 显式声明（{@link RequestData} Header / Attribute 或 {@code String} Context，
 *     显式覆盖优先级最高，且显式传入基线保留字时直接归基线不回退线程上下文） ➔
 *     ②（仅当 {@code lane-continuity=true}）Reactor {@link ContextView}（兼容 {@link TrafficContext} 与网关标准键
 *     {@code "ateng.gateway.trafficTag"}） ➔
 *     ③（仅当 {@code lane-continuity=true}）{@link TrafficContextHolder} 与 MDC 兜底；</li>
 *     <li><b>基线别名全链路归一化</b>：统一将空白、{@code default}、{@code baseline}、{@code none}（忽略大小写）识别为基线语义；</li>
 *     <li><b>容灾与金融级强隔离</b>：命中全局/服务级/标签级 {@code strict-lane} 策略时 Fail-Fast 抛出 {@link TrafficRoutingException}（4210）；
 *     否则按 {@code fallback-to-default} 平滑降级至基线实例，关闭降级时返回空列表并上报 {@code fallback_denied} 度量。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-29
 */
public class TrafficTagServiceInstanceListSupplier extends DelegatingServiceInstanceListSupplier {

    private static final Logger log = LoggerFactory.getLogger(TrafficTagServiceInstanceListSupplier.class);

    private final AtengTrafficProperties properties;
    private final TrafficMetricsManager metricsManager;

    public TrafficTagServiceInstanceListSupplier(ServiceInstanceListSupplier delegate,
                                                 AtengTrafficProperties properties) {
        this(delegate, properties, null);
    }

    public TrafficTagServiceInstanceListSupplier(ServiceInstanceListSupplier delegate,
                                                 AtengTrafficProperties properties,
                                                 @Nullable TrafficMetricsManager metricsManager) {
        super(delegate);
        this.properties = properties != null ? properties : new AtengTrafficProperties();
        this.metricsManager = metricsManager;
    }

    @Override
    public Flux<List<ServiceInstance>> get() {
        return Flux.deferContextual(ctxView -> {
            String tag = resolveTag(null, ctxView);
            return getDelegate().get().map(instances -> filterByTag(instances, tag));
        });
    }

    @Override
    public Flux<List<ServiceInstance>> get(Request request) {
        return Flux.deferContextual(ctxView -> {
            String tag = resolveTag(request, ctxView);
            return getDelegate().get(request).map(instances -> filterByTag(instances, tag));
        });
    }

    /**
     * 根据流量染色标签过滤目标服务实例
     *
     * @param instances 原始可用服务实例列表
     * @param tag       染色标签（可为 null 或基线保留字）
     * @return 过滤或降级后的可用服务实例列表
     */
    public List<ServiceInstance> filterByTag(List<ServiceInstance> instances, @Nullable String tag) {
        // 1. 若配置关闭了流量灰度治理，直接放行全量可用实例
        if (!properties.isEnabled()) {
            return instances != null ? instances : Collections.emptyList();
        }

        // 归一化基线保留字（空白 / default / baseline / none -> null）
        String effectiveTag = TrafficSanitizer.isBaselineTag(tag) ? null : tag.trim();

        // 2. 若下游全量可用实例列表为空
        if (instances == null || instances.isEmpty()) {
            if (effectiveTag != null) {
                failFastIfStrictLaneRequired(effectiveTag, "目标服务无可用实例");
            }
            return Collections.emptyList();
        }

        // 3. 若请求携带有效非基线灰度染色标签
        if (effectiveTag != null) {
            List<ServiceInstance> taggedInstances = instances.stream()
                    .filter(inst -> matchTag(inst, effectiveTag))
                    .toList();

            if (!taggedInstances.isEmpty()) {
                if (metricsManager != null) {
                    metricsManager.recordGrayHit(getServiceId(), effectiveTag);
                }
                if (log.isDebugEnabled()) {
                    log.debug("[TrafficLoadBalancer] 命中目标灰度节点 [serviceId={}, tag='{}', count={}]",
                            getServiceId(), TrafficSanitizer.sanitizeForLog(effectiveTag, 64), taggedInstances.size());
                }
                return Collections.unmodifiableList(taggedInstances);
            }

            // 灰度节点全部下线或不存在时的容灾处理（命中全局/服务级/标签级强隔离策略立即阻断）
            failFastIfStrictLaneRequired(effectiveTag, "目标灰度节点不存在");

            if (properties.isFallbackToDefault()) {
                if (metricsManager != null) {
                    metricsManager.recordFallback(getServiceId(), effectiveTag);
                }
                log.warn("[TrafficLoadBalancer] 目标灰度节点全下线，触发平滑降级至基线实例 [serviceId={}, tag='{}']",
                        getServiceId(), TrafficSanitizer.sanitizeForLog(effectiveTag, 64));
                return filterBaselineInstances(instances);
            } else {
                if (metricsManager != null) {
                    metricsManager.recordFallbackDenied(getServiceId(), effectiveTag);
                }
                log.warn("[TrafficLoadBalancer] 目标灰度节点全下线且未开启平滑降级，阻断调度 [serviceId={}, tag='{}']",
                        getServiceId(), TrafficSanitizer.sanitizeForLog(effectiveTag, 64));
                return Collections.emptyList();
            }
        }

        // 4. 未携带灰度标签（或归一化为基线）的普通流量，优先路由至基线实例
        if (metricsManager != null) {
            metricsManager.recordBaselineHit(getServiceId());
        }
        return filterBaselineInstances(instances);
    }

    /**
     * 判定是否触发多粒度严格泳道隔离（全局/服务名/标签），命中时记录监控指标并 Fail-Fast 抛出 TrafficRoutingException
     */
    private void failFastIfStrictLaneRequired(String trimmedTag, String reason) {
        if (!properties.isStrictLaneRequired(getServiceId(), trimmedTag)) {
            return;
        }
        if (metricsManager != null) {
            metricsManager.recordStrictBlocked(getServiceId(), trimmedTag);
        }
        log.warn("[TrafficLoadBalancer] {}且命中严格泳道隔离策略，直接阻断抛出异常 [serviceId={}, tag='{}']",
                reason, getServiceId(), TrafficSanitizer.sanitizeForLog(trimmedTag, 64));
        throw new TrafficRoutingException(getServiceId(), trimmedTag);
    }

    /**
     * 过滤基线默认实例（未配置 tag 或 tag 为 default / baseline / none 的实例）
     */
    private List<ServiceInstance> filterBaselineInstances(List<ServiceInstance> instances) {
        List<ServiceInstance> baselineInstances = instances.stream()
                .filter(this::isBaselineInstance)
                .toList();

        if (!baselineInstances.isEmpty()) {
            return Collections.unmodifiableList(baselineInstances);
        }

        // 若集群全量节点均带有特殊 tag，保底返回全体实例避免正常请求全灭
        return Collections.unmodifiableList(instances);
    }

    /**
     * 判定实例是否匹配指定的灰度标签
     */
    private boolean matchTag(ServiceInstance instance, String targetTag) {
        String instanceTag = extractInstanceTag(instance);
        return targetTag != null && targetTag.equalsIgnoreCase(instanceTag);
    }

    /**
     * 判定实例是否为基线实例（空白 / default / baseline / none 统一归一为基线）
     */
    private boolean isBaselineInstance(ServiceInstance instance) {
        return TrafficSanitizer.isBaselineTag(extractInstanceTag(instance));
    }

    /**
     * 从服务实例元数据中提取灰度染色标签（兼容 tag / traffic-tag / traffic.tag / gray）
     */
    @Nullable
    private String extractInstanceTag(ServiceInstance instance) {
        if (instance == null || instance.getMetadata() == null) {
            return null;
        }
        Map<String, String> meta = instance.getMetadata();
        String tag = meta.get(TrafficConstants.METADATA_TAG);
        if (!StringUtils.hasText(tag)) {
            tag = meta.get(TrafficConstants.METADATA_TAG_HYPHEN);
        }
        if (!StringUtils.hasText(tag)) {
            tag = meta.get(TrafficConstants.METADATA_TAG_DOT);
        }
        if (!StringUtils.hasText(tag)) {
            tag = meta.get(TrafficConstants.METADATA_GRAY);
        }
        return tag != null ? tag.trim() : null;
    }

    /**
     * 严格按优先级从多维调用上下文解析选路标签：
     * ① 出站 Request 显式 Header/Attribute 或 String Context（最高优先级，显式基线保留字阻断回退） ➔
     * ②（仅当 lane-continuity=true）Reactor ContextView（TrafficContext / ateng.gateway.trafficTag） ➔
     * ③（仅当 lane-continuity=true）TrafficContextHolder / MDC
     */
    @Nullable
    private String resolveTag(@Nullable Request<?> request, @Nullable ContextView ctxView) {
        // 1. 优先读取出站请求显式声明的标头或上下文
        if (request != null) {
            Object context = request.getContext();
            if (context instanceof String s && StringUtils.hasText(s)) {
                return TrafficSanitizer.isBaselineTag(s) ? null : s.trim();
            }
            if (context instanceof RequestDataContext dataContext) {
                String explicitTag = extractTagFromRequestData(dataContext.getClientRequest());
                if (explicitTag != null) {
                    return TrafficSanitizer.isBaselineTag(explicitTag) ? null : explicitTag;
                }
            }
        }

        // 2. 若已关闭跨跳泳道穿透，禁止隐式回退读取 Reactor Context 或线程上下文
        if (!properties.isLaneContinuity()) {
            return null;
        }

        // 3. 读取响应式 Reactor Context（兼容 TrafficContext 与网关标准字符串键）
        if (ctxView != null) {
            if (ctxView.hasKey(TrafficContext.class)) {
                TrafficContext reactiveCtx = ctxView.get(TrafficContext.class);
                if (reactiveCtx != null && reactiveCtx.hasTag()) {
                    String tag = reactiveCtx.getTag();
                    return TrafficSanitizer.isBaselineTag(tag) ? null : tag.trim();
                }
            }
            if (ctxView.hasKey(TrafficContext.class.getName())) {
                Object bridged = ctxView.get(TrafficContext.class.getName());
                if (bridged instanceof TrafficContext reactiveCtx && reactiveCtx.hasTag()) {
                    String tag = reactiveCtx.getTag();
                    return TrafficSanitizer.isBaselineTag(tag) ? null : tag.trim();
                }
            }
            if (ctxView.hasKey(TrafficConstants.GATEWAY_TRAFFIC_TAG_CONTEXT_KEY)) {
                Object gwTag = ctxView.get(TrafficConstants.GATEWAY_TRAFFIC_TAG_CONTEXT_KEY);
                if (gwTag instanceof String s && StringUtils.hasText(s)) {
                    return TrafficSanitizer.isBaselineTag(s) ? null : s.trim();
                }
            }
        }

        // 4. 兜底读取线程级 TrafficContextHolder 与 MDC
        String holderTag = TrafficContextHolder.getTag();
        if (StringUtils.hasText(holderTag)) {
            return TrafficSanitizer.isBaselineTag(holderTag) ? null : holderTag.trim();
        }
        String mdcTag = MDC.get(TrafficConstants.MDC_TRAFFIC_TAG);
        if (StringUtils.hasText(mdcTag)) {
            return TrafficSanitizer.isBaselineTag(mdcTag) ? null : mdcTag.trim();
        }
        return null;
    }

    /**
     * 从 RequestData 中安全解包提取显式流量染色标头或属性
     */
    @Nullable
    private String extractTagFromRequestData(@Nullable RequestData clientRequest) {
        if (clientRequest == null) {
            return null;
        }
        String headerName = properties.resolveHeaderName();
        if (clientRequest.getHeaders() != null) {
            String headerTag = clientRequest.getHeaders().getFirst(headerName);
            if (StringUtils.hasText(headerTag) && !"null".equalsIgnoreCase(headerTag.trim())) {
                return headerTag.trim();
            }
        }
        if (clientRequest.getAttributes() != null) {
            Object attrTag = clientRequest.getAttributes().get(headerName);
            if (attrTag == null && !TrafficConstants.HEADER_TRAFFIC_TAG.equals(headerName)) {
                attrTag = clientRequest.getAttributes().get(TrafficConstants.HEADER_TRAFFIC_TAG);
            }
            if (attrTag instanceof String s && StringUtils.hasText(s) && !"null".equalsIgnoreCase(s.trim())) {
                return s.trim();
            }
        }
        return null;
    }
}
