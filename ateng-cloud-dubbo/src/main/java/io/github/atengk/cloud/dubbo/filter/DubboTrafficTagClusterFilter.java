package io.github.atengk.cloud.dubbo.filter;

import io.github.atengk.cloud.dubbo.properties.AtengDubboProperties;
import io.github.atengk.cloud.dubbo.properties.AtengDubboTrafficProperties;
import io.github.atengk.cloud.dubbo.support.DubboAttachmentSupport;
import io.github.atengk.cloud.dubbo.support.DubboPropertiesHolder;
import io.github.atengk.cloud.dubbo.support.DubboTrafficPropagationSupport;
import org.apache.dubbo.common.constants.CommonConstants;
import org.apache.dubbo.common.extension.Activate;
import org.apache.dubbo.rpc.BaseFilter;
import org.apache.dubbo.rpc.Constants;
import org.apache.dubbo.rpc.Invocation;
import org.apache.dubbo.rpc.Invoker;
import org.apache.dubbo.rpc.Result;
import org.apache.dubbo.rpc.RpcException;
import org.apache.dubbo.rpc.cluster.filter.ClusterFilter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.core.env.Environment;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;

import java.util.Arrays;
import java.util.List;

/**
 * Dubbo 消费端集群层金丝雀流量染色与标签路由前置注入过滤器 ({@link ClusterFilter})
 * <p>
 * 严格运行在 {@code AbstractClusterInvoker} 与 Dubbo 3 {@code TagStateRouter} 路由选址之前（{@code order = -9800}）：
 * 1. 从 {@code TrafficContextHolder}、MDC 或本次显式 {@link Invocation} 提取灰度流量标签（对齐 {@code ateng.cloud.traffic.*}）；
 * 2. 在 {@code TagStateRouter} 选址前将 {@code dubbo.tag}、{@code dubbo.force.tag} 与流量泳道三元组注入 {@link Invocation}，
 *    确保多实例集群下精准命中灰度 Provider 实例并在无灰度实例时按 {@code tag-force} 执行平滑降级或强隔离阻断；
 * 3. 在 {@code onResponse}/{@code onError} 对称清理 {@code ClientAttachment} 防止同线程跨调用染色串扰。
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
@Activate(group = CommonConstants.CONSUMER, order = -9800)
public class DubboTrafficTagClusterFilter implements ClusterFilter, BaseFilter.Listener {

    private static final Logger log = LoggerFactory.getLogger(DubboTrafficTagClusterFilter.class);

    public static final String DEFAULT_TRAFFIC_TAG_HEADER = DubboTrafficPropagationSupport.TRAFFIC_TAG;
    static final String SHORT_TAG_KEY = "tag";
    static final String DUBBO_TAG_FORCE_KEY = "dubbo.tagforce";
    static final String TAG_FORCE_KEY = "tagforce";

    /**
     * 进程内传递至下游 {@link DubboTrafficTagFilter} 的集群层已注入标签快照，避免节点级过滤器将其误判为陈旧镜像残留
     */
    static final String CLUSTER_INJECTED_ROUTE_ATTR = DubboTrafficTagClusterFilter.class.getName() + ".ROUTE";

    private static final String[] BASE_MANAGED_KEYS = {
            CommonConstants.TAG_KEY,
            SHORT_TAG_KEY,
            Constants.FORCE_USE_TAG,
            DUBBO_TAG_FORCE_KEY,
            TAG_FORCE_KEY,
            DEFAULT_TRAFFIC_TAG_HEADER,
            DubboTrafficPropagationSupport.TRAFFIC_LANE,
            DubboTrafficPropagationSupport.TRAFFIC_RULE
    };

    @Override
    public Result invoke(Invoker<?> invoker, Invocation invocation) throws RpcException {
        AtengDubboProperties properties = DubboPropertiesHolder.get();
        Environment environment = DubboPropertiesHolder.getEnvironment();
        if (shouldSkip(invoker, properties, environment)) {
            return invoker.invoke(invocation);
        }

        AtengDubboTrafficProperties trafficProps = properties != null ? properties.getTraffic() : null;
        String headerName = DubboTrafficPropagationSupport.resolveTrafficHeaderName(environment, trafficProps);

        var trafficSnapshot = DubboTrafficPropagationSupport.getSnapshot(headerName);
        String tag = (trafficSnapshot != null && trafficSnapshot.hasTag())
                ? trafficSnapshot.tag()
                : resolveFallbackTrafficTag(invocation, headerName);

        if (!DubboAttachmentSupport.isValidAttachmentValue(tag) || isBaselineTrafficTag(tag)) {
            DubboAttachmentSupport.removeOutboundAttachments(invocation, getManagedKeys(headerName));
            if (invocation != null) {
                invocation.put(CLUSTER_INJECTED_ROUTE_ATTR, null);
            }
            return invoker.invoke(invocation);
        }

        String trimmedTag = tag.trim();
        boolean tagForce = resolveTagForce(invocation, trafficProps, invoker, environment, trimmedTag);
        String tagForceStr = String.valueOf(tagForce);

        if (log.isDebugEnabled()) {
            log.debug("[DUBBO-TRAFFIC-CLUSTER] 集群选址前注入灰度标签路由: tag={}, tagForce={}, headerName={}, service={}, method={}",
                    trimmedTag, tagForce, headerName,
                    DubboAttachmentSupport.resolveServiceName(invoker),
                    invocation != null ? invocation.getMethodName() : "unknown");
        }

        DubboAttachmentSupport.setOutboundAttachment(invocation, CommonConstants.TAG_KEY, trimmedTag);
        DubboAttachmentSupport.setOutboundAttachment(invocation, SHORT_TAG_KEY, trimmedTag);
        DubboAttachmentSupport.setOutboundAttachment(invocation, Constants.FORCE_USE_TAG, tagForceStr);
        DubboAttachmentSupport.setOutboundAttachment(invocation, DUBBO_TAG_FORCE_KEY, tagForceStr);
        DubboAttachmentSupport.setOutboundAttachment(invocation, TAG_FORCE_KEY, tagForceStr);
        DubboAttachmentSupport.setOutboundAttachment(invocation, headerName, trimmedTag);
        if (!DEFAULT_TRAFFIC_TAG_HEADER.equals(headerName)) {
            DubboAttachmentSupport.setOutboundAttachment(invocation, DEFAULT_TRAFFIC_TAG_HEADER, trimmedTag);
        }
        if (trafficSnapshot != null) {
            DubboAttachmentSupport.reconcileOutboundAttachment(
                    invocation, DubboTrafficPropagationSupport.TRAFFIC_LANE, trafficSnapshot.laneName());
            DubboAttachmentSupport.reconcileOutboundAttachment(
                    invocation, DubboTrafficPropagationSupport.TRAFFIC_RULE, trafficSnapshot.matchedRule());
        }
        if (invocation != null) {
            invocation.put(CLUSTER_INJECTED_ROUTE_ATTR, new InjectedRouteState(trimmedTag, tagForce, headerName));
        }

        return invoker.invoke(invocation);
    }

    @Override
    public void onResponse(Result appResponse, Invoker<?> invoker, Invocation invocation) {
        cleanupConsumerClientAttachments(invoker);
    }

    @Override
    public void onError(Throwable t, Invoker<?> invoker, Invocation invocation) {
        cleanupConsumerClientAttachments(invoker);
    }

    private void cleanupConsumerClientAttachments(Invoker<?> invoker) {
        AtengDubboProperties properties = DubboPropertiesHolder.get();
        Environment environment = DubboPropertiesHolder.getEnvironment();
        if (shouldSkip(invoker, properties, environment)) {
            return;
        }
        AtengDubboTrafficProperties trafficProps = properties != null ? properties.getTraffic() : null;
        String headerName = DubboTrafficPropagationSupport.resolveTrafficHeaderName(environment, trafficProps);
        DubboAttachmentSupport.removeClientAttachments(getManagedKeys(headerName));
    }

    private boolean shouldSkip(Invoker<?> invoker,
                               @Nullable AtengDubboProperties properties,
                               @Nullable Environment environment) {
        if (properties != null && !properties.isEnabled()) {
            return true;
        }
        AtengDubboTrafficProperties traffic = properties != null ? properties.getTraffic() : null;
        if (traffic != null && !traffic.isEnabled()) {
            return true;
        }
        if (!DubboTrafficPropagationSupport.isTrafficPropagationEnabled(environment)) {
            return true;
        }
        return DubboAttachmentSupport.isInjvmProtocol(invoker)
                || DubboAttachmentSupport.isExplicitProviderSide(invoker);
    }

    static String[] getManagedKeys(String headerName) {
        if (!StringUtils.hasText(headerName) || DEFAULT_TRAFFIC_TAG_HEADER.equals(headerName)) {
            return BASE_MANAGED_KEYS;
        }
        String[] keys = Arrays.copyOf(BASE_MANAGED_KEYS, BASE_MANAGED_KEYS.length + 1);
        keys[BASE_MANAGED_KEYS.length] = headerName;
        return keys;
    }

    @Nullable
    static String resolveFallbackTrafficTag(@Nullable Invocation invocation, String headerName) {
        String tag = MDC.get(headerName);
        if (!DubboAttachmentSupport.isValidAttachmentValue(tag)) {
            tag = MDC.get(DEFAULT_TRAFFIC_TAG_HEADER);
        }
        if (!DubboAttachmentSupport.isValidAttachmentValue(tag)) {
            tag = MDC.get("trafficTag");
        }
        if (!DubboAttachmentSupport.isValidAttachmentValue(tag)) {
            tag = MDC.get("traffic-tag");
        }
        if (!DubboAttachmentSupport.isValidAttachmentValue(tag) && invocation != null) {
            String invTag = invocation.getAttachment(headerName);
            if (DubboAttachmentSupport.isValidAttachmentValue(invTag)
                    && !DubboAttachmentSupport.isEchoedClientAttachment(invocation, headerName)) {
                tag = invTag;
            } else if (!DEFAULT_TRAFFIC_TAG_HEADER.equals(headerName)) {
                String defaultInvTag = invocation.getAttachment(DEFAULT_TRAFFIC_TAG_HEADER);
                if (DubboAttachmentSupport.isValidAttachmentValue(defaultInvTag)
                        && !DubboAttachmentSupport.isEchoedClientAttachment(invocation, DEFAULT_TRAFFIC_TAG_HEADER)) {
                    tag = defaultInvTag;
                }
            }
        }
        return DubboAttachmentSupport.isValidAttachmentValue(tag) ? tag : null;
    }

    static boolean resolveTagForce(@Nullable Invocation invocation, @Nullable AtengDubboTrafficProperties traffic) {
        return resolveTagForce(invocation, traffic, null, null, null);
    }

    /**
     * 解析是否启用 Dubbo 强隔离标签路由 ({@code dubbo.force.tag})：
     * 依次检查显式 Invocation 附件、{@code ateng.cloud.dubbo.traffic.tag-force}，
     * 并联动同步 {@code ateng.cloud.traffic.strict-lane}、{@code strict-lane-services}（匹配远端应用名与接口名）、
     * {@code strict-lane-tags} 以及 {@code fallback-to-default=false}。
     */
    static boolean resolveTagForce(@Nullable Invocation invocation,
                                   @Nullable AtengDubboTrafficProperties traffic,
                                   @Nullable Invoker<?> invoker,
                                   @Nullable Environment environment,
                                   @Nullable String activeTag) {
        if (invocation != null) {
            String explicitForce = findTagForceAttachment(invocation, true);
            if (explicitForce != null) {
                return Boolean.parseBoolean(explicitForce);
            }
            if (!isStaleRouteAttachmentEcho(invocation)) {
                String echoedForce = findTagForceAttachment(invocation, false);
                if (echoedForce != null) {
                    return Boolean.parseBoolean(echoedForce);
                }
            }
        }
        if (traffic != null && traffic.isTagForce()) {
            return true;
        }
        return isGlobalTrafficStrictLaneRequired(invoker, environment, activeTag);
    }

    private static boolean isGlobalTrafficStrictLaneRequired(@Nullable Invoker<?> invoker,
                                                             @Nullable Environment environment,
                                                             @Nullable String activeTag) {
        if (environment == null) {
            return false;
        }
        Boolean strictLane = environment.getProperty("ateng.cloud.traffic.strict-lane", Boolean.class);
        if (Boolean.TRUE.equals(strictLane)) {
            return true;
        }
        Boolean fallbackToDefault = environment.getProperty("ateng.cloud.traffic.fallback-to-default", Boolean.class);
        if (Boolean.FALSE.equals(fallbackToDefault)) {
            return true;
        }
        if (StringUtils.hasText(activeTag) && containsIgnoreCase(bindStringList(environment, "ateng.cloud.traffic.strict-lane-tags"), activeTag)) {
            return true;
        }
        List<String> strictServices = bindStringList(environment, "ateng.cloud.traffic.strict-lane-services");
        if (!strictServices.isEmpty() && invoker != null) {
            String remoteApp = invoker.getUrl() != null ? invoker.getUrl().getRemoteApplication() : null;
            if (containsIgnoreCase(strictServices, remoteApp)) {
                return true;
            }
            String interfaceName = DubboAttachmentSupport.resolveInterfaceName(invoker);
            if (containsIgnoreCase(strictServices, interfaceName)) {
                return true;
            }
            String serviceName = DubboAttachmentSupport.resolveServiceName(invoker);
            return containsIgnoreCase(strictServices, serviceName);
        }
        return false;
    }

    private static List<String> bindStringList(Environment environment, String propertyKey) {
        try {
            List<String> bound = Binder.get(environment)
                    .bind(propertyKey, Bindable.listOf(String.class))
                    .orElse(List.of());
            if (!bound.isEmpty()) {
                return bound;
            }
        } catch (Throwable ignored) {
            // Binder 绑定回退至逗号分隔字符串读取
        }
        String raw = environment.getProperty(propertyKey);
        if (!StringUtils.hasText(raw)) {
            return List.of();
        }
        return Arrays.stream(raw.split(","))
                .map(String::trim)
                .filter(StringUtils::hasText)
                .toList();
    }

    private static boolean containsIgnoreCase(List<String> candidates, @Nullable String target) {
        if (candidates == null || candidates.isEmpty() || !StringUtils.hasText(target)) {
            return false;
        }
        String normalized = target.trim();
        for (String candidate : candidates) {
            if (candidate != null && candidate.trim().equalsIgnoreCase(normalized)) {
                return true;
            }
        }
        return false;
    }

    static boolean isBaselineTrafficTag(@Nullable String tag) {
        if (!StringUtils.hasText(tag)) {
            return true;
        }
        String trimmed = tag.trim();
        return "default".equalsIgnoreCase(trimmed)
                || "baseline".equalsIgnoreCase(trimmed)
                || "none".equalsIgnoreCase(trimmed);
    }

    @Nullable
    private static String findTagForceAttachment(Invocation invocation, boolean requireNonEchoed) {
        String[] forceKeys = {Constants.FORCE_USE_TAG, DUBBO_TAG_FORCE_KEY, TAG_FORCE_KEY};
        for (String key : forceKeys) {
            String value = invocation.getAttachment(key);
            if (DubboAttachmentSupport.isValidAttachmentValue(value)
                    && (!requireNonEchoed || !DubboAttachmentSupport.isEchoedClientAttachment(invocation, key))) {
                return value.trim();
            }
        }
        return null;
    }

    private static boolean isStaleRouteAttachmentEcho(Invocation invocation) {
        if (!DubboAttachmentSupport.isEchoedClientAttachment(invocation, CommonConstants.TAG_KEY)
                || !DubboAttachmentSupport.isEchoedClientAttachment(invocation, SHORT_TAG_KEY)
                || !DubboAttachmentSupport.isEchoedClientAttachment(invocation, Constants.FORCE_USE_TAG)
                || !DubboAttachmentSupport.isEchoedClientAttachment(invocation, DUBBO_TAG_FORCE_KEY)
                || !DubboAttachmentSupport.isEchoedClientAttachment(invocation, TAG_FORCE_KEY)) {
            return false;
        }
        String tagKeyVal = invocation.getAttachment(CommonConstants.TAG_KEY).trim();
        String shortTagVal = invocation.getAttachment(SHORT_TAG_KEY).trim();
        String forceVal = invocation.getAttachment(Constants.FORCE_USE_TAG).trim();
        String dubboTagForceVal = invocation.getAttachment(DUBBO_TAG_FORCE_KEY).trim();
        String tagForceVal = invocation.getAttachment(TAG_FORCE_KEY).trim();
        return tagKeyVal.equals(shortTagVal)
                && forceVal.equals(dubboTagForceVal)
                && dubboTagForceVal.equals(tagForceVal);
    }

    record InjectedRouteState(String tag, boolean tagForce, String headerName) {
    }
}
