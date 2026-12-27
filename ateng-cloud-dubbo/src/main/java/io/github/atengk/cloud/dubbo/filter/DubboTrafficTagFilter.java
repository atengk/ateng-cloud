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
import org.apache.dubbo.rpc.Filter;
import org.apache.dubbo.rpc.Invocation;
import org.apache.dubbo.rpc.Invoker;
import org.apache.dubbo.rpc.Result;
import org.apache.dubbo.rpc.RpcException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.env.Environment;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;

/**
 * Dubbo 消费端节点级金丝雀流量染色兜底与强隔离防卫过滤器
 * <p>
 * 与集群层 {@link DubboTrafficTagClusterFilter} 协同工作：
 * 1. 多实例注册中心场景下，路由选址已由 {@link DubboTrafficTagClusterFilter} 在 {@code TagStateRouter} 前完成；
 * 2. 在直连 URL（无 ClusterRouter）或单节点调用场景下，提供全量标签注入、平滑降级与强隔离 Fail-Fast 兜底防卫：
 *    若显式启用 {@code tagForce=true} 且目标节点未命中灰度标签，立即阻断严禁流量越界。
 * </p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
@Activate(group = CommonConstants.CONSUMER, order = -8500)
public class DubboTrafficTagFilter implements Filter, BaseFilter.Listener {

    private static final Logger log = LoggerFactory.getLogger(DubboTrafficTagFilter.class);

    public static final String DEFAULT_TRAFFIC_TAG_HEADER = DubboTrafficPropagationSupport.TRAFFIC_TAG;

    @Override
    public Result invoke(Invoker<?> invoker, Invocation invocation) throws RpcException {
        AtengDubboProperties properties = DubboPropertiesHolder.get();
        Environment environment = DubboPropertiesHolder.getEnvironment();
        if (shouldSkipConsumerTraffic(invoker, properties, environment)) {
            return invoker.invoke(invocation);
        }

        AtengDubboTrafficProperties traffic = properties != null ? properties.getTraffic() : null;
        String headerName = DubboTrafficPropagationSupport.resolveTrafficHeaderName(environment, traffic);

        // 优先协同复用前置集群层 DubboTrafficTagClusterFilter 已判定的路由快照，杜绝被误判为陈旧 ClientAttachment 残留
        Object clusterStateObj = invocation != null ? invocation.get(DubboTrafficTagClusterFilter.CLUSTER_INJECTED_ROUTE_ATTR) : null;
        String tag;
        boolean tagForce;
        if (clusterStateObj instanceof DubboTrafficTagClusterFilter.InjectedRouteState clusterState) {
            tag = clusterState.tag();
            tagForce = clusterState.tagForce();
            headerName = clusterState.headerName();
        } else {
            var trafficSnapshot = DubboTrafficPropagationSupport.getSnapshot(headerName);
            tag = (trafficSnapshot != null && trafficSnapshot.hasTag())
                    ? trafficSnapshot.tag()
                    : DubboTrafficTagClusterFilter.resolveFallbackTrafficTag(invocation, headerName);
            if (!DubboAttachmentSupport.isValidAttachmentValue(tag)
                    || DubboTrafficTagClusterFilter.isBaselineTrafficTag(tag)) {
                DubboAttachmentSupport.removeOutboundAttachments(invocation, DubboTrafficTagClusterFilter.getManagedKeys(headerName));
                return invoker.invoke(invocation);
            }
            tagForce = DubboTrafficTagClusterFilter.resolveTagForce(invocation, traffic, invoker, environment, tag.trim());
        }

        String trimmedTag = tag.trim();
        String tagForceStr = String.valueOf(tagForce);

        // 强隔离 Fail-Fast 防线：校验目标节点标签，不匹配则清理 ClientAttachment 与标签键并阻断
        if (tagForce) {
            String providerTag = resolveProviderTag(invoker);
            if (!trimmedTag.equals(providerTag)) {
                DubboAttachmentSupport.removeOutboundAttachments(
                        invocation, CommonConstants.TAG_KEY, DubboTrafficTagClusterFilter.SHORT_TAG_KEY);
                DubboAttachmentSupport.removeClientAttachments(DubboTrafficTagClusterFilter.getManagedKeys(headerName));
                throw new RpcException("No provider available for the service "
                        + DubboAttachmentSupport.resolveServiceName(invoker)
                        + " under tag " + trimmedTag + " (tagforce=true, providerTag=" + providerTag + ")");
            }
        }

        if (log.isDebugEnabled()) {
            log.debug("[DUBBO-TRAFFIC] 节点级确认金丝雀标签路由: tag={}, tagForce={}, service={}, method={}",
                    trimmedTag, tagForce, DubboAttachmentSupport.resolveServiceName(invoker),
                    invocation != null ? invocation.getMethodName() : "unknown");
        }

        DubboAttachmentSupport.setOutboundAttachment(invocation, CommonConstants.TAG_KEY, trimmedTag);
        DubboAttachmentSupport.setOutboundAttachment(invocation, DubboTrafficTagClusterFilter.SHORT_TAG_KEY, trimmedTag);
        DubboAttachmentSupport.setOutboundAttachment(invocation, Constants.FORCE_USE_TAG, tagForceStr);
        DubboAttachmentSupport.setOutboundAttachment(invocation, DubboTrafficTagClusterFilter.DUBBO_TAG_FORCE_KEY, tagForceStr);
        DubboAttachmentSupport.setOutboundAttachment(invocation, DubboTrafficTagClusterFilter.TAG_FORCE_KEY, tagForceStr);
        DubboAttachmentSupport.setOutboundAttachment(invocation, headerName, trimmedTag);
        if (!DEFAULT_TRAFFIC_TAG_HEADER.equals(headerName)) {
            DubboAttachmentSupport.setOutboundAttachment(invocation, DEFAULT_TRAFFIC_TAG_HEADER, trimmedTag);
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
        if (shouldSkipConsumerTraffic(invoker, properties, environment)) {
            return;
        }
        AtengDubboTrafficProperties traffic = properties != null ? properties.getTraffic() : null;
        String headerName = DubboTrafficPropagationSupport.resolveTrafficHeaderName(environment, traffic);
        DubboAttachmentSupport.removeClientAttachments(DubboTrafficTagClusterFilter.getManagedKeys(headerName));
    }

    private boolean shouldSkipConsumerTraffic(Invoker<?> invoker,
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

    @Nullable
    private String resolveProviderTag(Invoker<?> invoker) {
        if (invoker == null || invoker.getUrl() == null) {
            return null;
        }
        String providerTag = invoker.getUrl().getParameter(CommonConstants.TAG_KEY);
        return StringUtils.hasText(providerTag)
                ? providerTag
                : invoker.getUrl().getParameter(DubboTrafficTagClusterFilter.SHORT_TAG_KEY);
    }
}
