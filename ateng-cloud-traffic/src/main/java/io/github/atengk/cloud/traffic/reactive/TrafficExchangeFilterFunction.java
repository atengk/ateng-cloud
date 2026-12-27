package io.github.atengk.cloud.traffic.reactive;

import io.github.atengk.cloud.traffic.constant.TrafficConstants;
import io.github.atengk.cloud.traffic.context.TrafficContext;
import io.github.atengk.cloud.traffic.context.TrafficContextHolder;
import io.github.atengk.cloud.traffic.properties.AtengTrafficProperties;
import io.github.atengk.cloud.traffic.util.TrafficSanitizer;
import org.springframework.http.HttpHeaders;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;
import org.springframework.web.reactive.function.client.ClientRequest;
import org.springframework.web.reactive.function.client.ClientResponse;
import org.springframework.web.reactive.function.client.ExchangeFilterFunction;
import org.springframework.web.reactive.function.client.ExchangeFunction;
import reactor.core.publisher.Mono;
import reactor.util.context.ContextView;

import java.util.List;

/**
 * WebClient 响应式出站流量三元组标头跨线程透传过滤器
 *
 * <p>核心治理语义（同时兼容 WebFlux 响应式网关与 Servlet 中使用 WebClient 的双栈场景）：
 * <ol>
 *     <li>在 {@code lane-continuity=true} 下通过 {@link Mono#deferContextual} 按优先级依次探测：
 *     Reactor Context {@link TrafficContext} ➔ 网关标准键 {@code "ateng.gateway.trafficTag"} ➔ 线程上下文 {@link TrafficContextHolder}；</li>
 *     <li>按安全字符集统一清洗请求中残留的 {@code "null"}、空白、控制字符及非法 {@code X-Traffic-Lane}/{@code X-Traffic-Rule} 标头；</li>
 *     <li>在不覆盖调用方显式有效同名 Tag 标头的前提下，对称注入 {@code Traffic Triad}（Tag / Lane / Rule）；</li>
 *     <li>最终无有效灰度 Tag（为空或显式基线别名）时同步剥离孤立的 Lane/Rule 标头，防止脏元数据透传下游。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-11-13
 */
public class TrafficExchangeFilterFunction implements ExchangeFilterFunction {

    private final AtengTrafficProperties properties;

    /**
     * 构造响应式出站流量染色透传过滤器
     *
     * @param properties 流量治理配置属性
     */
    public TrafficExchangeFilterFunction(AtengTrafficProperties properties) {
        this.properties = properties != null ? properties : new AtengTrafficProperties();
    }

    @Override
    public Mono<ClientResponse> filter(ClientRequest request, ExchangeFunction next) {
        if (!properties.isEnabled() || !properties.isLaneContinuity()) {
            return next.exchange(request);
        }

        String headerName = properties.resolveHeaderName();
        return Mono.deferContextual(ctxView -> {
            HttpHeaders reqHeaders = request.headers();
            List<String> sanitizedTag = TrafficSanitizer.sanitizeOutboundHeaderValues(reqHeaders.get(headerName), false);
            List<String> sanitizedLane = TrafficSanitizer.sanitizeOutboundHeaderValues(
                    reqHeaders.get(TrafficConstants.HEADER_TRAFFIC_LANE), true);
            List<String> sanitizedRule = TrafficSanitizer.sanitizeOutboundHeaderValues(
                    reqHeaders.get(TrafficConstants.HEADER_TRAFFIC_RULE), true);
            boolean hasDirtyHeader = sanitizedTag != null || sanitizedLane != null || sanitizedRule != null;

            String explicitValidTag = findFirstCleanTag(reqHeaders, headerName, sanitizedTag);
            if (StringUtils.hasText(explicitValidTag)) {
                boolean explicitBaseline = TrafficSanitizer.isBaselineTag(explicitValidTag);
                boolean hasOrphanMetadata = explicitBaseline && hasAnyMetadataHeader(reqHeaders);
                if (!hasDirtyHeader && !hasOrphanMetadata) {
                    return next.exchange(request);
                }
                ClientRequest cleanedRequest = ClientRequest.from(request)
                        .headers(headers -> {
                            applySanitized(headers, headerName, sanitizedTag);
                            if (explicitBaseline) {
                                headers.remove(TrafficConstants.HEADER_TRAFFIC_LANE);
                                headers.remove(TrafficConstants.HEADER_TRAFFIC_RULE);
                            } else {
                                applySanitized(headers, TrafficConstants.HEADER_TRAFFIC_LANE, sanitizedLane);
                                applySanitized(headers, TrafficConstants.HEADER_TRAFFIC_RULE, sanitizedRule);
                            }
                        })
                        .build();
                return next.exchange(cleanedRequest);
            }

            TrafficContext resolvedContext = resolveTrafficContext(ctxView);
            String contextTag = (resolvedContext != null && resolvedContext.hasTag())
                    ? resolvedContext.getTag().trim() : null;
            boolean validGrayContextTag = StringUtils.hasText(contextTag)
                    && !TrafficSanitizer.isBaselineTag(contextTag)
                    && TrafficSanitizer.isValidTagFormat(contextTag);

            if (!validGrayContextTag) {
                boolean hasOrphanMetadata = hasAnyMetadataHeader(reqHeaders);
                if (!hasDirtyHeader && !hasOrphanMetadata) {
                    return next.exchange(request);
                }
                ClientRequest cleanedRequest = ClientRequest.from(request)
                        .headers(headers -> {
                            applySanitized(headers, headerName, sanitizedTag);
                            headers.remove(TrafficConstants.HEADER_TRAFFIC_LANE);
                            headers.remove(TrafficConstants.HEADER_TRAFFIC_RULE);
                        })
                        .build();
                return next.exchange(cleanedRequest);
            }

            String lane = TrafficSanitizer.sanitizeMetadataValue(resolvedContext.getLaneName());
            String rule = TrafficSanitizer.sanitizeMetadataValue(resolvedContext.getMatchedRule());

            ClientRequest mutatedRequest = ClientRequest.from(request)
                    .headers(headers -> {
                        applySanitized(headers, headerName, sanitizedTag);
                        applySanitized(headers, TrafficConstants.HEADER_TRAFFIC_LANE, sanitizedLane);
                        applySanitized(headers, TrafficConstants.HEADER_TRAFFIC_RULE, sanitizedRule);
                        headers.set(headerName, contextTag);
                        if (lane != null && !StringUtils.hasText(headers.getFirst(TrafficConstants.HEADER_TRAFFIC_LANE))) {
                            headers.set(TrafficConstants.HEADER_TRAFFIC_LANE, lane);
                        }
                        if (rule != null && !StringUtils.hasText(headers.getFirst(TrafficConstants.HEADER_TRAFFIC_RULE))) {
                            headers.set(TrafficConstants.HEADER_TRAFFIC_RULE, rule);
                        }
                    })
                    .build();
            return next.exchange(mutatedRequest);
        });
    }

    @Nullable
    private TrafficContext resolveTrafficContext(ContextView contextView) {
        if (contextView.hasKey(TrafficContext.class)) {
            TrafficContext reactiveContext = contextView.get(TrafficContext.class);
            if (reactiveContext != null && reactiveContext.hasTag()) {
                return reactiveContext;
            }
        }
        // 兼容 Micrometer context-propagation 自动写入的字符串键 TrafficContext.class.getName()
        if (contextView.hasKey(TrafficContext.class.getName())) {
            Object bridged = contextView.get(TrafficContext.class.getName());
            if (bridged instanceof TrafficContext reactiveContext && reactiveContext.hasTag()) {
                return reactiveContext;
            }
        }
        // 兼容响应式网关 GatewayTrafficTagFilter 写入的 Reactor Context 字符串键
        if (contextView.hasKey(TrafficConstants.GATEWAY_TRAFFIC_TAG_CONTEXT_KEY)) {
            Object gwTag = contextView.get(TrafficConstants.GATEWAY_TRAFFIC_TAG_CONTEXT_KEY);
            if (gwTag instanceof String s && StringUtils.hasText(s)) {
                return TrafficContext.of(s.trim());
            }
        }
        return TrafficContextHolder.getContext();
    }

    @Nullable
    private static String findFirstCleanTag(HttpHeaders headers, String headerName, @Nullable List<String> sanitizedTag) {
        List<String> values = sanitizedTag != null ? sanitizedTag : headers.get(headerName);
        if (values == null || values.isEmpty()) {
            return null;
        }
        for (String val : values) {
            if (TrafficSanitizer.isCleanOutboundTagHeaderValue(val)) {
                return val.trim();
            }
        }
        return null;
    }

    private static boolean hasAnyMetadataHeader(HttpHeaders headers) {
        List<String> lanes = headers.get(TrafficConstants.HEADER_TRAFFIC_LANE);
        List<String> rules = headers.get(TrafficConstants.HEADER_TRAFFIC_RULE);
        return (lanes != null && !lanes.isEmpty()) || (rules != null && !rules.isEmpty());
    }

    private static void applySanitized(HttpHeaders headers, String headerName, @Nullable List<String> sanitized) {
        if (sanitized != null) {
            headers.remove(headerName);
            if (!sanitized.isEmpty()) {
                headers.addAll(headerName, sanitized);
            }
        }
    }
}
