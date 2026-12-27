package io.github.atengk.cloud.traffic.interceptor;

import io.github.atengk.cloud.traffic.constant.TrafficConstants;
import io.github.atengk.cloud.traffic.context.TrafficContext;
import io.github.atengk.cloud.traffic.context.TrafficContextHolder;
import io.github.atengk.cloud.traffic.properties.AtengTrafficProperties;
import io.github.atengk.cloud.traffic.util.TrafficSanitizer;
import org.springframework.core.Ordered;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpRequest;
import org.springframework.http.client.ClientHttpRequestExecution;
import org.springframework.http.client.ClientHttpRequestInterceptor;
import org.springframework.http.client.ClientHttpResponse;
import org.springframework.util.StringUtils;

import java.io.IOException;
import java.util.List;

/**
 * RestTemplate / Spring 6 RestClient 出站请求流量三元组透传拦截器（泳道穿透支持）
 *
 * <p>核心治理语义：
 * <ol>
 *     <li>挂载最高执行优先级（{@link Ordered#HIGHEST_PRECEDENCE}），确保严格先于 LoadBalancer 拦截器执行，
 *     使负载均衡器的 {@code RequestData} 能实时读取自动注入或显式覆盖的流量标头；</li>
 *     <li>防御性清洗出站请求中残留的空白、{@code "null"}、控制字符及不满足 {@code ^[A-Za-z0-9._:/-]{1,128}$} 的非法三元组标头；</li>
 *     <li>恪守显式优先契约：若调用方已显式设置有效同名 {@code X-Traffic-Tag} 标头则不予覆盖；
 *     否则在 {@code lane-continuity=true} 下自动透传当前上下文的 {@code Traffic Triad}（Tag / Lane / Rule）；</li>
 *     <li>最终无有效灰度 Tag 时自动剥离孤立的 {@code X-Traffic-Lane} / {@code X-Traffic-Rule}，防止脏元数据泄漏下游。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-29
 */
public class TrafficClientHttpRequestInterceptor implements ClientHttpRequestInterceptor, Ordered {

    private final AtengTrafficProperties properties;

    public TrafficClientHttpRequestInterceptor(AtengTrafficProperties properties) {
        this.properties = properties != null ? properties : new AtengTrafficProperties();
    }

    @Override
    public int getOrder() {
        return Ordered.HIGHEST_PRECEDENCE;
    }

    @Override
    public ClientHttpResponse intercept(HttpRequest request, byte[] body, ClientHttpRequestExecution execution)
            throws IOException {
        if (properties.isEnabled() && properties.isLaneContinuity()) {
            HttpHeaders headers = request.getHeaders();
            String headerName = properties.resolveHeaderName();

            // 1. 按字符集规范清洗请求中残留的脏 Tag 与非法 Lane/Rule 标头
            sanitizeHeader(headers, headerName, false);
            sanitizeHeader(headers, TrafficConstants.HEADER_TRAFFIC_LANE, true);
            sanitizeHeader(headers, TrafficConstants.HEADER_TRAFFIC_RULE, true);

            // 2. 若调用方未显式设置有效 Tag 标头，自动透传当前上下文的完整 Traffic Triad
            String effectiveTag = headers.getFirst(headerName);
            if (!StringUtils.hasText(effectiveTag)) {
                TrafficContext context = TrafficContextHolder.getContext();
                if (context != null && context.hasTag()) {
                    String tag = context.getTag().trim();
                    if (!TrafficSanitizer.isBaselineTag(tag) && TrafficSanitizer.isValidTagFormat(tag)) {
                        headers.set(headerName, tag);
                        effectiveTag = tag;
                        String lane = TrafficSanitizer.sanitizeMetadataValue(context.getLaneName());
                        if (lane != null && !StringUtils.hasText(headers.getFirst(TrafficConstants.HEADER_TRAFFIC_LANE))) {
                            headers.set(TrafficConstants.HEADER_TRAFFIC_LANE, lane);
                        }
                        String rule = TrafficSanitizer.sanitizeMetadataValue(context.getMatchedRule());
                        if (rule != null && !StringUtils.hasText(headers.getFirst(TrafficConstants.HEADER_TRAFFIC_RULE))) {
                            headers.set(TrafficConstants.HEADER_TRAFFIC_RULE, rule);
                        }
                    }
                }
            }

            // 3. 若最终无有效灰度 Tag（为空或显式基线别名），同步剥离孤立的 Lane / Rule 标头
            if (!StringUtils.hasText(effectiveTag) || TrafficSanitizer.isBaselineTag(effectiveTag)) {
                headers.remove(TrafficConstants.HEADER_TRAFFIC_LANE);
                headers.remove(TrafficConstants.HEADER_TRAFFIC_RULE);
            }
        }
        return execution.execute(request, body);
    }

    private static void sanitizeHeader(HttpHeaders headers, String headerName, boolean metadataMode) {
        List<String> sanitized = TrafficSanitizer.sanitizeOutboundHeaderValues(headers.get(headerName), metadataMode);
        if (sanitized != null) {
            headers.remove(headerName);
            if (!sanitized.isEmpty()) {
                headers.addAll(headerName, sanitized);
            }
        }
    }
}
