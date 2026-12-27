package io.github.atengk.cloud.traffic.interceptor;

import feign.RequestInterceptor;
import feign.RequestTemplate;
import io.github.atengk.cloud.traffic.constant.TrafficConstants;
import io.github.atengk.cloud.traffic.context.TrafficContext;
import io.github.atengk.cloud.traffic.context.TrafficContextHolder;
import io.github.atengk.cloud.traffic.properties.AtengTrafficProperties;
import io.github.atengk.cloud.traffic.util.TrafficSanitizer;
import org.springframework.core.Ordered;
import org.springframework.util.StringUtils;

import java.util.Collection;
import java.util.List;
import java.util.Map;

/**
 * Feign 出站请求流量三元组标头透传拦截器（微服务东西向跨跳泳道穿透保持）
 *
 * <p>核心治理语义：
 * <ol>
 *     <li>当微服务仅单独引入 {@code ateng-cloud-traffic} 与 OpenFeign（未引入 {@code ateng-cloud-feign}）时，
 *     自动挂载此拦截器，向出站请求安全透传完整 {@code Traffic Triad}（{@code X-Traffic-Tag} / {@code X-Traffic-Lane} / {@code X-Traffic-Rule}）；</li>
 *     <li>具备严格的空值、{@code "null"}、控制字符及元数据字符集（{@code ^[A-Za-z0-9._:/-]{1,128}$}）清洗防线；</li>
 *     <li>尊重显式契约：若调用方已在当前请求中显式设置同名有效 Tag Header，则不予覆盖；无有效灰度 Tag 时自动剥离孤立的 Lane/Rule；</li>
 *     <li>挂载最高执行优先级（{@link Ordered#HIGHEST_PRECEDENCE}）。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-31
 */
public class TrafficFeignRequestInterceptor implements RequestInterceptor, Ordered {

    private final AtengTrafficProperties properties;

    public TrafficFeignRequestInterceptor() {
        this(new AtengTrafficProperties());
    }

    public TrafficFeignRequestInterceptor(AtengTrafficProperties properties) {
        this.properties = properties != null ? properties : new AtengTrafficProperties();
    }

    @Override
    public int getOrder() {
        return Ordered.HIGHEST_PRECEDENCE;
    }

    @Override
    public void apply(RequestTemplate template) {
        if (template == null) {
            return;
        }
        if (!properties.isEnabled() || !properties.isLaneContinuity()) {
            return;
        }

        String headerName = properties.resolveHeaderName();

        // 1. 按字符集规范清洗外部残留的脏 Tag 与非法 Lane/Rule 标头
        sanitizeExistingHeader(template, headerName, false);
        sanitizeExistingHeader(template, TrafficConstants.HEADER_TRAFFIC_LANE, true);
        sanitizeExistingHeader(template, TrafficConstants.HEADER_TRAFFIC_RULE, true);

        // 2. 若当前请求已包含显式指定的有效 Tag Header，恪守显式契约不予覆盖
        String effectiveTag = firstHeaderValue(template, headerName);
        if (!StringUtils.hasText(effectiveTag)) {
            // 3. 提取当前线程上下文关联的完整流量三元组并安全注入
            TrafficContext context = TrafficContextHolder.getContext();
            if (context != null && context.hasTag()) {
                String tag = context.getTag().trim();
                if (!TrafficSanitizer.isBaselineTag(tag) && TrafficSanitizer.isValidTagFormat(tag)) {
                    template.header(headerName, tag);
                    effectiveTag = tag;
                    String lane = TrafficSanitizer.sanitizeMetadataValue(context.getLaneName());
                    if (lane != null && !template.headers().containsKey(TrafficConstants.HEADER_TRAFFIC_LANE)) {
                        template.header(TrafficConstants.HEADER_TRAFFIC_LANE, lane);
                    }
                    String rule = TrafficSanitizer.sanitizeMetadataValue(context.getMatchedRule());
                    if (rule != null && !template.headers().containsKey(TrafficConstants.HEADER_TRAFFIC_RULE)) {
                        template.header(TrafficConstants.HEADER_TRAFFIC_RULE, rule);
                    }
                }
            }
        }

        // 4. 若最终无有效灰度 Tag（为空或显式基线别名），同步剥离孤立的 Lane / Rule 标头
        if (!StringUtils.hasText(effectiveTag) || TrafficSanitizer.isBaselineTag(effectiveTag)) {
            template.removeHeader(TrafficConstants.HEADER_TRAFFIC_LANE);
            template.removeHeader(TrafficConstants.HEADER_TRAFFIC_RULE);
        }
    }

    private static String firstHeaderValue(RequestTemplate template, String headerName) {
        Collection<String> values = template.headers().get(headerName);
        if (values == null || values.isEmpty()) {
            return null;
        }
        for (String val : values) {
            if (StringUtils.hasText(val)) {
                return val.trim();
            }
        }
        return null;
    }

    private void sanitizeExistingHeader(RequestTemplate template, String headerName, boolean metadataMode) {
        Map<String, Collection<String>> headers = template.headers();
        List<String> sanitized = TrafficSanitizer.sanitizeOutboundHeaderValues(headers.get(headerName), metadataMode);
        if (sanitized != null) {
            template.removeHeader(headerName);
            if (!sanitized.isEmpty()) {
                template.header(headerName, sanitized);
            }
        }
    }
}
