package io.github.atengk.cloud.traffic.filter;

import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.cloud.traffic.constant.TrafficConstants;
import io.github.atengk.cloud.traffic.context.TrafficContext;
import io.github.atengk.cloud.traffic.context.TrafficContextHolder;
import io.github.atengk.cloud.traffic.metrics.TrafficMetricsManager;
import io.github.atengk.cloud.traffic.properties.AtengTrafficProperties;
import io.github.atengk.cloud.traffic.rule.matcher.ServletTrafficEvaluationContext;
import io.github.atengk.cloud.traffic.rule.matcher.TrafficRuleMatcher;
import io.github.atengk.cloud.traffic.rule.provider.TrafficRuleProvider;
import io.github.atengk.cloud.traffic.util.TrafficSanitizer;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletRequestWrapper;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Enumeration;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;

/**
 * Servlet 入站流量三元组染色、对称请求头防伪清洗与全生命周期清理过滤器
 *
 * <p>核心治理语义：
 * <ol>
 *     <li>通过 {@link TrafficInboundTagResolver} 执行受控的「Header ➔ Query ➔ 动态/静态分流规则」三元组解析与零信任校验；</li>
 *     <li>触发 {@code REJECT} 策略时按 {@code reject-http-status}（默认 200，可选 400/403）输出统一 {@code 4212} JSON 响应阻断；</li>
 *     <li>通过轻量 {@link HttpServletRequestWrapper} 对称隐藏被剥离的伪造标头或覆写规则命中的权威三元组，
 *     与 WebFlux {@code ReactiveTrafficContextWebFilter} 保持 100% 一致且完全兼容 {@code FeignContextWebFilter}；</li>
 *     <li>支持 Servlet Async Dispatch，按需在响应头回显调试三元组，并在出口 {@code finally} 块中无条件调用
 *     {@link TrafficContextHolder#clear()} 彻底清空线程上下文与三键 MDC，杜绝容器线程池复用脏染色。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-29
 */
public class TrafficContextFilter extends OncePerRequestFilter {

    private static final Logger log = LoggerFactory.getLogger(TrafficContextFilter.class);

    private final AtengTrafficProperties properties;
    private final TrafficInboundTagResolver inboundTagResolver;

    public TrafficContextFilter(AtengTrafficProperties properties) {
        this(properties, (TrafficRuleMatcher) null, (TrafficRuleProvider) null, (TrafficMetricsManager) null);
    }

    public TrafficContextFilter(AtengTrafficProperties properties,
                                TrafficRuleMatcher ruleMatcher,
                                TrafficRuleProvider ruleProvider) {
        this(properties, () -> ruleMatcher, () -> ruleProvider, () -> null, null);
    }

    public TrafficContextFilter(AtengTrafficProperties properties,
                                TrafficRuleMatcher ruleMatcher,
                                TrafficRuleProvider ruleProvider,
                                @Nullable TrafficMetricsManager metricsManager) {
        this(properties, () -> ruleMatcher, () -> ruleProvider, () -> metricsManager, null);
    }

    public TrafficContextFilter(AtengTrafficProperties properties,
                                Supplier<TrafficRuleMatcher> ruleMatcherSupplier,
                                Supplier<TrafficRuleProvider> ruleProviderSupplier) {
        this(properties, ruleMatcherSupplier, ruleProviderSupplier, () -> null, null);
    }

    public TrafficContextFilter(AtengTrafficProperties properties,
                                Supplier<TrafficRuleMatcher> ruleMatcherSupplier,
                                Supplier<TrafficRuleProvider> ruleProviderSupplier,
                                Supplier<TrafficMetricsManager> metricsManagerSupplier) {
        this(properties, ruleMatcherSupplier, ruleProviderSupplier, metricsManagerSupplier, null);
    }

    public TrafficContextFilter(AtengTrafficProperties properties,
                                Supplier<TrafficRuleMatcher> ruleMatcherSupplier,
                                Supplier<TrafficRuleProvider> ruleProviderSupplier,
                                Supplier<TrafficMetricsManager> metricsManagerSupplier,
                                @Nullable String serviceName) {
        this.properties = properties != null ? properties : new AtengTrafficProperties();
        this.inboundTagResolver = new TrafficInboundTagResolver(
                this.properties, ruleMatcherSupplier, ruleProviderSupplier, metricsManagerSupplier, serviceName);
    }

    /**
     * 支持 Servlet 异步分派（Async Dispatch）阶段重新建立与清理线程流量上下文
     */
    @Override
    protected boolean shouldNotFilterAsyncDispatch() {
        return false;
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request,
                                    HttpServletResponse response,
                                    FilterChain filterChain) throws ServletException, IOException {
        try {
            HttpServletRequest effectiveRequest = request;
            if (properties.isEnabled()) {
                ServletTrafficEvaluationContext evalContext = ServletTrafficEvaluationContext.from(request, properties);
                TrafficInboundTagResolver.TrafficInboundResolution resolution;
                try {
                    resolution = inboundTagResolver.resolveDetailed(evalContext);
                } catch (BusinessException be) {
                    writeErrorResponse(response, be);
                    return;
                }

                String headerName = inboundTagResolver.resolveHeaderName();
                TrafficContext context = resolution.context();
                if (context != null && context.hasTag()) {
                    TrafficContextHolder.setContext(context);
                    effectiveRequest = wrapRequestWithAuthoritativeTriad(request, headerName, context);
                    echoResponseHeadersIfEnabled(response, evalContext, headerName, context);
                    if (log.isDebugEnabled()) {
                        log.debug("[TrafficFilter] 入站请求已绑定流量三元组 [tag='{}', lane='{}', rule='{}', source={}, uri='{}']",
                                context.getTag(),
                                context.getLaneName() != null ? context.getLaneName() : "",
                                context.getMatchedRule() != null ? context.getMatchedRule() : "",
                                resolution.source(),
                                TrafficSanitizer.sanitizeForLog(request.getRequestURI(), 128));
                    }
                } else {
                    // 无标、基线化或被 STRIP 剥离时清理线程上下文，并物理隐藏请求中的伪造三元组标头
                    TrafficContextHolder.clear();
                    effectiveRequest = wrapRequestClearingTriadIfPresent(request, headerName);
                }
            } else {
                // 功能禁用时主动清理，消除工作线程复用残留
                TrafficContextHolder.clear();
            }

            filterChain.doFilter(effectiveRequest, response);
        } finally {
            // 边缘请求出口强制清空线程上下文与全部三键 MDC，彻底阻断工作线程池复用残留
            TrafficContextHolder.clear();
        }
    }

    private void echoResponseHeadersIfEnabled(HttpServletResponse response,
                                              ServletTrafficEvaluationContext evalContext,
                                              String headerName,
                                              TrafficContext context) {
        if (response == null || response.isCommitted() || !inboundTagResolver.shouldEchoResponse(evalContext)) {
            return;
        }
        response.setHeader(headerName, context.getTag());
        if (StringUtils.hasText(context.getLaneName())) {
            response.setHeader(TrafficConstants.HEADER_TRAFFIC_LANE, context.getLaneName());
        }
        if (StringUtils.hasText(context.getMatchedRule())) {
            response.setHeader(TrafficConstants.HEADER_TRAFFIC_RULE, context.getMatchedRule());
        }
    }

    private HttpServletRequest wrapRequestWithAuthoritativeTriad(HttpServletRequest request,
                                                                 String headerName,
                                                                 TrafficContext context) {
        boolean needsWrap = needsTriadHeaderMutation(request, headerName,
                context.getTag(), context.getLaneName(), context.getMatchedRule());
        if (!needsWrap) {
            return request;
        }
        Map<String, String> overrides = new LinkedHashMap<>(3);
        overrides.put(headerName, context.getTag());
        overrides.put(TrafficConstants.HEADER_TRAFFIC_LANE, context.getLaneName());
        overrides.put(TrafficConstants.HEADER_TRAFFIC_RULE, context.getMatchedRule());
        return new SanitizedTrafficHeaderRequestWrapper(request, overrides);
    }

    private HttpServletRequest wrapRequestClearingTriadIfPresent(HttpServletRequest request, String headerName) {
        if (!hasAnyHeader(request, headerName, TrafficConstants.HEADER_TRAFFIC_LANE, TrafficConstants.HEADER_TRAFFIC_RULE)) {
            return request;
        }
        Map<String, String> removals = new LinkedHashMap<>(3);
        removals.put(headerName, null);
        removals.put(TrafficConstants.HEADER_TRAFFIC_LANE, null);
        removals.put(TrafficConstants.HEADER_TRAFFIC_RULE, null);
        return new SanitizedTrafficHeaderRequestWrapper(request, removals);
    }

    private static boolean needsTriadHeaderMutation(HttpServletRequest request,
                                                    String tagHeader,
                                                    @Nullable String expectedTag,
                                                    @Nullable String expectedLane,
                                                    @Nullable String expectedRule) {
        return !headerMatchesSingleValue(request, tagHeader, expectedTag)
                || !headerMatchesSingleValue(request, TrafficConstants.HEADER_TRAFFIC_LANE, expectedLane)
                || !headerMatchesSingleValue(request, TrafficConstants.HEADER_TRAFFIC_RULE, expectedRule);
    }

    private static boolean headerMatchesSingleValue(HttpServletRequest request,
                                                    String name,
                                                    @Nullable String expected) {
        Enumeration<String> values = request.getHeaders(name);
        if (values == null || !values.hasMoreElements()) {
            return expected == null;
        }
        if (expected == null) {
            return false;
        }
        String first = values.nextElement();
        // 同名多值标头（如首值合法、次值伪造）必须强制触发包装收敛为唯一权威值
        return !values.hasMoreElements() && expected.equals(first);
    }

    private static boolean hasAnyHeader(HttpServletRequest request, String... names) {
        for (String name : names) {
            if (request.getHeader(name) != null) {
                return true;
            }
        }
        return false;
    }

    private void writeErrorResponse(HttpServletResponse response, BusinessException be) throws IOException {
        if (!response.isCommitted()) {
            int status = properties.getRejectHttpStatus();
            if (status < 100 || status > 599) {
                status = HttpServletResponse.SC_OK;
            }
            response.setStatus(status);
            response.setContentType("application/json;charset=UTF-8");
            response.setCharacterEncoding(StandardCharsets.UTF_8.name());
            response.getWriter().write(inboundTagResolver.toFailureJson(be));
            response.getWriter().flush();
        }
    }

    /**
     * 轻量只读请求头防伪包装器：仅对流量三元组标头实施覆盖或物理隐藏，其余请求头与属性 100% 透传
     */
    static final class SanitizedTrafficHeaderRequestWrapper extends HttpServletRequestWrapper {

        private final Map<String, String> lowerKeyToValue;
        private final Map<String, String> lowerKeyToOriginalName;

        SanitizedTrafficHeaderRequestWrapper(HttpServletRequest request, Map<String, String> triadOverrides) {
            super(request);
            Map<String, String> values = new LinkedHashMap<>(triadOverrides.size());
            Map<String, String> names = new LinkedHashMap<>(triadOverrides.size());
            for (Map.Entry<String, String> entry : triadOverrides.entrySet()) {
                String lower = entry.getKey().toLowerCase(Locale.ROOT);
                values.put(lower, entry.getValue());
                names.put(lower, entry.getKey());
            }
            this.lowerKeyToValue = values;
            this.lowerKeyToOriginalName = names;
        }

        @Override
        public String getHeader(String name) {
            if (name != null) {
                String lower = name.toLowerCase(Locale.ROOT);
                if (lowerKeyToValue.containsKey(lower)) {
                    return lowerKeyToValue.get(lower);
                }
            }
            return super.getHeader(name);
        }

        @Override
        public Enumeration<String> getHeaders(String name) {
            if (name != null) {
                String lower = name.toLowerCase(Locale.ROOT);
                if (lowerKeyToValue.containsKey(lower)) {
                    String val = lowerKeyToValue.get(lower);
                    return val != null
                            ? Collections.enumeration(List.of(val))
                            : Collections.emptyEnumeration();
                }
            }
            return super.getHeaders(name);
        }

        @Override
        public Enumeration<String> getHeaderNames() {
            Set<String> seenLower = new LinkedHashSet<>();
            List<String> result = new ArrayList<>();
            Enumeration<String> original = super.getHeaderNames();
            if (original != null) {
                while (original.hasMoreElements()) {
                    String header = original.nextElement();
                    String lower = header.toLowerCase(Locale.ROOT);
                    if (lowerKeyToValue.containsKey(lower)) {
                        if (lowerKeyToValue.get(lower) != null && seenLower.add(lower)) {
                            result.add(header);
                        }
                    } else if (seenLower.add(lower)) {
                        result.add(header);
                    }
                }
            }
            for (Map.Entry<String, String> entry : lowerKeyToValue.entrySet()) {
                if (entry.getValue() != null && seenLower.add(entry.getKey())) {
                    result.add(lowerKeyToOriginalName.get(entry.getKey()));
                }
            }
            return Collections.enumeration(result);
        }
    }
}
