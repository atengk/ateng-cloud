package io.github.atengk.cloud.traffic.reactive;

import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.cloud.traffic.constant.TrafficConstants;
import io.github.atengk.cloud.traffic.context.TrafficContext;
import io.github.atengk.cloud.traffic.filter.TrafficInboundTagResolver;
import io.github.atengk.cloud.traffic.metrics.TrafficMetricsManager;
import io.github.atengk.cloud.traffic.properties.AtengTrafficProperties;
import io.github.atengk.cloud.traffic.rule.matcher.ReactiveTrafficEvaluationContext;
import io.github.atengk.cloud.traffic.rule.matcher.TrafficRuleMatcher;
import io.github.atengk.cloud.traffic.rule.provider.TrafficRuleProvider;
import io.github.atengk.cloud.traffic.util.TrafficSanitizer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.Ordered;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.http.server.reactive.ServerHttpResponse;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;
import java.util.function.Supplier;

/**
 * WebFlux 响应式入站流量三元组染色评估与双通道上下文绑定过滤器
 *
 * <p>核心治理语义（与 Servlet 栈物理隔离且 100% 行为对称）：
 * <ol>
 *     <li>通过 {@link TrafficInboundTagResolver} 执行「Header ➔ Query ➔ 动态/静态分流规则」提取与零信任白名单防护；</li>
 *     <li>染色成功后单值覆写权威三元组标头（{@code X-Traffic-Tag} / {@code X-Traffic-Lane} / {@code X-Traffic-Rule}），
 *     并通过 Reactor Context 写入 {@link TrafficContext}；</li>
 *     <li>当触发 {@code STRIP}、基线归一化或渠道禁用清洗时，同步物理移除全部三元组伪造标头防下游误染色；</li>
 *     <li>按需通过 {@code response.beforeCommit} 回写调试三元组响应头；触发 {@code REJECT} 时按 {@code reject-http-status}
 *     返回 4212 统一 JSON 响应并保护 Netty {@link DataBuffer} 确定性释放。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-11-13
 */
public class ReactiveTrafficContextWebFilter implements WebFilter, Ordered {

    private static final Logger log = LoggerFactory.getLogger(ReactiveTrafficContextWebFilter.class);

    private final AtengTrafficProperties properties;
    private final TrafficInboundTagResolver inboundTagResolver;

    /**
     * 构造基础响应式入站流量过滤器
     *
     * @param properties 流量治理配置属性
     */
    public ReactiveTrafficContextWebFilter(AtengTrafficProperties properties) {
        this(properties, (TrafficRuleMatcher) null, (TrafficRuleProvider) null, (TrafficMetricsManager) null);
    }

    /**
     * 构造支持动态规则评估与度量上报的响应式过滤器
     *
     * @param properties     流量治理配置属性
     * @param ruleMatcher    规则匹配引擎
     * @param ruleProvider   规则提供者
     * @param metricsManager 监控指标管理器
     */
    public ReactiveTrafficContextWebFilter(AtengTrafficProperties properties,
                                           @Nullable TrafficRuleMatcher ruleMatcher,
                                           @Nullable TrafficRuleProvider ruleProvider,
                                           @Nullable TrafficMetricsManager metricsManager) {
        this(properties, () -> ruleMatcher, () -> ruleProvider, () -> metricsManager, null);
    }

    /**
     * 构造支持延迟获取依赖的响应式过滤器
     *
     * @param properties             流量治理配置属性
     * @param ruleMatcherSupplier    规则匹配引擎延迟提供者
     * @param ruleProviderSupplier   规则提供者延迟提供者
     * @param metricsManagerSupplier 监控指标管理器延迟提供者
     */
    public ReactiveTrafficContextWebFilter(AtengTrafficProperties properties,
                                           Supplier<TrafficRuleMatcher> ruleMatcherSupplier,
                                           Supplier<TrafficRuleProvider> ruleProviderSupplier,
                                           Supplier<TrafficMetricsManager> metricsManagerSupplier) {
        this(properties, ruleMatcherSupplier, ruleProviderSupplier, metricsManagerSupplier, null);
    }

    /**
     * 构造绑定当前应用名称的响应式过滤器
     *
     * @param properties             流量治理配置属性
     * @param ruleMatcherSupplier    规则匹配引擎延迟提供者
     * @param ruleProviderSupplier   规则提供者延迟提供者
     * @param metricsManagerSupplier 监控指标管理器延迟提供者
     * @param serviceName            当前微服务应用名称（可为 null）
     */
    public ReactiveTrafficContextWebFilter(AtengTrafficProperties properties,
                                           Supplier<TrafficRuleMatcher> ruleMatcherSupplier,
                                           Supplier<TrafficRuleProvider> ruleProviderSupplier,
                                           Supplier<TrafficMetricsManager> metricsManagerSupplier,
                                           @Nullable String serviceName) {
        this.properties = properties != null ? properties : new AtengTrafficProperties();
        this.inboundTagResolver = new TrafficInboundTagResolver(
                this.properties, ruleMatcherSupplier, ruleProviderSupplier, metricsManagerSupplier, serviceName);
    }

    @Override
    public int getOrder() {
        return properties.getFilterOrder();
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        if (!properties.isEnabled()) {
            return chain.filter(exchange);
        }

        ReactiveTrafficEvaluationContext evalContext =
                ReactiveTrafficEvaluationContext.from(exchange.getRequest(), properties);
        TrafficInboundTagResolver.TrafficInboundResolution resolution;
        try {
            resolution = inboundTagResolver.resolveDetailed(evalContext);
        } catch (BusinessException be) {
            return writeErrorResponse(exchange.getResponse(), be);
        }

        String headerName = inboundTagResolver.resolveHeaderName();
        TrafficContext context = resolution.context();
        if (context != null && context.hasTag()) {
            ServerHttpRequest mutatedRequest = exchange.getRequest().mutate()
                    .headers(headers -> applyAuthoritativeTriadHeaders(headers, headerName, context))
                    .build();
            ServerWebExchange mutatedExchange = exchange.mutate().request(mutatedRequest).build();
            registerResponseEchoIfEnabled(mutatedExchange.getResponse(), evalContext, headerName, context);

            if (log.isDebugEnabled()) {
                log.debug("[TrafficReactiveFilter] 响应式入站请求已绑定流量三元组 [tag='{}', lane='{}', rule='{}', source={}, uri='{}']",
                        context.getTag(),
                        context.getLaneName() != null ? context.getLaneName() : "",
                        context.getMatchedRule() != null ? context.getMatchedRule() : "",
                        resolution.source(),
                        TrafficSanitizer.sanitizeForLog(exchange.getRequest().getURI().getPath(), 128));
            }
            return chain.filter(mutatedExchange)
                    .contextWrite(ctx -> ctx.put(TrafficContext.class, context));
        }

        // 若外部传入的任意三元组标头被 STRIP 剥离、渠道禁入或归一化为基线，同步物理清除防下游误染色
        HttpHeaders incomingHeaders = exchange.getRequest().getHeaders();
        if (incomingHeaders.containsKey(headerName)
                || incomingHeaders.containsKey(TrafficConstants.HEADER_TRAFFIC_LANE)
                || incomingHeaders.containsKey(TrafficConstants.HEADER_TRAFFIC_RULE)) {
            ServerHttpRequest cleanedRequest = exchange.getRequest().mutate()
                    .headers(headers -> {
                        headers.remove(headerName);
                        headers.remove(TrafficConstants.HEADER_TRAFFIC_LANE);
                        headers.remove(TrafficConstants.HEADER_TRAFFIC_RULE);
                    })
                    .build();
            return chain.filter(exchange.mutate().request(cleanedRequest).build());
        }

        return chain.filter(exchange);
    }

    private void applyAuthoritativeTriadHeaders(HttpHeaders headers, String headerName, TrafficContext context) {
        headers.set(headerName, context.getTag());
        if (StringUtils.hasText(context.getLaneName())) {
            headers.set(TrafficConstants.HEADER_TRAFFIC_LANE, context.getLaneName());
        } else {
            headers.remove(TrafficConstants.HEADER_TRAFFIC_LANE);
        }
        if (StringUtils.hasText(context.getMatchedRule())) {
            headers.set(TrafficConstants.HEADER_TRAFFIC_RULE, context.getMatchedRule());
        } else {
            headers.remove(TrafficConstants.HEADER_TRAFFIC_RULE);
        }
    }

    private void registerResponseEchoIfEnabled(ServerHttpResponse response,
                                               ReactiveTrafficEvaluationContext evalContext,
                                               String headerName,
                                               TrafficContext context) {
        if (!inboundTagResolver.shouldEchoResponse(evalContext)) {
            return;
        }
        response.beforeCommit(() -> {
            HttpHeaders respHeaders = response.getHeaders();
            respHeaders.set(headerName, context.getTag());
            if (StringUtils.hasText(context.getLaneName())) {
                respHeaders.set(TrafficConstants.HEADER_TRAFFIC_LANE, context.getLaneName());
            }
            if (StringUtils.hasText(context.getMatchedRule())) {
                respHeaders.set(TrafficConstants.HEADER_TRAFFIC_RULE, context.getMatchedRule());
            }
            return Mono.empty();
        });
    }

    private Mono<Void> writeErrorResponse(ServerHttpResponse response, BusinessException be) {
        if (response.isCommitted()) {
            return Mono.empty();
        }
        HttpStatus resolvedStatus = HttpStatus.resolve(properties.getRejectHttpStatus());
        response.setStatusCode(resolvedStatus != null ? resolvedStatus : HttpStatus.OK);
        response.getHeaders().setContentType(new MediaType(MediaType.APPLICATION_JSON, StandardCharsets.UTF_8));
        byte[] payload = inboundTagResolver.toFailureJson(be).getBytes(StandardCharsets.UTF_8);
        Mono<DataBuffer> body = Mono.fromSupplier(() -> response.bufferFactory().wrap(payload))
                .doOnDiscard(DataBuffer.class, DataBufferUtils::release);
        return response.writeWith(body);
    }
}
