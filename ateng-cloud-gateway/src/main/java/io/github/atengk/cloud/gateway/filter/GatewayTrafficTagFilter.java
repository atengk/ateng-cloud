package io.github.atengk.cloud.gateway.filter;

import io.github.atengk.boot.core.code.CommonResultCode;
import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import io.github.atengk.cloud.gateway.loadbalancer.GrayServiceInstanceListSupplier;
import io.github.atengk.cloud.gateway.metrics.GatewayMetricsManager;
import io.github.atengk.cloud.gateway.properties.AtengGatewayTrafficProperties;
import io.github.atengk.cloud.gateway.resolver.DefaultTrafficTagResolver;
import io.github.atengk.cloud.gateway.spi.TrafficTagResolver;
import io.github.atengk.cloud.gateway.traffic.enums.GatewayTrafficInvalidTagPolicy;
import io.github.atengk.cloud.gateway.util.GatewayPathNormalizer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.core.Ordered;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.regex.Pattern;

/**
 * 全链路流量染色与金丝雀灰度标签解析全局过滤器
 *
 * <p>核心加固治理语义：
 * <ol>
 *     <li>依托可插拔 {@link TrafficTagResolver} SPI 决议流量染色标签；</li>
 *     <li>严格校验标签格式（{@code [A-Za-z0-9._-]{1,64}}，排除 {@code "null"}）与可选 {@code allowedTags} 白名单，
 *     非法标签按 {@code invalidTagPolicy} 执行 {@code STRIP}（剥离回退基线）或 {@code REJECT}（返回 HTTP 400）；</li>
 *     <li>基线标识（{@code default / baseline / none}）统一剥离清洗回落基线；合法标签单值覆写 {@code X-Traffic-Tag}
 *     并同步写入 Exchange Attribute 与 Reactor Context，确保全链路泳道与响应式日志/客户端完整穿透。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class GatewayTrafficTagFilter implements GlobalFilter, Ordered {

    private static final Logger log = LoggerFactory.getLogger(GatewayTrafficTagFilter.class);
    private static final Pattern VALID_TAG_PATTERN = Pattern.compile("^[A-Za-z0-9._-]{1,64}$");

    private final AtengGatewayTrafficProperties properties;
    private final TrafficTagResolver trafficTagResolver;
    @Nullable
    private final GatewayMetricsManager metricsManager;

    public GatewayTrafficTagFilter(AtengGatewayTrafficProperties properties) {
        this(properties, new DefaultTrafficTagResolver(properties), null);
    }

    public GatewayTrafficTagFilter(AtengGatewayTrafficProperties properties,
                                   TrafficTagResolver trafficTagResolver) {
        this(properties, trafficTagResolver, null);
    }

    public GatewayTrafficTagFilter(AtengGatewayTrafficProperties properties,
                                   TrafficTagResolver trafficTagResolver,
                                   @Nullable GatewayMetricsManager metricsManager) {
        this.properties = properties;
        this.trafficTagResolver = trafficTagResolver;
        this.metricsManager = metricsManager;
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, GatewayFilterChain chain) {
        if (properties == null || !properties.isEnabled()) {
            return chain.filter(exchange);
        }

        // 1. 依托 TrafficTagResolver SPI 决议流量染色标签
        String rawTag = trafficTagResolver != null ? trafficTagResolver.resolveTag(exchange) : null;
        if (!StringUtils.hasText(rawTag)) {
            return stripAndContinue(exchange, chain);
        }

        String trimmedTag = rawTag.trim();
        // 2. 基线语义标签（default / baseline / none）统一剥离回落基线
        if (GrayServiceInstanceListSupplier.isBaselineTag(trimmedTag)) {
            return stripAndContinue(exchange, chain);
        }

        // 3. 严格字符集、禁止 "null" 与白名单校验
        if (!isValidTagFormat(trimmedTag) || !isAllowedTag(trimmedTag)) {
            log.warn("[GatewayTraffic] 检测到非法或未授权流量染色标签: tag=[{}], policy={}",
                    GatewayPathNormalizer.sanitizeForLog(trimmedTag, 64), properties.getInvalidTagPolicy());
            if (properties.getInvalidTagPolicy() == GatewayTrafficInvalidTagPolicy.REJECT) {
                recordBlocked("traffic_invalid_tag", 400);
                return Mono.error(new BusinessException(CommonResultCode.BAD_REQUEST, "非法的流量染色标签"));
            }
            return stripAndContinue(exchange, chain);
        }

        // 4. 合法标签写入 Attribute、单值覆写 Request Header 并同步注入 Reactor Context
        exchange.getAttributes().put(GatewayConstants.ATTR_TRAFFIC_TAG, trimmedTag);
        ServerHttpRequest mutatedRequest = exchange.getRequest().mutate()
                .headers(headers -> headers.set(GatewayConstants.X_TRAFFIC_TAG, trimmedTag))
                .build();
        return chain.filter(exchange.mutate().request(mutatedRequest).build())
                .contextWrite(ctx -> ctx.put(GatewayConstants.ATTR_TRAFFIC_TAG, trimmedTag));
    }

    private Mono<Void> stripAndContinue(ServerWebExchange exchange, GatewayFilterChain chain) {
        exchange.getAttributes().remove(GatewayConstants.ATTR_TRAFFIC_TAG);
        if (exchange.getRequest().getHeaders().containsKey(GatewayConstants.X_TRAFFIC_TAG)) {
            ServerHttpRequest mutatedRequest = exchange.getRequest().mutate()
                    .headers(headers -> headers.remove(GatewayConstants.X_TRAFFIC_TAG))
                    .build();
            return chain.filter(exchange.mutate().request(mutatedRequest).build());
        }
        return chain.filter(exchange);
    }

    /**
     * 校验染色标签格式（仅允许 {@code [A-Za-z0-9._-]{1,64}}，排除 {@code "null"}）
     */
    public static boolean isValidTagFormat(@Nullable String tag) {
        return StringUtils.hasText(tag)
                && !"null".equalsIgnoreCase(tag)
                && VALID_TAG_PATTERN.matcher(tag).matches();
    }

    private boolean isAllowedTag(String tag) {
        List<String> allowedTags = properties.getAllowedTags();
        if (allowedTags == null || allowedTags.isEmpty()) {
            return true;
        }
        boolean hasEffectiveRule = false;
        for (String allowed : allowedTags) {
            if (!StringUtils.hasText(allowed)) {
                continue;
            }
            hasEffectiveRule = true;
            if (allowed.trim().equalsIgnoreCase(tag)) {
                return true;
            }
        }
        return !hasEffectiveRule;
    }

    private void recordBlocked(String category, int statusCode) {
        GatewayMetricsManager manager = metricsManager != null
                ? metricsManager : GatewayMetricsManager.getActiveInstance();
        if (manager != null) {
            manager.recordSecurityBlocked(category, statusCode);
        }
    }

    @Override
    public int getOrder() {
        return GatewayConstants.ORDER_TRAFFIC_TAG;
    }
}
