package io.github.atengk.cloud.gateway.filter;

import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import io.github.atengk.cloud.gateway.metrics.GatewayMetricsManager;
import io.github.atengk.cloud.gateway.util.GatewayPathNormalizer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.Ordered;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

import java.net.URI;

/**
 * URI 规范化与目录穿越防卫边缘 WebFilter
 *
 * <p>升阶至 {@link WebFilter} 边缘准入最前沿（{@link GatewayConstants#ORDER_PATH_VALIDATION}，先于动态 CORS、
 * OpenAPI 守卫、Sa-Token 防火墙与路由匹配执行）：
 * <ol>
 *     <li>依托 {@link GatewayPathNormalizer} 阻断目录穿越（{@code ..} / {@code /./} / {@code %2e}）、反斜杠（{@code \} / {@code %5c}）、
 *     编码斜杠（{@code %2f}）、矩阵参数（{@code ;} / {@code %3b}）、空字节（{@code \0} / {@code %00}）、ASCII 控制字符与多层重复编码；</li>
 *     <li>将合法单层 UTF-8 解码并折叠连续斜杠后的规范路径写入 {@link GatewayConstants#ATTR_NORMALIZED_PATH}，
 *     供全链路鉴权/多账号/OpenAPI/CORS/签名/加解密统一匹配，彻底封堵百分号编码绕过；</li>
 *     <li>同步折叠原始请求中的连续斜杠（{@code ///} → {@code /}）。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class GatewayPathValidationFilter implements WebFilter, Ordered {

    private static final Logger log = LoggerFactory.getLogger(GatewayPathValidationFilter.class);

    @Nullable
    private final GatewayMetricsManager metricsManager;

    public GatewayPathValidationFilter() {
        this(null);
    }

    public GatewayPathValidationFilter(@Nullable GatewayMetricsManager metricsManager) {
        this.metricsManager = metricsManager;
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        ServerHttpRequest request = exchange.getRequest();
        URI uri = request.getURI();
        String rawPath = uri.getRawPath();

        if (!StringUtils.hasText(rawPath)) {
            exchange.getAttributes().put(GatewayConstants.ATTR_NORMALIZED_PATH, "/");
            return chain.filter(exchange);
        }

        // 1. 执行统一路径安全校验并产出规范路径
        String normalizedDecodedPath;
        try {
            normalizedDecodedPath = GatewayPathNormalizer.normalizeOrThrow(rawPath);
        } catch (ResponseStatusException ex) {
            log.warn("网关边缘防卫：检测到非法路径或编码绕过探测，已熔断请求: URI=[{}], reason=[{}]",
                    GatewayPathNormalizer.sanitizeForLog(rawPath, 256), ex.getReason());
            recordBlocked();
            return Mono.error(ex);
        }

        // 2. 缓存规范化解码路径，供下游 WebFilter / GlobalFilter 安全规则匹配共享
        exchange.getAttributes().put(GatewayConstants.ATTR_NORMALIZED_PATH, normalizedDecodedPath);

        // 3. 折叠原始路径中的连续多斜杠 (/// -> /)
        String collapsedRawPath = GatewayPathNormalizer.collapseSlashes(rawPath);
        if (!rawPath.equals(collapsedRawPath)) {
            ServerHttpRequest mutatedRequest = request.mutate()
                    .path(collapsedRawPath)
                    .build();
            return chain.filter(exchange.mutate().request(mutatedRequest).build());
        }

        return chain.filter(exchange);
    }

    private void recordBlocked() {
        GatewayMetricsManager manager = metricsManager != null ? metricsManager : GatewayMetricsManager.getActiveInstance();
        if (manager != null) {
            manager.recordSecurityBlocked("path", 400);
        }
    }

    @Override
    public int getOrder() {
        return GatewayConstants.ORDER_PATH_VALIDATION;
    }
}
