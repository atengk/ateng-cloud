package io.github.atengk.cloud.gateway.filter;

import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import io.github.atengk.cloud.gateway.properties.AtengGatewaySecurityProperties;
import io.github.atengk.cloud.gateway.util.ClientIpResolver;
import org.springframework.core.Ordered;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

import java.util.List;

/**
 * 真实公网客户端 IP 解析边缘 WebFilter
 *
 * <p>升阶至 {@link WebFilter}（{@link GatewayConstants#ORDER_CLIENT_IP}），在 IP 黑白名单、头清洗、动态 CORS、
 * OpenAPI 守卫与路由匹配之前解析出权威真实公网 IP：
 * <ol>
 *     <li>优先按 {@code trusted-proxy-cidrs} 校验物理对端代理身份并自右向左剥离可信代理跳；未配 CIDR 时回退 {@code trusted-proxy-count}；</li>
 *     <li>写入 {@link GatewayConstants#ATTR_CLIENT_IP} 并单值覆写 {@code X-Real-IP}；</li>
 *     <li>默认同步规范化覆写下游 {@code X-Forwarded-For} 为权威真实 IP（{@code sanitize-forwarded-for=true}），
 *     彻底杜绝伪造 XFF 穿透网关污染下游 Sentinel / Traffic IP 规则。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class GatewayClientIpFilter implements WebFilter, Ordered {

    private final AtengGatewaySecurityProperties securityProperties;

    public GatewayClientIpFilter(AtengGatewaySecurityProperties securityProperties) {
        this.securityProperties = securityProperties;
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        int trustedProxyCount = securityProperties != null ? securityProperties.getTrustedProxyCount() : 1;
        List<String> trustedProxyCidrs = securityProperties != null ? securityProperties.getTrustedProxyCidrs() : null;
        boolean sanitizeXff = securityProperties == null || securityProperties.isSanitizeForwardedFor();

        String clientIp = ClientIpResolver.resolveClientIp(exchange.getRequest(), trustedProxyCount, trustedProxyCidrs);

        // 1. 将权威客户端真实 IP 绑定至当前 Exchange 上下文属性
        exchange.getAttributes().put(GatewayConstants.ATTR_CLIENT_IP, clientIp);

        // 2. 规范重注入 X-Real-IP 并按开关清洗覆写 X-Forwarded-For，向下游微服务透传单一权威真实 IP
        ServerHttpRequest mutatedRequest = exchange.getRequest().mutate()
                .headers(headers -> {
                    headers.set(GatewayConstants.X_REAL_IP, clientIp);
                    if (sanitizeXff) {
                        headers.set(GatewayConstants.X_FORWARDED_FOR, clientIp);
                    }
                })
                .build();

        return chain.filter(exchange.mutate().request(mutatedRequest).build());
    }

    @Override
    public int getOrder() {
        return GatewayConstants.ORDER_CLIENT_IP;
    }
}
