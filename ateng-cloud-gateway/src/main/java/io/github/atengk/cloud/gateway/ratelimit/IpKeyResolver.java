package io.github.atengk.cloud.gateway.ratelimit;

import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import io.github.atengk.cloud.gateway.util.IpMatcher;
import org.springframework.cloud.gateway.filter.ratelimit.KeyResolver;
import org.springframework.util.StringUtils;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.net.InetSocketAddress;

/**
 * 基于客户端真实公网 IP 的分布式限流键解析器
 *
 * <p>核心加固语义：
 * <ul>
 *     <li>优先复用 {@code GatewayClientIpFilter} 注入的受信属性 {@link GatewayConstants#ATTR_CLIENT_IP}；</li>
 *     <li>回退读取 {@code X-Real-IP} 时严格校验合法 IP 字面量，阻断未启用边缘清洗时的非法标头注入；</li>
 *     <li>继续降级探测 TCP {@code remoteAddress}，保底回退 {@code 127.0.0.1}，全程无阻塞。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class IpKeyResolver implements KeyResolver {

    @Override
    public Mono<String> resolve(ServerWebExchange exchange) {
        return Mono.just(resolveClientIp(exchange));
    }

    /**
     * 统一安全解析客户端真实公网 IP（属性 -> 合法 X-Real-IP -> remoteAddress -> 127.0.0.1）
     *
     * @param exchange 服务网络交换契约
     * @return 解析出的可信真实客户端 IP
     */
    public static String resolveClientIp(ServerWebExchange exchange) {
        if (exchange == null) {
            return "127.0.0.1";
        }
        // 1. 优先从 GatewayClientIpFilter 解析出的安全属性获取
        String ip = exchange.getAttribute(GatewayConstants.ATTR_CLIENT_IP);
        if (StringUtils.hasText(ip)) {
            return ApiKeyResolver.sanitizeRateLimitKey(ip.trim(), 64);
        }

        // 2. 探测已清洗的 X-Real-IP 标头（校验合法 IP 字面量防控制字符/HashTag 注入）
        if (exchange.getRequest() != null && exchange.getRequest().getHeaders() != null) {
            String realIp = exchange.getRequest().getHeaders().getFirst(GatewayConstants.X_REAL_IP);
            if (StringUtils.hasText(realIp) && IpMatcher.isValidIpLiteral(realIp.trim())) {
                return realIp.trim();
            }
        }

        // 3. 从底层 TCP 连接远端地址获取
        if (exchange.getRequest() != null) {
            InetSocketAddress remoteAddress = exchange.getRequest().getRemoteAddress();
            if (remoteAddress != null && remoteAddress.getAddress() != null) {
                String host = remoteAddress.getAddress().getHostAddress();
                if (StringUtils.hasText(host)) {
                    int scopeIdx = host.indexOf('%');
                    return scopeIdx > 0 ? host.substring(0, scopeIdx) : host;
                }
            }
        }

        // 4. 保底默认地址
        return "127.0.0.1";
    }
}
