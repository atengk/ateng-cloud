package io.github.atengk.cloud.gateway.ratelimit;

import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import org.springframework.cloud.gateway.filter.ratelimit.KeyResolver;
import org.springframework.util.StringUtils;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

/**
 * 基于 Sa-Token 登录用户与多账号体系维度的分布式限流键解析器
 *
 * <p>核心加固语义：
 * <ul>
 *     <li><b>零信任身份对齐</b>：严格仅从网关内部鉴权通过后注入的 {@link GatewayConstants#ATTR_USER_ID} 提取；</li>
 *     <li><b>多账号体系隔离</b>：默认账号体系（{@code login} 或未指定）生成 {@code user_<userId>} 保持向后兼容，
 *     非默认体系（如 {@code admin} / {@code member}）自动拼入体系隔离前缀 {@code user_<loginType>_<userId>}，
 *     杜绝跨账号体系相同数值 ID 共享同一限流桶；</li>
 *     <li><b>匿名请求弹性兜底</b>：未登录请求安全降级为 {@code anonymous_<ip>} 并清洗危险字符。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class UserKeyResolver implements KeyResolver {

    @Override
    public Mono<String> resolve(ServerWebExchange exchange) {
        if (exchange == null) {
            return Mono.just("anonymous_127.0.0.1");
        }
        String userId = exchange.getAttribute(GatewayConstants.ATTR_USER_ID);
        if (StringUtils.hasText(userId)) {
            String loginType = exchange.getAttribute(GatewayConstants.ATTR_LOGIN_TYPE);
            String rawKey;
            if (StringUtils.hasText(loginType) && !"login".equalsIgnoreCase(loginType.trim())) {
                rawKey = "user_" + loginType.trim() + "_" + userId.trim();
            } else {
                rawKey = "user_" + userId.trim();
            }
            return Mono.just(ApiKeyResolver.sanitizeRateLimitKey(rawKey, ApiKeyResolver.DEFAULT_MAX_KEY_LENGTH));
        }

        String ip = IpKeyResolver.resolveClientIp(exchange);
        return Mono.just(ApiKeyResolver.sanitizeRateLimitKey("anonymous_" + ip, ApiKeyResolver.DEFAULT_MAX_KEY_LENGTH));
    }
}
