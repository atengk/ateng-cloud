package io.github.atengk.cloud.gateway.spi;

import io.github.atengk.cloud.gateway.model.GatewayWsTicketPrincipal;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

/**
 * WebSocket 握手一次性短票据响应式原子核销 SPI
 *
 * <p>核心契约：
 * <ul>
 *     <li>实现必须在单次原子读取内销毁票据（如 Redis Lua {@code GET + DEL}），确保并发重放仅首次命中；</li>
 *     <li>票据有效时返回包含 {@code userId}（及可选工作 {@code tenantId}、{@code loginType}）的 {@link Mono}；</li>
 *     <li>票据不存在、已过期或已被消费时返回 {@link Mono#empty()}，由网关执行 Fail-Closed HTTP 401 阻断；</li>
 *     <li>底层存储发生网络/连接故障时返回异常信号（推荐 {@code BusinessException(SERVICE_UNAVAILABLE, ...)}），触发 Fail-Closed 503。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-12-10
 */
@FunctionalInterface
public interface ReactiveGatewayWsTicketResolver {

    /**
     * 原子消费并解析一次性 WebSocket 握手短票据
     *
     * @param exchange  当前网关响应式交换机
     * @param ticket    从请求 Query 参数中提取出的短票据令牌
     * @param loginType 当前路由解析出的目标 Sa-Token 账号体系标识
     * @return 受信主体身份；票据无效或已消耗时返回空 Mono
     */
    Mono<GatewayWsTicketPrincipal> resolveAndConsume(ServerWebExchange exchange, String ticket, String loginType);
}
