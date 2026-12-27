package io.github.atengk.cloud.gateway.spi;

import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

/**
 * 响应式 IP 黑白名单动态决策 SPI 扩展点（非阻塞推荐）
 *
 * <p>适用于基于 {@code ReactiveStringRedisTemplate}、动态风控库或内存布隆过滤器的异步 IP 访问控制，
 * 避免同步远程调用阻塞 Netty EventLoop；容器中同时存在本 SPI 与旧版同步 {@link IpFilterProvider} 时，本 SPI 优先生效。</p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
@FunctionalInterface
public interface ReactiveIpFilterProvider {

    /**
     * 响应式判定指定客户端真实 IP 是否允许通过网关
     *
     * @param exchange 当前响应式请求上下文
     * @param clientIp 已解析校验的权威客户端真实 IP
     * @return {@code Mono.just(true)} 放行；{@code Mono.just(false)} 或 {@code Mono.empty()} 触发 HTTP 403 拒止
     */
    Mono<Boolean> isAllowed(ServerWebExchange exchange, String clientIp);
}
