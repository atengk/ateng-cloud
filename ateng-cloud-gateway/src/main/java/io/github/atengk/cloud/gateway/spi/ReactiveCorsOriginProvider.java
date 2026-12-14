package io.github.atengk.cloud.gateway.spi;

import io.github.atengk.cloud.gateway.model.GatewayCorsPolicy;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

/**
 * 响应式动态路径级 CORS 来源校验扩展点 SPI
 *
 * <p>面向 OAuth 2.0 / OIDC 等运行时按路径或动态客户端注册元数据校验跨站来源的场景：
 * <ul>
 *     <li>返回非空 {@link GatewayCorsPolicy}（含 {@link GatewayCorsPolicy#deny()} 与空白名单）代表由本解析器权威接管；</li>
 *     <li>返回 {@link Mono#empty()} 代表本解析器不接管当前请求，交由后续低优先级解析器或退让至静态 {@code globalcors}；</li>
 *     <li>容器中多个实现 Bean 按 Spring {@code @Order} / {@link org.springframework.core.Ordered} 排序，首个非空结果生效。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-12-14
 */
@FunctionalInterface
public interface ReactiveCorsOriginProvider {

    /**
     * 异步解析当前跨站请求对应的动态 CORS 策略
     *
     * @param exchange 当前响应式请求上下文
     * @return 命中的 {@link GatewayCorsPolicy}；不接管时返回 {@link Mono#empty()}
     */
    Mono<GatewayCorsPolicy> resolve(ServerWebExchange exchange);
}
