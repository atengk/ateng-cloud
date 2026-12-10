package io.github.atengk.cloud.gateway.spi;

import io.github.atengk.cloud.gateway.sign.model.GatewaySignApp;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.util.Map;

/**
 * 网关开放接口验签成功后的受信上下文下游透传扩展钩子 SPI
 *
 * <p>在 {@code GatewaySignGuardFilter} 完成时间戳、Nonce 防重放、应用状态/白名单授权与数字签名校验通过后触发，
 * 支持将验签主体关联的应用标识、归属租户或动态业务属性转换为受控请求头向下游微服务透传；
 * 建议配合 {@code GatewayHeaderSanitizeFilter} 先洗后注，防止外部伪造同名请求头绕过验签注入。</p>
 *
 * @author Ateng
 * @since 2026-12-10
 */
@FunctionalInterface
public interface GatewaySignContextPropagator {

    /**
     * 基于验签通过后的开放应用主体解析待注入下游请求的受信标头映射
     *
     * @param exchange 当前响应式网关请求交换上下文
     * @param app      验签通过的开放应用主体对象
     * @return 待注入下游微服务的请求头字典 Mono（Key 为请求头名称，Value 为请求头值；为空或空 Map 时不额外注入）
     */
    Mono<Map<String, String>> resolveTrustedHeaders(ServerWebExchange exchange, GatewaySignApp app);
}
