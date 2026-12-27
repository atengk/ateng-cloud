package io.github.atengk.cloud.gateway.provider;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.atengk.boot.core.code.CommonResultCode;
import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.boot.core.util.JsonUtil;
import io.github.atengk.cloud.gateway.model.GatewayWsTicketPrincipal;
import io.github.atengk.cloud.gateway.properties.AtengGatewaySecurityProperties;
import io.github.atengk.cloud.gateway.spi.ReactiveGatewayWsTicketResolver;
import io.github.atengk.cloud.gateway.support.GatewayWsTicketSupport;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.util.StringUtils;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.util.Collections;
import java.util.Objects;

/**
 * 基于 {@link ReactiveStringRedisTemplate} 的非阻塞 WebSocket 短票据 Lua 原子消费解析器
 *
 * <p>严格通过单次 Lua {@code GET + DEL} 在 Redis 服务端原子读取并销毁短票据，
 * 零阻塞 Netty EventLoop，并在 Redis 连接或脚本执行异常时执行 Fail-Closed 返回 HTTP 503。</p>
 *
 * @author Ateng
 * @since 2026-12-10
 */
public class RedisReactiveGatewayWsTicketResolver implements ReactiveGatewayWsTicketResolver {

    private static final Logger log = LoggerFactory.getLogger(RedisReactiveGatewayWsTicketResolver.class);

    private static final RedisScript<String> CONSUME_SCRIPT = createConsumeScript();

    private final ReactiveStringRedisTemplate redisTemplate;
    private final AtengGatewaySecurityProperties securityProperties;
    private final ObjectMapper objectMapper;

    public RedisReactiveGatewayWsTicketResolver(ReactiveStringRedisTemplate redisTemplate,
                                                AtengGatewaySecurityProperties securityProperties,
                                                ObjectMapper objectMapper) {
        this.redisTemplate = Objects.requireNonNull(redisTemplate, "ReactiveStringRedisTemplate 不能为空");
        this.securityProperties = securityProperties != null ? securityProperties : new AtengGatewaySecurityProperties();
        this.objectMapper = objectMapper != null ? objectMapper : JsonUtil.getObjectMapper();
    }

    private static RedisScript<String> createConsumeScript() {
        DefaultRedisScript<String> script = new DefaultRedisScript<>();
        script.setScriptText(GatewayWsTicketSupport.CONSUME_LUA_SCRIPT);
        script.setResultType(String.class);
        return script;
    }

    @Override
    public Mono<GatewayWsTicketPrincipal> resolveAndConsume(ServerWebExchange exchange, String ticket, String loginType) {
        String storeKey = GatewayWsTicketSupport.buildStoreKey(ticket, securityProperties);
        if (!StringUtils.hasText(storeKey)) {
            return Mono.empty();
        }
        boolean compositeEnabled = securityProperties.isCompositeLoginIdEnabled();
        String compositeDelimiter = securityProperties.getCompositeLoginIdDelimiter();

        return redisTemplate.execute(CONSUME_SCRIPT, Collections.singletonList(storeKey), Collections.emptyList())
                .next()
                .timeout(GatewayWsTicketSupport.resolveOperationTimeout(securityProperties))
                .flatMap(rawStored -> {
                    GatewayWsTicketPrincipal principal = GatewayWsTicketSupport.parseRawPayload(
                            rawStored, objectMapper, compositeEnabled, compositeDelimiter);
                    return principal != null ? Mono.just(principal) : Mono.empty();
                })
                .onErrorMap(ex -> !(ex instanceof BusinessException), ex -> {
                    log.error("[GatewayWsTicket] 响应式 Redis 原子核销 WS 短票据异常: key={}",
                            GatewayWsTicketSupport.maskStoreKey(storeKey), ex);
                    return new BusinessException(CommonResultCode.SERVICE_UNAVAILABLE, "票据校验存储服务暂不可用", ex);
                });
    }
}
