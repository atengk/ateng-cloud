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
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.util.StringUtils;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.util.Collections;
import java.util.Objects;

/**
 * 基于同步 {@link StringRedisTemplate} 的有界弹性调度 WebSocket 短票据 Lua 原子消费解析器
 *
 * <p>当容器未装配 {@code ReactiveStringRedisTemplate} 但存在同步 {@link StringRedisTemplate} 时作为适配实现，
 * 将同步 Redis Lua {@code GET + DEL} 卸载至 {@link Schedulers#boundedElastic()} 执行以避免阻塞 Netty EventLoop，
 * 发生存储故障时 Fail-Closed 返回 HTTP 503。</p>
 *
 * @author Ateng
 * @since 2026-12-10
 */
public class SyncRedisReactiveGatewayWsTicketResolver implements ReactiveGatewayWsTicketResolver {

    private static final Logger log = LoggerFactory.getLogger(SyncRedisReactiveGatewayWsTicketResolver.class);

    private static final RedisScript<String> CONSUME_SCRIPT = createConsumeScript();

    private final StringRedisTemplate stringRedisTemplate;
    private final AtengGatewaySecurityProperties securityProperties;
    private final ObjectMapper objectMapper;

    public SyncRedisReactiveGatewayWsTicketResolver(StringRedisTemplate stringRedisTemplate,
                                                    AtengGatewaySecurityProperties securityProperties,
                                                    ObjectMapper objectMapper) {
        this.stringRedisTemplate = Objects.requireNonNull(stringRedisTemplate, "StringRedisTemplate 不能为空");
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

        return Mono.fromCallable(() -> {
                    String rawStored = stringRedisTemplate.execute(CONSUME_SCRIPT, Collections.singletonList(storeKey));
                    return GatewayWsTicketSupport.parseRawPayload(rawStored, objectMapper, compositeEnabled, compositeDelimiter);
                })
                .subscribeOn(Schedulers.boundedElastic())
                .timeout(GatewayWsTicketSupport.resolveOperationTimeout(securityProperties))
                .flatMap(principal -> principal != null ? Mono.just(principal) : Mono.empty())
                .onErrorMap(ex -> !(ex instanceof BusinessException), ex -> {
                    log.error("[GatewayWsTicket] 同步 Redis 原子核销 WS 短票据异常: key={}",
                            GatewayWsTicketSupport.maskStoreKey(storeKey), ex);
                    return new BusinessException(CommonResultCode.SERVICE_UNAVAILABLE, "票据校验存储服务暂不可用", ex);
                });
    }
}
