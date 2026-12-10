package io.github.atengk.cloud.gateway.autoconfigure;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.atengk.cloud.gateway.properties.AtengGatewayProperties;
import io.github.atengk.cloud.gateway.provider.RedisReactiveGatewayWsTicketResolver;
import io.github.atengk.cloud.gateway.provider.SyncRedisReactiveGatewayWsTicketResolver;
import io.github.atengk.cloud.gateway.spi.ReactiveGatewayWsTicketResolver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.RedisOperations;
import org.springframework.data.redis.core.StringRedisTemplate;

/**
 * 网关 WebSocket 短票据 Redis 原子消费自动装配配置
 *
 * <p>严格隔离可选 Redis 依赖，优先级顺序：
 * {@code 用户自定义 ReactiveGatewayWsTicketResolver} &gt;
 * {@link RedisReactiveGatewayWsTicketResolver}（存在 {@link ReactiveStringRedisTemplate}） &gt;
 * {@link SyncRedisReactiveGatewayWsTicketResolver}（仅存在 {@link StringRedisTemplate}） &gt;
 * {@code SaTokenDaoReactiveGatewayWsTicketResolver}（无 Redis 兜底）。</p>
 *
 * @author Ateng
 * @since 2026-12-10
 */
@AutoConfiguration(
        afterName = {
                "org.springframework.boot.autoconfigure.data.redis.RedisAutoConfiguration",
                "org.springframework.boot.autoconfigure.data.redis.RedisReactiveAutoConfiguration"
        },
        before = AtengGatewayAutoConfiguration.class
)
@ConditionalOnClass({GlobalFilter.class, RedisOperations.class})
@ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.REACTIVE)
@EnableConfigurationProperties(AtengGatewayProperties.class)
@ConditionalOnProperty(prefix = "ateng.cloud.gateway", name = "enabled", havingValue = "true", matchIfMissing = true)
public class AtengGatewayWsTicketRedisAutoConfiguration {

    private static final Logger log = LoggerFactory.getLogger(AtengGatewayWsTicketRedisAutoConfiguration.class);

    /**
     * 存在响应式 ReactiveStringRedisTemplate 时优先装配非阻塞 Lua 短票据核销器
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(ReactiveStringRedisTemplate.class)
    @ConditionalOnProperty(prefix = "ateng.cloud.gateway.security", name = {"enabled", "sa-token-enabled"}, havingValue = "true", matchIfMissing = true)
    static class ReactiveRedisWsTicketConfiguration {

        @Bean
        @ConditionalOnBean(ReactiveStringRedisTemplate.class)
        @ConditionalOnMissingBean(ReactiveGatewayWsTicketResolver.class)
        public ReactiveGatewayWsTicketResolver redisReactiveGatewayWsTicketResolver(
                ReactiveStringRedisTemplate reactiveStringRedisTemplate,
                AtengGatewayProperties properties,
                ObjectProvider<ObjectMapper> objectMapperProvider) {
            log.info("网关检测到 ReactiveStringRedisTemplate，已激活非阻塞 Lua WS 握手短票据原子核销器");
            return new RedisReactiveGatewayWsTicketResolver(
                    reactiveStringRedisTemplate,
                    properties != null ? properties.getSecurity() : null,
                    objectMapperProvider.getIfAvailable()
            );
        }
    }

    /**
     * 仅存在同步 StringRedisTemplate 时回退装配弹性调度 Lua 短票据核销器
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(StringRedisTemplate.class)
    @ConditionalOnProperty(prefix = "ateng.cloud.gateway.security", name = {"enabled", "sa-token-enabled"}, havingValue = "true", matchIfMissing = true)
    static class SyncRedisWsTicketConfiguration {

        @Bean
        @ConditionalOnBean(StringRedisTemplate.class)
        @ConditionalOnMissingBean({ReactiveGatewayWsTicketResolver.class, ReactiveStringRedisTemplate.class})
        public ReactiveGatewayWsTicketResolver syncRedisReactiveGatewayWsTicketResolver(
                StringRedisTemplate stringRedisTemplate,
                AtengGatewayProperties properties,
                ObjectProvider<ObjectMapper> objectMapperProvider) {
            log.info("网关检测到 StringRedisTemplate，已激活有界弹性调度 Lua WS 握手短票据原子核销器");
            return new SyncRedisReactiveGatewayWsTicketResolver(
                    stringRedisTemplate,
                    properties != null ? properties.getSecurity() : null,
                    objectMapperProvider.getIfAvailable()
            );
        }
    }
}
