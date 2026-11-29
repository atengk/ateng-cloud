package io.github.atengk.cloud.gateway.autoconfigure;

import cn.dev33.satoken.dao.SaTokenDao;
import io.github.atengk.cloud.gateway.dao.GatewaySaTokenRedisDao;
import io.github.atengk.cloud.gateway.dao.ReactiveGatewaySaTokenRedisDao;
import io.github.atengk.cloud.gateway.properties.AtengGatewayProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewaySecurityProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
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
 * 网关 Sa-Token Redis 分布式持久层自动装配配置
 *
 * <p>严格隔离可选 Redis 依赖，优先级顺序：
 * {@code 用户自定义 SaTokenDao} > {@link GatewaySaTokenRedisDao}（存在 {@link StringRedisTemplate}） >
 * {@link ReactiveGatewaySaTokenRedisDao}（仅存在 {@link ReactiveStringRedisTemplate}）。
 * 均采用零自定义 Key 前缀与纯净 JSON 协议，实现与下游微服务 {@code SaTokenRedisDao} 会话及 {@code Same-Token} 跨进程互通。</p>
 *
 * @author Ateng
 * @since 2026-11-28
 */
@AutoConfiguration(
        afterName = {
                "org.springframework.boot.autoconfigure.data.redis.RedisAutoConfiguration",
                "org.springframework.boot.autoconfigure.data.redis.RedisReactiveAutoConfiguration"
        },
        before = AtengGatewayAutoConfiguration.class
)
@ConditionalOnClass({GlobalFilter.class, SaTokenDao.class, RedisOperations.class})
@ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.REACTIVE)
@EnableConfigurationProperties(AtengGatewayProperties.class)
@ConditionalOnProperty(prefix = "ateng.cloud.gateway", name = "enabled", havingValue = "true", matchIfMissing = true)
public class AtengGatewaySaTokenRedisAutoConfiguration {

    private static final Logger log = LoggerFactory.getLogger(AtengGatewaySaTokenRedisAutoConfiguration.class);

    /**
     * 存在同步 StringRedisTemplate 时优先装配 GatewaySaTokenRedisDao
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(StringRedisTemplate.class)
    @ConditionalOnProperty(prefix = "ateng.cloud.gateway.security", name = {"enabled", "sa-token-enabled", "sa-token-redis-dao-enabled"}, havingValue = "true", matchIfMissing = true)
    static class StringRedisTemplateSaTokenDaoConfiguration {

        @Bean
        @ConditionalOnBean(StringRedisTemplate.class)
        @ConditionalOnMissingBean(SaTokenDao.class)
        public SaTokenDao gatewaySaTokenRedisDao(StringRedisTemplate stringRedisTemplate) {
            log.info("网关检测到 StringRedisTemplate，已激活跨进程分布式 Sa-Token Redis 持久层 (GatewaySaTokenRedisDao)");
            return new GatewaySaTokenRedisDao(stringRedisTemplate);
        }
    }

    /**
     * 仅存在响应式 ReactiveStringRedisTemplate 时回退装配 ReactiveGatewaySaTokenRedisDao
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(ReactiveStringRedisTemplate.class)
    @ConditionalOnProperty(prefix = "ateng.cloud.gateway.security", name = {"enabled", "sa-token-enabled", "sa-token-redis-dao-enabled"}, havingValue = "true", matchIfMissing = true)
    static class ReactiveStringRedisTemplateSaTokenDaoConfiguration {

        @Bean
        @ConditionalOnBean(ReactiveStringRedisTemplate.class)
        @ConditionalOnMissingBean({SaTokenDao.class, StringRedisTemplate.class})
        public SaTokenDao reactiveGatewaySaTokenRedisDao(
                ReactiveStringRedisTemplate reactiveStringRedisTemplate,
                AtengGatewayProperties properties) {
            AtengGatewaySecurityProperties secProps = properties != null ? properties.getSecurity() : null;
            log.info("网关检测到 ReactiveStringRedisTemplate，已激活响应式分布式 Sa-Token Redis 持久层 (ReactiveGatewaySaTokenRedisDao)");
            return new ReactiveGatewaySaTokenRedisDao(
                    reactiveStringRedisTemplate,
                    secProps != null ? secProps.getSaTokenRedisTimeout() : null
            );
        }
    }
}
