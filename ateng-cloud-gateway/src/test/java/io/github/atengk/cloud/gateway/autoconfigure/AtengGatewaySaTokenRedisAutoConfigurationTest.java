package io.github.atengk.cloud.gateway.autoconfigure;

import cn.dev33.satoken.dao.SaTokenDao;
import cn.dev33.satoken.dao.SaTokenDaoDefaultImpl;
import io.github.atengk.cloud.gateway.dao.GatewaySaTokenRedisDao;
import io.github.atengk.cloud.gateway.dao.ReactiveGatewaySaTokenRedisDao;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.boot.test.context.runner.ReactiveWebApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.StringRedisTemplate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

/**
 * AtengGatewaySaTokenRedisAutoConfiguration 自动装配单元测试
 *
 * @author Ateng
 * @since 2026-11-28
 */
@DisplayName("AtengGatewaySaTokenRedisAutoConfiguration 自动装配测试")
class AtengGatewaySaTokenRedisAutoConfigurationTest {

    private final ReactiveWebApplicationContextRunner reactiveRunner = new ReactiveWebApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(AtengGatewaySaTokenRedisAutoConfiguration.class));

    @Test
    @DisplayName("同时存在 StringRedisTemplate 与 ReactiveStringRedisTemplate 时优先装配 GatewaySaTokenRedisDao")
    void shouldPreferSyncStringRedisTemplateWhenBothPresent() {
        reactiveRunner
                .withUserConfiguration(BothTemplatesConfig.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(SaTokenDao.class);
                    assertThat(context.getBean(SaTokenDao.class)).isInstanceOf(GatewaySaTokenRedisDao.class);
                });
    }

    @Test
    @DisplayName("仅存在 ReactiveStringRedisTemplate 时回退装配 ReactiveGatewaySaTokenRedisDao")
    void shouldFallbackToReactiveStringRedisTemplate() {
        reactiveRunner
                .withUserConfiguration(ReactiveOnlyTemplateConfig.class)
                .withPropertyValues("ateng.cloud.gateway.security.sa-token-redis-timeout=5s")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(SaTokenDao.class);
                    assertThat(context.getBean(SaTokenDao.class)).isInstanceOf(ReactiveGatewaySaTokenRedisDao.class);
                });
    }

    @Test
    @DisplayName("用户自定义 SaTokenDao 或显式关闭开关时自动让位不重复注册")
    void shouldBackOffForCustomDaoOrDisabledSwitches() {
        reactiveRunner
                .withUserConfiguration(BothTemplatesConfig.class, CustomDaoConfig.class)
                .run(context -> {
                    assertThat(context).hasSingleBean(SaTokenDao.class);
                    assertThat(context.getBean(SaTokenDao.class)).isInstanceOf(SaTokenDaoDefaultImpl.class);
                });

        reactiveRunner
                .withUserConfiguration(BothTemplatesConfig.class)
                .withPropertyValues("ateng.cloud.gateway.security.sa-token-redis-dao-enabled=false")
                .run(context -> assertThat(context).doesNotHaveBean(SaTokenDao.class));

        reactiveRunner
                .withUserConfiguration(BothTemplatesConfig.class)
                .withPropertyValues("ateng.cloud.gateway.security.sa-token-enabled=false")
                .run(context -> assertThat(context).doesNotHaveBean(SaTokenDao.class));
    }

    @Test
    @DisplayName("非 Reactive 应用上下文环境下不激活网关 Redis SaTokenDao 自动配置")
    void shouldNotActivateInNonReactiveApp() {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(AtengGatewaySaTokenRedisAutoConfiguration.class))
                .withUserConfiguration(BothTemplatesConfig.class)
                .run(context -> {
                    assertThat(context).doesNotHaveBean(AtengGatewaySaTokenRedisAutoConfiguration.class);
                    assertThat(context).doesNotHaveBean(SaTokenDao.class);
                });
    }

    @Configuration(proxyBeanMethods = false)
    static class BothTemplatesConfig {

        @Bean
        StringRedisTemplate stringRedisTemplate() {
            return mock(StringRedisTemplate.class);
        }

        @Bean
        ReactiveStringRedisTemplate reactiveStringRedisTemplate() {
            return mock(ReactiveStringRedisTemplate.class);
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class ReactiveOnlyTemplateConfig {

        @Bean
        ReactiveStringRedisTemplate reactiveStringRedisTemplate() {
            return mock(ReactiveStringRedisTemplate.class);
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class CustomDaoConfig {

        @Bean
        SaTokenDao customSaTokenDao() {
            return new SaTokenDaoDefaultImpl();
        }
    }
}
