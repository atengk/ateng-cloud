package io.github.atengk.cloud.gateway.provider;

import cn.dev33.satoken.SaManager;
import cn.dev33.satoken.config.SaTokenConfig;
import cn.dev33.satoken.dao.SaTokenDao;
import cn.dev33.satoken.dao.SaTokenDaoDefaultImpl;
import cn.dev33.satoken.dao.auto.SaTokenDaoByObjectFollowString;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.atengk.boot.core.code.CommonResultCode;
import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.cloud.gateway.autoconfigure.AtengGatewayAutoConfiguration;
import io.github.atengk.cloud.gateway.autoconfigure.AtengGatewayWsTicketRedisAutoConfiguration;
import io.github.atengk.cloud.gateway.model.GatewayWsTicketPrincipal;
import io.github.atengk.cloud.gateway.properties.AtengGatewaySecurityProperties;
import io.github.atengk.cloud.gateway.spi.ReactiveGatewayWsTicketResolver;
import io.github.atengk.cloud.gateway.support.GatewayWsTicketSupport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.jackson.JacksonAutoConfiguration;
import org.springframework.boot.test.context.FilteredClassLoader;
import org.springframework.boot.test.context.runner.ReactiveWebApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.RedisOperations;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * WebSocket 握手短票据键构造、多格式解包、Lua 并发防重放及四阶自动装配测试
 *
 * @author Ateng
 * @since 2026-12-10
 */
@DisplayName("GatewayWsTicketResolver 与四阶自动装配测试")
class GatewayWsTicketResolverAndAutoConfigTest {

    private final ObjectMapper objectMapper = new ObjectMapper();

    private final ReactiveWebApplicationContextRunner contextRunner = new ReactiveWebApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                    JacksonAutoConfiguration.class,
                    AtengGatewayWsTicketRedisAutoConfiguration.class,
                    AtengGatewayAutoConfiguration.class
            ))
            .withPropertyValues(
                    "ateng.cloud.gateway.dynamic-route.enabled=false",
                    "ateng.cloud.gateway.traffic.enabled=false",
                    "ateng.cloud.gateway.rate-limiter.enabled=false",
                    "ateng.cloud.gateway.openapi.enabled=false",
                    "ateng.cloud.gateway.sign.enabled=false"
            );

    private SaTokenConfig previousConfig;
    private SaTokenDao previousDao;
    private boolean configCaptured;
    private boolean daoCaptured;

    @AfterEach
    void restoreSaManagerState() {
        if (configCaptured) {
            SaManager.setConfig(previousConfig);
            previousConfig = null;
            configCaptured = false;
        }
        if (daoCaptured) {
            SaManager.setSaTokenDao(previousDao);
            previousDao = null;
            daoCaptured = false;
        }
    }

    @Test
    @DisplayName("GatewayWsTicketSupport 键名派生遵循全局 tokenName 并支持自定义前缀")
    void testStoreKeyDerivation() {
        AtengGatewaySecurityProperties props = new AtengGatewaySecurityProperties();
        assertEquals("satoken:temp-token:tk-01", GatewayWsTicketSupport.buildStoreKey(" tk-01 ", props));

        previousConfig = SaManager.getConfig();
        configCaptured = true;
        SaTokenConfig customConfig = new SaTokenConfig();
        customConfig.setTokenName("ateng-token");
        SaManager.setConfig(customConfig);
        assertEquals("ateng-token:temp-token:tk-02", GatewayWsTicketSupport.buildStoreKey("tk-02", props));

        props.getWsTicket().setRedisKeyPrefix("ateng:realtime:ticket:");
        assertEquals("ateng:realtime:ticket:tk-03", GatewayWsTicketSupport.buildStoreKey("tk-03", props));
        assertNull(GatewayWsTicketSupport.buildStoreKey("  ", props));
    }

    @Test
    @DisplayName("GatewayWsTicketSupport 兼容 TempTokenHelper 外层双引号嵌套 JSON、裸 JSON 与受控复合字符串")
    void testParseRawPayloadMultiFormats() {
        // 1. SaJsonTemplateForJackson 序列化后的外层字符串字面量包装 ("\"{...}\"") + Number tenantId
        String doubleWrappedJson = "\"{\\\"userId\\\":\\\"u-101\\\",\\\"tenantId\\\":1002,"
                + "\\\"loginType\\\":\\\"admin\\\",\\\"roles\\\":[\\\"ADMIN\\\"],"
                + "\\\"permissions\\\":[\\\"ws:read\\\"],\\\"superAdmin\\\":true,"
                + "\\\"extraAttributes\\\":{\\\"dept\\\":\\\"ops\\\"}}\"";
        GatewayWsTicketPrincipal p1 = GatewayWsTicketSupport.parseRawPayload(doubleWrappedJson, objectMapper, true);
        assertNotNull(p1);
        assertEquals("u-101", p1.userId());
        assertEquals("1002", p1.tenantId());
        assertEquals("admin", p1.loginType());
        assertEquals(Set.of("ADMIN"), p1.roles());
        assertEquals(Set.of("ws:read"), p1.permissions());
        assertTrue(p1.superAdmin());
        assertEquals("ops", p1.extraAttributes().get("dept"));

        // 2. 裸 JSON 且 userId 自带下划线：绝对保留 wx_2002，绝不错误拆分为 tenantId=wx
        String rawJsonUnderscoreUser = "{\"userId\":\"wx_2002\",\"tenantId\":\"t-wx\"}";
        GatewayWsTicketPrincipal p2 = GatewayWsTicketSupport.parseRawPayload(rawJsonUnderscoreUser, objectMapper, true);
        assertNotNull(p2);
        assertEquals("wx_2002", p2.userId());
        assertEquals("t-wx", p2.tenantId());

        // 3. 缺少 userId 的 JSON 对象拒绝接收
        assertNull(GatewayWsTicketSupport.parseRawPayload("{\"tenantId\":\"t-1\"}", objectMapper, true));

        // 4. 纯字符串/数字字面量受 compositeLoginIdEnabled 控制拆分
        GatewayWsTicketPrincipal pComposite = GatewayWsTicketSupport.parseRawPayload("\"t-9_u-88\"", objectMapper, true);
        assertNotNull(pComposite);
        assertEquals("u-88", pComposite.userId());
        assertEquals("t-9", pComposite.tenantId());

        GatewayWsTicketPrincipal pNoSplit = GatewayWsTicketSupport.parseRawPayload("t-9_u-88", objectMapper, false);
        assertNotNull(pNoSplit);
        assertEquals("t-9_u-88", pNoSplit.userId());
        assertNull(pNoSplit.tenantId());

        GatewayWsTicketPrincipal pNumeric = GatewayWsTicketSupport.parseRawPayload("10086", objectMapper, true);
        assertNotNull(pNumeric);
        assertEquals("10086", pNumeric.userId());
    }

    @Test
    @DisplayName("RedisReactiveGatewayWsTicketResolver 支持 Lua 原子单胜出并发消费并在存储故障时 Fail-Closed 503")
    @SuppressWarnings("unchecked")
    void testReactiveRedisResolverAtomicConcurrencyAndFailClosed503() {
        ReactiveStringRedisTemplate reactiveRedis = mock(ReactiveStringRedisTemplate.class);
        AtengGatewaySecurityProperties props = new AtengGatewaySecurityProperties();
        String expectedKey = "satoken:temp-token:tk-lua-race";

        AtomicReference<String> serverSlot = new AtomicReference<>("{\"userId\":\"u-lua\",\"tenantId\":\"t-lua\"}");
        when(reactiveRedis.execute(any(RedisScript.class), eq(Collections.singletonList(expectedKey)), eq(Collections.emptyList())))
                .thenAnswer(inv -> {
                    String val = serverSlot.getAndSet(null);
                    return val != null ? Flux.just(val) : Flux.empty();
                });

        RedisReactiveGatewayWsTicketResolver resolver = new RedisReactiveGatewayWsTicketResolver(reactiveRedis, props, objectMapper);
        MockServerWebExchange exchange = MockServerWebExchange.from(MockServerHttpRequest.get("/ws/live").build());

        List<Integer> wins = Flux.range(0, 100)
                .flatMap(i -> resolver.resolveAndConsume(exchange, "tk-lua-race", null)
                        .map(p -> "u-lua".equals(p.userId()) && "t-lua".equals(p.tenantId()) ? 1 : 0)
                        .defaultIfEmpty(0)
                        .subscribeOn(Schedulers.boundedElastic()), 100)
                .collectList()
                .block();
        assertNotNull(wins);
        assertEquals(1, wins.stream().mapToInt(Integer::intValue).sum(), "Lua 原子 GET+DEL 仅允许单次消费成功");
        assertNull(serverSlot.get());

        // Redis 故障或超时触发 Fail-Closed HTTP 503
        when(reactiveRedis.execute(any(RedisScript.class), eq(Collections.singletonList("satoken:temp-token:tk-down")), eq(Collections.emptyList())))
                .thenReturn(Flux.error(new RuntimeException("redis timeout")));
        BusinessException ex = assertThrows(BusinessException.class,
                () -> resolver.resolveAndConsume(exchange, "tk-down", null).block());
        assertEquals(CommonResultCode.SERVICE_UNAVAILABLE.getCode(), ex.getCode());

        AtengGatewaySecurityProperties fastTimeoutProps = new AtengGatewaySecurityProperties();
        fastTimeoutProps.setSaTokenRedisTimeout(Duration.ofMillis(50));
        RedisReactiveGatewayWsTicketResolver timeoutResolver = new RedisReactiveGatewayWsTicketResolver(
                reactiveRedis, fastTimeoutProps, objectMapper);
        when(reactiveRedis.execute(any(RedisScript.class), eq(Collections.singletonList("satoken:temp-token:tk-hang")), eq(Collections.emptyList())))
                .thenReturn(Flux.never());
        BusinessException timeoutEx = assertThrows(BusinessException.class,
                () -> timeoutResolver.resolveAndConsume(exchange, "tk-hang", null).block());
        assertEquals(CommonResultCode.SERVICE_UNAVAILABLE.getCode(), timeoutEx.getCode());
    }

    @Test
    @DisplayName("SyncRedisReactiveGatewayWsTicketResolver 通过 boundedElastic 执行同步 Lua 消费与 503 降级")
    @SuppressWarnings("unchecked")
    void testSyncRedisResolverAtomicAndFailClosed503() {
        StringRedisTemplate syncRedis = mock(StringRedisTemplate.class);
        AtengGatewaySecurityProperties props = new AtengGatewaySecurityProperties();
        String expectedKey = "satoken:temp-token:tk-sync-1";

        AtomicReference<String> slot = new AtomicReference<>("{\"userId\":\"u-sync\",\"tenantId\":\"t-sync\"}");
        when(syncRedis.execute(any(RedisScript.class), eq(Collections.singletonList(expectedKey))))
                .thenAnswer(inv -> slot.getAndSet(null));

        SyncRedisReactiveGatewayWsTicketResolver resolver = new SyncRedisReactiveGatewayWsTicketResolver(syncRedis, props, objectMapper);
        MockServerWebExchange exchange = MockServerWebExchange.from(MockServerHttpRequest.get("/ws/live").build());

        GatewayWsTicketPrincipal first = resolver.resolveAndConsume(exchange, "tk-sync-1", null).block();
        assertNotNull(first);
        assertEquals("u-sync", first.userId());
        assertEquals("t-sync", first.tenantId());
        assertNull(resolver.resolveAndConsume(exchange, "tk-sync-1", null).block());

        when(syncRedis.execute(any(RedisScript.class), eq(Collections.singletonList("satoken:temp-token:tk-sync-err"))))
                .thenThrow(new RuntimeException("sync redis failure"));
        BusinessException ex = assertThrows(BusinessException.class,
                () -> resolver.resolveAndConsume(exchange, "tk-sync-err", null).block());
        assertEquals(CommonResultCode.SERVICE_UNAVAILABLE.getCode(), ex.getCode());
    }

    @Test
    @DisplayName("SaTokenDaoReactiveGatewayWsTicketResolver 64 分段 ReentrantLock 并发抢占仅 1 胜出并兼容 Redis DAO")
    void testSaTokenDaoFallback100ConcurrencyAndFollowStringDao() {
        previousDao = SaManager.getSaTokenDao();
        daoCaptured = true;

        // 1. 真实 SaTokenDaoDefaultImpl 100 线程并发抢占仅 1 次成功
        SaTokenDaoDefaultImpl defaultDao = new SaTokenDaoDefaultImpl();
        SaManager.setSaTokenDao(defaultDao);
        String key = "satoken:temp-token:tk-dao-race";
        defaultDao.setObject(key, new GatewayWsTicketPrincipal("u-dao", "t-dao"), 60);

        AtengGatewaySecurityProperties props = new AtengGatewaySecurityProperties();
        SaTokenDaoReactiveGatewayWsTicketResolver resolver = new SaTokenDaoReactiveGatewayWsTicketResolver(props, objectMapper);
        MockServerWebExchange exchange = MockServerWebExchange.from(MockServerHttpRequest.get("/ws/live").build());

        AtomicInteger successCount = new AtomicInteger();
        Flux.range(0, 100)
                .flatMap(i -> resolver.resolveAndConsume(exchange, "tk-dao-race", null)
                        .doOnNext(p -> {
                            if ("u-dao".equals(p.userId()) && "t-dao".equals(p.tenantId())) {
                                successCount.incrementAndGet();
                            }
                        })
                        .subscribeOn(Schedulers.boundedElastic()), 100)
                .blockLast();
        assertEquals(1, successCount.get(), "64 分段 ReentrantLock 必须保障单票据高并发严格一次消费");
        assertNull(defaultDao.getObject(key));

        // 2. SaTokenDaoByObjectFollowString 走字符串 dao.get + dao.delete
        SaTokenDaoByObjectFollowString stringFollowDao = mock(SaTokenDaoByObjectFollowString.class);
        String followKey = "satoken:temp-token:tk-follow";
        when(stringFollowDao.get(followKey)).thenReturn("{\"userId\":\"u-follow\",\"tenantId\":\"t-follow\"}", (String) null);
        SaManager.setSaTokenDao(stringFollowDao);

        GatewayWsTicketPrincipal p = resolver.resolveAndConsume(exchange, "tk-follow", null).block();
        assertNotNull(p);
        assertEquals("u-follow", p.userId());
        assertEquals("t-follow", p.tenantId());
        verify(stringFollowDao).delete(followKey);
        assertNull(resolver.resolveAndConsume(exchange, "tk-follow", null).block());

        // 3. SaTokenDao 底层运行期异常须 Fail-Closed 转译为 503 BusinessException
        when(stringFollowDao.get("satoken:temp-token:tk-dao-err"))
                .thenThrow(new IllegalStateException("dao connection broken"));
        BusinessException daoEx = assertThrows(BusinessException.class,
                () -> resolver.resolveAndConsume(exchange, "tk-dao-err", null).block());
        assertEquals(CommonResultCode.SERVICE_UNAVAILABLE.getCode(), daoEx.getCode());
    }

    @Test
    @DisplayName("四阶自动装配优先级：自定义 > ReactiveStringRedisTemplate > StringRedisTemplate > SaTokenDao 兜底")
    void testFourTierAutoConfigurationPrecedence() {
        // Tier 4：无 Redis 相关类路径时自动装配 SaTokenDaoReactiveGatewayWsTicketResolver
        contextRunner
                .withClassLoader(new FilteredClassLoader(RedisOperations.class, ReactiveStringRedisTemplate.class, StringRedisTemplate.class))
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(ReactiveGatewayWsTicketResolver.class);
                    assertInstanceOf(SaTokenDaoReactiveGatewayWsTicketResolver.class,
                            context.getBean(ReactiveGatewayWsTicketResolver.class));
                });

        // Tier 3b：仅存在同步 StringRedisTemplate 时装配 SyncRedisReactiveGatewayWsTicketResolver
        contextRunner
                .withUserConfiguration(SyncOnlyRedisConfig.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(ReactiveGatewayWsTicketResolver.class);
                    assertInstanceOf(SyncRedisReactiveGatewayWsTicketResolver.class,
                            context.getBean(ReactiveGatewayWsTicketResolver.class));
                });

        // Tier 3a：同时存在 ReactiveStringRedisTemplate 与 StringRedisTemplate 时优先装配非阻塞 Lua 解析器
        contextRunner
                .withUserConfiguration(BothRedisTemplatesConfig.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(ReactiveGatewayWsTicketResolver.class);
                    assertInstanceOf(RedisReactiveGatewayWsTicketResolver.class,
                            context.getBean(ReactiveGatewayWsTicketResolver.class));
                });

        // Tier 1：用户自定义 ReactiveGatewayWsTicketResolver 最高优先让位
        contextRunner
                .withUserConfiguration(BothRedisTemplatesConfig.class, CustomResolverConfig.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(ReactiveGatewayWsTicketResolver.class);
                    ReactiveGatewayWsTicketResolver bean = context.getBean(ReactiveGatewayWsTicketResolver.class);
                    assertFalse(bean instanceof RedisReactiveGatewayWsTicketResolver);
                    assertFalse(bean instanceof SyncRedisReactiveGatewayWsTicketResolver);
                    assertFalse(bean instanceof SaTokenDaoReactiveGatewayWsTicketResolver);
                });

        // 关闭集中鉴权开关时自动关闭 WS 票据解析器装配
        contextRunner
                .withUserConfiguration(BothRedisTemplatesConfig.class)
                .withPropertyValues("ateng.cloud.gateway.security.sa-token-enabled=false")
                .run(context -> assertThat(context).doesNotHaveBean(ReactiveGatewayWsTicketResolver.class));
    }

    @Configuration(proxyBeanMethods = false)
    static class SyncOnlyRedisConfig {
        @Bean
        StringRedisTemplate stringRedisTemplate() {
            return mock(StringRedisTemplate.class);
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class BothRedisTemplatesConfig {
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
    static class CustomResolverConfig {
        @Bean
        ReactiveGatewayWsTicketResolver customWsTicketResolver() {
            return (exchange, ticket, loginType) -> Mono.just(new GatewayWsTicketPrincipal("custom", "t-custom"));
        }
    }
}
