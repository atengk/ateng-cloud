package io.github.atengk.cloud.gateway.dao;

import cn.dev33.satoken.dao.SaTokenDao;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.ReactiveRedisCallback;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.ReactiveValueOperations;
import org.springframework.data.redis.core.ScanOptions;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * ReactiveGatewaySaTokenRedisDao 单元测试（含 Reactor 非阻塞线程安全与超时边界校验）
 *
 * @author Ateng
 * @since 2026-11-28
 */
@ExtendWith(MockitoExtension.class)
@DisplayName("ReactiveGatewaySaTokenRedisDao 单元测试")
class ReactiveGatewaySaTokenRedisDaoTest {

    @Mock
    private ReactiveStringRedisTemplate reactiveStringRedisTemplate;

    @Mock
    private ReactiveValueOperations<String, String> reactiveValueOps;

    @Test
    @DisplayName("验证基础 CRUD、Duration.ZERO 永不过期映射与 SCAN 检索")
    void testCrudTimeoutAndScan() {
        ReactiveGatewaySaTokenRedisDao dao = new ReactiveGatewaySaTokenRedisDao(
                reactiveStringRedisTemplate, Duration.ofSeconds(2));
        when(reactiveStringRedisTemplate.opsForValue()).thenReturn(reactiveValueOps);

        when(reactiveValueOps.get("satoken:t1")).thenReturn(Mono.just("1001"));
        assertEquals("1001", dao.get("satoken:t1"));

        when(reactiveValueOps.set("satoken:t1", "1001", Duration.ofSeconds(1800))).thenReturn(Mono.just(true));
        dao.set("satoken:t1", "1001", 1800L);
        verify(reactiveValueOps).set("satoken:t1", "1001", Duration.ofSeconds(1800));

        when(reactiveValueOps.set("satoken:same", "abc")).thenReturn(Mono.just(true));
        dao.set("satoken:same", "abc", SaTokenDao.NEVER_EXPIRE);
        verify(reactiveValueOps).set("satoken:same", "abc");

        ReactiveStringRedisTemplate strictMock = mock(ReactiveStringRedisTemplate.class);
        ReactiveGatewaySaTokenRedisDao strictDao = new ReactiveGatewaySaTokenRedisDao(strictMock, Duration.ofSeconds(1));
        strictDao.set("k", "v", 0L);
        strictDao.set("k", "v", SaTokenDao.NOT_VALUE_EXPIRE);
        verifyNoInteractions(strictMock);

        // update KEEPTTL 成功
        when(reactiveStringRedisTemplate.createMono(any(ReactiveRedisCallback.class)))
                .thenReturn(Mono.just(Boolean.TRUE));
        dao.update("satoken:t1", "1002");

        // update KEEPTTL 返回 false 时回退 Duration.ZERO -> setPersist
        when(reactiveStringRedisTemplate.createMono(any(ReactiveRedisCallback.class)))
                .thenReturn(Mono.just(Boolean.FALSE));
        when(reactiveStringRedisTemplate.getExpire("satoken:same")).thenReturn(Mono.just(Duration.ZERO));
        when(reactiveValueOps.set("satoken:same", "def")).thenReturn(Mono.just(true));
        dao.update("satoken:same", "def");
        verify(reactiveValueOps).set("satoken:same", "def");

        // getTimeout: Duration.ZERO -> NEVER_EXPIRE(-1); Mono.empty() -> NOT_VALUE_EXPIRE(-2); 正数秒精确返回
        assertEquals(SaTokenDao.NEVER_EXPIRE, dao.getTimeout("satoken:same"));
        when(reactiveStringRedisTemplate.getExpire("satoken:missing")).thenReturn(Mono.empty());
        assertEquals(SaTokenDao.NOT_VALUE_EXPIRE, dao.getTimeout("satoken:missing"));
        when(reactiveStringRedisTemplate.getExpire("satoken:t1")).thenReturn(Mono.just(Duration.ofSeconds(900)));
        assertEquals(900L, dao.getTimeout("satoken:t1"));

        when(reactiveStringRedisTemplate.expire("satoken:t1", Duration.ofSeconds(1200))).thenReturn(Mono.just(true));
        dao.updateTimeout("satoken:t1", 1200L);
        verify(reactiveStringRedisTemplate).expire("satoken:t1", Duration.ofSeconds(1200));

        when(reactiveStringRedisTemplate.persist("satoken:t1")).thenReturn(Mono.just(true));
        dao.updateTimeout("satoken:t1", SaTokenDao.NEVER_EXPIRE);
        verify(reactiveStringRedisTemplate).persist("satoken:t1");

        when(reactiveStringRedisTemplate.delete("satoken:t1")).thenReturn(Mono.just(1L));
        dao.delete("satoken:t1");
        verify(reactiveStringRedisTemplate).delete("satoken:t1");

        when(reactiveStringRedisTemplate.scan(any(ScanOptions.class)))
                .thenReturn(Flux.just("satoken:login:token:1", "satoken:login:token:2"));
        List<String> keys = dao.searchData("satoken:login:", "token", 0, 10, true);
        assertEquals(2, keys.size());
    }

    @Test
    @DisplayName("必须在 Reactor 非阻塞线程 (Schedulers.parallel) 上安全完成，不触发 Mono.block() 异常")
    void testSafeExecutionOnNonBlockingReactorThread() {
        ReactiveGatewaySaTokenRedisDao dao = new ReactiveGatewaySaTokenRedisDao(
                reactiveStringRedisTemplate, Duration.ofSeconds(2));
        when(reactiveStringRedisTemplate.opsForValue()).thenReturn(reactiveValueOps);
        when(reactiveValueOps.get("satoken:nonblocking")).thenReturn(
                Mono.delay(Duration.ofMillis(20)).thenReturn("payload-ok")
        );

        String result = Mono.fromCallable(() -> dao.get("satoken:nonblocking"))
                .subscribeOn(Schedulers.parallel())
                .block(Duration.ofSeconds(3));

        assertEquals("payload-ok", result);
    }

    @Test
    @DisplayName("响应式 Redis 操作超过有界超时时 Fail-Fast 抛出 IllegalStateException")
    void testOperationTimeoutFailFast() {
        ReactiveGatewaySaTokenRedisDao dao = new ReactiveGatewaySaTokenRedisDao(
                reactiveStringRedisTemplate, Duration.ofMillis(60));
        when(reactiveStringRedisTemplate.opsForValue()).thenReturn(reactiveValueOps);
        when(reactiveValueOps.get("satoken:slow")).thenReturn(Mono.never());

        IllegalStateException ex = assertThrows(IllegalStateException.class, () -> dao.get("satoken:slow"));
        assertTrue(ex.getMessage().contains("超时"));
    }
}
