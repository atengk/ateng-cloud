package io.github.atengk.cloud.gateway.dao;

import cn.dev33.satoken.SaManager;
import cn.dev33.satoken.dao.SaTokenDao;
import cn.dev33.satoken.dao.SaTokenDaoDefaultImpl;
import cn.dev33.satoken.json.SaJsonTemplate;
import cn.dev33.satoken.json.SaJsonTemplateForJackson;
import cn.dev33.satoken.session.SaSession;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.connection.RedisKeyCommands;
import org.springframework.data.redis.connection.RedisStringCommands;
import org.springframework.data.redis.core.Cursor;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.ScanOptions;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.data.redis.core.types.Expiration;
import org.springframework.data.redis.serializer.RedisSerializer;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * GatewaySaTokenRedisDao 单元测试与跨进程协议一致性验证
 *
 * @author Ateng
 * @since 2026-11-28
 */
@ExtendWith(MockitoExtension.class)
@DisplayName("GatewaySaTokenRedisDao 单元测试")
class GatewaySaTokenRedisDaoTest {

    @Mock
    private StringRedisTemplate stringRedisTemplate;

    @Mock
    private ValueOperations<String, String> valueOperations;

    @Mock
    private RedisSerializer<String> stringSerializer;

    private SaTokenDao previousTokenDao;

    private SaJsonTemplate previousJsonTemplate;

    @BeforeEach
    void setUp() {
        previousTokenDao = SaManager.getSaTokenDao();
        previousJsonTemplate = SaManager.getSaJsonTemplate();
    }

    @AfterEach
    void tearDown() {
        SaManager.setSaTokenDao(previousTokenDao != null ? previousTokenDao : new SaTokenDaoDefaultImpl());
        if (previousJsonTemplate != null) {
            SaManager.setSaJsonTemplate(previousJsonTemplate);
        }
    }

    @Test
    @DisplayName("测试基础读写、永不过期、忽略无效 TTL 与删除")
    void testBasicCrudAndTtlSemantics() {
        GatewaySaTokenRedisDao dao = new GatewaySaTokenRedisDao(stringRedisTemplate);
        lenient().when(stringRedisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get("satoken:login:token:t1")).thenReturn("1001");

        assertEquals("1001", dao.get("satoken:login:token:t1"));
        assertNull(dao.get(null));

        dao.set("satoken:login:token:t1", "1001", 3600L);
        verify(valueOperations).set("satoken:login:token:t1", "1001", 3600L, TimeUnit.SECONDS);

        dao.set("satoken:var:same-token", "secret", SaTokenDao.NEVER_EXPIRE);
        verify(valueOperations).set("satoken:var:same-token", "secret");

        // 0 或 NOT_VALUE_EXPIRE(-2) 不执行写入
        StringRedisTemplate strictMock = mock(StringRedisTemplate.class);
        GatewaySaTokenRedisDao strictDao = new GatewaySaTokenRedisDao(strictMock);
        strictDao.set("k", "v", 0L);
        strictDao.set("k", "v", SaTokenDao.NOT_VALUE_EXPIRE);
        verifyNoInteractions(strictMock);

        dao.delete("satoken:login:token:t1");
        verify(stringRedisTemplate).delete("satoken:login:token:t1");
    }

    @Test
    @DisplayName("测试 update 优先 KEEPTTL，低版本回退按剩余 TTL 重设")
    void testUpdateKeepTtlAndFallback() {
        GatewaySaTokenRedisDao dao = new GatewaySaTokenRedisDao(stringRedisTemplate);
        when(stringRedisTemplate.getStringSerializer()).thenReturn(RedisSerializer.string());

        // 1. KEEPTTL 命中直接返回 true
        when(stringRedisTemplate.execute(any(RedisCallback.class))).thenAnswer(invocation -> {
            RedisCallback<?> cb = invocation.getArgument(0);
            RedisConnection conn = mock(RedisConnection.class);
            RedisStringCommands strCmd = mock(RedisStringCommands.class);
            when(conn.stringCommands()).thenReturn(strCmd);
            when(strCmd.set(any(byte[].class), any(byte[].class), any(Expiration.class),
                    any(RedisStringCommands.SetOption.class))).thenReturn(Boolean.TRUE);
            return cb.doInRedis(conn);
        });
        dao.update("k-keep", "v1");

        // 2. KEEPTTL 返回 false 时回退毫秒级 getExpire(MILLISECONDS) + opsForValue.set
        when(stringRedisTemplate.opsForValue()).thenReturn(valueOperations);
        when(stringRedisTemplate.execute(any(RedisCallback.class))).thenReturn(Boolean.FALSE);
        when(stringRedisTemplate.getExpire("k-ttl", TimeUnit.MILLISECONDS)).thenReturn(120_500L);
        when(stringRedisTemplate.getExpire("k-persist", TimeUnit.MILLISECONDS)).thenReturn(-1L);

        dao.update("k-ttl", "v2");
        verify(valueOperations).set("k-ttl", "v2", 120_500L, TimeUnit.MILLISECONDS);

        dao.update("k-persist", "v3");
        verify(valueOperations).set("k-persist", "v3");
    }

    @Test
    @DisplayName("测试 getTimeout、updateTimeout 与 SCAN 游标检索")
    void testTimeoutAndScanSearch() {
        GatewaySaTokenRedisDao dao = new GatewaySaTokenRedisDao(stringRedisTemplate);
        when(stringRedisTemplate.getExpire("satoken:k1", TimeUnit.SECONDS)).thenReturn(600L);
        assertEquals(600L, dao.getTimeout("satoken:k1"));

        when(stringRedisTemplate.getExpire("satoken:missing", TimeUnit.SECONDS)).thenReturn(null);
        assertEquals(SaTokenDao.NOT_VALUE_EXPIRE, dao.getTimeout("satoken:missing"));

        dao.updateTimeout("satoken:k1", 1800L);
        verify(stringRedisTemplate).expire("satoken:k1", 1800L, TimeUnit.SECONDS);

        dao.updateTimeout("satoken:k1", SaTokenDao.NEVER_EXPIRE);
        verify(stringRedisTemplate).persist("satoken:k1");

        when(stringRedisTemplate.getStringSerializer()).thenReturn(stringSerializer);
        when(stringSerializer.deserialize(any(byte[].class)))
                .thenReturn("satoken:login:token:a", "satoken:login:token:b");
        when(stringRedisTemplate.execute(any(RedisCallback.class))).thenAnswer(invocation -> {
            RedisCallback<?> cb = invocation.getArgument(0);
            RedisConnection conn = mock(RedisConnection.class);
            RedisKeyCommands keyCmd = mock(RedisKeyCommands.class);
            @SuppressWarnings("unchecked")
            Cursor<byte[]> cursor = mock(Cursor.class);
            when(conn.keyCommands()).thenReturn(keyCmd);
            when(keyCmd.scan(any(ScanOptions.class))).thenReturn(cursor);
            when(cursor.hasNext()).thenReturn(true, true, false);
            when(cursor.next()).thenReturn(
                    "satoken:login:token:a".getBytes(StandardCharsets.UTF_8),
                    "satoken:login:token:b".getBytes(StandardCharsets.UTF_8));
            return cb.doInRedis(conn);
        });

        List<String> keys = dao.searchData("satoken:login:", "token", 0, 10, true);
        assertEquals(2, keys.size());
        assertTrue(keys.containsAll(List.of("satoken:login:token:a", "satoken:login:token:b")));
    }

    @Test
    @DisplayName("跨进程线协议验证：SaSession 纯净 JSON 载荷可无损序列化并反序列化读取")
    void testSaSessionJsonProtocolCompatibility() {
        Map<String, String> redisMemory = new ConcurrentHashMap<>();
        StringRedisTemplate memoryTemplate = mock(StringRedisTemplate.class);
        @SuppressWarnings("unchecked")
        ValueOperations<String, String> ops = mock(ValueOperations.class);
        when(memoryTemplate.opsForValue()).thenReturn(ops);
        when(ops.get(anyString())).thenAnswer(inv -> redisMemory.get(inv.<String>getArgument(0)));
        org.mockito.Mockito.doAnswer(inv -> {
            redisMemory.put(inv.getArgument(0), inv.getArgument(1));
            return null;
        }).when(ops).set(anyString(), anyString(), org.mockito.ArgumentMatchers.anyLong(), any(TimeUnit.class));

        GatewaySaTokenRedisDao dao = new GatewaySaTokenRedisDao(memoryTemplate);
        SaManager.setSaTokenDao(dao);
        // 纯 Mockito 单元测试未启动 Spring SaBeanInject，需显式装配 Jackson 模板以消除测试执行顺序依赖
        SaManager.setSaJsonTemplate(new SaJsonTemplateForJackson());

        SaSession session = new SaSession("satoken-app:login:token-session:tok-100");
        session.set("login_user", Map.of("userId", "1001", "tenantId", "10", "roles", List.of("manager")));
        dao.setSession(session, 3600L);

        String storedRaw = redisMemory.get("satoken-app:login:token-session:tok-100");
        assertNotNull(storedRaw);
        assertTrue(storedRaw.contains("\"userId\""), "应保留纯净 JSON 字段");

        SaSession loaded = dao.getSession("satoken-app:login:token-session:tok-100");
        assertNotNull(loaded);
        @SuppressWarnings("unchecked")
        Map<String, Object> payload = (Map<String, Object>) loaded.get("login_user");
        assertEquals("1001", payload.get("userId"));
        assertEquals("10", payload.get("tenantId"));
    }
}
