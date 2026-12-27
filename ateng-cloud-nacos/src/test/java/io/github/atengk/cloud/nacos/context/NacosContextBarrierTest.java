package io.github.atengk.cloud.nacos.context;

import io.github.atengk.boot.core.context.AsyncContext;
import io.github.atengk.boot.core.context.AsyncContextSnapshotProvider;
import io.github.atengk.boot.core.context.TenantContextHolder;
import io.github.atengk.boot.core.context.UserContextHolder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link NacosContextBarrier} 三元上下文快照隔离屏障单元测试
 *
 * @author Ateng
 * @since 2026-11-11
 */
class NacosContextBarrierTest {

    @AfterEach
    void tearDown() {
        MDC.clear();
        UserContextHolder.clear();
        TenantContextHolder.clear();
    }

    @Test
    @DisplayName("空白后台线程执行屏障：自动生成 traceId 注入，出口 100% 强制清空用户、租户与 ignoreTenant 状态")
    void testBarrierIsolatesEmptyWorkerThread() {
        MDC.clear();
        UserContextHolder.clear();
        TenantContextHolder.clear();

        AtomicReference<String> insideTraceId = new AtomicReference<>();

        NacosContextBarrier.run(() -> {
            insideTraceId.set(MDC.get(NacosContextBarrier.MDC_TRACE_ID_KEY));
            // 故意在回调内部污染三元上下文
            UserContextHolder.setUserId("polluted-user-001");
            TenantContextHolder.setTenantId("polluted-tenant-999");
            TenantContextHolder.setIgnoreTenant(true);
            MDC.put(NacosContextBarrier.MDC_TRACE_ID_KEY, "dirty-trace-id");
        });

        assertThat(insideTraceId.get()).isNotBlank();
        assertThat(insideTraceId.get()).hasSize(32).doesNotContain("-");

        // 退出屏障后必须彻底恢复为洁净空状态
        assertThat(MDC.get(NacosContextBarrier.MDC_TRACE_ID_KEY)).isNull();
        assertThat(UserContextHolder.getUserId()).isNull();
        assertThat(TenantContextHolder.getTenantId()).isNull();
        assertThat(TenantContextHolder.isIgnoreTenant()).isFalse();
    }

    @Test
    @DisplayName("已有业务请求线程执行屏障：延续并允许覆盖自定义 traceId，出口精确恢复原始三元上下文快照")
    void testBarrierRestoresCallerSnapshotOnNormalAndExceptionalExit() {
        MDC.put(NacosContextBarrier.MDC_TRACE_ID_KEY, "caller-trace-888");
        UserContextHolder.setUserId("caller-user-1001");
        TenantContextHolder.setTenantId("caller-tenant-2002");
        TenantContextHolder.setIgnoreTenant(true);

        // 1. 正常返回并验证传递 customTraceId 覆盖以及回调内恶意清空后的还原能力
        String result = NacosContextBarrier.call("custom-sub-trace-001", () -> {
            assertThat(MDC.get(NacosContextBarrier.MDC_TRACE_ID_KEY)).isEqualTo("custom-sub-trace-001");
            assertThat(UserContextHolder.getUserId()).isEqualTo("caller-user-1001");
            assertThat(TenantContextHolder.getTenantId()).isEqualTo("caller-tenant-2002");
            assertThat(TenantContextHolder.isIgnoreTenant()).isTrue();

            UserContextHolder.clear();
            TenantContextHolder.clear();
            MDC.clear();
            return "ok";
        });

        assertThat(result).isEqualTo("ok");
        assertThat(MDC.get(NacosContextBarrier.MDC_TRACE_ID_KEY)).isEqualTo("caller-trace-888");
        assertThat(UserContextHolder.getUserId()).isEqualTo("caller-user-1001");
        assertThat(TenantContextHolder.getTenantId()).isEqualTo("caller-tenant-2002");
        assertThat(TenantContextHolder.isIgnoreTenant()).isTrue();

        // 2. 回调内篡改上下文并抛出异常，依然 100% 对称还原
        assertThatThrownBy(() -> NacosContextBarrier.run(() -> {
            assertThat(MDC.get(NacosContextBarrier.MDC_TRACE_ID_KEY)).isEqualTo("caller-trace-888");
            UserContextHolder.setUserId("temp-other-user");
            TenantContextHolder.setTenantId("temp-other-tenant");
            TenantContextHolder.setIgnoreTenant(false);
            throw new IllegalStateException("Simulated callback crash");
        })).isInstanceOf(IllegalStateException.class).hasMessage("Simulated callback crash");

        assertThat(MDC.get(NacosContextBarrier.MDC_TRACE_ID_KEY)).isEqualTo("caller-trace-888");
        assertThat(UserContextHolder.getUserId()).isEqualTo("caller-user-1001");
        assertThat(TenantContextHolder.getTenantId()).isEqualTo("caller-tenant-2002");
        assertThat(TenantContextHolder.isIgnoreTenant()).isTrue();
    }

    @Test
    @DisplayName("callWithTrace 透传激活 traceId 并在异常与正常出口对称清理还原")
    void testCallWithTracePassesActiveTraceId() {
        MDC.clear();
        String generatedTrace = NacosContextBarrier.callWithTrace(traceId -> {
            assertThat(traceId).hasSize(32).doesNotContain("-");
            assertThat(MDC.get(NacosContextBarrier.MDC_TRACE_ID_KEY)).isEqualTo(traceId);
            return traceId;
        });
        assertThat(generatedTrace).hasSize(32);
        assertThat(MDC.get(NacosContextBarrier.MDC_TRACE_ID_KEY)).isNull();

        MDC.put(NacosContextBarrier.MDC_TRACE_ID_KEY, "existing-trace-xyz");
        String reusedTrace = NacosContextBarrier.callWithTrace(traceId -> traceId);
        assertThat(reusedTrace).isEqualTo("existing-trace-xyz");
        assertThat(MDC.get(NacosContextBarrier.MDC_TRACE_ID_KEY)).isEqualTo("existing-trace-xyz");
    }

    @Test
    @DisplayName("异步洁净隔离模式 runIsolated：清空原线程用户/租户/MDC 后注入独立 traceId，出口无损还原原线程现场")
    void testRunIsolatedClearsCallerIdentityAndRestoresOnExit() {
        MDC.put(NacosContextBarrier.MDC_TRACE_ID_KEY, "origin-trace-1");
        MDC.put("bizKey", "bizVal");
        UserContextHolder.setUserId("origin-user-1");
        TenantContextHolder.setTenantId("origin-tenant-1");
        TenantContextHolder.setIgnoreTenant(true);

        AtomicReference<String> isolatedTrace = new AtomicReference<>();
        NacosContextBarrier.runIsolated(() -> {
            isolatedTrace.set(MDC.get(NacosContextBarrier.MDC_TRACE_ID_KEY));
            assertThat(MDC.get("bizKey")).isNull();
            assertThat(UserContextHolder.getUserId()).isNull();
            assertThat(TenantContextHolder.getTenantId()).isNull();
            assertThat(TenantContextHolder.isIgnoreTenant()).isFalse();

            // 回调内制造污染
            UserContextHolder.setUserId("dirty-async-user");
            TenantContextHolder.setTenantId("dirty-async-tenant");
            MDC.put("extra", "leak");
        });

        assertThat(isolatedTrace.get()).isNotBlank().isNotEqualTo("origin-trace-1");
        assertThat(MDC.get(NacosContextBarrier.MDC_TRACE_ID_KEY)).isEqualTo("origin-trace-1");
        assertThat(MDC.get("bizKey")).isEqualTo("bizVal");
        assertThat(MDC.get("extra")).isNull();
        assertThat(UserContextHolder.getUserId()).isEqualTo("origin-user-1");
        assertThat(TenantContextHolder.getTenantId()).isEqualTo("origin-tenant-1");
        assertThat(TenantContextHolder.isIgnoreTenant()).isTrue();
    }

    @Test
    @DisplayName("底座 AsyncContext.capturePrevious 集成：扩展 SPI 遵循纯净快照捕获且无默认值回退污染")
    void testAsyncContextSpiCapturePreviousNoFallbackPollution() {
        ThreadLocal<String> extHolder = new ThreadLocal<>();
        AtomicInteger captureFallbackCount = new AtomicInteger();
        AtomicInteger capturePreviousCount = new AtomicInteger();
        AsyncContextSnapshotProvider provider = new AsyncContextSnapshotProvider() {
            @Override
            public Object capture() {
                captureFallbackCount.incrementAndGet();
                return extHolder.get() != null ? extHolder.get() : "FALLBACK_DEFAULT";
            }

            @Override
            public Object capturePrevious() {
                capturePreviousCount.incrementAndGet();
                return extHolder.get();
            }

            @Override
            public void apply(Object snapshot) {
                if (snapshot == null) {
                    extHolder.remove();
                } else {
                    extHolder.set((String) snapshot);
                }
            }

            @Override
            public void restore(Object snapshot) {
                apply(snapshot);
            }
        };

        AsyncContext.registerSnapshotProvider(provider);
        try {
            extHolder.remove();
            NacosContextBarrier.run(() -> extHolder.set("temp-inside-callback"));
            assertThat(captureFallbackCount.get()).isZero();
            assertThat(capturePreviousCount.get()).isGreaterThanOrEqualTo(1);
            // 出口必须干净移除，而不是回退污染成 FALLBACK_DEFAULT
            assertThat(extHolder.get()).isNull();

            // runIsolated 入口同样清空扩展维度（如灰度染色/XID），出口无损还原
            extHolder.set("caller-gray-tag");
            NacosContextBarrier.runIsolated(() -> {
                assertThat(extHolder.get()).isNull();
                extHolder.set("polluted-in-isolated");
            });
            assertThat(extHolder.get()).isEqualTo("caller-gray-tag");
        } finally {
            AsyncContext.unregisterSnapshotProvider(provider);
            extHolder.remove();
        }
    }
}
