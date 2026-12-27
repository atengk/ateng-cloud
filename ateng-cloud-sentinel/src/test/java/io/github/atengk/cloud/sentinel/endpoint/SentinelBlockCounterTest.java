package io.github.atengk.cloud.sentinel.endpoint;

import com.alibaba.csp.sentinel.slots.block.BlockException;
import com.alibaba.csp.sentinel.slots.block.authority.AuthorityException;
import com.alibaba.csp.sentinel.slots.block.degrade.DegradeException;
import com.alibaba.csp.sentinel.slots.block.flow.FlowException;
import com.alibaba.csp.sentinel.slots.block.flow.param.ParamFlowException;
import com.alibaba.csp.sentinel.slots.system.SystemBlockException;
import io.github.atengk.cloud.sentinel.event.SentinelBlockEvent;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Sentinel 高并发无锁阻断计数器与环形事件历史单元测试
 *
 * @author Ateng
 * @since 2026-10-31
 */
class SentinelBlockCounterTest {

    private SentinelBlockCounter counter;

    @BeforeEach
    void setUp() {
        MDC.clear();
        counter = new SentinelBlockCounter();
    }

    @AfterEach
    void tearDown() {
        MDC.clear();
    }

    @Test
    @DisplayName("应精准分类统计 5 大标准阻断异常与自定义异常并生成原子快照")
    void shouldClassifyAllFiveBlockExceptionTypesAndCaptureLastEvent() {
        assertThat(counter.getBlockedTotal()).isZero();
        assertThat(counter.getLastBlockEvent()).isNull();
        assertThat(counter.getRecentBlockEvents()).isEmpty();

        counter.recordBlock(new FlowException("flow-rule"), "/api/orders", "10.0.0.1");
        counter.recordBlock(new DegradeException("degrade-rule"), "/api/pay", "10.0.0.2");
        counter.recordBlock(new ParamFlowException("param-rule", "item-1"), "/api/items", "10.0.0.3");
        counter.recordBlock(new SystemBlockException("sys-rule", "qps"), "/api/sys", "10.0.0.4");
        counter.recordBlock(new AuthorityException("auth-rule"), "/api/admin", "10.0.0.5");

        BlockException customBlock = new BlockException("custom-rule") {};
        counter.recordBlock(customBlock, "/api/custom", "10.0.0.6");

        assertThat(counter.getBlockedTotal()).isEqualTo(6);
        assertThat(counter.getTotalBlocked()).isEqualTo(6);
        assertThat(counter.getFlowCount()).isEqualTo(1);
        assertThat(counter.getDegradeCount()).isEqualTo(1);
        assertThat(counter.getParamFlowCount()).isEqualTo(1);
        assertThat(counter.getSystemCount()).isEqualTo(1);
        assertThat(counter.getAuthorityCount()).isEqualTo(1);
        assertThat(counter.getOtherCount()).isEqualTo(1);

        SentinelBlockCounter.BlockEventSnapshot snapshot = counter.getLastBlockEvent();
        assertThat(snapshot).isNotNull();
        assertThat(snapshot.resource()).isEqualTo("/api/custom");
        assertThat(snapshot.ruleType()).isEqualTo("UNKNOWN");
        assertThat(snapshot.clientIp()).isEqualTo("10.0.0.6");
        assertThat(snapshot.timestamp()).isPositive();
        assertThat(counter.getRecentBlockEvents()).hasSize(6);
        assertThat(counter.getRecentBlockEvents().get(0).resource()).isEqualTo("/api/custom");
    }

    @Test
    @DisplayName("应忽略 null 异常并对空白资源名与缺省消息进行安全兜底")
    void shouldIgnoreNullExceptionAndFallbackBlankMetadata() {
        counter.recordBlock(null, "/api/ignored");
        assertThat(counter.getBlockedTotal()).isZero();

        counter.recordBlock(new FlowException("limit-app-x"), "   ");
        assertThat(counter.getBlockedTotal()).isEqualTo(1);
        assertThat(counter.getLastBlockEvent().resource()).isEqualTo("unknown");
        assertThat(counter.getLastBlockEvent().clientIp()).isNull();
        assertThat(counter.getLastBlockEvent().message()).isNotBlank();
    }

    @Test
    @DisplayName("有界环形历史队列应严格封顶容量并按最新倒序排列，同时支持发布可选 SentinelBlockEvent")
    void shouldEnforceBoundedRingHistoryAndPublishOptionalBlockEvent() {
        SentinelBlockCounter bounded = new SentinelBlockCounter(3);
        List<SentinelBlockEvent> received = new ArrayList<>();
        bounded.configureEventPublishing(event -> {
            if (event instanceof SentinelBlockEvent blockEvent) {
                received.add(blockEvent);
            }
        }, true);

        for (int i = 1; i <= 5; i++) {
            bounded.recordBlock(new FlowException("rule-" + i), "/api/r/" + i, "10.0.0." + i, "trace-" + i, "origin-" + i);
        }

        assertThat(bounded.getBlockedTotal()).isEqualTo(5);
        assertThat(bounded.getRecentBlockEvents())
                .hasSize(3)
                .extracting(SentinelBlockCounter.BlockEventSnapshot::resource)
                .containsExactly("/api/r/5", "/api/r/4", "/api/r/3");
        assertThat(received).hasSize(5);
        assertThat(received.get(4).getOrigin()).isEqualTo("origin-5");
    }

    @Test
    @DisplayName("高并发多线程下 LongAdder 计数与有界环形队列应保持线程安全不丢数")
    void shouldMaintainThreadSafetyUnderConcurrency() throws InterruptedException {
        int threads = 8;
        int perThread = 200;
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        executor.setCorePoolSize(threads);
        executor.setMaxPoolSize(threads);
        executor.setThreadNamePrefix("test-sentinel-counter-");
        executor.initialize();

        CountDownLatch latch = new CountDownLatch(threads);
        try {
            for (int t = 0; t < threads; t++) {
                final int idx = t;
                executor.execute(() -> {
                    try {
                        for (int i = 0; i < perThread; i++) {
                            counter.recordBlock(new FlowException("concurrent"), "/api/res-" + idx, "127.0.0.1");
                        }
                    } finally {
                        latch.countDown();
                    }
                });
            }
            assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
        } finally {
            executor.shutdown();
        }

        assertThat(counter.getBlockedTotal()).isEqualTo((long) threads * perThread);
        assertThat(counter.getFlowCount()).isEqualTo((long) threads * perThread);
        assertThat(counter.getRecentBlockEvents()).hasSize(SentinelBlockCounter.DEFAULT_HISTORY_SIZE);

        counter.reset();
        assertThat(counter.getBlockedTotal()).isZero();
        assertThat(counter.getFlowCount()).isZero();
        assertThat(counter.getLastBlockEvent()).isNull();
        assertThat(counter.getRecentBlockEvents()).isEmpty();
    }

    @Test
    @DisplayName("应正确记录全链路 traceId 与 origin，并在缺省时自动从 MDC 提取且兼容 5 参快照构造器")
    void shouldCaptureTraceIdAndOriginWithMdcFallback() {
        MDC.put("traceId", "mdc-trace-999");

        counter.recordBlock(new FlowException("flow"), "/api/orders", "10.0.0.9", null, "order-bff");
        SentinelBlockCounter.BlockEventSnapshot first = counter.getLastBlockEvent();
        assertThat(first.traceId()).isEqualTo("mdc-trace-999");
        assertThat(first.origin()).isEqualTo("order-bff");

        counter.recordBlock(new DegradeException("degrade"), "/api/pay", "10.0.0.8", "explicit-trace-1", "gateway");
        SentinelBlockCounter.BlockEventSnapshot second = counter.getLastBlockEvent();
        assertThat(second.traceId()).isEqualTo("explicit-trace-1");
        assertThat(second.origin()).isEqualTo("gateway");

        SentinelBlockCounter.BlockEventSnapshot legacy = new SentinelBlockCounter.BlockEventSnapshot(
                1000L, "/api/legacy", "FLOW", "127.0.0.1", "blocked");
        assertThat(legacy.traceId()).isEqualTo("mdc-trace-999");
        assertThat(legacy.origin()).isNull();
    }
}
