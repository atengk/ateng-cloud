package io.github.atengk.cloud.dubbo.overload;

import io.github.atengk.boot.core.code.CommonResultCode;
import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.cloud.dubbo.handler.DubboOverloadExceptionHandler;
import io.github.atengk.cloud.dubbo.metrics.DubboMetricsManager;
import io.github.atengk.cloud.dubbo.properties.AtengDubboProperties;
import io.github.atengk.cloud.dubbo.support.DubboExceptionUtils;
import io.github.atengk.cloud.dubbo.support.DubboPropertiesHolder;
import io.micrometer.core.instrument.FunctionCounter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.dubbo.common.URL;
import org.apache.dubbo.common.threadpool.event.ThreadPoolExhaustedEvent;
import org.apache.dubbo.remoting.http12.HttpResult;
import org.apache.dubbo.remoting.http12.exception.HttpStatusException;
import org.apache.dubbo.rpc.AppResponse;
import org.apache.dubbo.rpc.Invoker;
import org.apache.dubbo.rpc.RpcException;
import org.apache.dubbo.rpc.RpcInvocation;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Dubbo 线程池过载保护、单一记账、虚拟线程过载池与统计观测单元测试
 *
 * @author Ateng
 * @since 2026-10-31
 */
class DubboOverloadTest {

    @BeforeEach
    void setUp() {
        DubboPropertiesHolder.set(new AtengDubboProperties());
        DubboOverloadListener.reset();
        DubboOverloadHandler.resetJstackDumpTimestamp();
        DubboMetricsManager.resetGlobalState();
    }

    @AfterEach
    void tearDown() {
        DubboPropertiesHolder.reset();
        DubboOverloadListener.reset();
        DubboMetricsManager.resetGlobalState();
    }

    @Test
    @DisplayName("DubboOverloadListener: 事件派发、拒绝计数与时间戳重置")
    void testDubboOverloadListener() {
        assertThat(DubboOverloadListener.getRejectedCount()).isEqualTo(0);
        assertThat(DubboOverloadListener.getLastExhaustedTimestamp()).isEqualTo(0);

        DubboOverloadListener listener = new DubboOverloadListener();
        ThreadPoolExhaustedEvent event = new ThreadPoolExhaustedEvent("ThreadPool full on port 20880");
        listener.onEvent(event);

        assertThat(DubboOverloadListener.getRejectedCount()).isEqualTo(1);
        assertThat(DubboOverloadListener.getLastExhaustedTimestamp()).isGreaterThan(0);

        DubboOverloadListener.incrementRejectCount();
        assertThat(DubboOverloadListener.getRejectedCount()).isEqualTo(2);

        DubboOverloadListener.reset();
        assertThat(DubboOverloadListener.getRejectedCount()).isEqualTo(0);
        assertThat(DubboOverloadListener.getLastExhaustedTimestamp()).isEqualTo(0);
    }

    @Test
    @DisplayName("DubboOverloadHandler: 抛出受管 DubboThreadPoolExhaustedException(RejectedExecutionException 子类) 且全链路严格单一记账")
    void testDubboOverloadHandlerAndSingleAccounting() {
        DubboOverloadHandler handler = new DubboOverloadHandler("TestWorkerPool");

        ThreadPoolExecutor executor = new ThreadPoolExecutor(
                1, 1, 0L, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(1),
                handler
        );

        DubboThreadPoolExhaustedException[] captured = new DubboThreadPoolExhaustedException[1];
        assertThatThrownBy(() -> handler.rejectedExecution(() -> {}, executor))
                .isInstanceOf(DubboThreadPoolExhaustedException.class)
                .isInstanceOf(RejectedExecutionException.class)
                .satisfies(e -> {
                    DubboThreadPoolExhaustedException ex = (DubboThreadPoolExhaustedException) e;
                    assertThat(ex.getPoolName()).isEqualTo("TestWorkerPool");
                    assertThat(ex.isCounted()).isTrue();
                    assertThat(ex.getMessage()).contains("Thread pool is EXHAUSTED!");
                    captured[0] = ex;
                });

        // 1. Handler 派发事件并精确记账 1 次
        assertThat(DubboOverloadListener.getRejectedCount()).isEqualTo(1);

        // 2. 下游 Triple DubboOverloadExceptionHandler 转译 429 但绝不重复记账
        DubboOverloadExceptionHandler tripleHandler = new DubboOverloadExceptionHandler();
        Object grpcRes = tripleHandler.handleGrpc(captured[0], null, null);
        assertThat(grpcRes).isInstanceOf(HttpResult.class);
        Object body = ((HttpResult<?>) grpcRes).getBody();
        assertThat(body).isInstanceOf(BusinessException.class);
        assertThat(((BusinessException) body).getCode()).isEqualTo(CommonResultCode.TOO_MANY_REQUESTS.getCode());
        assertThat(DubboOverloadListener.getRejectedCount()).isEqualTo(1);

        // 3. 下游 DubboOverloadFilter 再次遇到同一异常同样幂等跳过记账
        DubboOverloadFilter filter = new DubboOverloadFilter();
        Invoker<?> invoker = mock(Invoker.class);
        when(invoker.getInterface()).thenReturn((Class) OverloadService.class);
        RpcInvocation invocation = new RpcInvocation();
        invocation.setMethodName("processJob");
        AppResponse response = new AppResponse(captured[0]);
        filter.onResponse(response, invoker, invocation);
        assertThat(response.getException()).isInstanceOf(BusinessException.class);
        assertThat(DubboOverloadListener.getRejectedCount()).isEqualTo(1);

        executor.shutdown();
    }

    @Test
    @DisplayName("DubboOverloadHandler: Triple 协议过载抛出 429 HttpStatusException 并保留 DubboThreadPoolExhaustedException 因果链与单一记账")
    void testTripleProtocolOverloadThrowsHttpStatus429() {
        URL triUrl = URL.valueOf("tri://127.0.0.1:50051/DemoService?threads=1&queues=0");
        DubboOverloadHandler handler = new DubboOverloadHandler("DubboServerHandler:50051", triUrl);
        ThreadPoolExecutor executor = new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(1), handler);
        try {
            assertThatThrownBy(() -> handler.rejectedExecution(() -> {}, executor))
                    .isInstanceOf(HttpStatusException.class)
                    .satisfies(e -> {
                        HttpStatusException httpEx = (HttpStatusException) e;
                        assertThat(httpEx.getStatusCode()).isEqualTo(CommonResultCode.TOO_MANY_REQUESTS.getCode());
                        assertThat(httpEx.getCause()).isInstanceOf(DubboThreadPoolExhaustedException.class);
                        assertThat(DubboExceptionUtils.isOverloadException(httpEx)).isTrue();
                        assertThat(DubboOverloadFilter.recordOverloadOnce(httpEx, null)).isFalse();
                    });
            assertThat(DubboOverloadListener.getRejectedCount()).isEqualTo(1);
            assertThat(DubboExceptionUtils.isOverloadException(
                    new RpcException("CANCELLED : Canceled by remote peer, errorCode=429"))).isTrue();
            assertThat(DubboExceptionUtils.isOverloadException(
                    new RpcException("CANCELLED : Canceled by remote peer, errorCode=500"))).isFalse();
        } finally {
            executor.shutdown();
        }
    }

    @Test
    @DisplayName("DubboOverloadMetrics: 绑定 Micrometer 并动态反映拒绝指标与实时登记线程池状态")
    void testDubboOverloadMetrics() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        DubboOverloadMetrics metrics = new DubboOverloadMetrics();
        metrics.bindTo(registry);

        FunctionCounter rejectCounter = registry.find("dubbo.threadpool.reject").functionCounter();
        assertThat(rejectCounter).isNotNull();
        assertThat(rejectCounter.count()).isEqualTo(0.0);

        DubboOverloadListener.incrementRejectCount();
        DubboOverloadListener.incrementRejectCount();
        assertThat(rejectCounter.count()).isEqualTo(2.0);

        ThreadPoolExecutor executor = new ThreadPoolExecutor(
                5, 10, 60L, TimeUnit.SECONDS, new ArrayBlockingQueue<>(50)
        );
        metrics.registerCustomExecutor(registry, "test-pool", executor);

        Gauge coreGauge = registry.find("dubbo.threadpool.core").tag("pool", "test-pool").gauge();
        assertThat(coreGauge).isNotNull();
        assertThat(coreGauge.value()).isEqualTo(5.0);

        Gauge maxGauge = registry.find("dubbo.threadpool.max").tag("pool", "test-pool").gauge();
        assertThat(maxGauge).isNotNull();
        assertThat(maxGauge.value()).isEqualTo(10.0);

        executor.shutdown();
    }

    @Test
    @DisplayName("DubboOverloadFilter: 同步捕获过载 RpcException 转译 429，且消费端配置有效 mock 时无条件放行让路原生降级")
    void testDubboOverloadFilterTranslationAndMockBypass() {
        DubboOverloadFilter filter = new DubboOverloadFilter();

        // 1. 未配置 mock -> 转译为 429 BusinessException
        Invoker<?> invoker = mock(Invoker.class);
        when(invoker.getInterface()).thenReturn((Class) OverloadService.class);
        when(invoker.getUrl()).thenReturn(URL.valueOf("tri://127.0.0.1:50051/OverloadService?side=consumer"));

        RpcInvocation invocation = new RpcInvocation();
        invocation.setMethodName("processJob");
        RpcException overloadEx = new RpcException("Thread pool is EXHAUSTED on provider!");
        when(invoker.invoke(any())).thenThrow(overloadEx);

        assertThatThrownBy(() -> filter.invoke(invoker, invocation))
                .isInstanceOf(BusinessException.class)
                .satisfies(e -> {
                    BusinessException be = (BusinessException) e;
                    assertThat(be.getCode()).isEqualTo(CommonResultCode.TOO_MANY_REQUESTS.getCode());
                    assertThat(be.getCause()).isSameAs(overloadEx);
                });
        assertThat(DubboOverloadListener.getRejectedCount()).isEqualTo(1);

        // 2. 消费端配置有效 mock=fail:return null -> 放行原始 RpcException 供外层 MockClusterInvoker 执行原生降级
        Invoker<?> mockInvoker = mock(Invoker.class);
        when(mockInvoker.getInterface()).thenReturn((Class) OverloadService.class);
        when(mockInvoker.getUrl()).thenReturn(URL.valueOf("tri://127.0.0.1:50051/OverloadService?side=consumer&mock=true"));
        when(mockInvoker.invoke(any())).thenThrow(overloadEx);

        assertThatThrownBy(() -> filter.invoke(mockInvoker, invocation))
                .isSameAs(overloadEx);
    }

    @Test
    @DisplayName("DubboOverloadFilter: onResponse 拦截过载异常并转译为 BusinessException")
    void testDubboOverloadFilterOnResponse() {
        DubboOverloadFilter filter = new DubboOverloadFilter();
        Invoker<?> invoker = mock(Invoker.class);
        when(invoker.getInterface()).thenReturn((Class) OverloadService.class);

        RpcInvocation invocation = new RpcInvocation();
        invocation.setMethodName("processJob");

        AppResponse response = new AppResponse(new RejectedExecutionException("Worker threads can not be used anymore"));
        filter.onResponse(response, invoker, invocation);

        assertThat(response.hasException()).isTrue();
        assertThat(response.getException()).isInstanceOf(BusinessException.class);
        BusinessException be = (BusinessException) response.getException();
        assertThat(be.getCode()).isEqualTo(CommonResultCode.TOO_MANY_REQUESTS.getCode());
        assertThat(response.getValue()).isNull();
    }

    @Test
    @DisplayName("DubboOverloadThreadPool: 构造线程池、挂载 DubboOverloadHandler 并实时向 DubboMetricsManager 登记")
    void testDubboOverloadThreadPoolLiveRegistration() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        DubboMetricsManager manager = new DubboMetricsManager(new AtengDubboProperties(), registry);
        DubboPropertiesHolder.setMetricsManager(manager);

        DubboOverloadThreadPool threadPool = new DubboOverloadThreadPool();
        URL url = URL.valueOf("dubbo://127.0.0.1:20880?threads=2&threadname=CustomOverloadPool");

        Executor executor = threadPool.getExecutor(url);
        assertThat(executor).isInstanceOf(ThreadPoolExecutor.class);

        ThreadPoolExecutor poolExecutor = (ThreadPoolExecutor) executor;
        assertThat(poolExecutor.getRejectedExecutionHandler()).isInstanceOf(DubboOverloadHandler.class);
        // 实时登记至 Micrometer 与内存快照，零时序漏绑
        Gauge maxGauge = registry.find(DubboMetricsManager.METRIC_THREADPOOL_MAX)
                .tag("pool", "CustomOverloadPool:20880")
                .gauge();
        assertThat(maxGauge).isNotNull();
        assertThat(maxGauge.value()).isEqualTo(2.0);
        poolExecutor.shutdown();
    }

    @Test
    @DisplayName("DubboVirtualOverloadThreadPool: 有界 Semaphore 并发门控满载立即抛 DubboThreadPoolExhaustedException 并在 JDK17 安全回退")
    void testVirtualOverloadBoundedSemaphoreAndJdkCompatibility() throws Exception {
        // 1. 验证 BoundedVirtualExecutor 精确有界并发门控与过载拒绝（跨 JDK 17/21 通用白盒验证，不使用 Executors）
        SimpleMeterRegistry vRegistry = new SimpleMeterRegistry();
        DubboMetricsManager vManager = new DubboMetricsManager(new AtengDubboProperties(), vRegistry);
        DubboPropertiesHolder.setMetricsManager(vManager);
        ExecutorService backing = new ThreadPoolExecutor(
                2, 2, 0L, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(4));
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        try {
            DubboVirtualOverloadThreadPool.BoundedVirtualExecutor bounded =
                    new DubboVirtualOverloadThreadPool.BoundedVirtualExecutor(
                            "VirtualTestPool", 1, null, backing::execute);
            DubboMetricsManager.registerLiveVirtualPool("VirtualTestPool", bounded::snapshot);
            Gauge virtualMaxGauge = vRegistry.find(DubboMetricsManager.METRIC_THREADPOOL_MAX)
                    .tag("pool", "VirtualTestPool")
                    .tag("type", "virtual")
                    .gauge();
            assertThat(virtualMaxGauge).isNotNull();
            assertThat(virtualMaxGauge.value()).isEqualTo(1.0);
            bounded.execute(() -> {
                entered.countDown();
                try {
                    release.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                }
            });
            assertThat(entered.await(2, TimeUnit.SECONDS)).isTrue();
            assertThat(bounded.snapshot()).containsEntry("active", 1).containsEntry("availablePermits", 0);

            // 第 2 个并发任务超出 maxConcurrency=1，必须毫秒级抛 DubboThreadPoolExhaustedException
            assertThatThrownBy(() -> bounded.execute(() -> {}))
                    .isInstanceOf(DubboThreadPoolExhaustedException.class)
                    .hasMessageContaining("Thread pool is EXHAUSTED!");
            assertThat(DubboOverloadListener.getRejectedCount()).isEqualTo(1);
        } finally {
            release.countDown();
            backing.shutdownNow();
        }

        // 2. 验证 SPI 在当前 JDK 运行时正确返回执行器（JDK 21+ 返回虚拟池，JDK 17 回退定长过载池）
        DubboVirtualOverloadThreadPool spi = new DubboVirtualOverloadThreadPool();
        Executor spiExec = spi.getExecutor(URL.valueOf("tri://127.0.0.1:50051?threads=2&virtual-max-concurrency=10"));
        assertThat(spiExec).isNotNull();
        if (spiExec instanceof ThreadPoolExecutor tpe) {
            tpe.shutdown();
        }
    }

    interface OverloadService {
        void processJob();
    }
}
