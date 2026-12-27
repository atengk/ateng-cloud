package io.github.atengk.cloud.dubbo.overload;

import io.github.atengk.cloud.dubbo.metrics.DubboMetricsManager;
import io.github.atengk.cloud.dubbo.properties.AtengDubboOverloadProperties;
import io.github.atengk.cloud.dubbo.properties.AtengDubboProperties;
import io.github.atengk.cloud.dubbo.support.DubboPropertiesHolder;
import org.apache.dubbo.common.URL;
import org.apache.dubbo.common.threadpool.ThreadPool;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.lang.Nullable;

import java.lang.reflect.Method;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.Executor;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Consumer;

/**
 * JDK 17 编译兼容、JDK 21+ 运行时反射激活的有界虚拟线程过载保护线程池实现 (Dubbo ThreadPool SPI: {@code virtual-overload})
 * <p>
 * 1. 当运行时为 JDK 21+ 且支持 {@code Thread.ofVirtual()} 时，基于虚拟线程配合有界 {@link Semaphore}
 *    （默认上限 500，由 {@code ateng.cloud.dubbo.overload.virtual-max-concurrency} 或 URL 参数 {@code virtual-max-concurrency} 控制）
 *    承接高并发阻塞型 RPC，并发许可耗尽时立即触发 {@link DubboOverloadHandler#rejectVirtualPool} 抛 429 快速失败；
 * 2. 当运行时为 JDK 17（不支持虚拟线程）时，输出明确 {@code WARN} 并平滑回退委托给 {@link DubboOverloadThreadPool}，
 *    确保字节码 17 编译与多 JDK 矩阵无缝运行。
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class DubboVirtualOverloadThreadPool implements ThreadPool {

    private static final Logger log = LoggerFactory.getLogger(DubboVirtualOverloadThreadPool.class);

    public static final String URL_PARAM_VIRTUAL_MAX_CONCURRENCY = "virtual-max-concurrency";
    public static final int DEFAULT_VIRTUAL_MAX_CONCURRENCY = 500;

    private static final boolean VIRTUAL_THREAD_SUPPORTED;
    @Nullable
    private static final Method OF_VIRTUAL_METHOD;
    @Nullable
    private static final Method BUILDER_NAME_METHOD;
    @Nullable
    private static final Method BUILDER_START_METHOD;

    static {
        boolean supported = false;
        Method ofVirtual = null;
        Method nameMethod = null;
        Method startMethod = null;
        try {
            ofVirtual = Thread.class.getMethod("ofVirtual");
            Object sampleBuilder = ofVirtual.invoke(null);
            Class<?> builderClass = sampleBuilder.getClass();
            nameMethod = builderClass.getMethod("name", String.class, long.class);
            startMethod = builderClass.getMethod("start", Runnable.class);
            supported = true;
        } catch (Throwable ignored) {
            // JDK 17 等低版本运行时不存在 Thread.ofVirtual()，自动降级为平台定长过载线程池
        }
        VIRTUAL_THREAD_SUPPORTED = supported;
        OF_VIRTUAL_METHOD = ofVirtual;
        BUILDER_NAME_METHOD = nameMethod;
        BUILDER_START_METHOD = startMethod;
    }

    private final DubboOverloadThreadPool fallbackThreadPool = new DubboOverloadThreadPool();

    /**
     * 检测当前 JVM 运行时是否支持 JDK 21+ 虚拟线程
     *
     * @return 支持返回 {@code true}
     */
    public static boolean isVirtualThreadSupported() {
        return VIRTUAL_THREAD_SUPPORTED;
    }

    @Override
    public Executor getExecutor(URL url) {
        String baseName = url != null ? url.getParameter("threadname", "DubboVirtualHandler") : "DubboVirtualHandler";
        int port = url != null ? url.getPort() : 0;
        String poolName = (port > 0 && !baseName.endsWith(":" + port)) ? baseName + ":" + port : baseName;
        int maxConcurrency = resolveMaxConcurrency(url);

        if (!VIRTUAL_THREAD_SUPPORTED || OF_VIRTUAL_METHOD == null || BUILDER_START_METHOD == null) {
            log.warn("[DUBBO-OVERLOAD] 当前 JVM (version={}) 不支持 JDK 21+ 虚拟线程，线程池 '{}' 自动回退为平台定长过载保护线程池 (DubboOverloadThreadPool)",
                    System.getProperty("java.version"), poolName);
            return fallbackThreadPool.getExecutor(url);
        }

        try {
            Object builder = OF_VIRTUAL_METHOD.invoke(null);
            if (BUILDER_NAME_METHOD != null) {
                builder = BUILDER_NAME_METHOD.invoke(builder, poolName + "-vt-", 0L);
            }
            final Object finalBuilder = builder;
            Consumer<Runnable> virtualLauncher = task -> {
                try {
                    BUILDER_START_METHOD.invoke(finalBuilder, task);
                } catch (Throwable ex) {
                    throw new IllegalStateException("启动虚拟线程执行 Dubbo RPC 任务失败", ex);
                }
            };
            BoundedVirtualExecutor executor = new BoundedVirtualExecutor(poolName, maxConcurrency, url, virtualLauncher);
            DubboMetricsManager.registerLiveVirtualPool(poolName, executor::snapshot);
            log.info("[DUBBO-OVERLOAD] 已激活 JDK 21+ 有界虚拟线程过载保护池: poolName={}, maxConcurrency={}",
                    poolName, maxConcurrency);
            return executor;
        } catch (Throwable ex) {
            log.warn("[DUBBO-OVERLOAD] 初始化虚拟线程过载保护池失败，平滑回退至平台定长过载保护线程池: {}", ex.getMessage());
            return fallbackThreadPool.getExecutor(url);
        }
    }

    static int resolveMaxConcurrency(@Nullable URL url) {
        if (url != null) {
            int fromUrl = url.getParameter(URL_PARAM_VIRTUAL_MAX_CONCURRENCY, 0);
            if (fromUrl > 0) {
                return fromUrl;
            }
        }
        AtengDubboProperties properties = DubboPropertiesHolder.get();
        AtengDubboOverloadProperties overloadProps = properties != null ? properties.getOverload() : null;
        if (overloadProps != null && overloadProps.getVirtualMaxConcurrency() != null
                && overloadProps.getVirtualMaxConcurrency() > 0) {
            return overloadProps.getVirtualMaxConcurrency();
        }
        return DEFAULT_VIRTUAL_MAX_CONCURRENCY;
    }

    /**
     * 基于有界 {@link Semaphore} 并发门控的执行器实现（支持 JDK 17/21 统一白盒单测与状态快照导出）
     */
    static final class BoundedVirtualExecutor implements Executor {

        private final String poolName;
        private final int maxConcurrency;
        @Nullable
        private final URL url;
        private final Consumer<Runnable> taskLauncher;
        private final Semaphore semaphore;
        private final AtomicInteger activeTasks = new AtomicInteger(0);
        private final LongAdder completedTasks = new LongAdder();

        BoundedVirtualExecutor(String poolName, int maxConcurrency, @Nullable URL url, Consumer<Runnable> taskLauncher) {
            if (maxConcurrency <= 0) {
                throw new IllegalArgumentException("maxConcurrency 必须大于 0");
            }
            this.poolName = poolName != null ? poolName : "DubboVirtualHandler";
            this.maxConcurrency = maxConcurrency;
            this.url = url;
            this.taskLauncher = taskLauncher;
            this.semaphore = new Semaphore(maxConcurrency);
        }

        @Override
        public void execute(Runnable command) {
            if (command == null) {
                return;
            }
            if (!semaphore.tryAcquire()) {
                DubboOverloadHandler.rejectVirtualPool(
                        poolName, maxConcurrency, activeTasks.get(), completedTasks.sum(), url);
                return;
            }
            activeTasks.incrementAndGet();
            boolean launched = false;
            try {
                taskLauncher.accept(() -> {
                    try {
                        command.run();
                    } finally {
                        activeTasks.decrementAndGet();
                        completedTasks.increment();
                        semaphore.release();
                    }
                });
                launched = true;
            } finally {
                if (!launched) {
                    activeTasks.decrementAndGet();
                    semaphore.release();
                }
            }
        }

        Map<String, Object> snapshot() {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("pool", poolName);
            item.put("type", "virtual");
            item.put("active", activeTasks.get());
            item.put("maxConcurrency", maxConcurrency);
            item.put("availablePermits", semaphore.availablePermits());
            item.put("completed", completedTasks.sum());
            return item;
        }
    }
}
