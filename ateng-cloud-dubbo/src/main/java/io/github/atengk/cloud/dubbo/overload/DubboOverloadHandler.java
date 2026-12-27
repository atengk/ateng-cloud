package io.github.atengk.cloud.dubbo.overload;

import io.github.atengk.boot.core.code.CommonResultCode;
import io.github.atengk.boot.core.util.FileUtil;
import io.github.atengk.cloud.dubbo.properties.AtengDubboOverloadProperties;
import io.github.atengk.cloud.dubbo.properties.AtengDubboProperties;
import io.github.atengk.cloud.dubbo.support.DubboPropertiesHolder;
import org.apache.dubbo.common.URL;
import org.apache.dubbo.common.constants.CommonConstants;
import org.apache.dubbo.common.threadpool.event.ThreadPoolExhaustedEvent;
import org.apache.dubbo.common.threadpool.event.ThreadPoolExhaustedListener;
import org.apache.dubbo.common.threadpool.manager.FrameworkExecutorRepository;
import org.apache.dubbo.remoting.http12.exception.HttpStatusException;
import org.apache.dubbo.rpc.model.FrameworkModel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.lang.Nullable;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.lang.management.ThreadMXBean;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionHandler;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Dubbo 服务端线程池过载拒绝执行处理器
 * <p>
 * 定制线程池拒绝执行策略 ({@link RejectedExecutionHandler})：
 * 1. 默认关闭磁盘 jstack 落盘（避免突发过载时同步 I/O 雪崩），当 {@code ateng.cloud.dubbo.overload.dump-jstack=true}
 *    时以 10 分钟限频异步转储线程栈至临时目录；
 * 2. 打印结构化 {@code ERROR} 过载诊断日志并向 Dubbo {@link ThreadPoolExhaustedListener} SPI 派发耗尽事件，
 *    通过单一记账兜底机制保证每次拒绝精确记账 1 次；
 * 3. 抛出 {@link DubboThreadPoolExhaustedException}（{@link java.util.concurrent.RejectedExecutionException} 子类），
 *    确保经典 {@code dubbo} 协议 {@code AllChannelHandler#sendFeedback} 与 Triple 协议 {@code DubboOverloadExceptionHandler}
 *    均能毫秒级快速失败回传，最终统一转译为受管 429 {@code BusinessException}。
 * </p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class DubboOverloadHandler implements RejectedExecutionHandler {

    private static final Logger log = LoggerFactory.getLogger(DubboOverloadHandler.class);

    private static final long JSTACK_DUMP_INTERVAL_MS = TimeUnit.MINUTES.toMillis(10);
    private static final AtomicLong LAST_JSTACK_DUMP_TIME = new AtomicLong(0L);
    private static final DateTimeFormatter DUMP_TIME_FORMATTER = DateTimeFormatter.ofPattern("yyyyMMdd_HHmmss");

    private final String threadPoolName;
    @Nullable
    private final URL url;

    public DubboOverloadHandler() {
        this("DubboServerHandler", null);
    }

    public DubboOverloadHandler(String threadPoolName) {
        this(threadPoolName, null);
    }

    public DubboOverloadHandler(String threadPoolName, @Nullable URL url) {
        this.threadPoolName = threadPoolName != null ? threadPoolName : "DubboServerHandler";
        this.url = url;
    }

    @Override
    public void rejectedExecution(Runnable r, ThreadPoolExecutor executor) {
        int active = executor != null ? executor.getActiveCount() : 0;
        int poolSize = executor != null ? executor.getPoolSize() : 0;
        int core = executor != null ? executor.getCorePoolSize() : 0;
        int max = executor != null ? executor.getMaximumPoolSize() : 0;
        int queueSize = (executor != null && executor.getQueue() != null) ? executor.getQueue().size() : 0;
        long completed = executor != null ? executor.getCompletedTaskCount() : 0L;

        String msg = String.format(
                "Thread pool is EXHAUSTED! Thread Name: %s, Pool Size: %d (active: %d, core: %d, max: %d), "
                        + "Task: %d (completed: %d), Queue: %d",
                threadPoolName, poolSize, active, core, max, completed + active, completed, queueSize
        );

        long currentRejectCount = dispatchExhaustedEventAndCountOnce(msg, url);
        log.error("[DUBBO-OVERLOAD] Provider 线程池打满触发过载保护: poolName={}, active={}, poolSize={}, core={}, max={}, queueSize={}, completed={}, totalRejects={}",
                threadPoolName, active, poolSize, core, max, queueSize, completed, currentRejectCount);

        triggerRateLimitedJstackDumpIfEnabled(threadPoolName, url);

        throw buildRejectionException(msg, threadPoolName, url);
    }

    /**
     * 供 {@link DubboVirtualOverloadThreadPool} 在虚拟线程并发许可耗尽时执行对称的过载诊断、事件派发与受管拒绝抛出
     *
     * @param poolName       虚拟线程过载池名称
     * @param maxConcurrency 有界并发上限
     * @param activeCount    当前活跃并发任务数
     * @param completedCount 已完成任务总数
     * @param url            关联 Dubbo URL（可空）
     */
    static void rejectVirtualPool(String poolName,
                                  int maxConcurrency,
                                  int activeCount,
                                  long completedCount,
                                  @Nullable URL url) {
        String effectiveName = poolName != null ? poolName : "DubboVirtualServerHandler";
        String msg = String.format(
                "Thread pool is EXHAUSTED! Virtual Pool Name: %s, Active: %d, MaxConcurrency: %d, Completed: %d",
                effectiveName, activeCount, maxConcurrency, completedCount
        );
        long currentRejectCount = dispatchExhaustedEventAndCountOnce(msg, url);
        log.error("[DUBBO-OVERLOAD] Provider 虚拟线程过载保护池达到并发上限: poolName={}, active={}, maxConcurrency={}, completed={}, totalRejects={}",
                effectiveName, activeCount, maxConcurrency, completedCount, currentRejectCount);

        triggerRateLimitedJstackDumpIfEnabled(effectiveName, url);

        throw buildRejectionException(msg, effectiveName, url);
    }

    /**
     * 按底层协议构造过载拒绝异常：
     * - 经典 {@code dubbo} 协议与通用场景：直接抛出 {@link DubboThreadPoolExhaustedException}（{@code RejectedExecutionException} 子类），
     *   由 {@code AllChannelHandler#sendFeedback} 毫秒级回传；
     * - Triple ({@code tri}) 协议：包装为 HTTP 429 {@link HttpStatusException}（保留 {@link DubboThreadPoolExhaustedException} 作为 cause），
     *   避免 {@code NettyHttp2FrameHandler.exceptionCaught} 将未识别异常回落为 HTTP/2 RST_STREAM {@code errorCode=500}，
     *   确保精准回传 {@code errorCode=429} 供消费端无歧义转译为 429 {@code BusinessException}。
     */
    private static RuntimeException buildRejectionException(String msg, String poolName, @Nullable URL url) {
        DubboThreadPoolExhaustedException exhausted = new DubboThreadPoolExhaustedException(msg, poolName, true);
        if (url != null && "tri".equalsIgnoreCase(url.getProtocol())) {
            return new HttpStatusException(CommonResultCode.TOO_MANY_REQUESTS.getCode(), msg, exhausted);
        }
        return exhausted;
    }

    /**
     * 向 Dubbo {@link ThreadPoolExhaustedListener} SPI 派发耗尽事件；通过显式标记判断是否命中 {@link DubboOverloadListener}，
     * 高并发下绝无竞态漏记，未命中时精准兜底递增 1 次
     */
    private static long dispatchExhaustedEventAndCountOnce(String msg, @Nullable URL url) {
        boolean countedByOverloadListener = false;
        try {
            FrameworkModel frameworkModel = FrameworkModel.defaultModel();
            if (frameworkModel != null && !frameworkModel.isDestroyed()) {
                URL effectiveUrl = url != null ? url : URL.valueOf("tri://127.0.0.1:0/overload");
                List<ThreadPoolExhaustedListener> listeners = frameworkModel
                        .getExtensionLoader(ThreadPoolExhaustedListener.class)
                        .getActivateExtension(effectiveUrl, "thread-pool-exhausted-listeners");
                if (listeners != null && !listeners.isEmpty()) {
                    ThreadPoolExhaustedEvent event = new ThreadPoolExhaustedEvent(msg);
                    for (ThreadPoolExhaustedListener listener : listeners) {
                        try {
                            listener.onEvent(event);
                            if (listener instanceof DubboOverloadListener) {
                                countedByOverloadListener = true;
                            }
                        } catch (Throwable ex) {
                            log.debug("[DUBBO-OVERLOAD] 执行 ThreadPoolExhaustedListener 异常: {}", ex.getMessage());
                        }
                    }
                }
            }
        } catch (Throwable ex) {
            log.debug("[DUBBO-OVERLOAD] 派发 ThreadPoolExhaustedEvent SPI 提示: {}", ex.getMessage());
        }
        if (countedByOverloadListener) {
            return DubboOverloadListener.getRejectedCount();
        }
        return DubboOverloadListener.incrementRejectCount();
    }

    private static void triggerRateLimitedJstackDumpIfEnabled(String poolName, @Nullable URL url) {
        AtengDubboProperties properties = DubboPropertiesHolder.get();
        AtengDubboOverloadProperties overloadProps = properties != null ? properties.getOverload() : null;
        if (overloadProps == null || !overloadProps.isDumpJstack()) {
            return;
        }
        long now = System.currentTimeMillis();
        long last = LAST_JSTACK_DUMP_TIME.get();
        if (now - last < JSTACK_DUMP_INTERVAL_MS || !LAST_JSTACK_DUMP_TIME.compareAndSet(last, now)) {
            return;
        }
        Runnable dumpTask = () -> writeJstackDump(poolName, url);
        ExecutorService managedExecutor = resolveManagedBackgroundExecutor();
        if (managedExecutor != null && !managedExecutor.isShutdown()) {
            try {
                managedExecutor.execute(dumpTask);
                return;
            } catch (RuntimeException ex) {
                log.debug("[DUBBO-OVERLOAD] 提交异步 jstack 转储至 Dubbo 受管后台池失败，跳过本次转储: {}", ex.getMessage());
                return;
            }
        }
        log.debug("[DUBBO-OVERLOAD] 未检测到可用 Dubbo 受管后台执行器，跳过异步 jstack 落盘以防占用公共线程资源");
    }

    @Nullable
    private static ExecutorService resolveManagedBackgroundExecutor() {
        try {
            FrameworkModel frameworkModel = FrameworkModel.defaultModel();
            if (frameworkModel == null || frameworkModel.isDestroyed()) {
                return null;
            }
            FrameworkExecutorRepository repo = frameworkModel.getBeanFactory().getBean(FrameworkExecutorRepository.class);
            return repo != null ? repo.getSharedExecutor() : null;
        } catch (Throwable ignored) {
            return null;
        }
    }

    private static void writeJstackDump(String poolName, @Nullable URL url) {
        try {
            String dumpDirStr = url != null ? url.getParameter(CommonConstants.DUMP_DIRECTORY) : null;
            Path baseDir;
            if (dumpDirStr != null && !dumpDirStr.isBlank()) {
                String cleanedDir = FileUtil.cleanPath(dumpDirStr.trim());
                baseDir = Path.of(cleanedDir).normalize();
            } else {
                baseDir = FileUtil.getAppTempDirectory("dubbo-jstack");
            }
            Files.createDirectories(baseDir);
            String safePool = FileUtil.cleanFilename(poolName.replaceAll("[^a-zA-Z0-9._-]", "_"));
            String fileName = FileUtil.cleanFilename(
                    "Dubbo_JStack_" + safePool + "_" + LocalDateTime.now().format(DUMP_TIME_FORMATTER) + ".log");
            Path targetFile = FileUtil.resolveSafePath(baseDir, fileName);

            ThreadMXBean mxBean = ManagementFactory.getThreadMXBean();
            ThreadInfo[] infos = mxBean.dumpAllThreads(true, true);
            StringBuilder sb = new StringBuilder(16384);
            for (ThreadInfo info : infos) {
                sb.append(info.toString());
            }
            FileUtil.writeStringAtomically(targetFile, sb.toString());
            log.warn("[DUBBO-OVERLOAD] 已按需异步转储线程栈快照至: {}", targetFile.toAbsolutePath());
        } catch (IOException | RuntimeException ex) {
            log.warn("[DUBBO-OVERLOAD] 异步转储 jstack 线程栈失败: {}", ex.getMessage());
        }
    }

    /**
     * 重置 jstack 限频时间戳（仅供单元测试隔离清理）
     */
    static void resetJstackDumpTimestamp() {
        LAST_JSTACK_DUMP_TIME.set(0L);
    }
}
