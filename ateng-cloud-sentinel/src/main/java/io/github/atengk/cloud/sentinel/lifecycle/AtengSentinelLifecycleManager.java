package io.github.atengk.cloud.sentinel.lifecycle;

import com.alibaba.csp.sentinel.command.CommandCenterProvider;
import com.alibaba.csp.sentinel.transport.CommandCenter;
import com.alibaba.csp.sentinel.transport.config.TransportConfig;
import io.github.atengk.cloud.sentinel.properties.AtengSentinelProperties;
import io.github.atengk.cloud.sentinel.util.SentinelMaskingUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.scheduling.concurrent.CustomizableThreadFactory;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Sentinel 优雅停机生命周期管理器
 *
 * <p>由于 Sentinel {@code SimpleHttpCommandCenter} 为 JVM 级静态单例且 {@code stop()} 后不可重复拉起，
 * 本管理器在 JVM 停机钩子（Shutdown Hook）中以幂等方式优雅释放 {@code CommandCenter} 监听端口（如 8719）与工作线程池，
 * 既确保 K8s SIGTERM 滚动停机阶段无端口句柄与心跳残留，又避免在同 JVM 多上下文单测场景下提前销毁共享通信端。</p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class AtengSentinelLifecycleManager implements InitializingBean {

    private static final Logger log = LoggerFactory.getLogger(AtengSentinelLifecycleManager.class);

    private static final AtomicBoolean SHUTDOWN_HOOK_REGISTERED = new AtomicBoolean(false);
    private static final AtomicBoolean COMMAND_CENTER_STOPPED = new AtomicBoolean(false);

    private final AtengSentinelProperties properties;

    public AtengSentinelLifecycleManager(AtengSentinelProperties properties) {
        this.properties = properties != null ? properties : new AtengSentinelProperties();
    }

    @Override
    public void afterPropertiesSet() {
        if (!properties.getLifecycle().isGracefulCommandCenterShutdown()) {
            return;
        }
        if (SHUTDOWN_HOOK_REGISTERED.compareAndSet(false, true)) {
            try {
                CustomizableThreadFactory hookFactory = new CustomizableThreadFactory("ateng-sentinel-shutdown-");
                Runtime.getRuntime().addShutdownHook(
                        hookFactory.createThread(AtengSentinelLifecycleManager::stopGlobalCommandCenterIfRunning));
            } catch (IllegalStateException | SecurityException ex) {
                log.debug("Skipped registering Sentinel shutdown hook: {}",
                        SentinelMaskingUtil.sanitizeForLog(ex.getMessage(), 128));
            }
        }
    }

    /**
     * 当 JVM 级 Sentinel {@code CommandCenter} 已绑定运行端口时执行幂等优雅停机（静态方法避免停机钩子持有容器 Bean 引用）
     */
    public static void stopGlobalCommandCenterIfRunning() {
        if (TransportConfig.getRuntimePort() <= 0) {
            return;
        }
        if (!COMMAND_CENTER_STOPPED.compareAndSet(false, true)) {
            return;
        }
        stopCommandCenterSafely(CommandCenterProvider.getCommandCenter());
    }

    /**
     * 对指定 {@link CommandCenter} 实例执行安全停机（便于单测直接验证异常隔离与停机调用）
     *
     * @param commandCenter 待关闭的 CommandCenter 实例
     * @return true 表示已成功调用 {@code stop()}；false 表示为空或关闭异常
     */
    public static boolean stopCommandCenterSafely(CommandCenter commandCenter) {
        if (commandCenter == null) {
            return false;
        }
        try {
            commandCenter.stop();
            log.info("[ATENG-SENTINEL-LIFECYCLE] Sentinel CommandCenter stopped gracefully.");
            return true;
        } catch (Throwable ex) {
            log.warn("[ATENG-SENTINEL-LIFECYCLE] Failed to stop Sentinel CommandCenter cleanly: {}",
                    SentinelMaskingUtil.sanitizeForLog(ex.getMessage(), 256));
            return false;
        }
    }
}
