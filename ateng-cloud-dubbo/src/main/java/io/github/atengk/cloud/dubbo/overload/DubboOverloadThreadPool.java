package io.github.atengk.cloud.dubbo.overload;

import io.github.atengk.cloud.dubbo.metrics.DubboMetricsManager;
import org.apache.dubbo.common.URL;
import org.apache.dubbo.common.threadpool.ThreadPool;
import org.apache.dubbo.common.threadpool.support.fixed.FixedThreadPool;

import java.util.concurrent.Executor;
import java.util.concurrent.ThreadPoolExecutor;

/**
 * 挂载 {@link DubboOverloadHandler} 并实时向 {@link DubboMetricsManager} 登记的过载保护线程池实现 (Dubbo ThreadPool SPI)
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class DubboOverloadThreadPool extends FixedThreadPool implements ThreadPool {

    @Override
    public Executor getExecutor(URL url) {
        Executor executor = super.getExecutor(url);
        if (executor instanceof ThreadPoolExecutor threadPoolExecutor) {
            String baseName = url != null ? url.getParameter("threadname", "DubboServerHandler") : "DubboServerHandler";
            int port = url != null ? url.getPort() : 0;
            String poolName = (port > 0 && !baseName.endsWith(":" + port)) ? baseName + ":" + port : baseName;
            threadPoolExecutor.setRejectedExecutionHandler(new DubboOverloadHandler(poolName, url));
            DubboMetricsManager.registerLiveThreadPool(poolName, threadPoolExecutor);
        }
        return executor;
    }
}
