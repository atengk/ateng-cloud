package io.github.atengk.cloud.dubbo.properties;

/**
 * Dubbo 服务端线程池过载保护与指标监控配置属性
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class AtengDubboOverloadProperties {

    /**
     * 是否开启服务端线程池过载保护，默认 true
     */
    private boolean enabled = true;

    /**
     * 是否向 Micrometer 注册 Dubbo 核心线程池状态与过载拒绝指标，默认 true（兼容旧配置，与 {@code metrics.enabled} 联动）
     */
    private boolean metricsEnabled = true;

    /**
     * 服务端过载保护定长业务线程池大小，默认 200
     */
    private Integer threads = 200;

    /**
     * 服务端线程池阻塞队列容量，默认 0 (零队列快失败，避免请求长期积压拖垮服务端)
     */
    private Integer queues = 0;

    /**
     * 触发过载拒绝时是否落盘线程堆栈 {@code Dubbo_JStack.log}（限频 10 分钟/次），
     * 容器生产基线默认 false 以避免只读根目录报错或突发过载磁盘 I/O 抖动
     */
    private boolean dumpJstack = false;

    /**
     * 是否启用受限虚拟线程过载保护池 ({@code threadpool=virtual-overload})；
     * 仅在 JDK 21+ 运行时激活，JDK 17 运行时输出 WARN 并平滑回退至定长 {@code overload} 线程池，默认 false
     */
    private boolean virtualThreads = false;

    /**
     * 受限虚拟线程过载保护池并发许可上限（通过有界 {@code Semaphore} 防止无限虚拟线程压垮下游数据库连接池），默认 500
     */
    private Integer virtualMaxConcurrency = 500;

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public boolean isMetricsEnabled() {
        return metricsEnabled;
    }

    public void setMetricsEnabled(boolean metricsEnabled) {
        this.metricsEnabled = metricsEnabled;
    }

    public Integer getThreads() {
        return threads;
    }

    public void setThreads(Integer threads) {
        this.threads = threads;
    }

    public Integer getQueues() {
        return queues;
    }

    public void setQueues(Integer queues) {
        this.queues = queues;
    }

    public boolean isDumpJstack() {
        return dumpJstack;
    }

    public void setDumpJstack(boolean dumpJstack) {
        this.dumpJstack = dumpJstack;
    }

    public boolean isVirtualThreads() {
        return virtualThreads;
    }

    public void setVirtualThreads(boolean virtualThreads) {
        this.virtualThreads = virtualThreads;
    }

    public Integer getVirtualMaxConcurrency() {
        return virtualMaxConcurrency;
    }

    public void setVirtualMaxConcurrency(Integer virtualMaxConcurrency) {
        this.virtualMaxConcurrency = virtualMaxConcurrency;
    }
}
