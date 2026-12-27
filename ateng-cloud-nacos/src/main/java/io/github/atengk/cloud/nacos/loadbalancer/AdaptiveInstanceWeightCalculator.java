package io.github.atengk.cloud.nacos.loadbalancer;

import io.github.atengk.boot.core.concurrent.ConcurrentLruCache;
import io.github.atengk.cloud.nacos.properties.AtengNacosProperties;
import io.github.atengk.cloud.nacos.properties.AtengNacosProperties.AdaptiveWeightProperties;
import io.github.atengk.cloud.nacos.spi.InstanceWeightCalculator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.cloud.client.ServiceInstance;
import org.springframework.util.StringUtils;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.LongSupplier;

/**
 * 基于微服务节点系统资源指标（CPU/内存负载）的自适应平滑加权计算器
 *
 * <p>核心治理语义：
 * <ul>
 *     <li><b>指标感知与防投毒</b>：解析实例元数据中的 CPU（{@code cpu-usage}/{@code cpu-load}）与内存（{@code memory-usage}）负载指标，
 *     严格拦截 {@code NaN}/{@code Infinity} 等非有限数值防止权重投毒；</li>
 *     <li><b>平滑降权</b>：处于健康负载时保持 100% 原始权重；处于中度/重度过载时按线性阻尼曲线平滑降权；</li>
 *     <li><b>保底底噪 (minFloorWeightRatio)</b>：即使极限满载，保底分配 10% 探活底噪流量，防止权重归零导致节点完全饥饿；</li>
 *     <li><b>阻尼防抖与有界 LRU 缓存</b>：复用底座 {@link ConcurrentLruCache} 以 {@code serviceId:host:port} 维度缓存采样记录
 *     （有界容量 + 单调时钟 TTL 自动淘汰），结合采样周期与阻尼阈值消除高频调度震荡。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-29
 */
public class AdaptiveInstanceWeightCalculator implements InstanceWeightCalculator {

    private static final Logger log = LoggerFactory.getLogger(AdaptiveInstanceWeightCalculator.class);

    private static final String[] CPU_KEYS = {"cpu-usage", "cpu-load", "cpu.usage", "cpu.load", "system-load"};
    private static final String[] MEMORY_KEYS = {"memory-usage", "mem-usage", "memory.usage", "mem.usage"};

    /**
     * 中度负载阶梯降权过渡基准因子（当负载达到高负载阈值时衰减至 0.50）
     */
    private static final double MEDIUM_LOAD_FLOOR_FACTOR = 0.50;

    private static final int MAX_CACHE_ENTRIES = 1024;
    private static final Duration CACHE_EXPIRE_TTL = Duration.ofMinutes(10);

    private final AtengNacosProperties properties;
    private final ConcurrentLruCache<String, CachedWeightRecord> instanceWeightCache =
            new ConcurrentLruCache<>(MAX_CACHE_ENTRIES, CACHE_EXPIRE_TTL);
    private final ReentrantLock updateLock = new ReentrantLock();
    private final LongSupplier systemTimeProvider;

    public AdaptiveInstanceWeightCalculator(AtengNacosProperties properties) {
        this(properties, System::currentTimeMillis);
    }

    public AdaptiveInstanceWeightCalculator(AtengNacosProperties properties, LongSupplier systemTimeProvider) {
        this.properties = properties;
        this.systemTimeProvider = systemTimeProvider != null ? systemTimeProvider : System::currentTimeMillis;
    }

    @Override
    public double calculateWeight(ServiceInstance instance, double currentWeight) {
        if (instance == null || !Double.isFinite(currentWeight) || currentWeight <= 0.0) {
            return 0.0;
        }

        AdaptiveWeightProperties config = getAdaptiveConfig();
        if (config == null || !config.isEnabled()) {
            return currentWeight;
        }

        Map<String, String> meta = instance.getMetadata();
        if (meta == null || meta.isEmpty()) {
            return currentWeight;
        }

        String instanceKey = buildInstanceKey(instance);
        long now = systemTimeProvider.getAsLong();
        CachedWeightRecord record = getOrUpdateWeightRecord(instanceKey, instance, now, config);
        if (record == null) {
            return currentWeight;
        }

        return currentWeight * record.cachedFactor;
    }

    private CachedWeightRecord getOrUpdateWeightRecord(String instanceKey, ServiceInstance instance, long now, AdaptiveWeightProperties config) {
        long sampleIntervalMs = config.getSampleInterval() != null ? config.getSampleInterval().toMillis() : 5000L;
        CachedWeightRecord existing = instanceWeightCache.get(instanceKey);
        if (existing != null && (now - existing.lastTime < sampleIntervalMs)) {
            return existing;
        }

        Map<String, String> meta = instance.getMetadata();
        if (meta == null || meta.isEmpty()) {
            return null;
        }

        Double cpuUsage = parseMetric(meta, CPU_KEYS);
        Double memUsage = parseMetric(meta, MEMORY_KEYS);

        if (cpuUsage == null && memUsage == null) {
            return null;
        }

        double maxLoad = Math.max(cpuUsage != null ? cpuUsage : 0.0, memUsage != null ? memUsage : 0.0);
        double factor = calculateLoadFactor(maxLoad, config);
        double dampingRatio = config.getDampingRatio();

        updateLock.lock();
        try {
            CachedWeightRecord oldRecord = instanceWeightCache.get(instanceKey);
            if (oldRecord == null) {
                CachedWeightRecord created = new CachedWeightRecord(now, factor, maxLoad);
                instanceWeightCache.put(instanceKey, created);
                return created;
            }
            // 若仍在采样窗口内，复用缓存中的平滑因子
            if (now - oldRecord.lastTime < sampleIntervalMs) {
                return oldRecord;
            }
            // 采样窗口已到：检查波动是否超出阻尼阈值
            double delta = Math.abs(factor - oldRecord.cachedFactor);
            CachedWeightRecord updated = (delta < dampingRatio)
                    ? new CachedWeightRecord(now, oldRecord.cachedFactor, maxLoad)
                    : new CachedWeightRecord(now, factor, maxLoad);
            instanceWeightCache.put(instanceKey, updated);
            return updated;
        } finally {
            if (updateLock.isHeldByCurrentThread()) {
                updateLock.unlock();
            }
        }
    }

    /**
     * 根据系统综合负载计算加权衰减因子 (0.10 ~ 1.0)
     *
     * @param load   系统综合负载 (0.0 ~ 1.0)
     * @param config 自适应配置属性
     * @return 阻尼权重衰减比例
     */
    public static double calculateLoadFactor(double load, AdaptiveWeightProperties config) {
        if (!Double.isFinite(load)) {
            return 1.0;
        }
        double mediumThreshold = config.getMediumLoadThreshold();
        double highThreshold = config.getHighLoadThreshold();
        double minFloor = config.getMinFloorWeightRatio();

        if (load <= mediumThreshold) {
            return 1.0;
        }

        if (load <= highThreshold) {
            // 中等负载阶梯：从 1.0 平滑线性衰减至 MEDIUM_LOAD_FLOOR_FACTOR
            double range = Math.max(0.001, highThreshold - mediumThreshold);
            double progress = (load - mediumThreshold) / range;
            return 1.0 - progress * (1.0 - MEDIUM_LOAD_FLOOR_FACTOR);
        }

        // 高度过载阶梯：从 MEDIUM_LOAD_FLOOR_FACTOR 平滑线性衰减至 minFloor
        double range = Math.max(0.001, 1.0 - highThreshold);
        double progress = Math.min(1.0, (load - highThreshold) / range);
        double factor = MEDIUM_LOAD_FLOOR_FACTOR - progress * (MEDIUM_LOAD_FLOOR_FACTOR - minFloor);
        return Math.max(minFloor, Math.min(1.0, factor));
    }

    /**
     * 判断某个实例是否属于严重过载状态
     */
    @Override
    public boolean isInstanceOverloaded(ServiceInstance instance) {
        if (instance == null || instance.getMetadata() == null) {
            return false;
        }
        AdaptiveWeightProperties config = getAdaptiveConfig();
        if (config == null || !config.isEnabled()) {
            return false;
        }

        String instanceKey = buildInstanceKey(instance);
        long now = systemTimeProvider.getAsLong();
        CachedWeightRecord record = getOrUpdateWeightRecord(instanceKey, instance, now, config);
        if (record == null) {
            return false;
        }
        return record.maxLoad >= config.getHighLoadThreshold();
    }

    private AdaptiveWeightProperties getAdaptiveConfig() {
        if (properties != null && properties.getLoadbalancer() != null) {
            return properties.getLoadbalancer().getAdaptiveWeight();
        }
        return null;
    }

    private Double parseMetric(Map<String, String> meta, String... keys) {
        for (String key : keys) {
            String val = meta.get(key);
            if (StringUtils.hasText(val)) {
                try {
                    String trimmed = val.trim();
                    if (trimmed.endsWith("%")) {
                        trimmed = trimmed.substring(0, trimmed.length() - 1).trim();
                        double percent = Double.parseDouble(trimmed);
                        if (!Double.isFinite(percent)) {
                            continue;
                        }
                        return Math.max(0.0, Math.min(1.0, percent / 100.0));
                    }
                    double d = Double.parseDouble(trimmed);
                    if (!Double.isFinite(d)) {
                        continue;
                    }
                    if (d > 1.0 && d <= 100.0) {
                        return d / 100.0;
                    }
                    return Math.max(0.0, Math.min(1.0, d));
                } catch (NumberFormatException e) {
                    log.debug("Failed to parse metric '{}' with value '{}': {}", key, val, e.getMessage());
                }
            }
        }
        return null;
    }

    private String buildInstanceKey(ServiceInstance inst) {
        String service = inst.getServiceId() != null ? inst.getServiceId() : "";
        return service + ":" + inst.getHost() + ":" + inst.getPort();
    }

    /**
     * 阻尼权重与负载缓存记录
     */
    private static class CachedWeightRecord {
        private final long lastTime;
        private final double cachedFactor;
        private final double maxLoad;

        public CachedWeightRecord(long lastTime, double cachedFactor, double maxLoad) {
            this.lastTime = lastTime;
            this.cachedFactor = cachedFactor;
            this.maxLoad = maxLoad;
        }
    }
}
