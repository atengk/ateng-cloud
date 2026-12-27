package io.github.atengk.cloud.traffic.rule.hash;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.lang.Nullable;

/**
 * 基于 MurmurHash3 的一致性哈希粘性百分比切流分发器
 *
 * <p>核心数学不变量：
 * <ol>
 *     <li><b>万分位高精度与 100 桶逐位兼容</b>：统一映射至万分桶 {@code [0, 10000)}，其中
 *     {@code bucket100 = (int) (unsignedHash % 100)}、{@code subBucket = (int) ((unsignedHash / 100) % 100)}、
 *     {@code basisPoint = bucket100 * 100 + subBucket}。
 *     对任意整型比例 {@code P ∈ [0, 100]}，恒满足 {@code basisPoint < P * 100 ⇔ bucket100 < P}，
 *     同时支持精确到 {@code 0.01%} 的万分位灰度放量且从旧 100 桶升级 100% 零横跳；</li>
 *     <li><b>单调递增性</b>：放量扩容时已有命中用户严格留存不回退；</li>
 *     <li><b>正交实验盐值 (Orthogonal Experiment Salt)</b>：支持可选 {@code salt} 与 {@code hashKey} 组合散列，
 *     隔离并行灰度实验的桶位分布，盐值为空时 100% 兼容历史分桶。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-29
 */
public class StickyHashPartitioner {

    private static final Logger log = LoggerFactory.getLogger(StickyHashPartitioner.class);

    /**
     * 默认哈希种子
     */
    private static final int DEFAULT_SEED = 0;

    /**
     * 百分比基准桶数量 (0 ~ 99)
     */
    public static final int SCALE = 100;

    /**
     * 万分位精细放量基准桶数量 (0 ~ 9999，支持 0.01% 步长)
     */
    public static final int BASIS_POINTS_SCALE = 10_000;

    private final int seed;

    public StickyHashPartitioner() {
        this(DEFAULT_SEED);
    }

    public StickyHashPartitioner(int seed) {
        this.seed = seed;
    }

    /**
     * 判定给定哈希种子键是否命中指定的整型百分比切流 (0 ~ 100)
     *
     * @param hashKey    哈希种子键 (如 userId, IP 等)
     * @param percentage 百分比 (0 ~ 100)
     * @return true 表示命中灰度放量，false 表示未命中走基线
     */
    public boolean isHit(String hashKey, int percentage) {
        return isHit(hashKey, percentage, null);
    }

    /**
     * 判定给定哈希种子键在指定正交盐值下是否命中整型百分比切流 (0 ~ 100)
     *
     * @param hashKey    哈希种子键
     * @param percentage 百分比 (0 ~ 100)
     * @param salt       可选正交实验盐值（为空时与无盐重载完全一致）
     * @return true 表示命中
     */
    public boolean isHit(String hashKey, int percentage, @Nullable String salt) {
        if (hashKey == null || hashKey.isBlank()) {
            return false;
        }
        if (percentage <= 0) {
            return false;
        }
        if (percentage >= 100) {
            return true;
        }
        return isHitRange(hashKey, 0, percentage, salt);
    }

    /**
     * 判定给定哈希种子键是否命中指定的双精度百分比切流 (0.00 ~ 100.00，精确至 0.01%)
     *
     * @param hashKey    哈希种子键 (如 userId, IP 等)
     * @param percentage 百分比 (0.0 ~ 100.0)
     * @return true 表示命中灰度放量，false 表示未命中走基线
     */
    public boolean isHit(String hashKey, double percentage) {
        return isHit(hashKey, percentage, null);
    }

    /**
     * 判定给定哈希种子键在指定正交盐值下是否命中双精度百分比切流 (0.00 ~ 100.00，精确至 0.01%)
     *
     * @param hashKey    哈希种子键
     * @param percentage 百分比 (0.0 ~ 100.0)
     * @param salt       可选正交实验盐值
     * @return true 表示命中灰度放量
     */
    public boolean isHit(String hashKey, double percentage, @Nullable String salt) {
        if (hashKey == null || hashKey.isBlank()) {
            return false;
        }
        if (!Double.isFinite(percentage) || percentage <= 0.0d) {
            return false;
        }
        if (percentage >= 100.0d) {
            return true;
        }
        int basisPoint = partitionBasisPoints(hashKey, salt);
        // 四舍五入至整数万分位基点，彻底消除 IEEE-754 二进制浮点误差（如 0.07 * 100.0d = 7.000000000000001）
        long thresholdBasisPoints = Math.round(percentage * 100.0d);
        return basisPoint < thresholdBasisPoints;
    }

    /**
     * 校验百分比区间是否合法 (0 <= min < max <= 100)
     *
     * @param min 区间左边界
     * @param max 区间右边界
     * @return true 表示有效合法区间
     */
    public static boolean isValidRange(int min, int max) {
        return min >= 0 && max <= 100 && min < max;
    }

    /**
     * 判定给定哈希种子键是否命中指定的百分比区间 [min, max) (左闭右开)
     *
     * @param hashKey 哈希种子键 (如 userId, IP 等)
     * @param min     区间左边界 (闭区间，必须 &gt;= 0 且 &lt; max)
     * @param max     区间右边界 (开区间，必须 &lt;= 100 且 &gt; min)
     * @return true 表示命中该分桶区间，false 表示未命中
     */
    public boolean isHitRange(String hashKey, int min, int max) {
        return isHitRange(hashKey, min, max, null);
    }

    /**
     * 判定给定哈希种子键在指定正交盐值下是否命中百分比区间 [min, max) (左闭右开)
     *
     * @param hashKey 哈希种子键
     * @param min     区间左边界 (0 <= min < max <= 100)
     * @param max     区间右边界
     * @param salt    可选正交实验盐值
     * @return true 表示命中
     */
    public boolean isHitRange(String hashKey, int min, int max, @Nullable String salt) {
        if (!isValidRange(min, max)) {
            log.warn("[StickyHashPartitioner] 非法百分比区间配置 [min={}, max={}]，严格防卫判定为未命中", min, max);
            return false;
        }
        if (hashKey == null || hashKey.isBlank()) {
            return false;
        }
        int bucket = partition(hashKey, salt);
        return bucket >= min && bucket < max;
    }

    /**
     * 计算给定哈希键在百分比基准 (100 桶: 0 ~ 99) 中的离散桶号
     *
     * @param hashKey 哈希种子键
     * @return 落在的百分比分桶号 (0 ~ 99)
     */
    public int partition(String hashKey) {
        return partition(hashKey, null);
    }

    /**
     * 计算给定哈希键在指定正交盐值下的 100 桶号 (0 ~ 99)
     *
     * @param hashKey 哈希种子键
     * @param salt    可选正交实验盐值
     * @return 落在的百分比分桶号 (0 ~ 99)
     */
    public int partition(String hashKey, @Nullable String salt) {
        return calculateBucket(combineKeyWithSalt(hashKey, salt), SCALE);
    }

    /**
     * 计算给定哈希键在万分位基准 (10000 桶: 0 ~ 9999) 中的离散桶号，与 100 桶严格满足 {@code basisPoint / 100 == partition(hashKey)}
     *
     * @param hashKey 哈希种子键
     * @return 万分位桶号 (0 ~ 9999)
     */
    public int partitionBasisPoints(String hashKey) {
        return partitionBasisPoints(hashKey, null);
    }

    /**
     * 计算给定哈希键在指定正交盐值下的万分位离散桶号 (0 ~ 9999)
     *
     * @param hashKey 哈希种子键
     * @param salt    可选正交实验盐值
     * @return 万分位桶号 (0 ~ 9999)
     */
    public int partitionBasisPoints(String hashKey, @Nullable String salt) {
        String effectiveKey = combineKeyWithSalt(hashKey, salt);
        if (effectiveKey == null) {
            return 0;
        }
        int hash = MurmurHash3.hash32(effectiveKey, this.seed);
        long unsignedHash = Integer.toUnsignedLong(hash);
        int bucket100 = (int) (unsignedHash % SCALE);
        int subBucket = (int) ((unsignedHash / SCALE) % SCALE);
        return bucket100 * SCALE + subBucket;
    }

    /**
     * 计算给定哈希键在指定桶总数中的绝对桶号 (范围: 0 ~ totalBuckets - 1)
     *
     * @param hashKey      哈希种子键
     * @param totalBuckets 桶总数 (必须 > 0)
     * @return 落在的桶号
     */
    public int calculateBucket(String hashKey, int totalBuckets) {
        if (totalBuckets <= 0) {
            throw new IllegalArgumentException("totalBuckets must be greater than 0");
        }
        if (hashKey == null) {
            return 0;
        }
        int hash = MurmurHash3.hash32(hashKey, this.seed);
        long unsignedHash = Integer.toUnsignedLong(hash);
        return (int) (unsignedHash % totalBuckets);
    }

    public int getSeed() {
        return seed;
    }

    @Nullable
    private static String combineKeyWithSalt(@Nullable String hashKey, @Nullable String salt) {
        if (hashKey == null) {
            return null;
        }
        if (salt == null || salt.isBlank()) {
            return hashKey;
        }
        return salt.trim() + "\u0000" + hashKey;
    }
}
