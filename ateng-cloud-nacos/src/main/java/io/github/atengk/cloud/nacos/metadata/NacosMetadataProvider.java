package io.github.atengk.cloud.nacos.metadata;

import java.util.Collection;
import java.util.Map;

/**
 * Nacos 实例元数据提供者门面接口
 *
 * @author Ateng
 * @since 2026-10-27
 */
public interface NacosMetadataProvider {

    /**
     * 获取当前节点全量收集并经过 SPI 定制后的元数据快照
     *
     * @return 不可变或防御性拷贝的元数据映射表，保证非空
     */
    Map<String, String> getMetadata();

    /**
     * 将当前收集到的元数据增量填充至目标注册表中
     *
     * @param targetMetadata 目标元数据映射表
     */
    void populateMetadata(Map<String, String> targetMetadata);

    /**
     * 运行期同步更新单条元数据至本地快照缓存（配合 {@code NacosTemplate.registerMetadata} 保持一致性）
     *
     * @param key   元数据键
     * @param value 元数据值
     */
    default void updateMetadata(String key, String value) {
        // 默认空实现以保持自定义实现向后兼容
    }

    /**
     * 运行期批量同步更新元数据至本地快照缓存
     *
     * @param entries 元数据键值对字典
     */
    default void updateMetadata(Map<String, String> entries) {
        if (entries != null) {
            entries.forEach(this::updateMetadata);
        }
    }

    /**
     * 运行期从本地快照缓存同步移除单条元数据（配合 {@code NacosTemplate.removeMetadata} 保持一致性）
     *
     * @param key 待移除的元数据键
     */
    default void removeMetadata(String key) {
        // 默认空实现以保持自定义实现向后兼容
    }

    /**
     * 运行期从本地快照缓存批量同步移除元数据
     *
     * @param keys 待移除的元数据键集合
     */
    default void removeMetadata(Collection<String> keys) {
        if (keys != null) {
            keys.forEach(this::removeMetadata);
        }
    }
}
