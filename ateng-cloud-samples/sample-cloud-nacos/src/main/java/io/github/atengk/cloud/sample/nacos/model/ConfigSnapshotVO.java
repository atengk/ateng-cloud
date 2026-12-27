package io.github.atengk.cloud.sample.nacos.model;

import io.github.atengk.cloud.nacos.template.ConfigSnapshot;

/**
 * 配置原子快照视图对象（展示原始文本与 MD5 乐观锁摘要）
 *
 * @author Ateng
 * @since 2026-12-27
 */
public record ConfigSnapshotVO(String dataId, String group, boolean present, String content, String md5) {

    public static ConfigSnapshotVO fromSnapshot(ConfigSnapshot snapshot) {
        return new ConfigSnapshotVO(
                snapshot.dataId(),
                snapshot.group(),
                snapshot.isPresent(),
                snapshot.content(),
                snapshot.md5()
        );
    }
}
