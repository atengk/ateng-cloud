package io.github.atengk.cloud.traffic.nacos;

import io.github.atengk.boot.core.util.FileUtil;
import io.github.atengk.cloud.traffic.util.TrafficSanitizer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.locks.ReentrantLock;

/**
 * 流量分流规则 Nacos 本地磁盘 Failover 快照存储（纯规则 JSON 原子落盘，零凭据）
 *
 * <p>复用 {@code ateng-boot-core} {@link FileUtil} 执行跨宿主路径清洗、安全子路径防穿越解析与原子落盘：
 * <ul>
 *     <li>当 Nacos 推送通过语法与全量语义校验的规则时，原子将纯 JSON 规则写入本地快照；</li>
 *     <li>当 Nacos 显式推送空数组 {@code []} 下线当前层规则时，同步覆写快照为 {@code []}，防止冷重启复活旧灰度规则；</li>
 *     <li>当应用冷启动阶段 Nacos 不可达或发生网络超时时，自动回放最后已知有效（Last-Known-Good）本地快照。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class TrafficLocalSnapshotStore {

    private static final Logger log = LoggerFactory.getLogger(TrafficLocalSnapshotStore.class);

    private final Path snapshotDirectory;
    private final ReentrantLock ioLock = new ReentrantLock();

    /**
     * 基于自定义目录或应用名构造本地快照存储
     *
     * @param configuredDirectory 显式配置的目录路径（为空时默认落盘至宿主应用临时目录 {@code ateng-traffic-snapshots/<appName>}）
     * @param appName             应用名称
     */
    public TrafficLocalSnapshotStore(@Nullable String configuredDirectory, @Nullable String appName) {
        if (StringUtils.hasText(configuredDirectory)) {
            this.snapshotDirectory = Path.of(FileUtil.cleanPath(configuredDirectory.trim()))
                    .toAbsolutePath()
                    .normalize();
        } else {
            String safeApp = FileUtil.cleanFilename(StringUtils.hasText(appName) ? appName.trim() : "traffic");
            if (!StringUtils.hasText(safeApp)) {
                safeApp = "traffic";
            }
            Path baseTempDir = FileUtil.resolveAppTempDirectoryPath("ateng-traffic-snapshots", false);
            this.snapshotDirectory = FileUtil.resolveSafePath(baseTempDir, safeApp);
        }
    }

    /**
     * 获取当前快照目录绝对路径
     *
     * @return 快照目录
     */
    public Path getSnapshotDirectory() {
        return snapshotDirectory;
    }

    /**
     * 将已通过语法与语义校验的纯规则 JSON 原子落盘至本地快照目录（支持写入 {@code []} 显式清空历史快照）
     *
     * @param groupId     Nacos 配置分组
     * @param dataId      Nacos 配置 DataId
     * @param jsonPayload 纯规则 JSON 内容
     */
    public void save(String groupId, String dataId, String jsonPayload) {
        if (!StringUtils.hasText(dataId) || !StringUtils.hasText(jsonPayload)) {
            return;
        }
        ioLock.lock();
        try {
            Path targetFile = resolveSnapshotFile(groupId, dataId);
            FileUtil.writeStringAtomically(targetFile, jsonPayload);
        } catch (Exception ex) {
            log.warn("[TrafficSnapshot] 写入本地 Failover 规则快照失败 [group='{}', dataId='{}', cause='{}']",
                    TrafficSanitizer.sanitizeForLog(groupId, 64),
                    TrafficSanitizer.sanitizeForLog(dataId, 128),
                    TrafficSanitizer.maskSensitiveText(ex.getMessage(), 256));
        } finally {
            if (ioLock.isHeldByCurrentThread()) {
                ioLock.unlock();
            }
        }
    }

    /**
     * 读取指定规则在本地落盘的 Failover 快照 JSON
     *
     * @param groupId Nacos 配置分组
     * @param dataId  Nacos 配置 DataId
     * @return 规则 JSON 文本；不存在或不可读时返回 {@code null}
     */
    @Nullable
    public String load(String groupId, String dataId) {
        if (!StringUtils.hasText(dataId)) {
            return null;
        }
        ioLock.lock();
        try {
            Path targetFile = resolveSnapshotFile(groupId, dataId);
            if (!Files.isRegularFile(targetFile) || !Files.isReadable(targetFile)) {
                return null;
            }
            String content = Files.readString(targetFile, StandardCharsets.UTF_8);
            return StringUtils.hasText(content) ? content : null;
        } catch (Exception ex) {
            log.warn("[TrafficSnapshot] 读取本地 Failover 规则快照失败 [group='{}', dataId='{}', cause='{}']",
                    TrafficSanitizer.sanitizeForLog(groupId, 64),
                    TrafficSanitizer.sanitizeForLog(dataId, 128),
                    TrafficSanitizer.maskSensitiveText(ex.getMessage(), 256));
            return null;
        } finally {
            if (ioLock.isHeldByCurrentThread()) {
                ioLock.unlock();
            }
        }
    }

    /**
     * 经由 {@link FileUtil#cleanFilename(String)} 与 {@link FileUtil#resolveSafePath(Path, String)}
     * 解析目标快照文件绝对路径并杜绝目录穿越逃逸
     */
    Path resolveSnapshotFile(String groupId, String dataId) {
        String safeGroup = sanitizeFileSegment(StringUtils.hasText(groupId) ? groupId.trim() : "DEFAULT_GROUP");
        String safeDataId = sanitizeFileSegment(dataId.trim());
        String fileName = safeGroup + "__" + safeDataId + ".snapshot.json";
        return FileUtil.resolveSafePath(snapshotDirectory, fileName);
    }

    private static String sanitizeFileSegment(String raw) {
        String cleaned = FileUtil.cleanFilename(raw.replace('/', '_').replace('\\', '_'));
        return StringUtils.hasText(cleaned) ? cleaned : "default";
    }
}
