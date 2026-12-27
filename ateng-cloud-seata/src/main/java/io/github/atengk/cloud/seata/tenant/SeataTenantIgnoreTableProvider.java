package io.github.atengk.cloud.seata.tenant;

import io.github.atengk.boot.core.spi.TenantIgnoreTableProvider;
import io.github.atengk.cloud.seata.constant.SeataConstants;
import org.springframework.lang.Nullable;

import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.Set;

/**
 * Seata 内部系统表免受行级多租户过滤白名单贡献 SPI 实现
 * <p>
 * 零 MyBatis-Plus 编译依赖，直接对接 {@code ateng-boot-core} 标准 {@link TenantIgnoreTableProvider} SPI，
 * 向 {@code ateng-boot-mybatis-plus} 的 {@code DefaultTenantLineHandler} 自动贡献以下免租户表名：
 * <ul>
 *     <li>默认 AT 回滚日志表 {@code undo_log} 与动态配置的自定义 {@code seata.client.undo.log-table}；</li>
 *     <li>默认 TCC 防卫日志表 {@code tcc_fence_log} 与动态配置的自定义 {@code ateng.cloud.seata.tcc.table-name}。</li>
 * </ul>
 * 若表名采用 {@code schema.table} 格式，同时贡献完整限定名与裸表名以兼容各类 SQL 解析形态。
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class SeataTenantIgnoreTableProvider implements TenantIgnoreTableProvider {

    private final Set<String> ignoreTables;

    public SeataTenantIgnoreTableProvider(@Nullable String customTccTableName, @Nullable String customUndoLogTableName) {
        Set<String> tables = new LinkedHashSet<>();
        addTableWithBareName(tables, SeataConstants.DEFAULT_UNDO_LOG_TABLE_NAME);
        addTableWithBareName(tables, SeataConstants.DEFAULT_TCC_FENCE_TABLE_NAME);
        addTableWithBareName(tables, customTccTableName);
        addTableWithBareName(tables, customUndoLogTableName);
        this.ignoreTables = Set.copyOf(tables);
    }

    @Override
    public Set<String> getIgnoreTables() {
        return ignoreTables;
    }

    private static void addTableWithBareName(Set<String> target, @Nullable String rawTableName) {
        String cleaned = cleanTableName(rawTableName);
        if (cleaned.isEmpty()) {
            return;
        }
        target.add(cleaned);
        int dotIndex = cleaned.lastIndexOf('.');
        if (dotIndex > 0 && dotIndex < cleaned.length() - 1) {
            target.add(cleaned.substring(dotIndex + 1));
        }
    }

    /**
     * 零三方依赖的表名规范化清洗（剥离反引号、双引号、首尾空白并转小写）
     *
     * @param tableName 原始表名
     * @return 清洗后的规范表名，入参为空时返回空串
     */
    public static String cleanTableName(@Nullable String tableName) {
        if (tableName == null) {
            return "";
        }
        return tableName.replace("`", "")
                .replace("\"", "")
                .trim()
                .toLowerCase(Locale.ROOT);
    }
}
