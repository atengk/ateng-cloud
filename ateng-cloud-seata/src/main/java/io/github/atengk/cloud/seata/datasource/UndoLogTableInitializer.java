package io.github.atengk.cloud.seata.datasource;

import com.baomidou.dynamic.datasource.DynamicRoutingDataSource;
import com.baomidou.dynamic.datasource.ds.ItemDataSource;
import io.github.atengk.cloud.seata.properties.AtengSeataPropertiesValidator;
import io.github.atengk.cloud.seata.properties.SeataProperties;
import org.apache.seata.rm.datasource.SeataDataSourceProxy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.core.env.Environment;
import org.springframework.jdbc.datasource.DataSourceUtils;
import org.springframework.lang.Nullable;
import org.springframework.util.ClassUtils;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

/**
 * AT 模式 {@code undo_log} 回滚日志表按需安全自愈初始化组件
 * <p>
 * 遵循生产级安全防线：默认关闭（{@code ateng.cloud.seata.tx.auto-init-undo-log=false}），严防生产越权 DDL。
 * 当在开发、沙箱或自动化测试环境显式开启时：
 * <ul>
 *     <li>自动识别 Baomidou {@code DynamicRoutingDataSource} 并遍历其全部物理连接池逐库初始化；</li>
 *     <li>自动剥离 {@link SeataDataSourceProxy} 与 {@code ItemDataSource} 代理外衣，确保 DDL 直达底层物理库；</li>
 *     <li>按数据库产品方言（MySQL/MariaDB、PostgreSQL、Oracle、H2/ANSI-SQL）生成标准 {@code undo_log} 表与唯一索引。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class UndoLogTableInitializer implements InitializingBean {

    private static final Logger log = LoggerFactory.getLogger(UndoLogTableInitializer.class);

    private static final boolean DYNAMIC_DS_PRESENT = ClassUtils.isPresent(
            "com.baomidou.dynamic.datasource.DynamicRoutingDataSource",
            UndoLogTableInitializer.class.getClassLoader()
    );

    private final DataSource dataSource;
    private final SeataProperties properties;
    private final String undoLogTableName;

    public UndoLogTableInitializer(
            DataSource dataSource,
            SeataProperties properties,
            @Nullable Environment environment) {
        this(dataSource, properties, AtengSeataPropertiesValidator.resolveUndoLogTableName(environment));
    }

    public UndoLogTableInitializer(
            DataSource dataSource,
            SeataProperties properties,
            String undoLogTableName) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource 必须非空");
        this.properties = Objects.requireNonNull(properties, "properties 必须非空");
        AtengSeataPropertiesValidator.validateSqlTableName("seata.client.undo.log-table", undoLogTableName);
        this.undoLogTableName = undoLogTableName.trim();
    }

    @Override
    public void afterPropertiesSet() {
        if (!properties.getTx().isAutoInitUndoLog()) {
            log.debug("AT 模式 undo_log 表按需自愈建表已关闭 (auto-init-undo-log=false)，跳过初始化");
            return;
        }
        initializeTables();
    }

    /**
     * 对目标数据源（含动态多数据源下的全部物理库）执行 {@code undo_log} 表探测与自愈初始化
     *
     * @return 成功新建 {@code undo_log} 表的物理库数量
     */
    public int initializeTables() {
        Map<String, DataSource> targetPools = resolveTargetPools(dataSource);
        int createdCount = 0;
        for (Map.Entry<String, DataSource> entry : targetPools.entrySet()) {
            String poolName = entry.getKey();
            DataSource physicalDs = unwrapPhysicalDataSource(entry.getValue());
            if (initializeSinglePool(poolName, physicalDs)) {
                createdCount++;
            }
        }
        return createdCount;
    }

    private boolean initializeSinglePool(String poolName, DataSource targetDs) {
        Connection conn = null;
        try {
            conn = DataSourceUtils.getConnection(targetDs);
            DatabaseMetaData metaData = conn.getMetaData();
            String catalog = conn.getCatalog();
            String schema = null;
            try {
                schema = conn.getSchema();
            } catch (SQLException | AbstractMethodError | UnsupportedOperationException ignored) {
                // 兼容未实现 getSchema() 的旧版 JDBC 驱动
            }

            if (checkTableExists(metaData, undoLogTableName, catalog, schema)) {
                log.info("数据源 [{}] 中 AT 回滚日志表 [{}] 已存在，跳过自愈建表", poolName, undoLogTableName);
                return false;
            }

            String productName = metaData.getDatabaseProductName();
            log.warn("检测到数据源 [{}] ({}) 缺失 AT 回滚日志表 [{}]，auto-init-undo-log 已开启，开始执行方言自愈建表",
                    poolName, productName, undoLogTableName);
            executeCreateTable(conn, productName, undoLogTableName);
            log.info("数据源 [{}] AT 回滚日志表 [{}] 自愈建表成功", poolName, undoLogTableName);
            return true;
        } catch (Exception ex) {
            throw new IllegalStateException(
                    "数据源 [" + poolName + "] 自愈初始化 undo_log 表 [" + undoLogTableName + "] 失败: " + ex.getMessage(),
                    ex);
        } finally {
            if (conn != null) {
                DataSourceUtils.releaseConnection(conn, targetDs);
            }
        }
    }

    private Map<String, DataSource> resolveTargetPools(DataSource rootDataSource) {
        if (DYNAMIC_DS_PRESENT && DynamicPoolExtractor.isDynamicRouting(rootDataSource)) {
            Map<String, DataSource> dynamicPools = DynamicPoolExtractor.extractIfDynamic(rootDataSource);
            return dynamicPools != null ? dynamicPools : Map.of();
        }
        Map<String, DataSource> single = new LinkedHashMap<>();
        single.put("primary", rootDataSource);
        return single;
    }

    /**
     * 判断数据源是否为尚未完成 {@code afterPropertiesSet()} 填充物理池的动态路由数据源
     *
     * @param dataSource 目标数据源
     * @return true 表示动态路由数据源且子池暂未就绪，前置初始化应安全跳过
     */
    public static boolean isUninitializedDynamicRoutingDataSource(@Nullable DataSource dataSource) {
        if (dataSource == null || !DYNAMIC_DS_PRESENT) {
            return false;
        }
        return DynamicPoolExtractor.isDynamicRouting(dataSource)
                && DynamicPoolExtractor.isEmptyDynamicRouting(dataSource);
    }

    private static DataSource unwrapPhysicalDataSource(DataSource ds) {
        DataSource current = ds;
        for (int depth = 0; depth < 8 && current != null; depth++) {
            if (DYNAMIC_DS_PRESENT) {
                DataSource unwrappedItem = DynamicPoolExtractor.unwrapItemDataSource(current);
                if (unwrappedItem != current) {
                    current = unwrappedItem;
                    continue;
                }
            }
            if (current instanceof SeataDataSourceProxy proxy && proxy.getTargetDataSource() != null) {
                current = proxy.getTargetDataSource();
                continue;
            }
            break;
        }
        return current;
    }

    private boolean checkTableExists(DatabaseMetaData metaData, String tableName, String catalog, String schema) throws SQLException {
        String targetSchema = schema;
        String targetTable = tableName;
        int dotIndex = tableName.indexOf('.');
        if (dotIndex > 0) {
            targetSchema = tableName.substring(0, dotIndex);
            targetTable = tableName.substring(dotIndex + 1);
        }
        String[] types = new String[]{"TABLE"};
        try (ResultSet rs = metaData.getTables(catalog, targetSchema, targetTable, types)) {
            if (rs.next()) {
                return true;
            }
        }
        String upperSchema = targetSchema != null ? targetSchema.toUpperCase(Locale.ROOT) : null;
        try (ResultSet rs = metaData.getTables(catalog, upperSchema, targetTable.toUpperCase(Locale.ROOT), types)) {
            if (rs.next()) {
                return true;
            }
        }
        String lowerSchema = targetSchema != null ? targetSchema.toLowerCase(Locale.ROOT) : null;
        try (ResultSet rs = metaData.getTables(catalog, lowerSchema, targetTable.toLowerCase(Locale.ROOT), types)) {
            if (rs.next()) {
                return true;
            }
        }
        List<String> candidates = List.of(targetTable, targetTable.toUpperCase(Locale.ROOT), targetTable.toLowerCase(Locale.ROOT));
        for (String candidate : candidates) {
            try (ResultSet rs = metaData.getTables(null, null, candidate, types)) {
                while (rs.next()) {
                    String tableCat = rs.getString("TABLE_CAT");
                    String tableSchem = rs.getString("TABLE_SCHEM");
                    String actualName = rs.getString("TABLE_NAME");
                    if (candidate.equalsIgnoreCase(actualName)) {
                        boolean catMatch = catalog == null || tableCat == null || catalog.equalsIgnoreCase(tableCat);
                        boolean schemMatch = targetSchema == null || tableSchem == null || targetSchema.equalsIgnoreCase(tableSchem);
                        if (catMatch && schemMatch) {
                            return true;
                        }
                    }
                }
            }
        }
        return false;
    }

    private void executeCreateTable(Connection conn, @Nullable String productName, String tableName) throws SQLException {
        String db = productName != null ? productName.toLowerCase(Locale.ROOT) : "";
        String indexPrefix = tableName.replace('.', '_');

        if (db.contains("mysql") || db.contains("mariadb")) {
            String ddl = "CREATE TABLE IF NOT EXISTS " + tableName + " ("
                    + "id BIGINT NOT NULL AUTO_INCREMENT, "
                    + "branch_id BIGINT NOT NULL, "
                    + "xid VARCHAR(128) NOT NULL, "
                    + "context VARCHAR(128) NOT NULL, "
                    + "rollback_info LONGBLOB NOT NULL, "
                    + "log_status INT NOT NULL, "
                    + "log_created DATETIME(6) NOT NULL, "
                    + "log_modified DATETIME(6) NOT NULL, "
                    + "PRIMARY KEY (id), "
                    + "UNIQUE KEY ux_" + indexPrefix + " (xid, branch_id), "
                    + "KEY ix_" + indexPrefix + "_created (log_created)"
                    + ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4";
            executeDdl(conn, ddl);
            return;
        }

        if (db.contains("postgresql")) {
            String ddl = "CREATE TABLE IF NOT EXISTS " + tableName + " ("
                    + "id SERIAL NOT NULL, "
                    + "branch_id BIGINT NOT NULL, "
                    + "xid VARCHAR(128) NOT NULL, "
                    + "context VARCHAR(128) NOT NULL, "
                    + "rollback_info BYTEA NOT NULL, "
                    + "log_status INT NOT NULL, "
                    + "log_created TIMESTAMP(0) NOT NULL, "
                    + "log_modified TIMESTAMP(0) NOT NULL, "
                    + "CONSTRAINT pk_" + indexPrefix + " PRIMARY KEY (id), "
                    + "CONSTRAINT ux_" + indexPrefix + " UNIQUE (xid, branch_id)"
                    + ")";
            executeDdl(conn, ddl);
            executeDdlSafely(conn, "CREATE INDEX IF NOT EXISTS ix_" + indexPrefix + "_created ON " + tableName + " (log_created)");
            executeDdlSafely(conn, "CREATE SEQUENCE IF NOT EXISTS " + indexPrefix + "_id_seq INCREMENT BY 1 MINVALUE 1");
            return;
        }

        if (db.contains("oracle")) {
            String ddl = "CREATE TABLE " + tableName + " ("
                    + "id NUMBER(19) NOT NULL, "
                    + "branch_id NUMBER(19) NOT NULL, "
                    + "xid VARCHAR2(128) NOT NULL, "
                    + "context VARCHAR2(128) NOT NULL, "
                    + "rollback_info BLOB NOT NULL, "
                    + "log_status NUMBER(10) NOT NULL, "
                    + "log_created TIMESTAMP(0) NOT NULL, "
                    + "log_modified TIMESTAMP(0) NOT NULL, "
                    + "PRIMARY KEY (id), "
                    + "CONSTRAINT ux_" + indexPrefix + " UNIQUE (xid, branch_id)"
                    + ")";
            executeDdl(conn, ddl);
            executeDdlSafely(conn, "CREATE INDEX ix_" + indexPrefix + "_created ON " + tableName + " (log_created)");
            executeDdlSafely(conn, "CREATE SEQUENCE UNDO_LOG_SEQ START WITH 1 INCREMENT BY 1");
            return;
        }

        // H2 与其他 ANSI-SQL 标准方言
        String ddl = "CREATE TABLE " + tableName + " ("
                + "id BIGINT GENERATED BY DEFAULT AS IDENTITY, "
                + "branch_id BIGINT NOT NULL, "
                + "xid VARCHAR(128) NOT NULL, "
                + "context VARCHAR(128) NOT NULL, "
                + "rollback_info BLOB NOT NULL, "
                + "log_status INT NOT NULL, "
                + "log_created TIMESTAMP NOT NULL, "
                + "log_modified TIMESTAMP NOT NULL, "
                + "PRIMARY KEY (id), "
                + "CONSTRAINT ux_" + indexPrefix + " UNIQUE (xid, branch_id)"
                + ")";
        executeDdl(conn, ddl);
        executeDdlSafely(conn, "CREATE INDEX ix_" + indexPrefix + "_created ON " + tableName + " (log_created)");
    }

    private void executeDdl(Connection conn, String sql) throws SQLException {
        try (Statement stmt = conn.createStatement()) {
            stmt.execute(sql);
        }
    }

    private void executeDdlSafely(Connection conn, String sql) {
        try (Statement stmt = conn.createStatement()) {
            stmt.execute(sql);
        } catch (SQLException e) {
            log.debug("执行 undo_log 辅助 DDL 被跳过或已存在: {}", e.getMessage());
        }
    }

    public String getUndoLogTableName() {
        return undoLogTableName;
    }

    /**
     * 隔离 Baomidou 可选依赖的类型引用，避免未引入 dynamic-datasource 时触发 NoClassDefFoundError
     */
    private static final class DynamicPoolExtractor {

        static boolean isDynamicRouting(DataSource ds) {
            return ds instanceof DynamicRoutingDataSource;
        }

        static boolean isEmptyDynamicRouting(DataSource ds) {
            if (ds instanceof DynamicRoutingDataSource routing) {
                Map<String, DataSource> pools = routing.getDataSources();
                return pools == null || pools.isEmpty();
            }
            return false;
        }

        @Nullable
        static Map<String, DataSource> extractIfDynamic(DataSource ds) {
            if (ds instanceof DynamicRoutingDataSource routing) {
                Map<String, DataSource> pools = routing.getDataSources();
                if (pools != null && !pools.isEmpty()) {
                    return new LinkedHashMap<>(pools);
                }
            }
            return null;
        }

        static DataSource unwrapItemDataSource(DataSource ds) {
            if (ds instanceof ItemDataSource item && item.getRealDataSource() != null) {
                return item.getRealDataSource();
            }
            return ds;
        }
    }
}
