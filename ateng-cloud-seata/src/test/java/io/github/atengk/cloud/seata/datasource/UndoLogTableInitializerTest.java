package io.github.atengk.cloud.seata.datasource;

import com.baomidou.dynamic.datasource.DynamicRoutingDataSource;
import io.github.atengk.cloud.seata.properties.SeataProperties;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.mock.env.MockEnvironment;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.Collections;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * AT 模式 undo_log 表按需安全自愈初始化器单元测试
 *
 * @author Ateng
 * @since 2026-12-27
 */
@DisplayName("UndoLogTableInitializer AT 回滚日志表自愈建表单测")
class UndoLogTableInitializerTest {

    private JdbcDataSource newH2DataSource(String prefix) {
        JdbcDataSource ds = new JdbcDataSource();
        ds.setURL("jdbc:h2:mem:" + prefix + "_" + UUID.randomUUID().toString().replace("-", "") + ";DB_CLOSE_DELAY=-1");
        ds.setUser("sa");
        ds.setPassword("");
        return ds;
    }

    @Test
    @DisplayName("默认关闭 auto-init-undo-log=false 时 afterPropertiesSet 跳过建表")
    void shouldSkipWhenAutoInitDisabled() {
        JdbcDataSource ds = newH2DataSource("undo_off");
        SeataProperties props = new SeataProperties();
        UndoLogTableInitializer initializer = new UndoLogTableInitializer(ds, props, new MockEnvironment());
        initializer.afterPropertiesSet();

        assertThat(initializer.initializeTables()).isEqualTo(1);
        // 第二次幂等探测跳过
        assertThat(initializer.initializeTables()).isEqualTo(0);
    }

    @Test
    @DisplayName("动态多数据源下遍历初始化所有物理连接池的自定义 undo_log 表")
    void shouldInitializeUndoLogAcrossAllDynamicPools() throws Exception {
        JdbcDataSource orderDs = newH2DataSource("undo_order");
        JdbcDataSource storageDs = newH2DataSource("undo_storage");

        DynamicRoutingDataSource routingDs = new DynamicRoutingDataSource(Collections.emptyList());
        routingDs.addDataSource("order_db", orderDs);
        routingDs.addDataSource("storage_db", storageDs);

        SeataProperties props = new SeataProperties();
        props.getTx().setAutoInitUndoLog(true);
        MockEnvironment env = new MockEnvironment()
                .withProperty("seata.client.undo.log-table", "custom_undo_log");

        UndoLogTableInitializer initializer = new UndoLogTableInitializer(routingDs, props, env);
        initializer.afterPropertiesSet();

        assertUndoTableWritable(orderDs, "custom_undo_log");
        assertUndoTableWritable(storageDs, "custom_undo_log");
        assertThat(initializer.initializeTables()).isZero();
    }

    private void assertUndoTableWritable(JdbcDataSource ds, String tableName) throws Exception {
        try (Connection conn = ds.getConnection();
             PreparedStatement ps = conn.prepareStatement("SELECT COUNT(*) FROM " + tableName);
             ResultSet rs = ps.executeQuery()) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getInt(1)).isZero();
        }
    }
}
