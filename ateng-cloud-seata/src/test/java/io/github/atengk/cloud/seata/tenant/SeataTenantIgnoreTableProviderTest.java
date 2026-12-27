package io.github.atengk.cloud.seata.tenant;

import com.baomidou.mybatisplus.extension.plugins.handler.TenantLineHandler;
import net.sf.jsqlparser.expression.Expression;
import net.sf.jsqlparser.expression.LongValue;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Seata 多租户排除表 SPI 与后置处理器保护策略单元测试
 *
 * @author Ateng
 * @since 2026-12-27
 */
@DisplayName("SeataTenantIgnoreTableProvider 与后置处理器单测")
class SeataTenantIgnoreTableProviderTest {

    @Test
    @DisplayName("SPI 应同时贡献默认与自定义 undo_log / tcc_fence_log 表名（含 schema.table 与裸表名）")
    void shouldContributeDefaultAndCustomTables() {
        SeataTenantIgnoreTableProvider provider =
                new SeataTenantIgnoreTableProvider("seata_schema.custom_fence", "`custom_undo_log`");
        Set<String> tables = provider.getIgnoreTables();

        assertThat(tables).contains(
                "undo_log",
                "tcc_fence_log",
                "seata_schema.custom_fence",
                "custom_fence",
                "custom_undo_log"
        );
    }

    @Test
    @DisplayName("后置处理器对自定义 TenantLineHandler 同时排除自定义 TCC 表与自定义 undo_log 表")
    void shouldWrapCustomHandlerWithCustomUndoAndTccTables() {
        TenantLineHandler customHandler = new TenantLineHandler() {
            @Override
            public Expression getTenantId() {
                return new LongValue(1001L);
            }

            @Override
            public boolean ignoreTable(String tableName) {
                return false;
            }
        };

        SeataTenantLineHandlerPostProcessor processor =
                new SeataTenantLineHandlerPostProcessor("my_fence_tbl", "my_undo_tbl");
        Object processed = processor.postProcessAfterInitialization(customHandler, "customTenantHandler");

        assertThat(processed).isInstanceOf(SeataTenantLineHandlerWrapper.class);
        SeataTenantLineHandlerWrapper wrapper = (SeataTenantLineHandlerWrapper) processed;
        assertThat(wrapper.ignoreTable("undo_log")).isTrue();
        assertThat(wrapper.ignoreTable("tcc_fence_log")).isTrue();
        assertThat(wrapper.ignoreTable("my_fence_tbl")).isTrue();
        assertThat(wrapper.ignoreTable("`MY_UNDO_TBL`")).isTrue();
        assertThat(wrapper.ignoreTable("t_order")).isFalse();
    }
}
