package io.github.atengk.cloud.seata.tenant;

import com.baomidou.mybatisplus.extension.plugins.handler.TenantLineHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.BeansException;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;

import java.util.LinkedHashSet;
import java.util.Set;

/**
 * 租户处理器后置处理器
 * <p>
 * 自动为容器中的自定义 {@link TenantLineHandler} 包装 Seata 内部表忽略逻辑（含默认表、自定义 TCC 防卫表与自定义 {@code undo_log} 表）；
 * 若目标 Bean 为 {@code ateng-boot-mybatis-plus} 的 {@code DefaultTenantLineHandler}（已原生消费
 * {@link SeataTenantIgnoreTableProvider} SPI），则刻意跳过包装以完整保留其 {@code instanceof DefaultTenantLineHandler}
 * 缺失租户策略与安全扩展能力。
 * </p>
 *
 * @author Ateng
 * @since 2026-10-29
 */
public class SeataTenantLineHandlerPostProcessor implements BeanPostProcessor {

    private static final Logger log = LoggerFactory.getLogger(SeataTenantLineHandlerPostProcessor.class);

    /**
     * ateng-boot-mybatis-plus 默认租户处理器类名（按名称匹配以维持零编译期耦合）
     */
    static final String ATENG_DEFAULT_TENANT_LINE_HANDLER_CLASS =
            "io.github.atengk.boot.mybatisplus.tenant.DefaultTenantLineHandler";

    @Nullable
    private final String customTccTableName;
    @Nullable
    private final String customUndoLogTableName;

    public SeataTenantLineHandlerPostProcessor() {
        this(null, null);
    }

    public SeataTenantLineHandlerPostProcessor(@Nullable String customTccTableName) {
        this(customTccTableName, null);
    }

    public SeataTenantLineHandlerPostProcessor(
            @Nullable String customTccTableName,
            @Nullable String customUndoLogTableName) {
        this.customTccTableName = customTccTableName;
        this.customUndoLogTableName = customUndoLogTableName;
    }

    @Override
    public Object postProcessAfterInitialization(Object bean, String beanName) throws BeansException {
        if (bean instanceof TenantLineHandler handler && !(bean instanceof SeataTenantLineHandlerWrapper)) {
            if (isAtengDefaultTenantLineHandler(bean)) {
                log.debug("检测到 ateng-boot-mybatis-plus DefaultTenantLineHandler [{}]，"
                        + "已由 SeataTenantIgnoreTableProvider SPI 原生接管排除表，跳过包装以保留其策略类型", beanName);
                return bean;
            }
            Set<String> additionalTables = new LinkedHashSet<>();
            if (StringUtils.hasText(customTccTableName)) {
                additionalTables.add(customTccTableName);
            }
            if (StringUtils.hasText(customUndoLogTableName)) {
                additionalTables.add(customUndoLogTableName);
            }
            log.info("为自定义 TenantLineHandler 实例 [{}] 附加 Seata 内部表多租户忽略保护, 附加表名: {}",
                    beanName, additionalTables.isEmpty() ? "无" : additionalTables);
            return new SeataTenantLineHandlerWrapper(handler, additionalTables);
        }
        return bean;
    }

    private static boolean isAtengDefaultTenantLineHandler(Object bean) {
        Class<?> current = bean.getClass();
        while (current != null && current != Object.class) {
            if (ATENG_DEFAULT_TENANT_LINE_HANDLER_CLASS.equals(current.getName())) {
                return true;
            }
            current = current.getSuperclass();
        }
        return false;
    }

    @Nullable
    public String getCustomTccTableName() {
        return customTccTableName;
    }

    @Nullable
    public String getCustomUndoLogTableName() {
        return customUndoLogTableName;
    }
}
