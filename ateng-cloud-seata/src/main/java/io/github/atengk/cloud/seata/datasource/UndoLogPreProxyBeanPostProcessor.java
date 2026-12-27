package io.github.atengk.cloud.seata.datasource;

import io.github.atengk.cloud.seata.properties.AtengSeataPropertiesValidator;
import io.github.atengk.cloud.seata.properties.SeataProperties;
import org.springframework.beans.BeansException;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.core.Ordered;
import org.springframework.core.PriorityOrdered;
import org.springframework.core.env.Environment;
import org.springframework.lang.Nullable;

import javax.sql.DataSource;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;

/**
 * {@code undo_log} 代理前置自愈建表后置处理器
 * <p>
 * 仅在显式开启 {@code ateng.cloud.seata.tx.auto-init-undo-log=true} 时装配。
 * Seata 2.5.0 的 {@code DataSourceProxy} 在 {@code SeataAutoDataSourceProxyCreator.postProcessAfterInitialization}
 * 阶段会立即执行 {@code checkUndoLogTableExist()}，早于 Spring Boot {@code schema.sql} 与常规 {@code InitializingBean}；
 * 本处理器以 {@link PriorityOrdered} 优先级在 {@code postProcessBeforeInitialization} 拦截物理 {@link DataSource}
 * （含 {@code DynamicRoutingDataSource}），确保空库沙箱在 Seata 代理包装前即完成 {@code undo_log} 方言自愈建表。
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class UndoLogPreProxyBeanPostProcessor implements BeanPostProcessor, PriorityOrdered {

    private final Environment environment;
    private final Set<DataSource> initialized = Collections.synchronizedSet(
            Collections.newSetFromMap(new IdentityHashMap<>()));

    public UndoLogPreProxyBeanPostProcessor(@Nullable Environment environment) {
        this.environment = environment;
    }

    @Override
    public Object postProcessBeforeInitialization(Object bean, String beanName) throws BeansException {
        if (bean instanceof DataSource ds) {
            // DynamicRoutingDataSource 在 afterPropertiesSet() 阶段才加载子池，前置阶段必须跳过以防 CannotFindDataSourceException
            if (UndoLogTableInitializer.isUninitializedDynamicRoutingDataSource(ds)) {
                return bean;
            }
            initializeOnce(ds);
        }
        return bean;
    }

    @Override
    public Object postProcessAfterInitialization(Object bean, String beanName) throws BeansException {
        if (bean instanceof DataSource ds && !UndoLogTableInitializer.isUninitializedDynamicRoutingDataSource(ds)) {
            initializeOnce(ds);
        }
        return bean;
    }

    private void initializeOnce(DataSource ds) {
        if (initialized.add(ds)) {
            SeataProperties props = new SeataProperties();
            props.getTx().setAutoInitUndoLog(true);
            String tableName = AtengSeataPropertiesValidator.resolveUndoLogTableName(environment);
            new UndoLogTableInitializer(ds, props, tableName).initializeTables();
        }
    }

    @Override
    public int getOrder() {
        return Ordered.HIGHEST_PRECEDENCE + 100;
    }
}
