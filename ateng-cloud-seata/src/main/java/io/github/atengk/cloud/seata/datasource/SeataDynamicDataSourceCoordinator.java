package io.github.atengk.cloud.seata.datasource;

import com.baomidou.dynamic.datasource.DynamicRoutingDataSource;
import com.baomidou.dynamic.datasource.ds.GroupDataSource;
import com.baomidou.dynamic.datasource.ds.ItemDataSource;
import com.baomidou.dynamic.datasource.enums.SeataMode;
import io.github.atengk.cloud.seata.properties.SeataProperties;
import io.seata.rm.datasource.DataSourceProxy;
import io.seata.rm.datasource.xa.DataSourceProxyXA;
import org.apache.seata.rm.datasource.SeataDataSourceProxy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.BeansException;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.context.ApplicationContext;
import org.springframework.context.ApplicationContextAware;

import javax.sql.DataSource;
import java.util.Map;

/**
 * Baomidou 动态数据源物理连接池 Seata 代理自检与协同协调器
 * <p>
 * 在所有单例 Bean 实例化完成后，遍历 {@code DynamicRoutingDataSource} 中已注册的各物理数据源，
 * 统一识别 {@code org.apache.seata.*} 与兼容层 {@code io.seata.*} 两代 {@link SeataDataSourceProxy} 实现；
 * 若探测到未经代理包装的物理连接池，在保留原有 {@code p6spy} 包装链的前提下执行就地防御性包装；
 * 当代理包装失败且开启 {@code fail-on-proxy-error=true}（默认）时强制 Fail-Fast 阻断启动，严防物理库裸奔绕过全局事务。
 * </p>
 *
 * @author Ateng
 * @since 2026-10-29
 */
public class SeataDynamicDataSourceCoordinator implements SmartInitializingSingleton, ApplicationContextAware {

    private static final Logger log = LoggerFactory.getLogger(SeataDynamicDataSourceCoordinator.class);

    private final SeataProperties seataProperties;
    private ApplicationContext applicationContext;

    public SeataDynamicDataSourceCoordinator(SeataProperties seataProperties) {
        this.seataProperties = seataProperties != null ? seataProperties : new SeataProperties();
    }

    @Override
    public void setApplicationContext(ApplicationContext applicationContext) throws BeansException {
        this.applicationContext = applicationContext;
    }

    @Override
    public void afterSingletonsInstantiated() {
        if (!seataProperties.isEnabled() || !seataProperties.getDynamicDatasource().isEnabled()
                || !seataProperties.getDynamicDatasource().isAutoProxy()) {
            return;
        }

        if (applicationContext == null) {
            return;
        }

        Map<String, DynamicRoutingDataSource> routingDataSources = applicationContext.getBeansOfType(DynamicRoutingDataSource.class);
        if (routingDataSources.isEmpty()) {
            log.debug("未探测到 DynamicRoutingDataSource 动态路由数据源组件，跳过物理连接池 Seata 代理自检");
            return;
        }

        for (Map.Entry<String, DynamicRoutingDataSource> entry : routingDataSources.entrySet()) {
            String beanName = entry.getKey();
            DynamicRoutingDataSource routingDs = entry.getValue();
            ensureDataSourcesProxied(beanName, routingDs);
        }
    }

    /**
     * 校验并确保动态数据源中所有物理连接池均完成 Seata 代理包装
     *
     * @param beanName  动态路由数据源 Bean 名称
     * @param routingDs 动态路由数据源实例
     */
    public void ensureDataSourcesProxied(String beanName, DynamicRoutingDataSource routingDs) {
        if (routingDs == null) {
            return;
        }

        Map<String, DataSource> dataSources = routingDs.getDataSources();
        if (dataSources == null || dataSources.isEmpty()) {
            return;
        }

        boolean isXa = "XA".equalsIgnoreCase(seataProperties.getDynamicDatasource().getMode());
        for (Map.Entry<String, DataSource> dsEntry : dataSources.entrySet()) {
            String dsKey = dsEntry.getKey();
            DataSource ds = dsEntry.getValue();

            if (!isSeataProxied(ds)) {
                log.info("动态数据源 [{}] 下物理数据源 [{}] 未完成 Seata 代理，执行就地防御性包装 (mode={})",
                        beanName, dsKey, isXa ? "XA" : "AT");
                DataSource proxiedDs = wrapDataSource(dsKey, ds, isXa);
                if (proxiedDs != ds) {
                    replaceDataSourceInPlace(routingDs, dsKey, proxiedDs);
                }
            }
        }
    }

    /**
     * 无损就地替换动态路由表与分组表中的数据源引用，规避 {@link DynamicRoutingDataSource#addDataSource}
     * 自动关闭旧引用从而误销毁被 {@code ItemDataSource}/{@code DataSourceProxy} 包装的底层物理连接池
     */
    private void replaceDataSourceInPlace(DynamicRoutingDataSource routingDs, String dsKey, DataSource proxiedDs) {
        routingDs.getDataSources().put(dsKey, proxiedDs);
        int underlineIdx = dsKey.indexOf('_');
        if (underlineIdx > 0) {
            String groupName = dsKey.substring(0, underlineIdx);
            Map<String, GroupDataSource> groupMap = routingDs.getGroupDataSources();
            if (groupMap != null) {
                GroupDataSource groupDataSource = groupMap.get(groupName);
                if (groupDataSource != null) {
                    groupDataSource.addDatasource(dsKey, proxiedDs);
                }
            }
        }
    }

    /**
     * 判断指定数据源是否已被 Seata DataSourceProxy 或 DataSourceProxyXA（含 org.apache.seata 与 io.seata）代理包装
     *
     * @param dataSource 待检测数据源
     * @return true 表示已被代理；false 表示未经代理
     */
    public boolean isSeataProxied(DataSource dataSource) {
        if (dataSource == null) {
            return false;
        }
        if (dataSource instanceof SeataDataSourceProxy) {
            return true;
        }
        if (dataSource instanceof ItemDataSource itemDs) {
            if (Boolean.TRUE.equals(itemDs.getSeata())) {
                return true;
            }
            DataSource innerDs = itemDs.getDataSource();
            return innerDs instanceof SeataDataSourceProxy;
        }
        return false;
    }

    /**
     * 将原始数据源包装为 Seata 代理数据源及 ItemDataSource（保留既有 p6spy 包装链）
     *
     * @param name       数据源标识
     * @param dataSource 原始物理数据源
     * @param isXa       是否使用 XA 模式代理
     * @return 包装后的数据源实例
     */
    public DataSource wrapDataSource(String name, DataSource dataSource, boolean isXa) {
        DataSource realDs = dataSource;
        DataSource targetToWrap = dataSource;
        boolean p6spy = false;
        if (dataSource instanceof ItemDataSource itemDs) {
            realDs = itemDs.getRealDataSource() != null ? itemDs.getRealDataSource() : itemDs;
            p6spy = Boolean.TRUE.equals(itemDs.getP6spy());
            // 若原 ItemDataSource 已启用 p6spy，应复用其 P6DataSource 作为内层目标，遵循 p6spy -> Seata 包装顺序
            targetToWrap = (p6spy && itemDs.getDataSource() != null) ? itemDs.getDataSource() : realDs;
        }

        try {
            DataSource targetProxy;
            if (isXa) {
                targetProxy = new DataSourceProxyXA(targetToWrap);
                return new ItemDataSource(name, realDs, targetProxy, p6spy, true, SeataMode.XA);
            } else {
                targetProxy = new DataSourceProxy(targetToWrap);
                return new ItemDataSource(name, realDs, targetProxy, p6spy, true, SeataMode.AT);
            }
        } catch (Throwable t) {
            String modeName = isXa ? "XA" : "AT";
            if (seataProperties.getDynamicDatasource().isFailOnProxyError()) {
                throw new IllegalStateException(
                        "对物理数据源 [" + name + "] 包装 Seata " + modeName
                                + " 代理失败（已开启 fail-on-proxy-error=true 阻断裸数据源退化）: " + t.getMessage(),
                        t);
            }
            log.warn("对物理数据源 [{}] 包装 Seata {} 代理时发生异常，已按配置 fail-on-proxy-error=false 降级保留原始数据源: {}",
                    name, modeName, t.getMessage());
            return dataSource;
        }
    }
}
