package io.github.atengk.cloud.seata.datasource;

import io.github.atengk.cloud.seata.constant.SeataConstants;
import io.github.atengk.cloud.seata.env.AtengSeataEnvironmentPostProcessor;
import io.github.atengk.cloud.seata.properties.SeataProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.BeansException;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.core.env.Environment;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;

import java.util.LinkedHashSet;
import java.util.Set;

/**
 * 动态路由数据源 Seata 自动代理排除名单强合并后置处理器
 * <p>
 * 解决原生 {@code SeataAutoDataSourceProxyCreator} 仅排除 Spring {@code AbstractRoutingDataSource}
 * 而遗漏 Baomidou {@code DynamicRoutingDataSource} 及其子类 {@code AtengDynamicRoutingDataSource} 导致的双层代理冲突：
 * 即使用户在配置中显式覆盖了 {@code seata.excludes-for-auto-proxying}，本后置处理器仍在
 * {@code SeataDataSourceAutoConfiguration} 构建 {@code SeataAutoDataSourceProxyCreator} 之前，
 * 向原生 {@code org.apache.seata.spring.boot.autoconfigure.properties.SeataProperties} 的排除数组强合并路由数据源类名。
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class SeataAutoProxyExcludePostProcessor implements BeanPostProcessor {

    private static final Logger log = LoggerFactory.getLogger(SeataAutoProxyExcludePostProcessor.class);

    private final SeataProperties seataProperties;

    public SeataAutoProxyExcludePostProcessor(@Nullable SeataProperties seataProperties) {
        this.seataProperties = seataProperties != null ? seataProperties : new SeataProperties();
    }

    /**
     * 基于 {@link Environment} 直接绑定配置，避免 {@link BeanPostProcessor} 注册期提前实例化 {@link SeataProperties} Bean
     *
     * @param environment Spring 运行环境
     */
    public SeataAutoProxyExcludePostProcessor(@Nullable Environment environment) {
        this(environment != null
                ? Binder.get(environment).bind(SeataConstants.PROPERTIES_PREFIX, SeataProperties.class).orElseGet(SeataProperties::new)
                : new SeataProperties());
    }

    @Override
    public Object postProcessAfterInitialization(Object bean, String beanName) throws BeansException {
        if (!seataProperties.isEnabled()
                || !seataProperties.getDynamicDatasource().isEnabled()
                || !seataProperties.getDynamicDatasource().isExcludeRoutingFromSeataAutoProxy()) {
            return bean;
        }
        if (bean instanceof org.apache.seata.spring.boot.autoconfigure.properties.SeataProperties nativeProps) {
            String[] existing = nativeProps.getExcludesForAutoProxying();
            Set<String> merged = new LinkedHashSet<>();
            if (existing != null) {
                for (String item : existing) {
                    if (StringUtils.hasText(item)) {
                        merged.add(item.trim());
                    }
                }
            }
            boolean changed = merged.add(AtengSeataEnvironmentPostProcessor.DYNAMIC_ROUTING_DS_CLASS);
            changed |= merged.add(AtengSeataEnvironmentPostProcessor.ATENG_DYNAMIC_ROUTING_DS_CLASS);
            if (changed) {
                nativeProps.setExcludesForAutoProxying(merged.toArray(new String[0]));
                log.info("已向原生 SeataAutoDataSourceProxyCreator 强合并动态路由数据源排除名单: {}", merged);
            }
        }
        return bean;
    }
}
