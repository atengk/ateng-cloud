package io.github.atengk.cloud.traffic.autoconfigure;

import com.alibaba.nacos.api.config.ConfigService;
import io.github.atengk.cloud.nacos.template.NacosTemplate;
import io.github.atengk.cloud.traffic.constant.TrafficConstants;
import io.github.atengk.cloud.traffic.metrics.TrafficMetricsManager;
import io.github.atengk.cloud.traffic.nacos.NacosTrafficRuleListener;
import io.github.atengk.cloud.traffic.properties.AtengTrafficProperties;
import io.github.atengk.cloud.traffic.rule.provider.TrafficRuleProvider;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.AutoConfigureBefore;
import org.springframework.boot.autoconfigure.condition.AllNestedConditions;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Conditional;
import org.springframework.core.env.Environment;

/**
 * Nacos 动态流量分流规则分级监听与受管热更引擎自动装配配置类
 *
 * <p>遵循防御性自动装配契约：
 * <ol>
 *     <li>类级双重开关守卫：仅当 {@code ateng.cloud.traffic.enabled=true} 且 {@code ateng.cloud.traffic.nacos.enabled=true}
 *     并存在 Nacos 依赖时激活，杜绝总开关禁用时残留多余装配与 Nacos 监听；</li>
 *     <li>顺序守卫：在 {@link AtengTrafficAutoConfiguration} 之前装配，确保动态规则引擎优先于本地静态兜底提供者注册；</li>
 *     <li>缺省守卫：对外暴露 Bean 标配 {@code @ConditionalOnMissingBean(TrafficRuleProvider.class)}，支持业务平滑接管。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-29
 */
@AutoConfiguration
@AutoConfigureBefore(AtengTrafficAutoConfiguration.class)
@ConditionalOnClass({NacosTemplate.class, ConfigService.class})
@Conditional(AtengTrafficNacosAutoConfiguration.TrafficNacosEnabledCondition.class)
@EnableConfigurationProperties(AtengTrafficProperties.class)
public class AtengTrafficNacosAutoConfiguration {

    /**
     * 注册 Nacos 受管动态流量分流规则分级监听器 Bean
     *
     * @param nacosTemplateProvider  Nacos 操作门面提供者
     * @param properties             流量治理配置属性
     * @param environment            Spring 运行环境
     * @param metricsManagerProvider 可选监控指标管理器提供者（延迟获取避免循环依赖）
     * @return NacosTrafficRuleListener
     */
    @Bean
    @ConditionalOnMissingBean(TrafficRuleProvider.class)
    public NacosTrafficRuleListener nacosTrafficRuleListener(
            ObjectProvider<NacosTemplate> nacosTemplateProvider,
            AtengTrafficProperties properties,
            Environment environment,
            ObjectProvider<TrafficMetricsManager> metricsManagerProvider) {
        return new NacosTrafficRuleListener(nacosTemplateProvider, properties, environment, metricsManagerProvider);
    }

    /**
     * 双重开关复合条件：同时要求全局 {@code ateng.cloud.traffic.enabled} 与 {@code ateng.cloud.traffic.nacos.enabled} 均为 true
     */
    static final class TrafficNacosEnabledCondition extends AllNestedConditions {

        TrafficNacosEnabledCondition() {
            super(ConfigurationPhase.PARSE_CONFIGURATION);
        }

        @ConditionalOnProperty(prefix = TrafficConstants.PROPERTIES_PREFIX, name = "enabled", havingValue = "true", matchIfMissing = true)
        static class TrafficEnabled {
        }

        @ConditionalOnProperty(prefix = "ateng.cloud.traffic.nacos", name = "enabled", havingValue = "true", matchIfMissing = true)
        static class NacosRulesEnabled {
        }
    }
}
