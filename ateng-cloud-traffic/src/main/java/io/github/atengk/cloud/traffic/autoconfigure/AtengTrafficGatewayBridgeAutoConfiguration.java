package io.github.atengk.cloud.traffic.autoconfigure;

import io.github.atengk.cloud.gateway.properties.AtengGatewayProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewayTrafficProperties;
import io.github.atengk.cloud.gateway.spi.TrafficTagResolver;
import io.github.atengk.cloud.traffic.constant.TrafficConstants;
import io.github.atengk.cloud.traffic.gateway.TrafficGatewayTagResolverBridge;
import io.github.atengk.cloud.traffic.properties.AtengTrafficProperties;
import io.github.atengk.cloud.traffic.rule.matcher.TrafficRuleMatcher;
import io.github.atengk.cloud.traffic.rule.provider.TrafficRuleProvider;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.AutoConfigureAfter;
import org.springframework.boot.autoconfigure.AutoConfigureBefore;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;

/**
 * 响应式网关动态分流规则无侵入桥接自动装配配置类
 *
 * <p>核心装配顺序不变量：
 * <ul>
 *     <li>在 {@link AtengTrafficAutoConfiguration} 与 {@link AtengTrafficNacosAutoConfiguration} 之后、
 *     {@code AtengGatewayAutoConfiguration} 之前装配；</li>
 *     <li>通过 {@code @ConditionalOnMissingBean(TrafficTagResolver.class)} 优先注册 {@link TrafficGatewayTagResolverBridge}，
 *     使网关 {@code GatewayTrafficTagFilter} 无缝接入 Nacos/本地动态分流规则引擎，同时保留业务方自定义 {@link TrafficTagResolver} 的最高覆盖权。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
@AutoConfiguration
@AutoConfigureAfter({AtengTrafficNacosAutoConfiguration.class, AtengTrafficAutoConfiguration.class})
@AutoConfigureBefore(name = "io.github.atengk.cloud.gateway.autoconfigure.AtengGatewayAutoConfiguration")
@ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.REACTIVE)
@ConditionalOnClass({TrafficTagResolver.class, AtengGatewayProperties.class})
@ConditionalOnProperty(prefix = TrafficConstants.PROPERTIES_PREFIX, name = "enabled", havingValue = "true", matchIfMissing = true)
@EnableConfigurationProperties(AtengTrafficProperties.class)
public class AtengTrafficGatewayBridgeAutoConfiguration {

    /**
     * 注册桥接 {@code ateng-cloud-traffic} 规则引擎的网关 {@link TrafficTagResolver} Bean
     *
     * @param trafficProperties    Traffic 配置属性
     * @param gatewayPropsProvider 网关总配置提供者（可选，缺失时回退至 Environment Binder）
     * @param ruleMatcherProvider  规则决策引擎提供者
     * @param ruleProvider         规则提供者
     * @param environment          Spring 运行环境
     * @return TrafficGatewayTagResolverBridge
     */
    @Bean
    @ConditionalOnProperty(prefix = "ateng.cloud.traffic.gateway-bridge", name = "enabled", havingValue = "true", matchIfMissing = true)
    @ConditionalOnMissingBean(TrafficTagResolver.class)
    public TrafficTagResolver trafficGatewayTagResolverBridge(
            AtengTrafficProperties trafficProperties,
            ObjectProvider<AtengGatewayProperties> gatewayPropsProvider,
            ObjectProvider<TrafficRuleMatcher> ruleMatcherProvider,
            ObjectProvider<TrafficRuleProvider> ruleProvider,
            Environment environment) {
        AtengGatewayProperties gatewayProperties = gatewayPropsProvider.getIfAvailable();
        AtengGatewayTrafficProperties gatewayTrafficProps = gatewayProperties != null
                ? gatewayProperties.getTraffic()
                : (environment != null
                ? Binder.get(environment).bind("ateng.cloud.gateway.traffic", AtengGatewayTrafficProperties.class).orElse(null)
                : null);
        String serviceName = environment != null ? environment.getProperty("spring.application.name") : null;
        return new TrafficGatewayTagResolverBridge(
                trafficProperties,
                gatewayTrafficProps,
                ruleMatcherProvider::getIfAvailable,
                ruleProvider::getIfAvailable,
                serviceName);
    }
}
