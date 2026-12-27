package io.github.atengk.cloud.traffic.autoconfigure;

import io.github.atengk.cloud.traffic.constant.TrafficConstants;
import io.github.atengk.cloud.traffic.metrics.TrafficMetricsManager;
import io.github.atengk.cloud.traffic.properties.AtengTrafficProperties;
import io.github.atengk.cloud.traffic.reactive.ReactiveTrafficContextWebFilter;
import io.github.atengk.cloud.traffic.rule.matcher.TrafficRuleMatcher;
import io.github.atengk.cloud.traffic.rule.provider.TrafficRuleProvider;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.AutoConfigureAfter;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;
import org.springframework.web.server.WebFilter;

/**
 * WebFlux 响应式入站流量染色过滤器自动装配配置类
 *
 * <p>严守响应式与 Servlet 入站过滤物理隔离铁律：
 * 仅在 {@code ConditionalOnWebApplication.Type.REACTIVE} 且 Classpath 存在 {@link WebFilter} 时激活
 * {@link ReactiveTrafficContextWebFilter}，与阻塞式 {@code TrafficContextFilter} 完全隔离零碰撞；
 * 当检测到响应式网关 {@code GatewayTrafficTagFilter} 已激活时自动退让。
 * （{@code WebClient} 出站透传已独立收敛至 {@link AtengTrafficWebClientAutoConfiguration} 以同时支持 Servlet + WebClient 双栈。）</p>
 *
 * @author Ateng
 * @since 2026-11-13
 */
@AutoConfiguration
@AutoConfigureAfter(
        value = AtengTrafficAutoConfiguration.class,
        name = "io.github.atengk.cloud.gateway.autoconfigure.AtengGatewayAutoConfiguration"
)
@ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.REACTIVE)
@ConditionalOnClass(WebFilter.class)
@ConditionalOnProperty(prefix = TrafficConstants.PROPERTIES_PREFIX, name = "enabled", havingValue = "true", matchIfMissing = true)
@EnableConfigurationProperties(AtengTrafficProperties.class)
public class AtengTrafficReactiveAutoConfiguration {

    /**
     * 注册 WebFlux 响应式入站流量染色评估与双通道绑定过滤器 Bean
     * （当响应式网关 {@code GatewayTrafficTagFilter} 已激活时自动退让，避免与网关零信任边缘清洗管线冲突）
     *
     * @param properties             流量治理配置属性
     * @param ruleMatcherProvider    规则匹配引擎提供者
     * @param ruleProvider           规则提供者
     * @param metricsManagerProvider 监控指标管理器提供者
     * @param environment            Spring 运行环境
     * @return ReactiveTrafficContextWebFilter
     */
    @Bean
    @ConditionalOnMissingBean(type = {
            "io.github.atengk.cloud.traffic.reactive.ReactiveTrafficContextWebFilter",
            "io.github.atengk.cloud.gateway.filter.GatewayTrafficTagFilter"
    })
    public ReactiveTrafficContextWebFilter reactiveTrafficContextWebFilter(
            AtengTrafficProperties properties,
            ObjectProvider<TrafficRuleMatcher> ruleMatcherProvider,
            ObjectProvider<TrafficRuleProvider> ruleProvider,
            ObjectProvider<TrafficMetricsManager> metricsManagerProvider,
            Environment environment) {
        String serviceName = environment != null ? environment.getProperty("spring.application.name") : null;
        return new ReactiveTrafficContextWebFilter(
                properties,
                ruleMatcherProvider::getIfAvailable,
                ruleProvider::getIfAvailable,
                metricsManagerProvider::getIfAvailable,
                serviceName);
    }
}
