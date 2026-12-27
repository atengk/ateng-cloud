package io.github.atengk.cloud.traffic.autoconfigure;

import io.github.atengk.cloud.traffic.constant.TrafficConstants;
import io.github.atengk.cloud.traffic.properties.AtengTrafficProperties;
import io.github.atengk.cloud.traffic.reactive.TrafficExchangeFilterFunction;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.AutoConfigureAfter;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.web.reactive.function.client.WebClientCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.web.reactive.function.client.ExchangeFilterFunction;
import org.springframework.web.reactive.function.client.WebClient;

/**
 * {@link WebClient} 出站流量三元组透传独立自动装配（同时覆盖 WebFlux 与 Servlet + WebClient 双栈）
 *
 * <p>仅以 {@code @ConditionalOnClass({WebClient.class, ExchangeFilterFunction.class})} 守卫，
 * 解除对 {@code ConditionalOnWebApplication.Type.REACTIVE} 的耦合，使标准 Servlet 微服务通过 {@link WebClient}
 * 发起异步下游调用时亦能自动透传 {@code Traffic Triad}；并将过滤器插入列表首位，确保先于 LoadBalancer 过滤器执行。</p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
@AutoConfiguration
@AutoConfigureAfter(AtengTrafficAutoConfiguration.class)
@ConditionalOnClass({WebClient.class, ExchangeFilterFunction.class})
@ConditionalOnProperty(prefix = TrafficConstants.PROPERTIES_PREFIX, name = "enabled", havingValue = "true", matchIfMissing = true)
@EnableConfigurationProperties(AtengTrafficProperties.class)
public class AtengTrafficWebClientAutoConfiguration {

    /**
     * 注册 WebClient 出站流量三元组透传过滤器 Bean
     *
     * @param properties 流量治理配置属性
     * @return TrafficExchangeFilterFunction
     */
    @Bean
    @ConditionalOnMissingBean
    public TrafficExchangeFilterFunction trafficExchangeFilterFunction(AtengTrafficProperties properties) {
        return new TrafficExchangeFilterFunction(properties);
    }

    /**
     * 注册 WebClient 自动定制器，将流量透传过滤器插入过滤器链首位（严格先于 LoadBalancer 过滤器执行）
     *
     * @param filterFunction 出站透传过滤器
     * @return WebClientCustomizer
     */
    @Bean(name = "trafficWebClientCustomizer")
    @ConditionalOnMissingBean(name = "trafficWebClientCustomizer")
    @ConditionalOnClass(WebClientCustomizer.class)
    public WebClientCustomizer trafficWebClientCustomizer(TrafficExchangeFilterFunction filterFunction) {
        return webClientBuilder -> webClientBuilder.filters(filters -> {
            if (!filters.contains(filterFunction)) {
                filters.add(0, filterFunction);
            }
        });
    }
}
