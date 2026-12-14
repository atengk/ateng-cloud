package io.github.atengk.cloud.gateway.autoconfigure;

import io.github.atengk.cloud.gateway.actuator.GatewayPanoramaEndpoint;
import io.github.atengk.cloud.gateway.properties.AtengGatewayProperties;
import io.github.atengk.cloud.gateway.route.GatewayRouteRefreshListener;
import io.github.atengk.cloud.gateway.route.NacosRouteDefinitionRepository;
import io.github.atengk.cloud.gateway.spi.ReactiveCorsOriginProvider;
import io.github.atengk.cloud.gateway.spi.ReactiveGatewayNonceValidator;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.actuate.endpoint.EndpointId;
import org.springframework.boot.actuate.endpoint.annotation.Endpoint;
import org.springframework.boot.actuate.endpoint.web.PathMapper;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import org.springframework.util.StringUtils;

import java.util.Collections;
import java.util.Map;

/**
 * 网关全景健康与动态路由诊断 Actuator 端点自动装配配置
 *
 * <p>严格收敛于 Spring Boot Actuator 原生端点发现与路径映射体系，完全受控于
 * {@code management.server.port}、{@code management.endpoints.web.exposure.include}
 * 与 {@code ateng.cloud.gateway.endpoint.*} 配置开关，彻底避免业务主端口旁路暴露。</p>
 *
 * @author Ateng
 * @since 2026-11-28
 */
@AutoConfiguration(afterName = {
        "org.springframework.boot.actuate.autoconfigure.endpoint.web.WebEndpointAutoConfiguration",
        "io.github.atengk.cloud.gateway.autoconfigure.AtengGatewayAutoConfiguration"
})
@ConditionalOnClass({GlobalFilter.class, Endpoint.class})
@ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.REACTIVE)
@EnableConfigurationProperties(AtengGatewayProperties.class)
@ConditionalOnProperty(prefix = "ateng.cloud.gateway", name = "enabled", havingValue = "true", matchIfMissing = true)
public class AtengGatewayActuatorAutoConfiguration {

    /**
     * 注册网关全景只读运维诊断端点 ({@code @Endpoint(id = "atengGateway")})
     *
     * @param propertiesProvider           网关配置属性提供者
     * @param nacosRepoProvider            Nacos 动态路由仓库提供者
     * @param routeRefreshListenerProvider 主配置路由刷新监听器提供者
     * @param environment                  Spring 运行环境
     * @param nonceValidatorProvider       响应式 Nonce 防重放校验器提供者
     * @param corsProvidersProvider        响应式动态 CORS 来源解析器提供者
     * @return GatewayPanoramaEndpoint 实例
     */
    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnProperty(prefix = "ateng.cloud.gateway.endpoint", name = "enabled", havingValue = "true", matchIfMissing = true)
    public GatewayPanoramaEndpoint gatewayPanoramaEndpoint(
            ObjectProvider<AtengGatewayProperties> propertiesProvider,
            ObjectProvider<NacosRouteDefinitionRepository> nacosRepoProvider,
            ObjectProvider<GatewayRouteRefreshListener> routeRefreshListenerProvider,
            Environment environment,
            ObjectProvider<ReactiveGatewayNonceValidator> nonceValidatorProvider,
            ObjectProvider<ReactiveCorsOriginProvider> corsProvidersProvider) {
        return new GatewayPanoramaEndpoint(
                propertiesProvider, nacosRepoProvider, routeRefreshListenerProvider,
                environment, nonceValidatorProvider, corsProvidersProvider);
    }

    /**
     * 可选将 {@code @Endpoint(id = "atengGateway")} 经由 Actuator 原生 {@link PathMapper} 映射至 {@code ateng-gateway}
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass({PathMapper.class, EndpointId.class})
    @ConditionalOnProperty(prefix = "ateng.cloud.gateway.endpoint", name = "enabled", havingValue = "true", matchIfMissing = true)
    static class GatewayEndpointPathMapperConfiguration {

        private static final EndpointId GATEWAY_ENDPOINT_ID = EndpointId.of("atengGateway");

        /**
         * 当显式开启 {@code ateng.cloud.gateway.endpoint.hyphenated-path=true} 且未手工覆盖
         * {@code management.endpoints.web.path-mapping} 时，注册短横线 {@link PathMapper}
         *
         * @param environment Spring 运行环境
         * @return 尊重用户覆写的 {@link PathMapper}
         */
        @Bean(name = "atengGatewayEndpointPathMapper")
        @ConditionalOnMissingBean(name = "atengGatewayEndpointPathMapper")
        @ConditionalOnProperty(prefix = "ateng.cloud.gateway.endpoint", name = "hyphenated-path", havingValue = "true", matchIfMissing = false)
        public PathMapper atengGatewayEndpointPathMapper(Environment environment) {
            return endpointId -> {
                if (!GATEWAY_ENDPOINT_ID.equals(endpointId)) {
                    return null;
                }
                if (hasExplicitGatewayPathMapping(environment)) {
                    return null;
                }
                return "ateng-gateway";
            };
        }

        private static boolean hasExplicitGatewayPathMapping(Environment environment) {
            if (environment == null) {
                return false;
            }
            Map<String, String> configuredMappings = Binder.get(environment)
                    .bind("management.endpoints.web.path-mapping", Bindable.mapOf(String.class, String.class))
                    .orElse(Collections.emptyMap());
            for (Map.Entry<String, String> entry : configuredMappings.entrySet()) {
                String rawKey = entry.getKey();
                String mappedPath = entry.getValue();
                if (!StringUtils.hasText(rawKey) || !StringUtils.hasText(mappedPath)) {
                    continue;
                }
                try {
                    if (GATEWAY_ENDPOINT_ID.equals(EndpointId.fromPropertyValue(rawKey))) {
                        return true;
                    }
                } catch (IllegalArgumentException ignored) {
                    // 忽略非标准端点键
                }
            }
            return false;
        }
    }
}
