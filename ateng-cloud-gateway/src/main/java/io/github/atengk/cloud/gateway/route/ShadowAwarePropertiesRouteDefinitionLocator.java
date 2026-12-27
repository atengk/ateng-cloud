package io.github.atengk.cloud.gateway.route;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.cloud.gateway.config.GatewayProperties;
import org.springframework.cloud.gateway.config.PropertiesRouteDefinitionLocator;
import org.springframework.cloud.gateway.route.RouteDefinition;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;
import reactor.core.publisher.Flux;

import java.util.Map;

/**
 * 支持 Nacos 动态路由按 {@code routeId} 权威遮蔽的静态路由定位器
 *
 * <p>解决 Spring Cloud Gateway 原生 {@code CompositeRouteDefinitionLocator} 直接合并多个
 * {@code RouteDefinitionLocator} 时同名 {@code routeId} 并存产生路由歧义的缺陷：当 Nacos 独立动态路由快照
 * 中存在相同 {@code routeId} 时，本定位器自动屏蔽主配置 YAML 中的同名静态路由，确保运行期严格执行
 * “Nacos 动态路由优先覆盖主配置同名静态路由”双轨仲裁语义；若 Nacos 删除该路由，主配置路由将无缝恢复兜底。</p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class ShadowAwarePropertiesRouteDefinitionLocator extends PropertiesRouteDefinitionLocator {

    @Nullable
    private final ObjectProvider<NacosRouteDefinitionRepository> nacosRepoProvider;

    public ShadowAwarePropertiesRouteDefinitionLocator(
            GatewayProperties properties,
            @Nullable ObjectProvider<NacosRouteDefinitionRepository> nacosRepoProvider) {
        super(properties);
        this.nacosRepoProvider = nacosRepoProvider;
    }

    @Override
    public Flux<RouteDefinition> getRouteDefinitions() {
        NacosRouteDefinitionRepository nacosRepo = nacosRepoProvider != null
                ? nacosRepoProvider.getIfAvailable()
                : null;
        if (nacosRepo == null) {
            return super.getRouteDefinitions();
        }
        Map<String, RouteDefinition> nacosSnapshot = nacosRepo.getRoutesSnapshot();
        if (nacosSnapshot == null || nacosSnapshot.isEmpty()) {
            return super.getRouteDefinitions();
        }
        return super.getRouteDefinitions()
                .filter(route -> route == null
                        || !StringUtils.hasText(route.getId())
                        || !nacosSnapshot.containsKey(route.getId()));
    }
}
