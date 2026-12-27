package io.github.atengk.cloud.gateway.route;

import io.github.atengk.cloud.gateway.properties.AtengGatewayDynamicRouteProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.cloud.gateway.filter.FilterDefinition;
import org.springframework.cloud.gateway.handler.predicate.PredicateDefinition;
import org.springframework.cloud.gateway.route.RouteDefinition;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;

import java.net.URI;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * 网关动态路由定义深度语法、安全协议与语义防卫校验器
 *
 * <p>为独立路由文件（JSON）与微服务主配置（{@code spring.cloud.gateway.routes} / {@code default-filters}）提供统一防线：
 * <ol>
 *     <li>检查路由数量不超过上限（默认 1000），路由 ID 非空且全局唯一；</li>
 *     <li>检查目标 URI 非空且协议 Scheme 命中允许白名单（默认 {@code lb/http/https/ws/wss/forward/no}），
 *     对网络协议强制要求主机名非空，阻断 {@code file://}、{@code gopher://}、{@code ldap://} 等 SSRF 协议注入；</li>
 *     <li>检查断言与过滤器名称非空；当容器提供已知工厂名称集合且开启 {@code validateFactoryNames=true} 时校验工厂真实存在，
 *     杜绝拼写错误的过滤器导致 {@code RouteDefinitionRouteLocator} 全量构建崩溃；</li>
 *     <li>审计原生 {@code Retry} 过滤器（默认打印 WARN 提示替换为防雪崩 {@code AtengRetry}，开启 {@code rejectRawRetryFilter=true} 时直接拒收）。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-29
 */
public final class GatewayRouteValidator {

    private static final Logger log = LoggerFactory.getLogger(GatewayRouteValidator.class);

    private static final Set<String> DEFAULT_ALLOWED_SCHEMES = Set.of(
            "lb", "http", "https", "ws", "wss", "forward", "no"
    );

    private static final Set<String> HOST_REQUIRED_SCHEMES = Set.of(
            "lb", "http", "https", "ws", "wss"
    );

    private GatewayRouteValidator() {
    }

    /**
     * 对动态路由列表执行默认深度语法与语义防卫校验
     */
    public static void validateRouteDefinitions(List<RouteDefinition> routeDefinitions) {
        validateRouteDefinitions(routeDefinitions, null, null, null);
    }

    /**
     * 对动态路由列表执行完整语法、安全协议、工厂存在性与原生重试审计校验
     *
     * @param routeDefinitions    待校验路由列表
     * @param properties          动态路由配置属性（可为空，采用安全默认值）
     * @param validPredicateNames 容器已注册的 {@code RoutePredicateFactory} 名称集合（空时跳过工厂存在性检查）
     * @param validFilterNames    容器已注册的 {@code GatewayFilterFactory} 名称集合（空时跳过工厂存在性检查）
     */
    public static void validateRouteDefinitions(@Nullable List<RouteDefinition> routeDefinitions,
                                                @Nullable AtengGatewayDynamicRouteProperties properties,
                                                @Nullable Set<String> validPredicateNames,
                                                @Nullable Set<String> validFilterNames) {
        if (routeDefinitions == null || routeDefinitions.isEmpty()) {
            return;
        }
        int maxCount = (properties != null && properties.getMaxRouteCount() > 0)
                ? properties.getMaxRouteCount() : 1000;
        if (routeDefinitions.size() > maxCount) {
            throw new IllegalArgumentException(
                    "动态路由条数超出最大允许上限: count=" + routeDefinitions.size() + " > maxRouteCount=" + maxCount);
        }

        Set<String> allowedSchemes = resolveAllowedSchemes(properties);
        boolean validateFactories = properties == null || properties.isValidateFactoryNames();
        boolean rejectRawRetry = properties != null && properties.isRejectRawRetryFilter();

        Set<String> routeIds = new HashSet<>();
        for (RouteDefinition route : routeDefinitions) {
            if (route == null) {
                throw new IllegalArgumentException("RouteDefinition 不能为 null");
            }
            if (!StringUtils.hasText(route.getId())) {
                throw new IllegalArgumentException("RouteDefinition ID 不能为空");
            }
            if (!routeIds.add(route.getId())) {
                throw new IllegalArgumentException("存在重复的 RouteDefinition ID: " + route.getId());
            }
            validateUri(route.getId(), route.getUri(), allowedSchemes);

            // 校验断言定义
            if (route.getPredicates() != null) {
                for (PredicateDefinition predicate : route.getPredicates()) {
                    if (predicate == null || !StringUtils.hasText(predicate.getName())) {
                        throw new IllegalArgumentException(
                                "RouteDefinition [" + route.getId() + "] 包含无效 PredicateDefinition (名称不能为空)");
                    }
                    String predName = predicate.getName().trim();
                    if (validateFactories && validPredicateNames != null && !validPredicateNames.isEmpty()
                            && !containsIgnoreCase(validPredicateNames, predName)) {
                        throw new IllegalArgumentException(
                                "RouteDefinition [" + route.getId() + "] 引用了未注册的断言工厂: " + predName);
                    }
                }
            }

            // 校验过滤器定义与原生 Retry 审计
            validateFilters("RouteDefinition [" + route.getId() + "]",
                    route.getFilters(), validateFactories, rejectRawRetry, validFilterNames);
        }
    }

    /**
     * 对全局 {@code default-filters} 列表执行名称非空、工厂存在性与原生 Retry 审计校验
     */
    public static void validateDefaultFilters(@Nullable List<FilterDefinition> defaultFilters,
                                              @Nullable AtengGatewayDynamicRouteProperties properties,
                                              @Nullable Set<String> validFilterNames) {
        if (defaultFilters == null || defaultFilters.isEmpty()) {
            return;
        }
        boolean validateFactories = properties == null || properties.isValidateFactoryNames();
        boolean rejectRawRetry = properties != null && properties.isRejectRawRetryFilter();
        validateFilters("default-filters", defaultFilters, validateFactories, rejectRawRetry, validFilterNames);
    }

    /**
     * 对单条动态路由执行默认深度语法与语义防卫校验
     */
    public static void validateRouteDefinition(RouteDefinition route) {
        validateRouteDefinition(route, null, null, null);
    }

    /**
     * 对单条动态路由执行完整深度校验
     */
    public static void validateRouteDefinition(RouteDefinition route,
                                               @Nullable AtengGatewayDynamicRouteProperties properties,
                                               @Nullable Set<String> validPredicateNames,
                                               @Nullable Set<String> validFilterNames) {
        if (route == null) {
            throw new IllegalArgumentException("RouteDefinition 不能为 null");
        }
        validateRouteDefinitions(Collections.singletonList(route), properties, validPredicateNames, validFilterNames);
    }

    private static void validateUri(String routeId, @Nullable URI uri, Set<String> allowedSchemes) {
        if (uri == null) {
            throw new IllegalArgumentException("RouteDefinition [" + routeId + "] URI 不能为空");
        }
        String scheme = uri.getScheme();
        if (!StringUtils.hasText(scheme)) {
            throw new IllegalArgumentException("RouteDefinition [" + routeId + "] URI 协议头 (scheme) 不能为空: " + uri);
        }
        String normalizedScheme = scheme.trim().toLowerCase(Locale.ROOT);
        if (!allowedSchemes.contains(normalizedScheme)) {
            throw new IllegalArgumentException(
                    "RouteDefinition [" + routeId + "] URI 协议 [" + normalizedScheme + "] 未在允许白名单内");
        }
        if (HOST_REQUIRED_SCHEMES.contains(normalizedScheme)) {
            String host = uri.getHost();
            String authority = uri.getRawAuthority();
            // lb://service_name 中下划线主机名在 Java URI.getHost() 可能返回 null，需兼容检查 rawAuthority
            if (!StringUtils.hasText(host) && !StringUtils.hasText(authority)) {
                throw new IllegalArgumentException(
                        "RouteDefinition [" + routeId + "] 网络协议 URI 缺少有效目标主机或服务名: " + uri);
            }
        }
    }

    private static void validateFilters(String ownerLabel,
                                        @Nullable List<FilterDefinition> filters,
                                        boolean validateFactories,
                                        boolean rejectRawRetry,
                                        @Nullable Set<String> validFilterNames) {
        if (filters == null || filters.isEmpty()) {
            return;
        }
        for (FilterDefinition filter : filters) {
            if (filter == null || !StringUtils.hasText(filter.getName())) {
                throw new IllegalArgumentException(ownerLabel + " 包含无效 FilterDefinition (名称不能为空)");
            }
            String filterName = filter.getName().trim();
            if ("Retry".equalsIgnoreCase(filterName)) {
                if (rejectRawRetry) {
                    throw new IllegalArgumentException(
                            ownerLabel + " 严禁使用原生 Retry 过滤器（存在写请求重放与 5xx 雪崩风险），请替换为 AtengRetry");
                }
                log.warn("[Gateway] {} 使用了原生 Retry 过滤器，存在非幂等写接口重试与 5xx 级联雪崩风险，强烈建议替换为 AtengRetry",
                        ownerLabel);
            }
            if (validateFactories && validFilterNames != null && !validFilterNames.isEmpty()
                    && !containsIgnoreCase(validFilterNames, filterName)) {
                throw new IllegalArgumentException(ownerLabel + " 引用了未注册的过滤器工厂: " + filterName);
            }
        }
    }

    private static Set<String> resolveAllowedSchemes(@Nullable AtengGatewayDynamicRouteProperties properties) {
        if (properties == null || properties.getAllowedUriSchemes() == null || properties.getAllowedUriSchemes().isEmpty()) {
            return DEFAULT_ALLOWED_SCHEMES;
        }
        Set<String> set = new HashSet<>();
        for (String scheme : properties.getAllowedUriSchemes()) {
            if (StringUtils.hasText(scheme)) {
                set.add(scheme.trim().toLowerCase(Locale.ROOT));
            }
        }
        return set.isEmpty() ? DEFAULT_ALLOWED_SCHEMES : set;
    }

    private static boolean containsIgnoreCase(Set<String> validNames, String target) {
        if (validNames.contains(target)) {
            return true;
        }
        for (String name : validNames) {
            if (name != null && name.equalsIgnoreCase(target)) {
                return true;
            }
        }
        return false;
    }
}
