package io.github.atengk.cloud.gateway.route;

import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import io.github.atengk.cloud.gateway.metrics.GatewayMetricsManager;
import io.github.atengk.cloud.gateway.properties.AtengGatewayDynamicRouteProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.cloud.context.environment.EnvironmentChangeEvent;
import org.springframework.cloud.gateway.config.GatewayProperties;
import org.springframework.cloud.gateway.event.RefreshRoutesEvent;
import org.springframework.cloud.gateway.filter.FilterDefinition;
import org.springframework.cloud.gateway.filter.factory.GatewayFilterFactory;
import org.springframework.cloud.gateway.handler.predicate.PredicateDefinition;
import org.springframework.cloud.gateway.handler.predicate.RoutePredicateFactory;
import org.springframework.cloud.gateway.route.RouteDefinition;
import org.springframework.context.ApplicationEvent;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.ApplicationEventPublisherAware;
import org.springframework.context.ApplicationListener;
import org.springframework.core.Ordered;
import org.springframework.core.env.Environment;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;

import java.lang.reflect.Method;
import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

/**
 * 微服务主配置文件 ({@code spring.cloud.gateway.routes}) 动态感知与安全热更监听器
 *
 * <p>核心加固特性：
 * <ol>
 *     <li><b>{@link Ordered#LOWEST_PRECEDENCE} 时序保障</b>：确保位于 Spring Cloud {@code ConfigurationPropertiesRebinder}
 *     之后执行，能可靠捕获重绑后的状态并在校验失败时原子回滚；</li>
 *     <li><b>深拷贝不可变基线快照</b>：采集与回滚均执行深拷贝，杜绝外部就地修改对象污染 Last-Known Good Snapshot；</li>
 *     <li><b>精准段边界前缀匹配</b>：避免 {@code spring.cloud.gateway.routes-custom} 等非标准键误触发全量路由重绑；</li>
 *     <li><b>全量防卫</b>：校验 {@code routes} 与 {@code default-filters} 语法/协议/工厂存在性/原生 Retry 审计，并受控拦截意外空路由清空。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-29
 */
public class GatewayRouteRefreshListener implements ApplicationListener<ApplicationEvent>,
        InitializingBean, ApplicationEventPublisherAware, Ordered {

    private static final Logger log = LoggerFactory.getLogger(GatewayRouteRefreshListener.class);
    private static final String SAFE_CONFIG_REFRESH_EVENT_CLASS =
            "io.github.atengk.cloud.nacos.event.SafeConfigRefreshEvent";

    private final GatewayProperties gatewayProperties;
    private final Environment environment;
    private final AtengGatewayDynamicRouteProperties properties;
    @Nullable
    private final ObjectProvider<RoutePredicateFactory> predicateFactoriesProvider;
    @Nullable
    private final ObjectProvider<GatewayFilterFactory> filterFactoriesProvider;
    @Nullable
    private final GatewayMetricsManager metricsManager;
    private ApplicationEventPublisher eventPublisher;

    private final AtomicReference<RouteSnapshot> lastKnownGoodSnapshot = new AtomicReference<>(null);
    private final AtomicReference<Long> lastRefreshTime = new AtomicReference<>(null);
    private final AtomicBoolean lastRefreshSuccess = new AtomicBoolean(true);
    private final AtomicReference<String> lastRefreshError = new AtomicReference<>(null);
    private final ReentrantLock refreshLock = new ReentrantLock();

    public GatewayRouteRefreshListener(
            GatewayProperties gatewayProperties,
            Environment environment,
            @Nullable ApplicationEventPublisher eventPublisher,
            @Nullable AtengGatewayDynamicRouteProperties properties) {
        this(gatewayProperties, environment, eventPublisher, properties, null, null, null);
    }

    public GatewayRouteRefreshListener(
            GatewayProperties gatewayProperties,
            Environment environment,
            @Nullable ApplicationEventPublisher eventPublisher,
            @Nullable AtengGatewayDynamicRouteProperties properties,
            @Nullable ObjectProvider<RoutePredicateFactory> predicateFactoriesProvider,
            @Nullable ObjectProvider<GatewayFilterFactory> filterFactoriesProvider,
            @Nullable GatewayMetricsManager metricsManager) {
        this.gatewayProperties = gatewayProperties;
        this.environment = environment;
        this.eventPublisher = eventPublisher;
        this.properties = properties != null ? properties : new AtengGatewayDynamicRouteProperties();
        this.predicateFactoriesProvider = predicateFactoriesProvider;
        this.filterFactoriesProvider = filterFactoriesProvider;
        this.metricsManager = metricsManager;
    }

    @Override
    public int getOrder() {
        return Ordered.LOWEST_PRECEDENCE;
    }

    @Override
    public void setApplicationEventPublisher(ApplicationEventPublisher eventPublisher) {
        this.eventPublisher = eventPublisher;
    }

    @Override
    public void afterPropertiesSet() {
        refreshLock.lock();
        try {
            if (gatewayProperties != null) {
                List<RouteDefinition> initialRoutes = deepCopyRoutes(gatewayProperties.getRoutes());
                List<FilterDefinition> initialDefaultFilters = deepCopyFilters(gatewayProperties.getDefaultFilters());
                try {
                    Set<String> validFilters = resolveKnownFilterNames();
                    GatewayRouteValidator.validateRouteDefinitions(
                            initialRoutes, properties, resolveKnownPredicateNames(), validFilters);
                    GatewayRouteValidator.validateDefaultFilters(initialDefaultFilters, properties, validFilters);
                    RouteSnapshot snapshot = new RouteSnapshot(initialRoutes, initialDefaultFilters);
                    lastKnownGoodSnapshot.set(snapshot);
                    lastRefreshTime.set(System.currentTimeMillis());
                    lastRefreshSuccess.set(true);
                    lastRefreshError.set(null);
                    log.info("[Gateway] 主配置路由基线快照采集完成，初始路由数: {}, 默认过滤器数: {}",
                            snapshot.routes().size(), snapshot.defaultFilters().size());
                } catch (Exception ex) {
                    log.warn("[Gateway] 主配置初始路由存在语法校验警告，安全保留空基线以防快照污染: {}", ex.getMessage());
                    lastKnownGoodSnapshot.set(RouteSnapshot.EMPTY);
                    lastRefreshTime.set(System.currentTimeMillis());
                    lastRefreshSuccess.set(false);
                    lastRefreshError.set(ex.getMessage());
                }
            }
        } finally {
            if (refreshLock.isHeldByCurrentThread()) {
                refreshLock.unlock();
            }
        }
    }

    @Override
    public void onApplicationEvent(ApplicationEvent event) {
        if (event == null) {
            return;
        }
        if (event instanceof EnvironmentChangeEvent envEvent) {
            refreshRoutesFromEnvironment(envEvent.getKeys());
            return;
        }
        if (SAFE_CONFIG_REFRESH_EVENT_CLASS.equals(event.getClass().getName())) {
            handleSafeConfigRefreshEvent(event);
        }
    }

    @SuppressWarnings("unchecked")
    private void handleSafeConfigRefreshEvent(ApplicationEvent event) {
        try {
            Method method = event.getClass().getMethod("getChangedKeys");
            Object result = method.invoke(event);
            Set<String> keys = result instanceof Set ? (Set<String>) result : null;
            refreshRoutesFromEnvironment(keys);
        } catch (Exception ex) {
            log.debug("[Gateway] 读取 SafeConfigRefreshEvent.getChangedKeys() 异常，尝试全量环境刷新: {}", ex.getMessage());
            refreshRoutesFromEnvironment(null);
        }
    }

    public boolean refreshRoutesFromEnvironment(@Nullable Set<String> changedKeys) {
        refreshLock.lock();
        try {
            if (!properties.isEnabled()) {
                log.debug("[Gateway] 动态路由已关闭 (ateng.cloud.gateway.dynamic-route.enabled=false)，跳过主配置路由热更");
                return false;
            }

            if (changedKeys != null && !changedKeys.isEmpty()) {
                boolean hasRouteKey = false;
                for (String key : changedKeys) {
                    if (isRouteRelatedKey(key)) {
                        hasRouteKey = true;
                        break;
                    }
                }
                if (!hasRouteKey) {
                    return false;
                }
                log.info("[Gateway] 捕获主配置路由属性变更通知，受影响键集: {}", changedKeys);
            } else {
                log.info("[Gateway] 捕获全量环境热更通知，准备刷新主配置路由表");
            }

            if (environment == null) {
                log.warn("[Gateway] Spring Environment 为 null，无法执行路由属性增量热绑");
                return false;
            }

            GatewayProperties candidateProperties = new GatewayProperties();
            try {
                Binder.get(environment).bind("spring.cloud.gateway", Bindable.ofInstance(candidateProperties));
            } catch (Exception ex) {
                log.error("[Gateway] 主配置路由属性重新绑定异常，快照守卫生效，保留现有有效路由: {}", ex.getMessage(), ex);
                lastRefreshTime.set(System.currentTimeMillis());
                lastRefreshSuccess.set(false);
                lastRefreshError.set(ex.getMessage());
                recordMetric(false);
                restoreLastKnownGoodRoutes();
                return false;
            }

            List<RouteDefinition> candidateRoutes = deepCopyRoutes(candidateProperties.getRoutes());
            List<FilterDefinition> candidateDefaultFilters = deepCopyFilters(candidateProperties.getDefaultFilters());

            RouteSnapshot currentSnapshot = lastKnownGoodSnapshot.get();
            try {
                if (candidateRoutes.isEmpty()
                        && currentSnapshot != null && !currentSnapshot.routes().isEmpty()
                        && !properties.isAllowEmptyRoutes()) {
                    throw new IllegalArgumentException(
                            "主配置路由热更结果为空，因 allow-empty-routes=false 触发快照守卫回滚");
                }
                Set<String> validFilters = resolveKnownFilterNames();
                GatewayRouteValidator.validateRouteDefinitions(
                        candidateRoutes, properties, resolveKnownPredicateNames(), validFilters);
                GatewayRouteValidator.validateDefaultFilters(candidateDefaultFilters, properties, validFilters);
            } catch (Exception ex) {
                log.error("[Gateway] 主配置路由深度语法或语义校验失败，快照守卫生效，坚决保留上一份有效快照 [{} 条有效路由]: error={}",
                        getLastKnownGoodRoutes().size(), ex.getMessage(), ex);
                lastRefreshTime.set(System.currentTimeMillis());
                lastRefreshSuccess.set(false);
                lastRefreshError.set(ex.getMessage());
                recordMetric(false);
                restoreLastKnownGoodRoutes();
                return false;
            }

            if (currentSnapshot != null && currentSnapshot.matches(candidateRoutes, candidateDefaultFilters)) {
                log.debug("[Gateway] 主配置路由与默认过滤器内容未发生实质变更 (fingerprint={})，跳过重复刷新", currentSnapshot.fingerprint());
                return true;
            }

            RouteSnapshot newSnapshot = new RouteSnapshot(candidateRoutes, candidateDefaultFilters);
            lastKnownGoodSnapshot.set(newSnapshot);
            lastRefreshTime.set(System.currentTimeMillis());
            lastRefreshSuccess.set(true);
            lastRefreshError.set(null);
            recordMetric(true);
            if (gatewayProperties != null) {
                gatewayProperties.setRoutes(deepCopyRoutes(candidateRoutes));
                gatewayProperties.setDefaultFilters(deepCopyFilters(candidateDefaultFilters));
            }

            publishRefreshRoutesEvent();
            log.info("[Gateway] 主配置动态路由原子热更成功，生效路由数: {}, 默认过滤器数: {}, 已触发网关路由表原子刷新",
                    candidateRoutes.size(), candidateDefaultFilters.size());
            return true;
        } finally {
            if (refreshLock.isHeldByCurrentThread()) {
                refreshLock.unlock();
            }
        }
    }

    private void restoreLastKnownGoodRoutes() {
        if (gatewayProperties != null) {
            RouteSnapshot snapshot = getLastKnownGoodSnapshot();
            gatewayProperties.setRoutes(deepCopyRoutes(snapshot.routes()));
            gatewayProperties.setDefaultFilters(deepCopyFilters(snapshot.defaultFilters()));
            log.warn("[Gateway] 已将受管 GatewayProperties 强制回滚至上一份有效路由快照 [{} 条路由, {} 个默认过滤器]",
                    snapshot.routes().size(), snapshot.defaultFilters().size());
        }
    }

    /**
     * 判断指定属性键是否与 Spring Cloud Gateway 路由或全局默认过滤器相关（段边界安全匹配，防前缀碰撞）
     */
    public static boolean isRouteRelatedKey(@Nullable String key) {
        if (!StringUtils.hasText(key)) {
            return false;
        }
        String lower = key.trim().toLowerCase(Locale.ROOT);
        return matchesPropertyPrefix(lower, GatewayConstants.PREFIX_GATEWAY_ROUTES)
                || matchesPropertyPrefix(lower, GatewayConstants.PREFIX_GATEWAY_DEFAULT_FILTERS)
                || matchesPropertyPrefix(lower, GatewayConstants.PREFIX_GATEWAY_DEFAULT_FILTERS_COMPACT);
    }

    private static boolean matchesPropertyPrefix(String key, String prefix) {
        if (!key.startsWith(prefix)) {
            return false;
        }
        if (key.length() == prefix.length()) {
            return true;
        }
        char boundary = key.charAt(prefix.length());
        return boundary == '.' || boundary == '[';
    }

    private static List<RouteDefinition> deepCopyRoutes(@Nullable List<RouteDefinition> source) {
        if (source == null || source.isEmpty()) {
            return Collections.emptyList();
        }
        List<RouteDefinition> copy = new ArrayList<>(source.size());
        for (RouteDefinition r : source) {
            if (r == null) {
                copy.add(null);
                continue;
            }
            RouteDefinition cloned = new RouteDefinition();
            cloned.setId(r.getId());
            cloned.setUri(r.getUri());
            cloned.setOrder(r.getOrder());
            if (r.getMetadata() != null) {
                cloned.setMetadata(new LinkedHashMap<>(r.getMetadata()));
            }
            if (r.getPredicates() != null) {
                List<PredicateDefinition> preds = new ArrayList<>(r.getPredicates().size());
                for (PredicateDefinition p : r.getPredicates()) {
                    if (p == null) {
                        preds.add(null);
                    } else {
                        PredicateDefinition clonedPred = new PredicateDefinition();
                        clonedPred.setName(p.getName());
                        if (p.getArgs() != null) {
                            clonedPred.setArgs(new LinkedHashMap<>(p.getArgs()));
                        }
                        preds.add(clonedPred);
                    }
                }
                cloned.setPredicates(preds);
            }
            if (r.getFilters() != null) {
                cloned.setFilters(deepCopyFilters(r.getFilters()));
            }
            copy.add(cloned);
        }
        return copy;
    }

    private static List<FilterDefinition> deepCopyFilters(@Nullable List<FilterDefinition> source) {
        if (source == null || source.isEmpty()) {
            return Collections.emptyList();
        }
        List<FilterDefinition> copy = new ArrayList<>(source.size());
        for (FilterDefinition f : source) {
            if (f == null) {
                copy.add(null);
            } else {
                FilterDefinition cloned = new FilterDefinition();
                cloned.setName(f.getName());
                if (f.getArgs() != null) {
                    cloned.setArgs(new LinkedHashMap<>(f.getArgs()));
                }
                copy.add(cloned);
            }
        }
        return copy;
    }

    @Nullable
    private Set<String> resolveKnownPredicateNames() {
        if (predicateFactoriesProvider == null) {
            return null;
        }
        Set<String> names = new HashSet<>();
        for (RoutePredicateFactory<?> factory : predicateFactoriesProvider) {
            if (factory != null && StringUtils.hasText(factory.name())) {
                names.add(factory.name().trim());
            }
        }
        return names.isEmpty() ? null : names;
    }

    @Nullable
    private Set<String> resolveKnownFilterNames() {
        if (filterFactoriesProvider == null) {
            return null;
        }
        Set<String> names = new HashSet<>();
        for (GatewayFilterFactory<?> factory : filterFactoriesProvider) {
            if (factory != null && StringUtils.hasText(factory.name())) {
                names.add(factory.name().trim());
            }
        }
        return names.isEmpty() ? null : names;
    }

    private void recordMetric(boolean success) {
        GatewayMetricsManager manager = metricsManager != null
                ? metricsManager : GatewayMetricsManager.getActiveInstance();
        if (manager != null) {
            manager.recordRouteRefresh("main", success);
        }
    }

    private void publishRefreshRoutesEvent() {
        if (eventPublisher != null) {
            eventPublisher.publishEvent(new RefreshRoutesEvent(this));
            log.debug("[Gateway] 已发布 RefreshRoutesEvent 路由刷新事件");
        }
    }

    public List<RouteDefinition> getLastKnownGoodRoutes() {
        RouteSnapshot snapshot = lastKnownGoodSnapshot.get();
        return snapshot != null ? snapshot.routes() : Collections.emptyList();
    }

    public RouteSnapshot getLastKnownGoodSnapshot() {
        RouteSnapshot snapshot = lastKnownGoodSnapshot.get();
        return snapshot != null ? snapshot : RouteSnapshot.EMPTY;
    }

    public int getRouteCount() {
        RouteSnapshot snapshot = lastKnownGoodSnapshot.get();
        return snapshot != null ? snapshot.routes().size() : 0;
    }

    public int getDefaultFilterCount() {
        RouteSnapshot snapshot = lastKnownGoodSnapshot.get();
        return snapshot != null ? snapshot.defaultFilters().size() : 0;
    }

    public boolean isSnapshotHealthy() {
        return lastRefreshSuccess.get();
    }

    public Long getLastRefreshTime() {
        return lastRefreshTime.get();
    }

    public Boolean getLastRefreshSuccess() {
        return lastRefreshSuccess.get();
    }

    public String getLastRefreshError() {
        return lastRefreshError.get();
    }

    public record RouteSnapshot(
            List<RouteDefinition> routes,
            List<FilterDefinition> defaultFilters,
            int fingerprint
    ) {
        public static final RouteSnapshot EMPTY = new RouteSnapshot(
                Collections.emptyList(),
                Collections.emptyList(),
                Objects.hash(Collections.emptyList(), Collections.emptyList())
        );

        public RouteSnapshot(List<RouteDefinition> routes, List<FilterDefinition> defaultFilters) {
            this(
                    routes != null ? Collections.unmodifiableList(new ArrayList<>(routes)) : Collections.emptyList(),
                    defaultFilters != null ? Collections.unmodifiableList(new ArrayList<>(defaultFilters)) : Collections.emptyList(),
                    Objects.hash(routes != null ? routes : Collections.emptyList(),
                            defaultFilters != null ? defaultFilters : Collections.emptyList())
            );
        }

        public boolean matches(List<RouteDefinition> candidateRoutes, List<FilterDefinition> candidateDefaultFilters) {
            int candidateFingerprint = Objects.hash(
                    candidateRoutes != null ? candidateRoutes : Collections.emptyList(),
                    candidateDefaultFilters != null ? candidateDefaultFilters : Collections.emptyList());
            return this.fingerprint == candidateFingerprint
                    && Objects.equals(this.routes, candidateRoutes)
                    && Objects.equals(this.defaultFilters, candidateDefaultFilters);
        }
    }
}
