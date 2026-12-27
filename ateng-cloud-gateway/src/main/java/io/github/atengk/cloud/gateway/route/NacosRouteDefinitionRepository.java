package io.github.atengk.cloud.gateway.route;

import com.alibaba.cloud.nacos.NacosConfigManager;
import com.alibaba.nacos.api.config.ConfigService;
import com.alibaba.nacos.api.config.ConfigType;
import com.alibaba.nacos.api.config.listener.AbstractListener;
import com.alibaba.nacos.api.config.listener.Listener;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.atengk.boot.core.util.DigestUtil;
import io.github.atengk.cloud.gateway.metrics.GatewayMetricsManager;
import io.github.atengk.cloud.gateway.properties.AtengGatewayDynamicRouteProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.cloud.gateway.event.RefreshRoutesEvent;
import org.springframework.cloud.gateway.filter.factory.GatewayFilterFactory;
import org.springframework.cloud.gateway.handler.predicate.RoutePredicateFactory;
import org.springframework.cloud.gateway.route.RouteDefinition;
import org.springframework.cloud.gateway.route.RouteDefinitionRepository;
import org.springframework.cloud.gateway.support.NotFoundException;
import org.springframework.context.ApplicationEvent;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.ApplicationEventPublisherAware;
import org.springframework.context.ApplicationListener;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

/**
 * 基于 Nacos 配置中心的动态路由持久化仓库与快照守卫热更新实现
 *
 * <p>核心加固特性：
 * <ol>
 *     <li><b>防空列表误清与大小/条数护栏</b>：当前快照非空时默认拦截空数组 {@code []} 清空全网路由（{@code allowEmptyRoutes=false}），
 *     并在反序列化前拦截超大 JSON（默认 2MB）与启用 {@code FAIL_ON_TRAILING_TOKENS}；</li>
 *     <li><b>先注册监听器、后拉取初值</b>：彻底消除启动竞态窗口，初始化异常如实标记快照不健康；销毁后 {@code destroyed} 守卫拦截迟到回调；</li>
 *     <li><b>断线重连自愈与 SHA-256 指纹去重</b>：无硬依赖反射监听 {@code NacosConnectionEvent} 重连事件异步主动重拉，
 *     并通过内容指纹避免重复发布 {@link RefreshRoutesEvent} 风暴；</li>
 *     <li><b>统一锁与持久化失败回滚</b>：{@code save/delete} 与 {@code publishRoutes} 统一由 {@code publishLock} 串行守护，
 *     反向写入 Nacos 失败时原子回滚内存快照并向下游返回错误，杜绝本地与远端状态分裂。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class NacosRouteDefinitionRepository implements RouteDefinitionRepository,
        InitializingBean, DisposableBean, ApplicationEventPublisherAware, ApplicationListener<ApplicationEvent> {

    private static final Logger log = LoggerFactory.getLogger(NacosRouteDefinitionRepository.class);
    private static final String NACOS_CONNECTION_EVENT_CLASS =
            "io.github.atengk.cloud.nacos.event.NacosConnectionEvent";
    private static final long DEFAULT_MAX_CONTENT_BYTES = 2 * 1024 * 1024L;

    private final ObjectProvider<NacosConfigManager> nacosConfigManagerProvider;
    private final AtengGatewayDynamicRouteProperties properties;
    private final ObjectMapper strictObjectMapper;
    @Nullable
    private final ObjectProvider<RoutePredicateFactory> predicateFactoriesProvider;
    @Nullable
    private final ObjectProvider<GatewayFilterFactory> filterFactoriesProvider;
    @Nullable
    private final GatewayMetricsManager metricsManager;

    private ApplicationEventPublisher applicationEventPublisher;
    private volatile ConfigService configService;
    private volatile Listener nacosListener;

    private final AtomicReference<Map<String, RouteDefinition>> routesSnapshot =
            new AtomicReference<>(Collections.emptyMap());
    private final AtomicReference<String> lastAppliedFingerprint = new AtomicReference<>(null);
    private final AtomicReference<Long> lastRefreshTime = new AtomicReference<>(null);
    private final AtomicBoolean lastRefreshSuccess = new AtomicBoolean(true);
    private final AtomicReference<String> lastRefreshError = new AtomicReference<>(null);
    private final AtomicBoolean destroyed = new AtomicBoolean(false);

    private final ReentrantLock publishLock = new ReentrantLock();

    public NacosRouteDefinitionRepository(
            @Nullable ObjectProvider<NacosConfigManager> nacosConfigManagerProvider,
            AtengGatewayDynamicRouteProperties properties,
            ObjectMapper objectMapper,
            @Nullable ApplicationEventPublisher applicationEventPublisher) {
        this(nacosConfigManagerProvider, properties, objectMapper, applicationEventPublisher, null, null, null);
    }

    public NacosRouteDefinitionRepository(
            @Nullable ObjectProvider<NacosConfigManager> nacosConfigManagerProvider,
            AtengGatewayDynamicRouteProperties properties,
            ObjectMapper objectMapper,
            @Nullable ApplicationEventPublisher applicationEventPublisher,
            @Nullable ObjectProvider<RoutePredicateFactory> predicateFactoriesProvider,
            @Nullable ObjectProvider<GatewayFilterFactory> filterFactoriesProvider,
            @Nullable GatewayMetricsManager metricsManager) {
        this.nacosConfigManagerProvider = nacosConfigManagerProvider;
        this.properties = properties != null ? properties : new AtengGatewayDynamicRouteProperties();
        ObjectMapper baseMapper = objectMapper != null ? objectMapper : new ObjectMapper();
        this.strictObjectMapper = baseMapper.copy()
                .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
        this.applicationEventPublisher = applicationEventPublisher;
        this.predicateFactoriesProvider = predicateFactoriesProvider;
        this.filterFactoriesProvider = filterFactoriesProvider;
        this.metricsManager = metricsManager;
    }

    @Override
    public void setApplicationEventPublisher(ApplicationEventPublisher applicationEventPublisher) {
        this.applicationEventPublisher = applicationEventPublisher;
    }

    @Override
    public Flux<RouteDefinition> getRouteDefinitions() {
        return Flux.fromIterable(routesSnapshot.get().values());
    }

    @Override
    public Mono<Void> save(Mono<RouteDefinition> route) {
        return route.flatMap(r -> {
            if (r == null || !StringUtils.hasText(r.getId())) {
                return Mono.error(new IllegalArgumentException("RouteDefinition 或其 ID 不能为空"));
            }
            return Mono.fromCallable(() -> {
                validateRouteDefinition(r);
                publishLock.lock();
                try {
                    Map<String, RouteDefinition> previous = routesSnapshot.get();
                    Map<String, RouteDefinition> next = new LinkedHashMap<>(previous);
                    next.put(r.getId(), r);
                    validateRouteDefinitions(new ArrayList<>(next.values()));
                    applyAndPersistLocked(previous, next);
                    return Boolean.TRUE;
                } finally {
                    if (publishLock.isHeldByCurrentThread()) {
                        publishLock.unlock();
                    }
                }
            }).subscribeOn(Schedulers.boundedElastic()).then();
        });
    }

    @Override
    public Mono<Void> delete(Mono<String> routeId) {
        return routeId.flatMap(id -> {
            if (!StringUtils.hasText(id)) {
                return Mono.error(new IllegalArgumentException("RouteDefinition ID 不能为空"));
            }
            return Mono.fromCallable(() -> {
                publishLock.lock();
                try {
                    Map<String, RouteDefinition> previous = routesSnapshot.get();
                    if (!previous.containsKey(id)) {
                        throw new NotFoundException("RouteDefinition not found: " + id);
                    }
                    Map<String, RouteDefinition> next = new LinkedHashMap<>(previous);
                    next.remove(id);
                    applyAndPersistLocked(previous, next);
                    return Boolean.TRUE;
                } finally {
                    if (publishLock.isHeldByCurrentThread()) {
                        publishLock.unlock();
                    }
                }
            }).subscribeOn(Schedulers.boundedElastic()).then();
        });
    }

    private void applyAndPersistLocked(Map<String, RouteDefinition> previous, Map<String, RouteDefinition> next)
            throws Exception {
        Map<String, RouteDefinition> immutableNext = Collections.unmodifiableMap(next);
        String json = strictObjectMapper.writeValueAsString(new ArrayList<>(immutableNext.values()));
        ConfigService service = this.configService;
        if (service != null && properties.isEnabled()) {
            boolean published;
            try {
                published = service.publishConfig(
                        properties.getDataId(),
                        properties.getGroup(),
                        json,
                        ConfigType.JSON.getType()
                );
            } catch (Exception ex) {
                log.error("[Gateway] 动态路由反向持久化写入 Nacos 异常，已回滚内存快照: dataId={}, group={}, error={}",
                        properties.getDataId(), properties.getGroup(), ex.getMessage());
                routesSnapshot.set(previous);
                throw ex;
            }
            if (!published) {
                routesSnapshot.set(previous);
                throw new IllegalStateException("动态路由反向持久化至 Nacos 返回 false，已回滚本地快照");
            }
            log.info("[Gateway] 动态路由反向持久化写入 Nacos 成功: dataId={}, group={}, 路由数={}",
                    properties.getDataId(), properties.getGroup(), immutableNext.size());
        }
        routesSnapshot.set(immutableNext);
        lastAppliedFingerprint.set(DigestUtil.sha256Hex(json));
        lastRefreshTime.set(System.currentTimeMillis());
        lastRefreshSuccess.set(true);
        lastRefreshError.set(null);
        recordMetric(true);
        publishRefreshEvent();
    }

    /**
     * 初始化 Nacos 配置监听注册与初始配置拉取（先注册监听后拉取初值，杜绝启动竞态丢失变更）
     */
    @Override
    public void afterPropertiesSet() {
        if (!properties.isEnabled()) {
            log.info("[Gateway] Nacos 动态路由已关闭 (ateng.cloud.gateway.dynamic-route.enabled=false)");
            return;
        }

        NacosConfigManager configManager = nacosConfigManagerProvider != null
                ? nacosConfigManagerProvider.getIfAvailable() : null;
        if (configManager == null) {
            log.info("[Gateway] NacosConfigManager 未注入或 Nacos 配置中心已关闭，跳过 Nacos 动态路由监听器注册");
            return;
        }

        ConfigService service;
        try {
            service = configManager.getConfigService();
        } catch (Exception ex) {
            markInitFailure("获取 Nacos ConfigService 失败: " + ex.getMessage(), ex);
            return;
        }
        if (service == null) {
            log.warn("[Gateway] ConfigService 获取为 null，跳过 Nacos 动态路由监听器注册");
            return;
        }
        this.configService = service;

        // 1. 先注册配置变更监听器，杜绝 getConfig 与 addListener 间隙丢失推送
        try {
            this.nacosListener = new AbstractListener() {
                @Override
                public void receiveConfigInfo(String newConfigInfo) {
                    if (destroyed.get()) {
                        log.debug("[Gateway] 容器已销毁，忽略迟到的 Nacos 动态路由变更推送");
                        return;
                    }
                    log.info("[Gateway] 收到 Nacos 动态路由配置变更通知: dataId={}, group={}",
                            properties.getDataId(), properties.getGroup());
                    publishRoutes(newConfigInfo, true);
                }
            };
            service.addListener(properties.getDataId(), properties.getGroup(), this.nacosListener);
            log.info("[Gateway] Nacos 动态路由监听器注册成功: dataId={}, group={}",
                    properties.getDataId(), properties.getGroup());
        } catch (Exception ex) {
            markInitFailure("注册 Nacos 动态路由监听器失败: " + ex.getMessage(), ex);
            return;
        }

        // 2. 再拉取初始路由配置（独立异常隔离，拉取失败如实标记快照不健康但不破坏已注册监听器）
        try {
            long timeoutMillis = properties.getTimeout() != null ? properties.getTimeout().toMillis() : 5000L;
            String initialConfig = service.getConfig(
                    properties.getDataId(), properties.getGroup(), timeoutMillis);
            if (StringUtils.hasText(initialConfig)) {
                log.info("[Gateway] 读取到 Nacos 动态路由初始配置: dataId={}, group={}",
                        properties.getDataId(), properties.getGroup());
                publishRoutes(initialConfig, false);
            } else {
                log.info("[Gateway] Nacos 动态路由初始配置为空: dataId={}, group={}",
                        properties.getDataId(), properties.getGroup());
            }
        } catch (Exception ex) {
            markInitFailure("拉取 Nacos 动态路由初始配置失败: " + ex.getMessage(), ex);
        }
    }

    private void markInitFailure(String message, Exception ex) {
        log.error("[Gateway] 初始化 Nacos 动态路由异常: dataId={}, group={}, error={}",
                properties.getDataId(), properties.getGroup(), message, ex);
        lastRefreshTime.set(System.currentTimeMillis());
        lastRefreshSuccess.set(false);
        lastRefreshError.set(message);
        recordMetric(false);
    }

    /**
     * 监听 Nacos 重连事件（通过类名反射解耦零硬依赖），断线恢复后异步主动重拉自愈
     */
    @Override
    public void onApplicationEvent(ApplicationEvent event) {
        if (event == null || destroyed.get() || !properties.isEnabled() || this.configService == null) {
            return;
        }
        if (!NACOS_CONNECTION_EVENT_CLASS.equals(event.getClass().getName())) {
            return;
        }
        if (!isNacosReconnectedEvent(event)) {
            return;
        }
        log.info("[Gateway] 检测到 Nacos 连接恢复，异步重拉动态路由配置执行断线自愈: dataId={}, group={}",
                properties.getDataId(), properties.getGroup());
        Mono.fromRunnable(this::pullConfigFromNacos)
                .subscribeOn(Schedulers.boundedElastic())
                .subscribe(null, ex -> log.warn("[Gateway] Nacos 重连自愈重拉路由失败: {}", ex.getMessage()));
    }

    private void pullConfigFromNacos() {
        ConfigService service = this.configService;
        if (service == null || destroyed.get()) {
            return;
        }
        try {
            long timeoutMillis = properties.getTimeout() != null ? properties.getTimeout().toMillis() : 5000L;
            String latest = service.getConfig(properties.getDataId(), properties.getGroup(), timeoutMillis);
            if (StringUtils.hasText(latest)) {
                publishRoutes(latest, true);
            }
        } catch (Exception ex) {
            log.warn("[Gateway] Nacos 重连重拉动态路由异常: dataId={}, group={}, error={}",
                    properties.getDataId(), properties.getGroup(), ex.getMessage());
        }
    }

    private static boolean isNacosReconnectedEvent(ApplicationEvent event) {
        try {
            Method m = event.getClass().getMethod("isConnected");
            Object res = m.invoke(event);
            return Boolean.TRUE.equals(res);
        } catch (Exception ex) {
            return false;
        }
    }

    @Override
    public void destroy() {
        destroyed.set(true);
        ConfigService service = this.configService;
        Listener listener = this.nacosListener;
        if (service != null && listener != null) {
            try {
                service.removeListener(properties.getDataId(), properties.getGroup(), listener);
                log.info("[Gateway] Nacos 动态路由监听器注销成功: dataId={}, group={}",
                        properties.getDataId(), properties.getGroup());
            } catch (Exception ex) {
                log.warn("[Gateway] 注销 Nacos 动态路由监听器异常: {}", ex.getMessage());
            }
        }
    }

    /**
     * 手动/监听触发动态路由原子更新与快照守卫校验
     */
    public boolean updateRoutes(String configInfo) {
        return publishRoutes(configInfo, true);
    }

    /**
     * 执行路由解析、语法校验与原子快照替换
     */
    public boolean publishRoutes(String configInfo, boolean publishEvent) {
        if (destroyed.get()) {
            return false;
        }
        publishLock.lock();
        try {
            if (!StringUtils.hasText(configInfo)) {
                log.warn("[Gateway] 动态路由配置内容为空，触发快照守卫，坚决保留现有快照: dataId={}, group={}",
                        properties.getDataId(), properties.getGroup());
                lastRefreshTime.set(System.currentTimeMillis());
                lastRefreshSuccess.set(false);
                lastRefreshError.set("动态路由配置内容为空");
                recordMetric(false);
                return false;
            }

            // 1. 报文大小护栏（防超大路由文本解析 OOM）
            long maxContentBytes = resolveMaxContentBytes();
            int byteLen = configInfo.getBytes(StandardCharsets.UTF_8).length;
            if (byteLen > maxContentBytes) {
                String err = "动态路由配置内容超出最大允许容量: size=" + byteLen + "B > max=" + maxContentBytes + "B";
                log.error("[Gateway] {}，快照守卫生效: dataId={}, group={}",
                        err, properties.getDataId(), properties.getGroup());
                lastRefreshTime.set(System.currentTimeMillis());
                lastRefreshSuccess.set(false);
                lastRefreshError.set(err);
                recordMetric(false);
                return false;
            }

            // 2. SHA-256 指纹去重（避免相同配置推送或重连重拉引发无意义 RefreshRoutesEvent 风暴）
            String trimmed = configInfo.trim();
            String fingerprint = DigestUtil.sha256Hex(trimmed);
            if (fingerprint.equals(lastAppliedFingerprint.get()) && lastRefreshSuccess.get()) {
                log.debug("[Gateway] Nacos 动态路由内容指纹未变化，跳过重复刷新: dataId={}", properties.getDataId());
                return true;
            }

            try {
                // 3. 严格反序列化
                List<RouteDefinition> newRoutes = parseRouteDefinitions(trimmed);

                // 4. 防空数组误清全网路由守卫（当现有快照非空且未显式允许空路由时坚决阻断）
                if (newRoutes.isEmpty() && !routesSnapshot.get().isEmpty() && !properties.isAllowEmptyRoutes()) {
                    throw new IllegalArgumentException(
                            "检测到空路由列表 []，因 allow-empty-routes=false 触发快照守卫拦截防误清（当前保留 "
                                    + routesSnapshot.get().size() + " 条有效路由）");
                }

                // 5. 深度语法、协议、工厂存在性与原生 Retry 审计校验
                validateRouteDefinitions(newRoutes);

                // 6. 构造不可变快照并原子替换
                Map<String, RouteDefinition> newMap = new LinkedHashMap<>();
                for (RouteDefinition route : newRoutes) {
                    newMap.put(route.getId(), route);
                }
                routesSnapshot.set(Collections.unmodifiableMap(newMap));
                lastAppliedFingerprint.set(fingerprint);
                lastRefreshTime.set(System.currentTimeMillis());
                lastRefreshSuccess.set(true);
                lastRefreshError.set(null);
                recordMetric(true);
                log.info("[Gateway] Nacos 动态路由原子更新成功: dataId={}, group={}, 路由数={}",
                        properties.getDataId(), properties.getGroup(), newMap.size());

                // 7. 发布路由刷新事件
                if (publishEvent) {
                    publishRefreshEvent();
                }
                return true;
            } catch (Exception ex) {
                log.error("[Gateway] Nacos 动态路由反序列化或语义校验失败，快照守卫生效，坚决保留上一份有效快照: dataId={}, group={}, error={}",
                        properties.getDataId(), properties.getGroup(), ex.getMessage(), ex);
                lastRefreshTime.set(System.currentTimeMillis());
                lastRefreshSuccess.set(false);
                lastRefreshError.set(ex.getMessage());
                recordMetric(false);
                return false;
            }
        } finally {
            if (publishLock.isHeldByCurrentThread()) {
                publishLock.unlock();
            }
        }
    }

    /**
     * 将 JSON 文本反序列化为路由定义列表（支持 JSON 数组与单 JSON 对象，启用尾部垃圾令牌严审）
     */
    public List<RouteDefinition> parseRouteDefinitions(String configInfo) throws Exception {
        if (!StringUtils.hasText(configInfo)) {
            return Collections.emptyList();
        }
        String trimmed = configInfo.trim();
        if (trimmed.startsWith("[")) {
            List<RouteDefinition> list = strictObjectMapper.readValue(trimmed, new TypeReference<List<RouteDefinition>>() {});
            return list != null ? list : Collections.emptyList();
        } else if (trimmed.startsWith("{")) {
            RouteDefinition single = strictObjectMapper.readValue(trimmed, RouteDefinition.class);
            return single != null ? Collections.singletonList(single) : Collections.emptyList();
        } else {
            throw new IllegalArgumentException("非法的动态路由 JSON 格式: 必须为 JSON 数组或单 JSON 对象");
        }
    }

    public void validateRouteDefinitions(List<RouteDefinition> routeDefinitions) {
        GatewayRouteValidator.validateRouteDefinitions(
                routeDefinitions, properties, resolveKnownPredicateNames(), resolveKnownFilterNames());
    }

    public void validateRouteDefinition(RouteDefinition route) {
        GatewayRouteValidator.validateRouteDefinition(
                route, properties, resolveKnownPredicateNames(), resolveKnownFilterNames());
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

    private long resolveMaxContentBytes() {
        if (properties.getMaxContentSize() != null && properties.getMaxContentSize().toBytes() > 0) {
            return properties.getMaxContentSize().toBytes();
        }
        return DEFAULT_MAX_CONTENT_BYTES;
    }

    private void recordMetric(boolean success) {
        GatewayMetricsManager manager = metricsManager != null
                ? metricsManager : GatewayMetricsManager.getActiveInstance();
        if (manager != null) {
            manager.recordRouteRefresh("nacos", success);
        }
    }

    public Map<String, RouteDefinition> getRoutesSnapshot() {
        return routesSnapshot.get();
    }

    public int getRouteCount() {
        return routesSnapshot.get().size();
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

    public AtengGatewayDynamicRouteProperties getProperties() {
        return properties;
    }

    private void publishRefreshEvent() {
        if (applicationEventPublisher != null) {
            applicationEventPublisher.publishEvent(new RefreshRoutesEvent(this));
            log.debug("[Gateway] 已发布 RefreshRoutesEvent 路由刷新事件");
        }
    }
}
