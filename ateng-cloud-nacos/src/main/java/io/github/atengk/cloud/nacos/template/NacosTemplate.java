package io.github.atengk.cloud.nacos.template;

import com.alibaba.cloud.nacos.NacosConfigManager;
import com.alibaba.cloud.nacos.NacosDiscoveryProperties;
import com.alibaba.cloud.nacos.NacosServiceManager;
import com.alibaba.nacos.api.common.Constants;
import com.alibaba.nacos.api.config.ConfigService;
import com.alibaba.nacos.api.config.listener.Listener;
import com.alibaba.nacos.api.exception.NacosException;
import com.alibaba.nacos.api.naming.NamingMaintainService;
import com.alibaba.nacos.api.naming.NamingService;
import com.alibaba.nacos.api.naming.listener.EventListener;
import com.alibaba.nacos.api.naming.listener.NamingEvent;
import com.alibaba.nacos.api.naming.pojo.Instance;
import com.alibaba.nacos.api.naming.pojo.ListView;
import com.alibaba.nacos.api.naming.pojo.Service;
import com.alibaba.nacos.api.naming.pojo.ServiceInfo;
import com.fasterxml.jackson.core.type.TypeReference;
import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.cloud.nacos.code.NacosResultCode;
import io.github.atengk.cloud.nacos.config.NacosConfigParser;
import io.github.atengk.cloud.nacos.constant.ConfigFormat;
import io.github.atengk.cloud.nacos.context.NacosContextBarrier;
import io.github.atengk.cloud.nacos.event.NacosConnectionManager;
import io.github.atengk.cloud.nacos.event.SafeConfigRefreshEvent;
import io.github.atengk.cloud.nacos.event.SafeConfigRefreshFailureEvent;
import io.github.atengk.cloud.nacos.filter.ZoneAffinityInstanceFilter;
import io.github.atengk.cloud.nacos.lifecycle.NacosLifecycleStateMachine;
import io.github.atengk.cloud.nacos.mask.ConfigMasker;
import io.github.atengk.cloud.nacos.metadata.NacosMetadataProvider;
import io.github.atengk.cloud.nacos.metadata.NacosTopologyResolver;
import io.github.atengk.cloud.nacos.metrics.NacosMetricsManager;
import io.github.atengk.cloud.nacos.properties.AtengNacosProperties;
import io.github.atengk.cloud.nacos.refresh.NacosConfigRefreshEngine;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.core.env.Environment;
import org.springframework.lang.Nullable;
import org.springframework.util.Assert;
import org.springframework.util.StringUtils;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.stream.Collectors;

/**
 * Nacos 服务注册与配置中心统一运维抽象门面
 *
 * <p>核心契约与设计规范：
 * 1. <b>对称运维操作</b>：提供对等完备的 {@code markOnline}/{@code markOffline}、
 *    {@code registerInstance}/{@code deregisterInstance}（含批量）、
 *    {@code registerMetadata}/{@code removeMetadata}（含批量、失败回滚与本地快照同步）
 *    以及配置中心 {@code getConfig}/{@code getConfigSnapshot}/{@code publishConfig}/{@code publishConfigCas}/{@code removeConfig} 等对称 API；
 * 2. <b>空安全契约</b>：列表查询无匹配时保底返回空集合（绝不返回 {@code null}），
 *    单实例与单配置查询支持 {@link Optional} 与缺省值重载，彻底杜绝 NPE；
 * 3. <b>机房亲和与加权随机选路</b>：集成 {@link ZoneAffinityInstanceFilter} 与 {@link NacosTopologyResolver}，
 *    {@code selectOneHealthyInstance} 按实例动态权重执行加权随机选路；
 * 4. <b>动态权重响应与过载保护</b>：严格过滤权重 {@code <= 0.0} 节点，探测并透传集群过载保护阈值状态；
 * 5. <b>异常因果转译</b>：100% 拦截底层 {@link NacosException} 并转译为包含原始因果链的 {@link BusinessException}；
 * 6. <b>多格式强类型解析与发布预检</b>：复用受管 {@link NacosConfigParser}，推送配置前执行单次语法与容量安全预检；
 * 7. <b>单订阅串行最新优先编程式订阅</b>：依托 {@link NacosSubscriptionDispatcher} 消除高频乱序与 SDK 线程阻塞，
 *    支持 {@code subscribeConfig}、{@code subscribeConfigOptional}、{@code subscribeInstances}（含 {@code healthyOnly} 与自定义 {@link Executor}），
 *    异常自动联动 {@link SafeConfigRefreshFailureEvent} 与 {@link NacosMetricsManager}，容器关闭确定性释放；
 * 8. <b>离线平滑空转</b>：在 {@code discovery.enabled=false} 或未配置外部 Nacos 环境下安全空转，保障离线单测平滑。</p>
 *
 * @author Ateng
 * @since 2026-10-27
 */
public class NacosTemplate implements DisposableBean {

    private static final Logger log = LoggerFactory.getLogger(NacosTemplate.class);

    private final ObjectProvider<NacosServiceManager> serviceManagerProvider;
    private final ObjectProvider<NacosDiscoveryProperties> discoveryPropertiesProvider;
    private final ObjectProvider<NacosConfigManager> configManagerProvider;
    private final ObjectProvider<NacosConfigRefreshEngine> refreshEngineProvider;
    private final AtengNacosProperties properties;
    private final NacosMetadataProvider metadataProvider;
    private final ObjectProvider<NacosLifecycleStateMachine> stateMachineProvider;
    private final ZoneAffinityInstanceFilter zoneAffinityFilter;
    private final NacosConfigParser configParser;
    @Nullable
    private final ObjectProvider<NacosConnectionManager> connectionManagerProvider;
    @Nullable
    private final ObjectProvider<NacosMetricsManager> metricsManagerProvider;
    @Nullable
    private final ApplicationEventPublisher eventPublisher;
    @Nullable
    private final Environment environment;
    private final Executor defaultSubscriptionExecutor;
    private final Set<AutoCloseable> activeSubscriptions = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean namingConnectionScanned = new AtomicBoolean(false);
    private final AtomicBoolean configConnectionScanned = new AtomicBoolean(false);

    public NacosTemplate(ObjectProvider<NacosServiceManager> serviceManagerProvider,
                         ObjectProvider<NacosDiscoveryProperties> discoveryPropertiesProvider,
                         AtengNacosProperties properties,
                         NacosMetadataProvider metadataProvider,
                         ObjectProvider<NacosLifecycleStateMachine> stateMachineProvider,
                         ZoneAffinityInstanceFilter zoneAffinityFilter) {
        this(serviceManagerProvider, discoveryPropertiesProvider, null, null, properties, metadataProvider,
                stateMachineProvider, zoneAffinityFilter, null, null, null, null, null, null);
    }

    public NacosTemplate(ObjectProvider<NacosServiceManager> serviceManagerProvider,
                         ObjectProvider<NacosDiscoveryProperties> discoveryPropertiesProvider,
                         ObjectProvider<NacosConfigManager> configManagerProvider,
                         AtengNacosProperties properties,
                         NacosMetadataProvider metadataProvider,
                         ObjectProvider<NacosLifecycleStateMachine> stateMachineProvider,
                         ZoneAffinityInstanceFilter zoneAffinityFilter) {
        this(serviceManagerProvider, discoveryPropertiesProvider, configManagerProvider, null, properties, metadataProvider,
                stateMachineProvider, zoneAffinityFilter, null, null, null, null, null, null);
    }

    public NacosTemplate(ObjectProvider<NacosServiceManager> serviceManagerProvider,
                         ObjectProvider<NacosDiscoveryProperties> discoveryPropertiesProvider,
                         ObjectProvider<NacosConfigManager> configManagerProvider,
                         ObjectProvider<NacosConfigRefreshEngine> refreshEngineProvider,
                         AtengNacosProperties properties,
                         NacosMetadataProvider metadataProvider,
                         ObjectProvider<NacosLifecycleStateMachine> stateMachineProvider,
                         ZoneAffinityInstanceFilter zoneAffinityFilter) {
        this(serviceManagerProvider, discoveryPropertiesProvider, configManagerProvider, refreshEngineProvider,
                properties, metadataProvider, stateMachineProvider, zoneAffinityFilter,
                null, null, null, null, null, null);
    }

    public NacosTemplate(ObjectProvider<NacosServiceManager> serviceManagerProvider,
                         ObjectProvider<NacosDiscoveryProperties> discoveryPropertiesProvider,
                         @Nullable ObjectProvider<NacosConfigManager> configManagerProvider,
                         @Nullable ObjectProvider<NacosConfigRefreshEngine> refreshEngineProvider,
                         AtengNacosProperties properties,
                         @Nullable NacosMetadataProvider metadataProvider,
                         @Nullable ObjectProvider<NacosLifecycleStateMachine> stateMachineProvider,
                         @Nullable ZoneAffinityInstanceFilter zoneAffinityFilter,
                         @Nullable NacosConfigParser configParser,
                         @Nullable ObjectProvider<NacosConnectionManager> connectionManagerProvider,
                         @Nullable ObjectProvider<NacosMetricsManager> metricsManagerProvider,
                         @Nullable ApplicationEventPublisher eventPublisher,
                         @Nullable Environment environment,
                         @Nullable Executor defaultSubscriptionExecutor) {
        this.serviceManagerProvider = serviceManagerProvider;
        this.discoveryPropertiesProvider = discoveryPropertiesProvider;
        this.configManagerProvider = configManagerProvider;
        this.refreshEngineProvider = refreshEngineProvider;
        this.properties = properties;
        this.metadataProvider = metadataProvider;
        this.stateMachineProvider = stateMachineProvider;
        this.zoneAffinityFilter = zoneAffinityFilter != null ? zoneAffinityFilter : new ZoneAffinityInstanceFilter();
        this.configParser = configParser != null ? configParser : new NacosConfigParser();
        this.connectionManagerProvider = connectionManagerProvider;
        this.metricsManagerProvider = metricsManagerProvider;
        this.eventPublisher = eventPublisher;
        this.environment = environment;
        this.defaultSubscriptionExecutor = defaultSubscriptionExecutor != null ? defaultSubscriptionExecutor : Runnable::run;
    }

    // ==========================================
    // 1. 服务发现与查询 API (Null-Safe)
    // ==========================================

    /**
     * 查询指定服务的所有已注册实例（含健康与不健康节点）
     *
     * @param serviceName 服务名 (如 order-service)
     * @return 实例列表 (空安全保证，绝不返回 null)
     */
    public List<Instance> getAllInstances(String serviceName) {
        return getAllInstances(serviceName, null, null);
    }

    /**
     * 查询指定分组下服务的所有已注册实例
     *
     * @param serviceName 服务名
     * @param groupName   分组名 (为 null 时使用默认组)
     * @return 实例列表 (空安全保证，绝不返回 null)
     */
    public List<Instance> getAllInstances(String serviceName, String groupName) {
        return getAllInstances(serviceName, groupName, null);
    }

    /**
     * 查询指定集群列表下服务的所有已注册实例（默认分组）
     *
     * @param serviceName 服务名
     * @param clusters    集群列表 (为 null 或空时透明降级为查询全部集群)
     * @return 实例列表 (空安全保证，绝不返回 null)
     */
    public List<Instance> getAllInstances(String serviceName, List<String> clusters) {
        return getAllInstances(serviceName, null, clusters);
    }

    /**
     * 查询指定分组与集群列表下服务的所有已注册实例
     *
     * @param serviceName 服务名
     * @param groupName   分组名 (为 null 时使用默认组)
     * @param clusters    集群列表 (为 null 或空时透明降级为查询全部集群)
     * @return 实例列表 (空安全保证，绝不返回 null)
     */
    public List<Instance> getAllInstances(String serviceName, String groupName, List<String> clusters) {
        if (!isDiscoveryAvailable() || !StringUtils.hasText(serviceName)) {
            return Collections.emptyList();
        }
        List<String> validClusters = normalizeClusters(clusters);
        return executeWithExceptionTranslation("getAllInstances", () -> {
            NamingService namingService = getNamingService();
            if (namingService == null) {
                return Collections.emptyList();
            }
            String resolvedGroup = resolveGroupName(groupName);
            List<Instance> list = validClusters.isEmpty()
                    ? namingService.getAllInstances(serviceName, resolvedGroup)
                    : namingService.getAllInstances(serviceName, resolvedGroup, validClusters);
            return list != null ? list : Collections.emptyList();
        });
    }

    /**
     * 查询指定服务的健康可用实例（已过滤权重 <= 0.0 与禁用节点）
     *
     * @param serviceName 服务名
     * @return 健康可用实例列表 (空安全保证，绝不返回 null)
     */
    public List<Instance> getHealthyInstances(String serviceName) {
        return getHealthyInstances(serviceName, null, null);
    }

    /**
     * 查询指定分组下服务的健康可用实例（已过滤权重 <= 0.0 与禁用节点）
     *
     * @param serviceName 服务名
     * @param groupName   分组名 (为 null 时使用默认组)
     * @return 健康可用实例列表 (空安全保证，绝不返回 null)
     */
    public List<Instance> getHealthyInstances(String serviceName, String groupName) {
        return getHealthyInstances(serviceName, groupName, null);
    }

    /**
     * 查询指定集群列表下服务的健康可用实例（默认分组，已过滤权重 <= 0.0 与禁用节点）
     *
     * @param serviceName 服务名
     * @param clusters    集群列表 (为 null 或空时透明降级为查询全部集群)
     * @return 健康可用实例列表 (空安全保证，绝不返回 null)
     */
    public List<Instance> getHealthyInstances(String serviceName, List<String> clusters) {
        return getHealthyInstances(serviceName, null, clusters);
    }

    /**
     * 查询指定分组与集群列表下服务的健康可用实例（已过滤权重 <= 0.0 与禁用节点）
     *
     * @param serviceName 服务名
     * @param groupName   分组名 (为 null 时使用默认组)
     * @param clusters    集群列表 (为 null 或空时透明降级为查询全部集群)
     * @return 健康可用实例列表 (空安全保证，绝不返回 null)
     */
    public List<Instance> getHealthyInstances(String serviceName, String groupName, List<String> clusters) {
        if (!isDiscoveryAvailable() || !StringUtils.hasText(serviceName)) {
            return Collections.emptyList();
        }
        List<String> validClusters = normalizeClusters(clusters);
        return executeWithExceptionTranslation("getHealthyInstances", () -> {
            NamingService namingService = getNamingService();
            if (namingService == null) {
                return Collections.emptyList();
            }
            String resolvedGroup = resolveGroupName(groupName);
            List<Instance> list = validClusters.isEmpty()
                    ? namingService.selectInstances(serviceName, resolvedGroup, true)
                    : namingService.selectInstances(serviceName, resolvedGroup, validClusters, true);
            return filterHealthyInstances(list);
        });
    }

    /**
     * 查询指定服务的可用实例列表 (语义同 {@link #getHealthyInstances(String)})
     *
     * @param serviceName 服务名
     * @return 实例列表 (空安全保证，绝不返回 null)
     */
    public List<Instance> getInstances(String serviceName) {
        return getHealthyInstances(serviceName);
    }

    /**
     * 查询指定分组下服务的可用实例列表 (语义同 {@link #getHealthyInstances(String, String)})
     *
     * @param serviceName 服务名
     * @param groupName   分组名
     * @return 实例列表 (空安全保证，绝不返回 null)
     */
    public List<Instance> getInstances(String serviceName, String groupName) {
        return getHealthyInstances(serviceName, groupName);
    }

    /**
     * 查询指定集群列表下服务的可用实例列表 (语义同 {@link #getHealthyInstances(String, List)})
     *
     * @param serviceName 服务名
     * @param clusters    集群列表 (为 null 或空时透明降级为查询全部集群)
     * @return 实例列表 (空安全保证，绝不返回 null)
     */
    public List<Instance> getInstances(String serviceName, List<String> clusters) {
        return getHealthyInstances(serviceName, clusters);
    }

    /**
     * 查询指定分组与集群列表下服务的可用实例列表 (语义同 {@link #getHealthyInstances(String, String, List)})
     *
     * @param serviceName 服务名
     * @param groupName   分组名
     * @param clusters    集群列表 (为 null 或空时透明降级为查询全部集群)
     * @return 实例列表 (空安全保证，绝不返回 null)
     */
    public List<Instance> getInstances(String serviceName, String groupName, List<String> clusters) {
        return getHealthyInstances(serviceName, groupName, clusters);
    }

    /**
     * 随机选择单个健康可用实例
     *
     * @param serviceName 服务名
     * @return 单实例 Optional 封装 (绝不返回 null)
     */
    public Optional<Instance> selectOneHealthyInstance(String serviceName) {
        return selectOneHealthyInstance(serviceName, null, null);
    }

    /**
     * 随机选择指定分组下单个健康可用实例
     *
     * @param serviceName 服务名
     * @param groupName   分组名
     * @return 单实例 Optional 封装 (绝不返回 null)
     */
    public Optional<Instance> selectOneHealthyInstance(String serviceName, String groupName) {
        return selectOneHealthyInstance(serviceName, groupName, null);
    }

    /**
     * 随机选择指定集群列表下单个健康可用实例（默认分组）
     *
     * @param serviceName 服务名
     * @param clusters    集群列表 (为 null 或空时透明降级为全部集群)
     * @return 单实例 Optional 封装 (绝不返回 null)
     */
    public Optional<Instance> selectOneHealthyInstance(String serviceName, List<String> clusters) {
        return selectOneHealthyInstance(serviceName, null, clusters);
    }

    /**
     * 按实例权重加权随机选择指定分组与集群列表下单个健康可用实例
     *
     * @param serviceName 服务名
     * @param groupName   分组名
     * @param clusters    集群列表 (为 null 或空时透明降级为全部集群)
     * @return 单实例 Optional 封装 (绝不返回 null)
     */
    public Optional<Instance> selectOneHealthyInstance(String serviceName, String groupName, List<String> clusters) {
        List<Instance> healthy = getHealthyInstances(serviceName, groupName, clusters);
        if (healthy.isEmpty()) {
            return Optional.empty();
        }
        if (healthy.size() == 1) {
            return Optional.of(healthy.get(0));
        }
        return Optional.of(selectWeightedRandom(healthy));
    }

    private static Instance selectWeightedRandom(List<Instance> healthy) {
        double totalWeight = 0.0;
        for (Instance inst : healthy) {
            double w = inst.getWeight();
            if (Double.isFinite(w) && w > 0.0) {
                totalWeight += w;
            }
        }
        if (totalWeight <= 0.0 || !Double.isFinite(totalWeight)) {
            return healthy.get(ThreadLocalRandom.current().nextInt(healthy.size()));
        }
        double randomPoint = ThreadLocalRandom.current().nextDouble(totalWeight);
        double cumulative = 0.0;
        for (Instance inst : healthy) {
            double w = inst.getWeight();
            if (Double.isFinite(w) && w > 0.0) {
                cumulative += w;
                if (randomPoint < cumulative) {
                    return inst;
                }
            }
        }
        return healthy.get(healthy.size() - 1);
    }

    /**
     * 获取当前服务自身在 Nacos 注册的实例信息
     *
     * @return 当前实例 Optional 封装 (未注册或不可用时返回 Optional.empty())
     */
    public Optional<Instance> getMyInstance() {
        if (!isDiscoveryAvailable()) {
            return Optional.empty();
        }
        NacosDiscoveryProperties discoveryProperties = discoveryPropertiesProvider.getIfAvailable();
        if (discoveryProperties == null) {
            return Optional.empty();
        }
        String serviceName = extractPureServiceName(discoveryProperties.getService());
        String groupName = discoveryProperties.getGroup();
        String ip = discoveryProperties.getIp();
        int port = discoveryProperties.getPort();

        List<Instance> all = getAllInstances(serviceName, groupName);
        return all.stream()
                .filter(i -> Objects.equals(i.getIp(), ip) && i.getPort() == port)
                .findFirst();
    }

    /**
     * 基于同机房就近亲和策略获取目标服务健康实例
     *
     * <p>优先返回处于相同 zone 的健康节点；若本机房无可用节点，自动平滑降级使用全集群健康实例。</p>
     *
     * @param serviceName 目标服务名
     * @return 亲和筛选后的实例列表 (空安全保证)
     */
    public List<Instance> getSameZoneInstances(String serviceName) {
        return getSameZoneInstances(serviceName, null, null);
    }

    /**
     * 基于同机房就近亲和策略获取指定分组目标服务健康实例
     *
     * @param serviceName 目标服务名
     * @param groupName   分组名
     * @return 亲和筛选后的实例列表 (空安全保证)
     */
    public List<Instance> getSameZoneInstances(String serviceName, String groupName) {
        return getSameZoneInstances(serviceName, groupName, null);
    }

    /**
     * 基于同机房就近亲和策略获取指定集群列表下的目标服务健康实例（默认分组）
     *
     * @param serviceName 目标服务名
     * @param clusters    集群列表 (为 null 或空时透明降级为全部集群)
     * @return 亲和筛选后的实例列表 (空安全保证)
     */
    public List<Instance> getSameZoneInstances(String serviceName, List<String> clusters) {
        return getSameZoneInstances(serviceName, null, clusters);
    }

    /**
     * 基于同机房就近亲和策略获取指定分组与集群列表下的目标服务健康实例
     *
     * <p>优先筛选目标集群列表内与当前调用端同机房（Zone）的健康节点；
     * 若本机房无可用实例，平滑跨区降级至目标集群列表下的全部健康实例。</p>
     *
     * @param serviceName 目标服务名
     * @param groupName   分组名
     * @param clusters    集群列表 (为 null 或空时透明降级为全部集群)
     * @return 亲和筛选后的实例列表 (空安全保证)
     */
    public List<Instance> getSameZoneInstances(String serviceName, String groupName, List<String> clusters) {
        List<Instance> healthyInstances = getHealthyInstances(serviceName, groupName, clusters);
        if (healthyInstances.isEmpty()) {
            return Collections.emptyList();
        }
        Map<String, String> meta = metadataProvider != null ? metadataProvider.getMetadata() : null;
        String currentZone = NacosTopologyResolver.resolveEffectiveZone(meta, properties, environment);
        return zoneAffinityFilter.filter(healthyInstances, currentZone);
    }

    private List<String> normalizeClusters(List<String> clusters) {
        if (clusters == null || clusters.isEmpty()) {
            return Collections.emptyList();
        }
        List<String> normalized = clusters.stream()
                .filter(StringUtils::hasText)
                .map(String::trim)
                .distinct()
                .collect(Collectors.toList());
        return normalized.isEmpty() ? Collections.emptyList() : normalized;
    }

    private List<Instance> filterHealthyInstances(List<Instance> list) {
        if (list == null || list.isEmpty()) {
            return Collections.emptyList();
        }
        return list.stream()
                .filter(i -> i != null && i.isEnabled() && i.isHealthy() && i.getWeight() > 0.0)
                .collect(Collectors.toList());
    }

    // ==========================================
    // 1.1 服务实例动态编程式订阅 API (Instance Change Subscription)
    // ==========================================

    /**
     * 编程式订阅指定服务的实例拓扑动态变更（默认分组与全集群）
     *
     * <p>特性保证：
     * 1. <b>首帧即时触发</b>：订阅成功后立即执行一次当前健康实例快照查询并回调，消除启动冷态空白；
     * 2. <b>三元上下文隔离</b>：每次回调自动建立 {@code <MDC traceId, UserContextHolder, TenantContextHolder>} 快照屏障，并在 finally 块中确定性恢复或清理；
     * 3. <b>异常物理屏障</b>：业务回调中的任何异常被内部捕获隔离，绝不破坏底层事件分发线程；
     * 4. <b>受管自闭合句柄</b>：返回 {@link AutoCloseable}，调用 {@code close()} 幂等注销监听，且在容器销毁时统一释放；
     * 5. <b>离线平滑保底</b>：在 discovery.enabled=false 环境下安全首帧回调空集合并返回 No-Op 句柄，不抛出 NPE。</p>
     *
     * @param serviceName 服务名 (如 order-service)
     * @param listener    实例拓扑变更回调消费函数 (入参保证为非空只读列表)
     * @return 可自闭合的订阅句柄，调用 {@link AutoCloseable#close()} 即可注销监听
     */
    public AutoCloseable subscribeInstances(String serviceName, Consumer<List<Instance>> listener) {
        return subscribeInstances(serviceName, null, null, listener);
    }

    /**
     * 编程式订阅指定分组下服务的实例拓扑动态变更（全集群）
     *
     * @param serviceName 服务名
     * @param groupName   分组名 (为 null 时使用默认组)
     * @param listener    实例拓扑变更回调消费函数
     * @return 可自闭合的订阅句柄，调用 {@link AutoCloseable#close()} 即可注销监听
     */
    public AutoCloseable subscribeInstances(String serviceName, String groupName, Consumer<List<Instance>> listener) {
        return subscribeInstances(serviceName, groupName, null, listener);
    }

    /**
     * 编程式订阅指定集群列表下服务的实例拓扑动态变更（默认分组）
     *
     * @param serviceName 服务名
     * @param clusters    指定集群列表 (为 null 或空时监听全部集群)
     * @param listener    实例拓扑变更回调消费函数
     * @return 可自闭合的订阅句柄，调用 {@link AutoCloseable#close()} 即可注销监听
     */
    public AutoCloseable subscribeInstances(String serviceName, List<String> clusters, Consumer<List<Instance>> listener) {
        return subscribeInstances(serviceName, null, clusters, listener);
    }

    /**
     * 编程式订阅指定分组与集群列表下服务的健康可路由实例拓扑动态变更（默认 {@code healthyOnly=true}）
     *
     * @param serviceName 服务名
     * @param groupName   分组名 (为 null 时使用默认组)
     * @param clusters    指定集群列表 (为 null 或空时监听全部集群)
     * @param listener    实例拓扑变更回调消费函数
     * @return 可自闭合的订阅句柄，调用 {@link AutoCloseable#close()} 即可注销监听
     */
    public AutoCloseable subscribeInstances(String serviceName, String groupName, List<String> clusters, Consumer<List<Instance>> listener) {
        return subscribeInstances(serviceName, groupName, clusters, true, null, listener);
    }

    /**
     * 编程式订阅指定分组与集群列表下服务的实例拓扑动态变更（支持选择仅健康可路由或全量实例观测）
     *
     * @param serviceName 服务名
     * @param groupName   分组名 (为 null 时使用默认组)
     * @param clusters    指定集群列表 (为 null 或空时监听全部集群)
     * @param healthyOnly true 仅回调健康且权重 &gt; 0 的可路由实例（首帧与增量推送口径 100% 一致）；false 回调全量实例用于运维观测
     * @param listener    实例拓扑变更回调消费函数
     * @return 可自闭合的订阅句柄
     */
    public AutoCloseable subscribeInstances(String serviceName,
                                            @Nullable String groupName,
                                            @Nullable List<String> clusters,
                                            boolean healthyOnly,
                                            Consumer<List<Instance>> listener) {
        return subscribeInstances(serviceName, groupName, clusters, healthyOnly, null, listener);
    }

    /**
     * 编程式订阅指定分组与集群列表下服务的实例拓扑动态变更（支持自定义回调执行器与单订阅串行最新优先调度）
     *
     * @param serviceName 服务名
     * @param groupName   分组名 (为 null 时使用默认组)
     * @param clusters    指定集群列表 (为 null 或空时监听全部集群)
     * @param healthyOnly true 仅回调健康可路由实例；false 回调全量实例
     * @param executor    自定义异步回调执行器（为 null 时使用受管默认执行器）
     * @param listener    实例拓扑变更回调消费函数
     * @return 可自闭合的订阅句柄
     */
    public AutoCloseable subscribeInstances(String serviceName,
                                            @Nullable String groupName,
                                            @Nullable List<String> clusters,
                                            boolean healthyOnly,
                                            @Nullable Executor executor,
                                            Consumer<List<Instance>> listener) {
        Assert.hasText(serviceName, "serviceName must not be blank");
        Assert.notNull(listener, "listener must not be null");

        if (!isDiscoveryAvailable()) {
            log.debug("Nacos discovery is not available. Skipping subscribeInstances for service '{}'", serviceName);
            dispatchInstancesUpdate(Collections.emptyList(), listener, serviceName, groupName, false);
            return () -> {};
        }

        String targetGroup = resolveGroupName(groupName);
        List<String> targetClusters = normalizeClusters(clusters);
        Executor effectiveExecutor = executor != null ? executor : defaultSubscriptionExecutor;
        String subLabel = "instances:" + targetGroup + ":" + serviceName;

        NacosSubscriptionDispatcher<List<Instance>> dispatcher = new NacosSubscriptionDispatcher<>(
                subLabel,
                effectiveExecutor,
                delivery -> dispatchInstancesUpdate(
                        delivery.payload(), listener, serviceName, targetGroup, delivery.isolatedContext()));

        // 1. 先注册底层监听器再拉取首帧快照，消除注册窗口漏事件；同时通过 healthyOnly 保持首帧与增量推送口径 100% 一致
        EventListener nacosListener = event -> {
            if (dispatcher.isClosed()) {
                return;
            }
            if (event instanceof NamingEvent namingEvent) {
                List<Instance> raw = namingEvent.getInstances();
                List<Instance> normalized = normalizeSubscribedInstances(raw, healthyOnly);
                dispatcher.submit(normalized, true);
            }
        };

        executeWithExceptionTranslation("subscribeInstances", () -> {
            NamingService namingService = getNamingService();
            if (namingService != null) {
                if (!targetClusters.isEmpty()) {
                    namingService.subscribe(serviceName, targetGroup, targetClusters, nacosListener);
                } else {
                    namingService.subscribe(serviceName, targetGroup, nacosListener);
                }
            }
            return null;
        });

        // 2. 封装自闭合句柄并登记至活动订阅集合受管（若首帧拉取前关闭句柄则立即阻断）
        ManagedInstanceSubscription subscription =
                new ManagedInstanceSubscription(serviceName, targetGroup, targetClusters, nacosListener, dispatcher);
        activeSubscriptions.add(subscription);

        // 3. 通过 submitInitial 原子派发首帧快照：若期间已有增量推送到达，调度器在锁内直接丢弃迟到首帧，绝不反盖新状态
        if (!dispatcher.isClosed()) {
            deliverInitialInstances(serviceName, targetGroup, targetClusters, healthyOnly, dispatcher);
        }

        return subscription;
    }

    private List<Instance> normalizeSubscribedInstances(@Nullable List<Instance> raw, boolean healthyOnly) {
        if (raw == null || raw.isEmpty()) {
            return Collections.emptyList();
        }
        return healthyOnly ? filterHealthyInstances(raw) : new ArrayList<>(raw);
    }

    private void deliverInitialInstances(String serviceName,
                                         String targetGroup,
                                         List<String> clusters,
                                         boolean healthyOnly,
                                         NacosSubscriptionDispatcher<List<Instance>> dispatcher) {
        try {
            List<Instance> initialList = healthyOnly
                    ? getHealthyInstances(serviceName, targetGroup, clusters)
                    : getAllInstances(serviceName, targetGroup, clusters);
            dispatcher.submitInitial(initialList, false);
        } catch (Exception ex) {
            log.warn("Failed to fetch initial Nacos instances for service '{}', group '{}'", serviceName, targetGroup, ex);
            dispatcher.submitInitial(Collections.emptyList(), false);
        }
    }

    private void dispatchInstancesUpdate(@Nullable List<Instance> instances,
                                         Consumer<List<Instance>> listener,
                                         String serviceName,
                                         @Nullable String group,
                                         boolean isolatedContext) {
        Runnable task = () -> {
            try {
                listener.accept(Collections.unmodifiableList(instances != null ? instances : Collections.emptyList()));
            } catch (Throwable t) {
                log.error("Error processing dynamic Nacos instance subscription for service '{}', group '{}'",
                        serviceName, group, t);
            }
        };
        if (isolatedContext) {
            NacosContextBarrier.runIsolated(task);
        } else {
            NacosContextBarrier.run(task);
        }
    }

    private void unsubscribeInstances(String serviceName, String group, List<String> clusters, EventListener listener) {
        if (!isDiscoveryAvailable()) {
            return;
        }
        executeWithExceptionTranslation("unsubscribeInstances", () -> {
            NamingService namingService = getNamingService();
            if (namingService != null) {
                if (clusters != null && !clusters.isEmpty()) {
                    namingService.unsubscribe(serviceName, group, clusters, listener);
                } else {
                    namingService.unsubscribe(serviceName, group, listener);
                }
            }
            return null;
        });
    }


    /**
     * 分页查询服务端所有已注册的服务名列表
     *
     * @param pageNo   页码 (从 1 起始)
     * @param pageSize 每页条数
     * @return 服务名列表 (空安全保证)
     */
    public List<String> getServices(int pageNo, int pageSize) {
        return getServices(pageNo, pageSize, null);
    }

    /**
     * 分页查询指定分组下所有已注册的服务名列表
     *
     * @param pageNo    页码
     * @param pageSize  每页条数
     * @param groupName 分组名
     * @return 服务名列表 (空安全保证)
     */
    public List<String> getServices(int pageNo, int pageSize, String groupName) {
        Assert.isTrue(pageNo >= 1, "pageNo must be >= 1");
        Assert.isTrue(pageSize >= 1, "pageSize must be >= 1");
        if (!isDiscoveryAvailable()) {
            return Collections.emptyList();
        }
        return executeWithExceptionTranslation("getServices", () -> {
            NamingService namingService = getNamingService();
            if (namingService == null) {
                return Collections.emptyList();
            }
            ListView<String> listView = namingService.getServicesOfServer(pageNo, pageSize, resolveGroupName(groupName));
            if (listView != null && listView.getData() != null) {
                return listView.getData();
            }
            return Collections.emptyList();
        });
    }

    /**
     * 检测指定服务是否触发 Nacos 集群过载保护阈值 (Under Protection Mode)
     *
     * @param serviceName 服务名
     * @return 是否触发保护阈值
     */
    public boolean isUnderProtection(String serviceName) {
        return isUnderProtection(serviceName, null);
    }

    /**
     * 检测指定分组下服务是否触发 Nacos 集群过载保护阈值
     *
     * @param serviceName 服务名
     * @param groupName   分组名
     * @return 是否触发保护阈值
     */
    public boolean isUnderProtection(String serviceName, String groupName) {
        if (!isDiscoveryAvailable() || !StringUtils.hasText(serviceName)) {
            return false;
        }
        return executeWithExceptionTranslation("isUnderProtection", () -> {
            NamingService namingService = getNamingService();
            String group = resolveGroupName(groupName);

            // 1. 从客户端已订阅的缓存 ServiceInfo 检测
            if (namingService != null) {
                List<ServiceInfo> subscribeServices = namingService.getSubscribeServices();
                if (subscribeServices != null) {
                    for (ServiceInfo info : subscribeServices) {
                        if (serviceName.equalsIgnoreCase(info.getName())
                                && group.equalsIgnoreCase(info.getGroupName())) {
                            if (info.isReachProtectionThreshold()) {
                                log.warn("Nacos service '{}:{}' is UNDER PROTECTION (ServiceInfo reached threshold)!",
                                        group, serviceName);
                                return true;
                            }
                        }
                    }
                }
            }

            // 2. 从 NamingMaintainService 获取 ProtectThreshold 阈值进行动态健康比校验
            NamingMaintainService maintainService = getNamingMaintainService();
            if (maintainService != null) {
                try {
                    Service service = maintainService.queryService(serviceName, group);
                    if (service != null && service.getProtectThreshold() > 0.0f) {
                        float threshold = service.getProtectThreshold();
                        List<Instance> allInstances = getAllInstances(serviceName, group);
                        if (!allInstances.isEmpty()) {
                            long healthyCount = allInstances.stream()
                                    .filter(inst -> inst.isHealthy() && inst.isEnabled() && inst.getWeight() > 0.0)
                                    .count();
                            float ratio = (float) healthyCount / allInstances.size();
                            if (ratio <= threshold) {
                                log.warn("Nacos service '{}:{}' is UNDER PROTECTION! Healthy ratio {} <= threshold {}",
                                        group, serviceName, ratio, threshold);
                                return true;
                            }
                        }
                    }
                } catch (Exception ex) {
                    log.debug("Unable to query Nacos service threshold: {}", ex.getMessage());
                }
            }
            return false;
        });
    }

    // ==========================================
    // 2. 对称服务治理与运维 API (Symmetric)
    // ==========================================

    /**
     * 主动向 Nacos 注册服务实例（默认分组，适用于自定义/代理或边缘节点编程式注册）
     *
     * @param serviceName 服务名
     * @param ip          实例 IP
     * @param port        实例端口 (1~65535)
     */
    public void registerInstance(String serviceName, String ip, int port) {
        registerInstance(serviceName, null, ip, port);
    }

    /**
     * 主动向 Nacos 指定分组注册服务实例
     *
     * @param serviceName 服务名
     * @param groupName   分组名（为 null 时使用默认组）
     * @param ip          实例 IP
     * @param port        实例端口 (1~65535)
     */
    public void registerInstance(String serviceName, @Nullable String groupName, String ip, int port) {
        Assert.hasText(serviceName, "serviceName must not be blank");
        Assert.hasText(ip, "ip must not be blank");
        Assert.isTrue(port > 0 && port <= 65535, "port must be in range 1..65535");
        Instance instance = new Instance();
        instance.setIp(ip.trim());
        instance.setPort(port);
        instance.setServiceName(extractPureServiceName(serviceName));
        String cluster = NacosTopologyResolver.resolveCluster(properties, environment);
        instance.setClusterName(StringUtils.hasText(cluster) ? cluster : Constants.DEFAULT_CLUSTER_NAME);
        registerInstance(serviceName, groupName, instance);
    }

    /**
     * 主动向 Nacos 指定分组注册完整配置的服务实例对象
     *
     * @param serviceName 服务名
     * @param groupName   分组名（为 null 时使用默认组）
     * @param instance    完整实例描述对象
     */
    public void registerInstance(String serviceName, @Nullable String groupName, Instance instance) {
        Assert.hasText(serviceName, "serviceName must not be blank");
        Assert.notNull(instance, "instance must not be null");
        Assert.hasText(instance.getIp(), "instance.ip must not be blank");
        Assert.isTrue(instance.getPort() > 0 && instance.getPort() <= 65535, "instance.port must be in range 1..65535");
        if (!isDiscoveryAvailable()) {
            log.warn("Nacos discovery is disabled. Skipping registerInstance for '{}:{}'", instance.getIp(), instance.getPort());
            return;
        }
        String pureServiceName = extractPureServiceName(serviceName);
        String targetGroup = resolveGroupName(groupName);
        executeWithExceptionTranslation("registerInstance", () -> {
            NamingService namingService = getNamingService();
            if (namingService != null) {
                namingService.registerInstance(pureServiceName, targetGroup, instance);
                log.info("Registered Nacos instance {}:{} into '{}:{}'",
                        instance.getIp(), instance.getPort(), targetGroup, pureServiceName);
            }
            return null;
        });
    }

    /**
     * 主动从 Nacos 注销服务实例（默认分组，与 {@link #registerInstance(String, String, int)} 严格对称）
     *
     * @param serviceName 服务名
     * @param ip          实例 IP
     * @param port        实例端口 (1~65535)
     */
    public void deregisterInstance(String serviceName, String ip, int port) {
        deregisterInstance(serviceName, null, ip, port);
    }

    /**
     * 主动从 Nacos 指定分组注销服务实例
     *
     * @param serviceName 服务名
     * @param groupName   分组名（为 null 时使用默认组）
     * @param ip          实例 IP
     * @param port        实例端口 (1~65535)
     */
    public void deregisterInstance(String serviceName, @Nullable String groupName, String ip, int port) {
        Assert.hasText(serviceName, "serviceName must not be blank");
        Assert.hasText(ip, "ip must not be blank");
        Assert.isTrue(port > 0 && port <= 65535, "port must be in range 1..65535");
        Instance instance = new Instance();
        instance.setIp(ip.trim());
        instance.setPort(port);
        String cluster = NacosTopologyResolver.resolveCluster(properties, environment);
        instance.setClusterName(StringUtils.hasText(cluster) ? cluster : Constants.DEFAULT_CLUSTER_NAME);
        deregisterInstance(serviceName, groupName, instance);
    }

    /**
     * 主动从 Nacos 指定分组注销实例对象
     *
     * @param serviceName 服务名
     * @param groupName   分组名（为 null 时使用默认组）
     * @param instance    待注销的实例描述对象
     */
    public void deregisterInstance(String serviceName, @Nullable String groupName, Instance instance) {
        Assert.hasText(serviceName, "serviceName must not be blank");
        Assert.notNull(instance, "instance must not be null");
        Assert.hasText(instance.getIp(), "instance.ip must not be blank");
        Assert.isTrue(instance.getPort() > 0 && instance.getPort() <= 65535, "instance.port must be in range 1..65535");
        if (!isDiscoveryAvailable()) {
            log.warn("Nacos discovery is disabled. Skipping deregisterInstance for '{}:{}'", instance.getIp(), instance.getPort());
            return;
        }
        String pureServiceName = extractPureServiceName(serviceName);
        String targetGroup = resolveGroupName(groupName);
        executeWithExceptionTranslation("deregisterInstance", () -> {
            NamingService namingService = getNamingService();
            if (namingService != null) {
                namingService.deregisterInstance(pureServiceName, targetGroup, instance);
                log.info("Deregistered Nacos instance {}:{} from '{}:{}'",
                        instance.getIp(), instance.getPort(), targetGroup, pureServiceName);
            }
            return null;
        });
    }

    /**
     * 批量向 Nacos 注册同服务下多个实例
     *
     * @param serviceName 服务名
     * @param groupName   分组名（为 null 时使用默认组）
     * @param instances   待注册的实例列表
     */
    public void batchRegisterInstances(String serviceName, @Nullable String groupName, List<Instance> instances) {
        Assert.hasText(serviceName, "serviceName must not be blank");
        if (instances == null || instances.isEmpty()) {
            return;
        }
        if (!isDiscoveryAvailable()) {
            log.warn("Nacos discovery is disabled. Skipping batchRegisterInstances for '{}'", serviceName);
            return;
        }
        String pureServiceName = extractPureServiceName(serviceName);
        String targetGroup = resolveGroupName(groupName);
        executeWithExceptionTranslation("batchRegisterInstances", () -> {
            NamingService namingService = getNamingService();
            if (namingService != null) {
                namingService.batchRegisterInstance(pureServiceName, targetGroup, instances);
                log.info("Batch registered {} Nacos instance(s) into '{}:{}'", instances.size(), targetGroup, pureServiceName);
            }
            return null;
        });
    }

    /**
     * 批量从 Nacos 注销同服务下多个实例（与 {@link #batchRegisterInstances} 严格对称）
     *
     * @param serviceName 服务名
     * @param groupName   分组名（为 null 时使用默认组）
     * @param instances   待注销的实例列表
     */
    public void batchDeregisterInstances(String serviceName, @Nullable String groupName, List<Instance> instances) {
        Assert.hasText(serviceName, "serviceName must not be blank");
        if (instances == null || instances.isEmpty()) {
            return;
        }
        if (!isDiscoveryAvailable()) {
            log.warn("Nacos discovery is disabled. Skipping batchDeregisterInstances for '{}'", serviceName);
            return;
        }
        String pureServiceName = extractPureServiceName(serviceName);
        String targetGroup = resolveGroupName(groupName);
        executeWithExceptionTranslation("batchDeregisterInstances", () -> {
            NamingService namingService = getNamingService();
            if (namingService != null) {
                namingService.batchDeregisterInstance(pureServiceName, targetGroup, instances);
                log.info("Batch deregistered {} Nacos instance(s) from '{}:{}'", instances.size(), targetGroup, pureServiceName);
            }
            return null;
        });
    }

    /**
     * 当前服务主动恢复上线（注册回 Nacos 并切换就绪探针为 UP）
     */
    public void markOnline() {
        NacosLifecycleStateMachine stateMachine = stateMachineProvider.getIfAvailable();
        if (stateMachine != null) {
            stateMachine.markOnline();
        } else {
            log.warn("NacosLifecycleStateMachine is not available. Cannot execute markOnline.");
        }
    }

    /**
     * 当前服务主动优雅下线（注销 Nacos 并触发两阶段流量排空）
     */
    public void markOffline() {
        NacosLifecycleStateMachine stateMachine = stateMachineProvider.getIfAvailable();
        if (stateMachine != null) {
            stateMachine.markOffline();
        } else {
            log.warn("NacosLifecycleStateMachine is not available. Cannot execute markOffline.");
        }
    }

    /**
     * 判断指定 IP 与端口是否对应当前运行微服务实例
     *
     * @param ip   目标实例 IP
     * @param port 目标实例端口
     * @return 是否属于当前节点自身
     */
    public boolean isCurrentInstance(String ip, int port) {
        NacosDiscoveryProperties discoveryProperties = discoveryPropertiesProvider.getIfAvailable();
        if (discoveryProperties == null) {
            return false;
        }
        return Objects.equals(discoveryProperties.getIp(), ip) && discoveryProperties.getPort() == port;
    }

    /**
     * 清洗服务名，剔除可能附带的分组前缀（如 DEFAULT_GROUP@@sample-service -> sample-service）
     *
     * @param serviceName 原始服务名
     * @return 纯净的服务名
     */
    public static String extractPureServiceName(String serviceName) {
        if (!StringUtils.hasText(serviceName)) {
            return serviceName;
        }
        int index = serviceName.indexOf(Constants.SERVICE_INFO_SPLITER);
        if (index >= 0) {
            return serviceName.substring(index + Constants.SERVICE_INFO_SPLITER.length());
        }
        return serviceName;
    }

    /**
     * 动态设置指定服务实例的启用/禁用状态
     *
     * @param serviceName 服务名
     * @param ip          实例 IP
     * @param port        实例端口
     * @param enabled     是否启用
     */
    public void setInstanceEnabled(String serviceName, String ip, int port, boolean enabled) {
        setInstanceEnabled(serviceName, null, ip, port, enabled);
    }

    /**
     * 动态设置指定分组下服务实例的启用/禁用状态
     *
     * @param serviceName 服务名
     * @param groupName   分组名
     * @param ip          实例 IP
     * @param port        实例端口
     * @param enabled     是否启用
     */
    public void setInstanceEnabled(String serviceName, String groupName, String ip, int port, boolean enabled) {
        if (!isDiscoveryAvailable()) {
            log.warn("Nacos discovery is disabled. Skipping setInstanceEnabled for {}:{}", ip, port);
            return;
        }
        executeWithExceptionTranslation("setInstanceEnabled", () -> {
            String pureServiceName = extractPureServiceName(serviceName);
            String group = resolveGroupName(groupName);
            Instance instance = findOrCreateInstance(pureServiceName, group, ip, port);
            instance.setServiceName(pureServiceName);
            instance.setEnabled(enabled);

            // 若目标为当前节点自身：使用 NamingService gRPC 链路做原子增量覆盖（原生兼容 Nacos 1.x/2.x/3.x）
            if (isCurrentInstance(ip, port)) {
                NamingService namingService = getNamingService();
                if (namingService != null) {
                    namingService.registerInstance(pureServiceName, group, instance);
                    log.info("Successfully updated current Nacos instance enabled state to '{}' via gRPC in '{}:{}'",
                            enabled, group, pureServiceName);
                    return null;
                }
            }

            // 跨实例外部运维：使用 NamingMaintainService
            NamingMaintainService maintainService = getNamingMaintainService();
            if (maintainService == null) {
                throw new BusinessException(NacosResultCode.NACOS_CLIENT_ERROR, "NamingMaintainService unavailable");
            }
            maintainService.updateInstance(pureServiceName, group, instance);
            log.info("Successfully set Nacos instance {}:{} enabled state to '{}' for service '{}:{}'",
                    ip, port, enabled, group, pureServiceName);
            return null;
        });
    }

    /**
     * 动态调整指定服务实例权重
     *
     * @param serviceName 服务名
     * @param ip          实例 IP
     * @param port        实例端口
     * @param weight      权重值 (0.0 表示流量隔离)
     */
    public void updateInstanceWeight(String serviceName, String ip, int port, double weight) {
        updateInstanceWeight(serviceName, null, ip, port, weight);
    }

    /**
     * 动态调整指定分组下服务实例权重
     *
     * @param serviceName 服务名
     * @param groupName   分组名
     * @param ip          实例 IP
     * @param port        实例端口
     * @param weight      权重值 (0.0 表示流量隔离)
     */
    public void updateInstanceWeight(String serviceName, String groupName, String ip, int port, double weight) {
        if (!Double.isFinite(weight) || weight < 0.0) {
            throw new IllegalArgumentException("Instance weight must be finite and >= 0.0, actual: " + weight);
        }
        if (!isDiscoveryAvailable()) {
            log.warn("Nacos discovery is disabled. Skipping updateInstanceWeight for {}:{}", ip, port);
            return;
        }
        executeWithExceptionTranslation("updateInstanceWeight", () -> {
            String pureServiceName = extractPureServiceName(serviceName);
            String group = resolveGroupName(groupName);
            Instance instance = findOrCreateInstance(pureServiceName, group, ip, port);
            instance.setServiceName(pureServiceName);
            instance.setWeight(weight);

            // 若目标为当前节点自身：使用 NamingService gRPC 链路无损覆盖
            if (isCurrentInstance(ip, port)) {
                NamingService namingService = getNamingService();
                if (namingService != null) {
                    namingService.registerInstance(pureServiceName, group, instance);
                    if (weight <= 0.0) {
                        log.warn("Current Nacos instance weight set to {} (traffic isolated) via gRPC in '{}:{}'",
                                weight, group, pureServiceName);
                    } else {
                        log.info("Successfully updated current Nacos instance weight to {} via gRPC in '{}:{}'",
                                weight, group, pureServiceName);
                    }
                    return null;
                }
            }

            // 跨实例外部运维：使用 NamingMaintainService
            NamingMaintainService maintainService = getNamingMaintainService();
            if (maintainService == null) {
                throw new BusinessException(NacosResultCode.NACOS_CLIENT_ERROR, "NamingMaintainService unavailable");
            }
            maintainService.updateInstance(pureServiceName, group, instance);
            if (weight <= 0.0) {
                log.warn("Nacos instance {}:{} weight set to {} (traffic completely isolated) in '{}:{}'",
                        ip, port, weight, group, pureServiceName);
            } else {
                log.info("Successfully updated Nacos instance {}:{} weight to {} in '{}:{}'",
                        ip, port, weight, group, pureServiceName);
            }
            return null;
        });
    }

    /**
     * 动态注册或更新当前服务实例的单条元数据（含值非空校验、日志脱敏、远端失败回滚与本地 provider 同步）
     *
     * @param key   元数据键
     * @param value 元数据值（不可为 null）
     */
    public void registerMetadata(String key, String value) {
        if (!StringUtils.hasText(key)) {
            return;
        }
        Assert.notNull(value, "metadata value must not be null");
        if (!isDiscoveryAvailable()) {
            return;
        }
        registerMetadata(Collections.singletonMap(key.trim(), value));
    }

    /**
     * 动态批量注册或更新当前服务实例的元数据（单次 gRPC 原子推送；若远端推送失败自动回滚本地内存属性）
     *
     * @param entries 元数据键值对字典（非空值）
     */
    public void registerMetadata(Map<String, String> entries) {
        if (entries == null || entries.isEmpty()) {
            return;
        }
        Map<String, String> sanitized = new LinkedHashMap<>();
        for (Map.Entry<String, String> entry : entries.entrySet()) {
            if (StringUtils.hasText(entry.getKey())) {
                Assert.notNull(entry.getValue(), "metadata value for key '" + entry.getKey() + "' must not be null");
                sanitized.put(entry.getKey().trim(), entry.getValue());
            }
        }
        if (sanitized.isEmpty() || !isDiscoveryAvailable()) {
            return;
        }

        NacosDiscoveryProperties discoveryProperties = discoveryPropertiesProvider.getIfAvailable();
        Map<String, String> previousValues = new LinkedHashMap<>();
        if (discoveryProperties != null) {
            if (discoveryProperties.getMetadata() == null) {
                discoveryProperties.setMetadata(new LinkedHashMap<>());
            }
            for (Map.Entry<String, String> entry : sanitized.entrySet()) {
                previousValues.put(entry.getKey(), discoveryProperties.getMetadata().put(entry.getKey(), entry.getValue()));
            }
        }

        try {
            pushSelfInstanceMetadataBatch(sanitized, Collections.emptyList());
            if (metadataProvider != null) {
                metadataProvider.updateMetadata(sanitized);
            }
        } catch (RuntimeException ex) {
            // 远端 gRPC 推送失败：严格回滚本地 discoveryProperties 元数据，杜绝本地与 Nacos 注册表分裂
            if (discoveryProperties != null && discoveryProperties.getMetadata() != null) {
                for (Map.Entry<String, String> prev : previousValues.entrySet()) {
                    if (prev.getValue() == null) {
                        discoveryProperties.getMetadata().remove(prev.getKey());
                    } else {
                        discoveryProperties.getMetadata().put(prev.getKey(), prev.getValue());
                    }
                }
            }
            throw ex;
        }
    }

    /**
     * 动态移除当前服务实例指定的单条元数据（含远端失败回滚与本地 provider 同步）
     *
     * @param key 元数据键
     */
    public void removeMetadata(String key) {
        if (!StringUtils.hasText(key) || !isDiscoveryAvailable()) {
            return;
        }
        removeMetadata(Collections.singletonList(key.trim()));
    }

    /**
     * 动态批量移除当前服务实例指定的元数据（单次 gRPC 原子推送；若远端推送失败自动回滚本地内存属性）
     *
     * @param keys 待移除的元数据键集合
     */
    public void removeMetadata(Collection<String> keys) {
        if (keys == null || keys.isEmpty()) {
            return;
        }
        List<String> validKeys = keys.stream()
                .filter(StringUtils::hasText)
                .map(String::trim)
                .distinct()
                .collect(Collectors.toList());
        if (validKeys.isEmpty() || !isDiscoveryAvailable()) {
            return;
        }

        NacosDiscoveryProperties discoveryProperties = discoveryPropertiesProvider.getIfAvailable();
        Map<String, String> removedValues = new LinkedHashMap<>();
        if (discoveryProperties != null && discoveryProperties.getMetadata() != null) {
            for (String key : validKeys) {
                if (discoveryProperties.getMetadata().containsKey(key)) {
                    removedValues.put(key, discoveryProperties.getMetadata().remove(key));
                }
            }
        }

        try {
            pushSelfInstanceMetadataBatch(Collections.emptyMap(), validKeys);
            if (metadataProvider != null) {
                metadataProvider.removeMetadata(validKeys);
            }
        } catch (RuntimeException ex) {
            // 远端 gRPC 推送失败：严格回滚已移除的本地元数据
            if (discoveryProperties != null && discoveryProperties.getMetadata() != null) {
                discoveryProperties.getMetadata().putAll(removedValues);
            }
            throw ex;
        }
    }

    private void pushSelfInstanceMetadataBatch(Map<String, String> additions, Collection<String> removals) {
        NacosDiscoveryProperties discoveryProperties = discoveryPropertiesProvider.getIfAvailable();
        String serviceName = discoveryProperties != null ? extractPureServiceName(discoveryProperties.getService()) : null;
        String group = resolveGroupName(discoveryProperties != null ? discoveryProperties.getGroup() : null);
        String ip = discoveryProperties != null ? discoveryProperties.getIp() : null;
        int port = discoveryProperties != null ? discoveryProperties.getPort() : 0;

        if (StringUtils.hasText(serviceName) && StringUtils.hasText(ip) && port > 0) {
            boolean isAddition = !additions.isEmpty();
            executeWithExceptionTranslation(isAddition ? "registerMetadata" : "removeMetadata", () -> {
                NamingService namingService = getNamingService();
                if (namingService != null) {
                    Instance instance = findOrCreateInstance(serviceName, group, ip, port);
                    instance.setServiceName(serviceName);
                    if (!additions.isEmpty()) {
                        instance.getMetadata().putAll(additions);
                    }
                    if (!removals.isEmpty()) {
                        for (String key : removals) {
                            instance.getMetadata().remove(key);
                        }
                    }
                    namingService.registerInstance(serviceName, group, instance);
                    if (!additions.isEmpty()) {
                        log.info("Successfully registered metadata {} for current Nacos instance via gRPC",
                                ConfigMasker.maskMap(additions));
                    }
                    if (!removals.isEmpty()) {
                        log.info("Successfully removed metadata keys {} for current Nacos instance via gRPC", removals);
                    }
                } else {
                    log.debug("NamingService unavailable in current context. Updated local metadata provider only.");
                }
                return null;
            });
        }
    }

    /**
     * 批量更新指定实例的元数据
     *
     * @param serviceName 服务名
     * @param ip          实例 IP
     * @param port        实例端口
     * @param metadata    待更新的元数据映射表
     */
    public void updateInstanceMetadata(String serviceName, String ip, int port, Map<String, String> metadata) {
        updateInstanceMetadata(serviceName, null, ip, port, metadata);
    }

    /**
     * 批量更新指定分组下服务实例的元数据
     *
     * @param serviceName 服务名
     * @param groupName   分组名
     * @param ip          实例 IP
     * @param port        实例端口
     * @param metadata    待更新的元数据映射表
     */
    public void updateInstanceMetadata(String serviceName, String groupName, String ip, int port, Map<String, String> metadata) {
        if (!isDiscoveryAvailable()) {
            log.warn("Nacos discovery is disabled. Skipping updateInstanceMetadata for {}:{}", ip, port);
            return;
        }
        executeWithExceptionTranslation("updateInstanceMetadata", () -> {
            String pureServiceName = extractPureServiceName(serviceName);
            String group = resolveGroupName(groupName);
            Instance instance = findOrCreateInstance(pureServiceName, group, ip, port);
            instance.setServiceName(pureServiceName);
            if (metadata != null) {
                instance.getMetadata().putAll(metadata);
            }

            if (isCurrentInstance(ip, port)) {
                NamingService namingService = getNamingService();
                if (namingService != null) {
                    namingService.registerInstance(pureServiceName, group, instance);
                    log.info("Successfully updated current Nacos instance metadata via gRPC in '{}:{}'", group, pureServiceName);
                    return null;
                }
            }

            NamingMaintainService maintainService = getNamingMaintainService();
            if (maintainService == null) {
                throw new BusinessException(NacosResultCode.NACOS_CLIENT_ERROR, "NamingMaintainService unavailable");
            }
            maintainService.updateInstance(pureServiceName, group, instance);
            log.info("Successfully updated metadata for Nacos instance {}:{} in service '{}:{}'",
                    ip, port, group, pureServiceName);
            return null;
        });
    }

    // ==========================================
    // 3. 动态配置中心运维与管理 API (Symmetric & Null-Safe)
    // ==========================================

    /**
     * 判断 Nacos 配置中心是否就绪可用
     *
     * @return 若配置中心功能开启且 ConfigService 可用则返回 true
     */
    public boolean isConfigAvailable() {
        if (properties == null || !properties.isEnabled()
                || properties.getConfig() == null || !properties.getConfig().isEnabled()) {
            return false;
        }
        return getConfigService() != null;
    }

    /**
     * 获取 Nacos ConfigService 实例
     *
     * @return ConfigService 实例，不可用时返回 null
     */
    public ConfigService getConfigService() {
        if (configManagerProvider == null) {
            return null;
        }
        NacosConfigManager configManager = configManagerProvider.getIfAvailable();
        if (configManager == null) {
            return null;
        }
        try {
            ConfigService service = configManager.getConfigService();
            if (service != null) {
                triggerLazyConnectionScan(configConnectionScanned);
            }
            return service;
        } catch (Exception ex) {
            log.debug("Failed to acquire Nacos ConfigService: {}", ex.getMessage());
            return null;
        }
    }

    /**
     * 探测 Nacos 配置中心服务端当前连接状态
     *
     * @return 连接状态（如 UP, DISCONNECTED, UNAVAILABLE 等）
     */
    public String getConfigServerStatus() {
        ConfigService configService = getConfigService();
        if (configService == null) {
            return "UNAVAILABLE";
        }
        try {
            String status = configService.getServerStatus();
            return StringUtils.hasText(status) ? status : "UNKNOWN";
        } catch (Exception ex) {
            return "DISCONNECTED";
        }
    }

    /**
     * 探测 Nacos 注册发现服务端当前连接状态
     *
     * @return 连接状态（如 UP, DISCONNECTED, UNAVAILABLE 等）
     */
    public String getNamingServerStatus() {
        NamingService namingService = getNamingService();
        if (namingService == null) {
            return "UNAVAILABLE";
        }
        try {
            String status = namingService.getServerStatus();
            return StringUtils.hasText(status) ? status : "UNKNOWN";
        } catch (Exception ex) {
            return "DISCONNECTED";
        }
    }

    /**
     * 解析配置分组名（未显式指定时依序兜底至配置中心属性与 DEFAULT_GROUP）
     *
     * @param groupName 传入的分组名
     * @return 最终生效的分组名
     */
    public String resolveConfigGroup(String groupName) {
        if (StringUtils.hasText(groupName)) {
            return groupName;
        }
        if (properties != null && properties.getConfig() != null && StringUtils.hasText(properties.getConfig().getDefaultGroup())) {
            return properties.getConfig().getDefaultGroup();
        }
        if (configManagerProvider != null) {
            NacosConfigManager configManager = configManagerProvider.getIfAvailable();
            if (configManager != null && configManager.getNacosConfigProperties() != null
                    && StringUtils.hasText(configManager.getNacosConfigProperties().getGroup())) {
                return configManager.getNacosConfigProperties().getGroup();
            }
        }
        return Constants.DEFAULT_GROUP;
    }

    private long resolveConfigTimeout(Duration timeout) {
        if (timeout != null && !timeout.isNegative() && !timeout.isZero()) {
            return timeout.toMillis();
        }
        if (properties != null && properties.getConfig() != null && properties.getConfig().getTimeout() != null) {
            return properties.getConfig().getTimeout().toMillis();
        }
        if (configManagerProvider != null) {
            NacosConfigManager configManager = configManagerProvider.getIfAvailable();
            if (configManager != null && configManager.getNacosConfigProperties() != null) {
                return configManager.getNacosConfigProperties().getTimeout();
            }
        }
        return 3000L;
    }

    /**
     * 从默认分组查询指定 Data ID 的配置内容
     *
     * @param dataId 配置集唯一标识
     * @return 配置内容字符串（未找到或离线时返回 null）
     */
    public String getConfig(String dataId) {
        return getConfig(dataId, null, (Duration) null);
    }

    /**
     * 查询指定分组与 Data ID 的配置内容
     *
     * @param dataId    配置集唯一标识
     * @param groupName 分组名（为 null 时使用默认组）
     * @return 配置内容字符串（未找到或离线时返回 null）
     */
    public String getConfig(String dataId, String groupName) {
        return getConfig(dataId, groupName, (Duration) null);
    }

    /**
     * 查询指定分组、Data ID 与超时时限的配置内容
     *
     * @param dataId    配置集唯一标识
     * @param groupName 分组名（为 null 时使用默认组）
     * @param timeout   超时时限（强类型 Duration 规范）
     * @return 配置内容字符串（未找到或离线时返回 null）
     */
    public String getConfig(String dataId, String groupName, Duration timeout) {
        Assert.hasText(dataId, "dataId must not be blank");
        if (!isConfigAvailable()) {
            log.debug("Nacos config is not available. Skipping getConfig for dataId '{}'", dataId);
            return null;
        }
        String targetGroup = resolveConfigGroup(groupName);
        long timeoutMs = resolveConfigTimeout(timeout);
        return executeConfigWithExceptionTranslation("getConfig", () -> {
            ConfigService configService = getConfigService();
            if (configService == null) {
                return null;
            }
            return configService.getConfig(dataId, targetGroup, timeoutMs);
        });
    }

    /**
     * 空安全查询默认分组下的配置内容
     *
     * @param dataId 配置集唯一标识
     * @return 包含配置内容的 Optional（若配置不存在或离线则返回 Optional.empty()）
     */
    public Optional<String> findConfig(String dataId) {
        return findConfig(dataId, null, (Duration) null);
    }

    /**
     * 空安全查询指定分组下的配置内容
     *
     * @param dataId    配置集唯一标识
     * @param groupName 分组名（为 null 时使用默认组）
     * @return 包含配置内容的 Optional（若配置不存在或离线则返回 Optional.empty()）
     */
    public Optional<String> findConfig(String dataId, String groupName) {
        return findConfig(dataId, groupName, (Duration) null);
    }

    /**
     * 空安全查询指定分组、Data ID 与超时时限的配置内容
     *
     * @param dataId    配置集唯一标识
     * @param groupName 分组名（为 null 时使用默认组）
     * @param timeout   超时时限（强类型 Duration 规范）
     * @return 包含配置内容的 Optional（若配置不存在或离线则返回 Optional.empty()）
     */
    public Optional<String> findConfig(String dataId, String groupName, Duration timeout) {
        String content = getConfig(dataId, groupName, timeout);
        return Optional.ofNullable(content);
    }

    /**
     * 计算与 Nacos 服务端同口径的 UTF-8 小写 32 位十六进制 MD5 摘要（用于 CAS 乐观锁版本校验）
     *
     * @param content 配置文本内容
     * @return 32 位小写 MD5 十六进制串（content 为 null 时返回空字符串）
     */
    public String computeConfigMd5(@Nullable String content) {
        return ConfigSnapshot.computeMd5(content);
    }

    /**
     * 获取默认分组下指定配置的原子快照（包含原始文本与对应 MD5 摘要，便于衔接 {@code publishConfigCas}）
     *
     * @param dataId 配置集唯一标识
     * @return 配置快照对象（绝不返回 null；配置不存在或离线时 {@code content == null} 且 {@code md5 == ""}）
     */
    public ConfigSnapshot getConfigSnapshot(String dataId) {
        return getConfigSnapshot(dataId, null, null);
    }

    /**
     * 获取指定分组下配置的原子快照（包含原始文本与对应 MD5 摘要）
     *
     * @param dataId    配置集唯一标识
     * @param groupName 分组名（为 null 时使用默认组）
     * @return 配置快照对象（绝不返回 null）
     */
    public ConfigSnapshot getConfigSnapshot(String dataId, @Nullable String groupName) {
        return getConfigSnapshot(dataId, groupName, null);
    }

    /**
     * 获取指定分组与超时下配置的原子快照（包含原始文本与对应 MD5 摘要）
     *
     * @param dataId    配置集唯一标识
     * @param groupName 分组名（为 null 时使用默认组）
     * @param timeout   获取超时时间（为 null 时使用默认配置超时）
     * @return 配置快照对象（绝不返回 null）
     */
    public ConfigSnapshot getConfigSnapshot(String dataId, @Nullable String groupName, @Nullable Duration timeout) {
        Assert.hasText(dataId, "dataId must not be blank");
        String targetGroup = resolveConfigGroup(groupName);
        String content = getConfig(dataId, targetGroup, timeout);
        return new ConfigSnapshot(dataId, targetGroup, content, ConfigSnapshot.computeMd5(content));
    }

    /**
     * 读取默认分组下的文本配置；当配置不存在、为空白或离线时返回指定缺省值
     *
     * @param dataId       配置集唯一标识
     * @param defaultValue 缺省值
     * @return 远端文本或缺省值
     */
    public String getConfigOrDefault(String dataId, String defaultValue) {
        return getConfigOrDefault(dataId, (String) null, defaultValue);
    }

    /**
     * 读取指定分组下的文本配置；当配置不存在、为空白或离线时返回指定缺省值
     *
     * @param dataId       配置集唯一标识
     * @param groupName    分组名（为 null 时使用默认组）
     * @param defaultValue 缺省值
     * @return 远端文本或缺省值
     */
    public String getConfigOrDefault(String dataId, @Nullable String groupName, String defaultValue) {
        String value = getConfig(dataId, groupName);
        return StringUtils.hasText(value) ? value : defaultValue;
    }

    /**
     * 读取并反序列化默认分组下的强类型配置；不存在或离线时返回缺省对象
     */
    public <T> T getConfigOrDefault(String dataId, Class<T> targetType, T defaultValue) {
        return getConfigOrDefault(dataId, null, targetType, defaultValue);
    }

    /**
     * 读取并反序列化指定分组下的强类型配置；不存在或离线时返回缺省对象
     */
    public <T> T getConfigOrDefault(String dataId, @Nullable String groupName, Class<T> targetType, T defaultValue) {
        T value = getConfig(dataId, groupName, targetType);
        return value != null ? value : defaultValue;
    }

    /**
     * 读取并反序列化默认分组下的复杂泛型配置；不存在或离线时返回缺省对象
     */
    public <T> T getConfigOrDefault(String dataId, TypeReference<T> typeReference, T defaultValue) {
        return getConfigOrDefault(dataId, null, typeReference, defaultValue);
    }

    /**
     * 读取并反序列化指定分组下的复杂泛型配置；不存在或离线时返回缺省对象
     */
    public <T> T getConfigOrDefault(String dataId, @Nullable String groupName, TypeReference<T> typeReference, T defaultValue) {
        T value = getConfig(dataId, groupName, typeReference);
        return value != null ? value : defaultValue;
    }

    /**
     * 读取指定配置并自动反序列化为目标 POJO（使用默认分组与超时，依据 Data ID 扩展名推断格式）
     *
     * @param dataId     配置集唯一标识
     * @param targetType 目标 POJO 类型
     * @param <T>        目标类型泛型
     * @return 反序列化后的配置对象，不存在或离线时返回 null
     */
    public <T> T getConfig(String dataId, Class<T> targetType) {
        return getConfig(dataId, null, null, null, targetType);
    }

    /**
     * 读取指定配置并自动反序列化为目标 POJO（使用指定分组与默认超时，依据 Data ID 扩展名推断格式）
     *
     * @param dataId     配置集唯一标识
     * @param groupName  配置分组名（为 null 时使用默认组）
     * @param targetType 目标 POJO 类型
     * @param <T>        目标类型泛型
     * @return 反序列化后的配置对象，不存在或离线时返回 null
     */
    public <T> T getConfig(String dataId, String groupName, Class<T> targetType) {
        return getConfig(dataId, groupName, null, null, targetType);
    }

    /**
     * 读取指定配置并自动反序列化为目标 POJO（使用指定分组与超时，依据 Data ID 扩展名推断格式）
     *
     * @param dataId     配置集唯一标识
     * @param groupName  配置分组名（为 null 时使用默认组）
     * @param timeout    获取超时时间（为 null 时使用默认配置超时）
     * @param targetType 目标 POJO 类型
     * @param <T>        目标类型泛型
     * @return 反序列化后的配置对象，不存在或离线时返回 null
     */
    public <T> T getConfig(String dataId, String groupName, Duration timeout, Class<T> targetType) {
        return getConfig(dataId, groupName, timeout, null, targetType);
    }

    /**
     * 读取指定配置并依据指定格式自动反序列化为目标 POJO
     *
     * @param dataId     配置集唯一标识
     * @param groupName  配置分组名（为 null 时使用默认组）
     * @param timeout    获取超时时间（为 null 时使用默认配置超时）
     * @param format     显式配置格式（为 null 时依据 Data ID 扩展名推断）
     * @param targetType 目标 POJO 类型
     * @param <T>        目标类型泛型
     * @return 反序列化后的配置对象，不存在或离线时返回 null
     */
    public <T> T getConfig(String dataId, String groupName, Duration timeout, ConfigFormat format, Class<T> targetType) {
        Assert.notNull(targetType, "targetType must not be null");
        return resolveAndParseConfig(dataId, groupName, timeout, format,
                (rawContent, resolvedFormat) -> configParser.parse(rawContent, resolvedFormat, targetType));
    }

    /**
     * 读取指定配置并依据 {@link TypeReference} 自动反序列化为复杂泛型对象（使用默认分组与超时，依据 Data ID 扩展名推断格式）
     *
     * @param dataId        配置集唯一标识
     * @param typeReference 复杂泛型引用（如 {@code new TypeReference<List<RuleConfig>>() {}}）
     * @param <T>           目标泛型
     * @return 反序列化后的泛型对象，不存在或离线时返回 null
     */
    public <T> T getConfig(String dataId, TypeReference<T> typeReference) {
        return getConfig(dataId, null, null, null, typeReference);
    }

    /**
     * 读取指定配置并依据 {@link TypeReference} 自动反序列化为复杂泛型对象（使用指定分组与默认超时）
     *
     * @param dataId        配置集唯一标识
     * @param groupName     配置分组名（为 null 时使用默认组）
     * @param typeReference 复杂泛型引用
     * @param <T>           目标泛型
     * @return 反序列化后的泛型对象，不存在或离线时返回 null
     */
    public <T> T getConfig(String dataId, String groupName, TypeReference<T> typeReference) {
        return getConfig(dataId, groupName, null, null, typeReference);
    }

    /**
     * 读取指定配置并依据 {@link TypeReference} 自动反序列化为复杂泛型对象（使用指定分组与超时）
     *
     * @param dataId        配置集唯一标识
     * @param groupName     配置分组名（为 null 时使用默认组）
     * @param timeout       获取超时时间（为 null 时使用默认配置超时）
     * @param typeReference 复杂泛型引用
     * @param <T>           目标泛型
     * @return 反序列化后的泛型对象，不存在或离线时返回 null
     */
    public <T> T getConfig(String dataId, String groupName, Duration timeout, TypeReference<T> typeReference) {
        return getConfig(dataId, groupName, timeout, null, typeReference);
    }

    /**
     * 读取指定配置并依据显式格式与 {@link TypeReference} 自动反序列化为复杂泛型对象
     *
     * @param dataId        配置集唯一标识
     * @param groupName     配置分组名（为 null 时使用默认组）
     * @param timeout       获取超时时间（为 null 时使用默认配置超时）
     * @param format        显式配置格式（为 null 时依据 Data ID 扩展名推断）
     * @param typeReference 复杂泛型引用
     * @param <T>           目标泛型
     * @return 反序列化后的泛型对象，不存在或离线时返回 null
     */
    public <T> T getConfig(String dataId, String groupName, Duration timeout, ConfigFormat format, TypeReference<T> typeReference) {
        Assert.notNull(typeReference, "typeReference must not be null");
        return resolveAndParseConfig(dataId, groupName, timeout, format,
                (rawContent, resolvedFormat) -> configParser.parse(rawContent, resolvedFormat, typeReference));
    }

    private <T> T resolveAndParseConfig(String dataId, String groupName, Duration timeout, ConfigFormat format,
                                        BiFunction<String, ConfigFormat, T> parserFn) {
        String rawContent = getConfig(dataId, groupName, timeout);
        if (!StringUtils.hasText(rawContent)) {
            return null;
        }
        ConfigFormat resolvedFormat = format != null ? format : ConfigFormat.fromDataId(dataId);
        return parserFn.apply(rawContent, resolvedFormat);
    }

    /**
     * 查询指定配置并自动反序列化为 Optional 包装对象（使用默认分组与超时，依据 Data ID 扩展名推断格式）
     *
     * @param dataId     配置集唯一标识
     * @param targetType 目标 POJO 类型
     * @param <T>        目标类型泛型
     * @return 包含配置对象的 Optional，不存在或离线时返回 Optional.empty()
     */
    public <T> Optional<T> findConfig(String dataId, Class<T> targetType) {
        return Optional.ofNullable(getConfig(dataId, targetType));
    }

    /**
     * 查询指定配置并自动反序列化为 Optional 包装对象（使用指定分组与默认超时，依据 Data ID 扩展名推断格式）
     *
     * @param dataId     配置集唯一标识
     * @param groupName  配置分组名（为 null 时使用默认组）
     * @param targetType 目标 POJO 类型
     * @param <T>        目标类型泛型
     * @return 包含配置对象的 Optional，不存在或离线时返回 Optional.empty()
     */
    public <T> Optional<T> findConfig(String dataId, String groupName, Class<T> targetType) {
        return Optional.ofNullable(getConfig(dataId, groupName, targetType));
    }

    /**
     * 查询指定配置并自动反序列化为 Optional 包装对象（使用指定分组与超时，依据 Data ID 扩展名推断格式）
     *
     * @param dataId     配置集唯一标识
     * @param groupName  配置分组名（为 null 时使用默认组）
     * @param timeout    获取超时时间（为 null 时使用默认配置超时）
     * @param targetType 目标 POJO 类型
     * @param <T>        目标类型泛型
     * @return 包含配置对象的 Optional，不存在或离线时返回 Optional.empty()
     */
    public <T> Optional<T> findConfig(String dataId, String groupName, Duration timeout, Class<T> targetType) {
        return Optional.ofNullable(getConfig(dataId, groupName, timeout, targetType));
    }

    /**
     * 查询指定配置并依据指定格式自动反序列化为 Optional 包装对象
     *
     * @param dataId     配置集唯一标识
     * @param groupName  配置分组名（为 null 时使用默认组）
     * @param timeout    获取超时时间（为 null 时使用默认配置超时）
     * @param format     显式配置格式（为 null 时依据 Data ID 扩展名推断）
     * @param targetType 目标 POJO 类型
     * @param <T>        目标类型泛型
     * @return 包含配置对象的 Optional，不存在或离线时返回 Optional.empty()
     */
    public <T> Optional<T> findConfig(String dataId, String groupName, Duration timeout, ConfigFormat format, Class<T> targetType) {
        return Optional.ofNullable(getConfig(dataId, groupName, timeout, format, targetType));
    }

    /**
     * 空安全查询指定配置并依据 {@link TypeReference} 反序列化为 Optional 包装对象（使用默认分组与超时）
     *
     * @param dataId        配置集唯一标识
     * @param typeReference 复杂泛型引用
     * @param <T>           目标泛型
     * @return 包含泛型配置对象的 Optional，不存在或离线时返回 Optional.empty()
     */
    public <T> Optional<T> findConfig(String dataId, TypeReference<T> typeReference) {
        return Optional.ofNullable(getConfig(dataId, typeReference));
    }

    /**
     * 空安全查询指定配置并依据 {@link TypeReference} 反序列化为 Optional 包装对象（使用指定分组与默认超时）
     *
     * @param dataId        配置集唯一标识
     * @param groupName     配置分组名（为 null 时使用默认组）
     * @param typeReference 复杂泛型引用
     * @param <T>           目标泛型
     * @return 包含泛型配置对象的 Optional，不存在或离线时返回 Optional.empty()
     */
    public <T> Optional<T> findConfig(String dataId, String groupName, TypeReference<T> typeReference) {
        return Optional.ofNullable(getConfig(dataId, groupName, typeReference));
    }

    /**
     * 空安全查询指定配置并依据 {@link TypeReference} 反序列化为 Optional 包装对象（使用指定分组与超时）
     *
     * @param dataId        配置集唯一标识
     * @param groupName     配置分组名（为 null 时使用默认组）
     * @param timeout       获取超时时间（为 null 时使用默认配置超时）
     * @param typeReference 复杂泛型引用
     * @param <T>           目标泛型
     * @return 包含泛型配置对象的 Optional，不存在或离线时返回 Optional.empty()
     */
    public <T> Optional<T> findConfig(String dataId, String groupName, Duration timeout, TypeReference<T> typeReference) {
        return Optional.ofNullable(getConfig(dataId, groupName, timeout, typeReference));
    }

    /**
     * 空安全查询指定配置并依据显式格式与 {@link TypeReference} 反序列化为 Optional 包装对象
     *
     * @param dataId        配置集唯一标识
     * @param groupName     配置分组名（为 null 时使用默认组）
     * @param timeout       获取超时时间（为 null 时使用默认配置超时）
     * @param format        显式配置格式（为 null 时依据 Data ID 扩展名推断）
     * @param typeReference 复杂泛型引用
     * @param <T>           目标泛型
     * @return 包含泛型配置对象的 Optional，不存在或离线时返回 Optional.empty()
     */
    public <T> Optional<T> findConfig(String dataId, String groupName, Duration timeout, ConfigFormat format, TypeReference<T> typeReference) {
        return Optional.ofNullable(getConfig(dataId, groupName, timeout, format, typeReference));
    }

    /**
     * 对给定的配置内容执行语法有效性预检
     *
     * @param content 配置文本内容
     * @param format  配置格式（如 YAML, JSON, PROPERTIES）
     * @throws BusinessException 当语法损坏或格式非法时抛出
     */
    public void validateConfig(String content, ConfigFormat format) {
        configParser.validate(content, format);
    }

    /**
     * 向默认分组发布配置对象（根据 Data ID 扩展名自动推断格式并序列化，推送前执行语法预检）
     *
     * @param dataId  配置集唯一标识
     * @param content 配置对象（POJO、Map 或字符串）
     * @return 是否发布成功
     */
    public boolean publishConfig(String dataId, Object content) {
        return publishConfig(dataId, null, content, (ConfigFormat) null);
    }

    /**
     * 向指定分组发布配置对象（根据 Data ID 扩展名自动推断格式并序列化，推送前执行语法预检）
     *
     * @param dataId    配置集唯一标识
     * @param groupName 分组名（为 null 时使用默认组）
     * @param content   配置对象（POJO、Map 或字符串）
     * @return 是否发布成功
     */
    public boolean publishConfig(String dataId, String groupName, Object content) {
        return publishConfig(dataId, groupName, content, (ConfigFormat) null);
    }

    /**
     * 向默认分组发布指定格式的配置对象（序列化并执行语法预检）
     *
     * @param dataId  配置集唯一标识
     * @param content 配置对象（POJO、Map 或字符串）
     * @param format  配置格式
     * @return 是否发布成功
     */
    public boolean publishConfig(String dataId, Object content, ConfigFormat format) {
        return publishConfig(dataId, null, content, format);
    }

    /**
     * 向指定分组发布指定格式的配置对象（序列化并执行语法预检）
     *
     * @param dataId    配置集唯一标识
     * @param groupName 分组名（为 null 时使用默认组）
     * @param content   配置对象（POJO、Map 或字符串）
     * @param format    配置格式（为 null 时依据 Data ID 扩展名推断）
     * @return 是否发布成功
     */
    public boolean publishConfig(String dataId, String groupName, Object content, ConfigFormat format) {
        Assert.hasText(dataId, "dataId must not be blank");
        Assert.notNull(content, "content must not be null");
        ConfigFormat resolvedFormat = format != null ? format : ConfigFormat.fromDataId(dataId);
        String text = (content instanceof String str) ? str : configParser.serialize(content, resolvedFormat);
        // 统一单次语法预检，避免经 String 重载二次重复校验
        return doPublishConfig(dataId, groupName, text, resolvedFormat.getValue(), resolvedFormat);
    }

    /**
     * 向默认分组发布配置
     *
     * @param dataId  配置集唯一标识
     * @param content 配置文本内容
     * @return 是否发布成功
     */
    public boolean publishConfig(String dataId, String content) {
        return publishConfig(dataId, null, content, (String) null);
    }

    /**
     * 向指定分组发布配置
     *
     * @param dataId    配置集唯一标识
     * @param groupName 分组名（为 null 时使用默认组）
     * @param content   配置文本内容
     * @return 是否发布成功
     */
    public boolean publishConfig(String dataId, String groupName, String content) {
        return publishConfig(dataId, groupName, content, (String) null);
    }

    /**
     * 向指定分组发布带有类型标记的配置
     *
     * @param dataId    配置集唯一标识
     * @param groupName 分组名（为 null 时使用默认组）
     * @param content   配置文本内容
     * @param type      配置格式类型（如 yaml, properties, json, text）
     * @return 是否发布成功
     */
    public boolean publishConfig(String dataId, String groupName, String content, String type) {
        Assert.hasText(dataId, "dataId must not be blank");
        Assert.notNull(content, "content must not be null");
        ConfigFormat format = StringUtils.hasText(type)
                ? ConfigFormat.fromType(type)
                : ConfigFormat.fromDataId(dataId);
        return doPublishConfig(dataId, groupName, content, type, format);
    }

    private boolean doPublishConfig(String dataId, @Nullable String groupName, String content, @Nullable String type, ConfigFormat format) {
        validateConfig(content, format);
        if (!isConfigAvailable()) {
            log.warn("Nacos config is not available. Skipping publishConfig for dataId '{}'", dataId);
            return false;
        }
        String targetGroup = resolveConfigGroup(groupName);
        return executeConfigWithExceptionTranslation("publishConfig", () -> {
            ConfigService configService = getConfigService();
            if (configService == null) {
                return false;
            }
            if (StringUtils.hasText(type)) {
                return configService.publishConfig(dataId, targetGroup, content, type);
            } else {
                return configService.publishConfig(dataId, targetGroup, content);
            }
        });
    }

    /**
     * 基于 CAS 乐观锁并发安全发布默认分组配置
     *
     * @param dataId  配置集唯一标识
     * @param content 待发布内容
     * @param casMd5  期望的原配置 MD5 摘要
     * @return 是否发布成功
     */
    public boolean publishConfigCas(String dataId, String content, String casMd5) {
        return publishConfigCas(dataId, null, content, casMd5, (String) null);
    }

    /**
     * 基于 CAS 乐观锁并发安全发布默认分组强类型配置对象
     *
     * @param dataId  配置集唯一标识
     * @param content 待发布对象（POJO、Map 或字符串）
     * @param casMd5  期望的原配置 MD5 摘要
     * @param format  配置格式（为 null 时依据 Data ID 扩展名推断）
     * @return 是否发布成功
     */
    public boolean publishConfigCas(String dataId, Object content, String casMd5, @Nullable ConfigFormat format) {
        return publishConfigCas(dataId, null, content, casMd5, format);
    }

    /**
     * 基于 CAS 乐观锁并发安全发布指定分组强类型配置对象
     *
     * @param dataId    配置集唯一标识
     * @param groupName 分组名（为 null 时使用默认组）
     * @param content   待发布对象（POJO、Map 或字符串）
     * @param casMd5    期望的原配置 MD5 摘要
     * @param format    配置格式（为 null 时依据 Data ID 扩展名推断）
     * @return 是否发布成功
     */
    public boolean publishConfigCas(String dataId, @Nullable String groupName, Object content, String casMd5, @Nullable ConfigFormat format) {
        Assert.hasText(dataId, "dataId must not be blank");
        Assert.notNull(content, "content must not be null");
        ConfigFormat resolvedFormat = format != null ? format : ConfigFormat.fromDataId(dataId);
        String text = (content instanceof String str) ? str : configParser.serialize(content, resolvedFormat);
        return doPublishConfigCas(dataId, groupName, text, casMd5, resolvedFormat.getValue(), resolvedFormat);
    }

    /**
     * 基于 CAS 乐观锁并发安全发布配置
     *
     * @param dataId    配置集唯一标识
     * @param groupName 分组名（为 null 时使用默认组）
     * @param content   待发布内容
     * @param casMd5    期望的原配置 MD5 摘要
     * @return 是否发布成功
     */
    public boolean publishConfigCas(String dataId, String groupName, String content, String casMd5) {
        return publishConfigCas(dataId, groupName, content, casMd5, (String) null);
    }

    /**
     * 基于 CAS 乐观锁并发安全发布指定格式枚举的配置文本
     *
     * @param dataId    配置集唯一标识
     * @param groupName 分组名（为 null 时使用默认组）
     * @param content   待发布内容
     * @param casMd5    期望的原配置 MD5 摘要
     * @param format    配置格式枚举
     * @return 是否发布成功
     */
    public boolean publishConfigCas(String dataId, @Nullable String groupName, String content, String casMd5, @Nullable ConfigFormat format) {
        ConfigFormat resolved = format != null ? format : ConfigFormat.fromDataId(dataId);
        return doPublishConfigCas(dataId, groupName, content, casMd5, resolved.getValue(), resolved);
    }

    /**
     * 基于 CAS 乐观锁并发安全发布带有类型标记的配置
     *
     * @param dataId    配置集唯一标识
     * @param groupName 分组名（为 null 时使用默认组）
     * @param content   待发布内容
     * @param casMd5    期望的原配置 MD5 摘要
     * @param type      配置格式类型（如 yaml, properties, json, text）
     * @return 是否发布成功
     */
    public boolean publishConfigCas(String dataId, String groupName, String content, String casMd5, String type) {
        Assert.hasText(dataId, "dataId must not be blank");
        Assert.notNull(content, "content must not be null");
        ConfigFormat format = StringUtils.hasText(type)
                ? ConfigFormat.fromType(type)
                : ConfigFormat.fromDataId(dataId);
        return doPublishConfigCas(dataId, groupName, content, casMd5, type, format);
    }

    private boolean doPublishConfigCas(String dataId,
                                       @Nullable String groupName,
                                       String content,
                                       String casMd5,
                                       @Nullable String type,
                                       ConfigFormat format) {
        Assert.hasText(dataId, "dataId must not be blank");
        Assert.notNull(content, "content must not be null");
        validateConfig(content, format);
        if (!isConfigAvailable()) {
            log.warn("Nacos config is not available. Skipping publishConfigCas for dataId '{}'", dataId);
            return false;
        }
        String targetGroup = resolveConfigGroup(groupName);
        return executeConfigWithExceptionTranslation("publishConfigCas", () -> {
            ConfigService configService = getConfigService();
            if (configService == null) {
                return false;
            }
            if (StringUtils.hasText(type)) {
                return configService.publishConfigCas(dataId, targetGroup, content, casMd5, type);
            } else {
                return configService.publishConfigCas(dataId, targetGroup, content, casMd5);
            }
        });
    }

    /**
     * 删除默认分组下的指定配置
     *
     * @param dataId 配置集唯一标识
     * @return 是否删除成功
     */
    public boolean removeConfig(String dataId) {
        return removeConfig(dataId, null);
    }

    /**
     * 删除指定分组下的配置
     *
     * @param dataId    配置集唯一标识
     * @param groupName 分组名（为 null 时使用默认组）
     * @return 是否删除成功
     */
    public boolean removeConfig(String dataId, String groupName) {
        Assert.hasText(dataId, "dataId must not be blank");
        if (!isConfigAvailable()) {
            log.warn("Nacos config is not available. Skipping removeConfig for dataId '{}'", dataId);
            return false;
        }
        String targetGroup = resolveConfigGroup(groupName);
        return executeConfigWithExceptionTranslation("removeConfig", () -> {
            ConfigService configService = getConfigService();
            if (configService == null) {
                return false;
            }
            return configService.removeConfig(dataId, targetGroup);
        });
    }

    /**
     * 为默认分组下的配置注册监听器
     *
     * @param dataId   配置集唯一标识
     * @param listener 监听器回调接口
     */
    public void addConfigListener(String dataId, Listener listener) {
        addConfigListener(dataId, null, listener);
    }

    /**
     * 为指定分组下的配置注册监听器
     *
     * @param dataId    配置集唯一标识
     * @param groupName 分组名（为 null 时使用默认组）
     * @param listener  监听器回调接口
     */
    public void addConfigListener(String dataId, String groupName, Listener listener) {
        Assert.hasText(dataId, "dataId must not be blank");
        Assert.notNull(listener, "listener must not be null");
        if (!isConfigAvailable()) {
            log.debug("Nacos config is not available. Skipping addConfigListener for dataId '{}'", dataId);
            return;
        }
        String targetGroup = resolveConfigGroup(groupName);
        executeConfigWithExceptionTranslation("addConfigListener", () -> {
            ConfigService configService = getConfigService();
            if (configService != null) {
                configService.addListener(dataId, targetGroup, listener);
            }
            return null;
        });
    }

    /**
     * 移除默认分组下配置的指定监听器
     *
     * @param dataId   配置集唯一标识
     * @param listener 待移除的监听器
     */
    public void removeConfigListener(String dataId, Listener listener) {
        removeConfigListener(dataId, null, listener);
    }

    /**
     * 移除指定分组下配置的指定监听器
     *
     * @param dataId    配置集唯一标识
     * @param groupName 分组名（为 null 时使用默认组）
     * @param listener  待移除的监听器
     */
    public void removeConfigListener(String dataId, String groupName, Listener listener) {
        Assert.hasText(dataId, "dataId must not be blank");
        Assert.notNull(listener, "listener must not be null");
        if (!isConfigAvailable()) {
            log.debug("Nacos config is not available. Skipping removeConfigListener for dataId '{}'", dataId);
            return;
        }
        String targetGroup = resolveConfigGroup(groupName);
        executeConfigWithExceptionTranslation("removeConfigListener", () -> {
            ConfigService configService = getConfigService();
            if (configService != null) {
                configService.removeListener(dataId, targetGroup, listener);
            }
            return null;
        });
    }

    /**
     * 编程式订阅指定 Data ID 的动态配置变更（使用默认分组并根据后缀推断格式）
     *
     * @param dataId     配置集唯一标识
     * @param targetType 反序列化目标类型
     * @param callback   配置变更回调消费函数
     * @param <T>        配置对象泛型
     * @return 可自闭合的订阅句柄，调用 {@link AutoCloseable#close()} 即可注销监听
     */
    public <T> AutoCloseable subscribeConfig(String dataId, Class<T> targetType, Consumer<T> callback) {
        return subscribeConfig(dataId, null, null, targetType, callback);
    }

    /**
     * 编程式订阅指定 Data ID 与分组的动态配置变更（根据后缀自动推断格式）
     *
     * @param dataId     配置集唯一标识
     * @param groupName  配置分组名（为 null 时使用默认组）
     * @param targetType 反序列化目标类型
     * @param callback   配置变更回调消费函数
     * @param <T>        配置对象泛型
     * @return 可自闭合的订阅句柄，调用 {@link AutoCloseable#close()} 即可注销监听
     */
    public <T> AutoCloseable subscribeConfig(String dataId, String groupName, Class<T> targetType, Consumer<T> callback) {
        return subscribeConfig(dataId, groupName, null, targetType, callback);
    }

    /**
     * 编程式订阅指定 Data ID、分组与显式格式的动态配置变更
     *
     * @param dataId     配置集唯一标识
     * @param groupName  配置分组名（为 null 时使用默认组）
     * @param format     显式配置格式（为 null 时依据 dataId 扩展名推断）
     * @param targetType 反序列化目标类型
     * @param callback   配置变更回调消费函数
     * @param <T>        配置对象泛型
     * @return 可自闭合的订阅句柄，调用 {@link AutoCloseable#close()} 即可注销监听
     */
    public <T> AutoCloseable subscribeConfig(String dataId, String groupName, ConfigFormat format, Class<T> targetType, Consumer<T> callback) {
        return subscribeConfig(dataId, groupName, format, targetType, null, callback);
    }

    /**
     * 编程式订阅指定 Data ID、分组与显式格式的动态配置变更（支持自定义异步执行器）
     *
     * @param dataId     配置集唯一标识
     * @param groupName  配置分组名（为 null 时使用默认组）
     * @param format     显式配置格式（为 null 时依据 dataId 扩展名推断）
     * @param targetType 反序列化目标类型
     * @param executor   自定义异步回调执行器（为 null 时使用受管默认执行器）
     * @param callback   配置变更回调消费函数（配置被删除/清空时跳过，如需感知删除请使用 {@code subscribeConfigOptional}）
     * @param <T>        配置对象泛型
     * @return 可自闭合的订阅句柄
     */
    public <T> AutoCloseable subscribeConfig(String dataId,
                                             @Nullable String groupName,
                                             @Nullable ConfigFormat format,
                                             Class<T> targetType,
                                             @Nullable Executor executor,
                                             Consumer<T> callback) {
        Assert.hasText(dataId, "dataId must not be blank");
        Assert.notNull(targetType, "targetType must not be null");
        Assert.notNull(callback, "callback must not be null");
        return subscribeConfigInternal(dataId, groupName, format, executor, false,
                (rawContent, resolvedFormat) -> configParser.parse(rawContent, resolvedFormat, targetType),
                opt -> opt.ifPresent(callback));
    }

    /**
     * 编程式订阅指定 Data ID 的复杂泛型动态配置变更（使用默认分组并根据后缀推断格式）
     *
     * @param dataId        配置集唯一标识
     * @param typeReference 复杂泛型引用（如 {@code new TypeReference<List<RuleConfig>>() {}}）
     * @param callback      配置变更回调消费函数
     * @param <T>           配置泛型
     * @return 可自闭合的订阅句柄，调用 {@link AutoCloseable#close()} 即可注销监听
     */
    public <T> AutoCloseable subscribeConfig(String dataId, TypeReference<T> typeReference, Consumer<T> callback) {
        return subscribeConfig(dataId, null, null, typeReference, null, callback);
    }

    /**
     * 编程式订阅指定 Data ID 与分组的复杂泛型动态配置变更（根据后缀自动推断格式）
     *
     * @param dataId        配置集唯一标识
     * @param groupName     配置分组名（为 null 时使用默认组）
     * @param typeReference 复杂泛型引用
     * @param callback      配置变更回调消费函数
     * @param <T>           配置泛型
     * @return 可自闭合的订阅句柄，调用 {@link AutoCloseable#close()} 即可注销监听
     */
    public <T> AutoCloseable subscribeConfig(String dataId, String groupName, TypeReference<T> typeReference, Consumer<T> callback) {
        return subscribeConfig(dataId, groupName, null, typeReference, null, callback);
    }

    /**
     * 编程式订阅指定 Data ID、分组与显式格式的复杂泛型动态配置变更
     *
     * @param dataId        配置集唯一标识
     * @param groupName     配置分组名（为 null 时使用默认组）
     * @param format        显式配置格式（为 null 时依据 dataId 扩展名推断）
     * @param typeReference 复杂泛型引用
     * @param callback      配置变更回调消费函数
     * @param <T>           配置泛型
     * @return 可自闭合的订阅句柄，调用 {@link AutoCloseable#close()} 即可注销监听
     */
    public <T> AutoCloseable subscribeConfig(String dataId, String groupName, ConfigFormat format,
                                             TypeReference<T> typeReference, Consumer<T> callback) {
        return subscribeConfig(dataId, groupName, format, typeReference, null, callback);
    }

    /**
     * 编程式订阅指定 Data ID、分组与显式格式的复杂泛型动态配置变更（支持自定义异步执行器）
     *
     * @param dataId        配置集唯一标识
     * @param groupName     配置分组名（为 null 时使用默认组）
     * @param format        显式配置格式（为 null 时依据 dataId 扩展名推断）
     * @param typeReference 复杂泛型引用
     * @param executor      自定义异步回调执行器（为 null 时使用受管默认执行器）
     * @param callback      配置变更回调消费函数
     * @param <T>           配置泛型
     * @return 可自闭合的订阅句柄
     */
    public <T> AutoCloseable subscribeConfig(String dataId,
                                             @Nullable String groupName,
                                             @Nullable ConfigFormat format,
                                             TypeReference<T> typeReference,
                                             @Nullable Executor executor,
                                             Consumer<T> callback) {
        Assert.hasText(dataId, "dataId must not be blank");
        Assert.notNull(typeReference, "typeReference must not be null");
        Assert.notNull(callback, "callback must not be null");
        return subscribeConfigInternal(dataId, groupName, format, executor, false,
                (rawContent, resolvedFormat) -> configParser.parse(rawContent, resolvedFormat, typeReference),
                opt -> opt.ifPresent(callback));
    }

    /**
     * 编程式订阅指定 Data ID 的配置变更（可感知配置删除/清空，空态时回调 {@link Optional#empty()}）
     *
     * @param dataId     配置集唯一标识
     * @param targetType 反序列化目标类型
     * @param callback   配置变更回调消费函数（配置被删除/清空时收到 {@code Optional.empty()}）
     * @param <T>        配置对象泛型
     * @return 可自闭合的订阅句柄
     */
    public <T> AutoCloseable subscribeConfigOptional(String dataId, Class<T> targetType, Consumer<Optional<T>> callback) {
        return subscribeConfigOptional(dataId, null, null, targetType, null, callback);
    }

    /**
     * 编程式订阅指定 Data ID 与分组的配置变更（可感知配置删除/清空）
     */
    public <T> AutoCloseable subscribeConfigOptional(String dataId,
                                                     @Nullable String groupName,
                                                     Class<T> targetType,
                                                     Consumer<Optional<T>> callback) {
        return subscribeConfigOptional(dataId, groupName, null, targetType, null, callback);
    }

    /**
     * 编程式订阅指定 Data ID、分组、格式与执行器的配置变更（可感知配置删除/清空）
     */
    public <T> AutoCloseable subscribeConfigOptional(String dataId,
                                                     @Nullable String groupName,
                                                     @Nullable ConfigFormat format,
                                                     Class<T> targetType,
                                                     @Nullable Executor executor,
                                                     Consumer<Optional<T>> callback) {
        Assert.hasText(dataId, "dataId must not be blank");
        Assert.notNull(targetType, "targetType must not be null");
        Assert.notNull(callback, "callback must not be null");
        return subscribeConfigInternal(dataId, groupName, format, executor, true,
                (rawContent, resolvedFormat) -> configParser.parse(rawContent, resolvedFormat, targetType),
                callback);
    }

    /**
     * 编程式订阅指定 Data ID 的复杂泛型配置变更（可感知配置删除/清空）
     */
    public <T> AutoCloseable subscribeConfigOptional(String dataId, TypeReference<T> typeReference, Consumer<Optional<T>> callback) {
        return subscribeConfigOptional(dataId, null, null, typeReference, null, callback);
    }

    /**
     * 编程式订阅指定 Data ID、分组、格式与执行器的复杂泛型配置变更（可感知配置删除/清空）
     */
    public <T> AutoCloseable subscribeConfigOptional(String dataId,
                                                     @Nullable String groupName,
                                                     @Nullable ConfigFormat format,
                                                     TypeReference<T> typeReference,
                                                     @Nullable Executor executor,
                                                     Consumer<Optional<T>> callback) {
        Assert.hasText(dataId, "dataId must not be blank");
        Assert.notNull(typeReference, "typeReference must not be null");
        Assert.notNull(callback, "callback must not be null");
        return subscribeConfigInternal(dataId, groupName, format, executor, true,
                (rawContent, resolvedFormat) -> configParser.parse(rawContent, resolvedFormat, typeReference),
                callback);
    }

    private <T> AutoCloseable subscribeConfigInternal(String dataId,
                                                      @Nullable String groupName,
                                                      @Nullable ConfigFormat format,
                                                      @Nullable Executor customExecutor,
                                                      boolean notifyOnEmpty,
                                                      BiFunction<String, ConfigFormat, T> parserFn,
                                                      Consumer<Optional<T>> callback) {
        if (!isConfigAvailable()) {
            log.debug("Nacos config is not available. Skipping subscribeConfig for dataId '{}'", dataId);
            if (notifyOnEmpty) {
                dispatchConfigDelivery(null, format != null ? format : ConfigFormat.fromDataId(dataId),
                        true, false, parserFn, callback, dataId, resolveConfigGroup(groupName));
            }
            return () -> {};
        }

        ConfigFormat resolvedFormat = format != null ? format : ConfigFormat.fromDataId(dataId);
        String targetGroup = resolveConfigGroup(groupName);
        long timeoutMs = resolveConfigTimeout(null);
        Executor effectiveExecutor = customExecutor != null ? customExecutor : defaultSubscriptionExecutor;
        String subLabel = "config:" + targetGroup + ":" + dataId;

        NacosSubscriptionDispatcher<String> dispatcher = new NacosSubscriptionDispatcher<>(
                subLabel,
                effectiveExecutor,
                delivery -> dispatchConfigDelivery(
                        delivery.payload(), resolvedFormat, notifyOnEmpty, delivery.isolatedContext(),
                        parserFn, callback, dataId, targetGroup));

        // 1. 构建轻量非阻塞原生监听器：立即卸载至单订阅串行最新优先调度器，绝不阻塞 Nacos SDK 通知线程
        Listener listener = new Listener() {
            @Override
            public Executor getExecutor() {
                return null;
            }

            @Override
            public void receiveConfigInfo(String configInfo) {
                if (dispatcher.isClosed()) {
                    return;
                }
                dispatcher.submit(configInfo, true);
            }
        };

        // 2. 原子拉取首帧并挂接监听器（ConfigService.getConfigAndSignListener），消除 getConfig -> addListener 窗口漏推
        String initialContent = executeConfigWithExceptionTranslation("subscribeConfig", () -> {
            ConfigService configService = getConfigService();
            if (configService == null) {
                return null;
            }
            return configService.getConfigAndSignListener(dataId, targetGroup, timeoutMs, listener);
        });

        // 3. 封装自闭合句柄并登记至活动订阅集合受管
        ManagedSubscription subscription = new ManagedSubscription(dataId, targetGroup, listener, dispatcher);
        activeSubscriptions.add(subscription);

        // 4. 通过 submitInitial 原子派发首帧配置快照（若期间已收到增量推送，调度器锁内直接丢弃迟到首帧）
        if (StringUtils.hasText(initialContent) || notifyOnEmpty) {
            dispatcher.submitInitial(initialContent, false);
        }

        return subscription;
    }

    private <T> void dispatchConfigDelivery(@Nullable String configInfo,
                                            ConfigFormat format,
                                            boolean notifyOnEmpty,
                                            boolean isolatedContext,
                                            BiFunction<String, ConfigFormat, T> parserFn,
                                            Consumer<Optional<T>> callback,
                                            String dataId,
                                            String group) {
        if (!StringUtils.hasText(configInfo)) {
            if (!notifyOnEmpty) {
                log.warn("Nacos config content is empty or deleted for dataId '{}', group '{}'. Skipping typed callback invocation.",
                        dataId, group);
                return;
            }
            executeInBarrier(isolatedContext, traceId -> {
                long startMs = System.currentTimeMillis();
                try {
                    callback.accept(Optional.empty());
                } catch (Throwable t) {
                    handleSubscriptionCallbackFailure(dataId, group, traceId, System.currentTimeMillis() - startMs, t);
                }
                return null;
            });
            return;
        }

        executeInBarrier(isolatedContext, traceId -> {
            long startMs = System.currentTimeMillis();
            try {
                T parsed = parserFn.apply(configInfo, format);
                if (parsed != null) {
                    callback.accept(Optional.of(parsed));
                } else if (notifyOnEmpty) {
                    callback.accept(Optional.empty());
                } else {
                    log.warn("Nacos config parsed to null for dataId '{}', group '{}'. Skipping typed callback invocation.",
                            dataId, group);
                }
            } catch (Throwable t) {
                handleSubscriptionCallbackFailure(dataId, group, traceId, System.currentTimeMillis() - startMs, t);
            }
            return null;
        });
    }

    private <R> R executeInBarrier(boolean isolatedContext, java.util.function.Function<String, R> action) {
        return isolatedContext
                ? NacosContextBarrier.callIsolatedWithTrace(null, action)
                : NacosContextBarrier.callWithTrace(action);
    }

    private void handleSubscriptionCallbackFailure(String dataId, String group, String traceId, long durationMs, Throwable t) {
        String safeError = ConfigMasker.maskMessage(t.getMessage() != null ? t.getMessage() : t.getClass().getSimpleName());
        log.error("Error processing dynamic Nacos config subscription for dataId '{}', group '{}' [traceId='{}']: {}",
                dataId, group, traceId, safeError, t);
        if (metricsManagerProvider != null) {
            NacosMetricsManager metrics = metricsManagerProvider.getIfAvailable();
            if (metrics != null) {
                metrics.recordRefreshFailure(durationMs, safeError);
            }
        }
        if (eventPublisher != null) {
            try {
                eventPublisher.publishEvent(new SafeConfigRefreshFailureEvent(
                        this, dataId, group, Collections.emptySet(),
                        "Dynamic config subscription callback failed: " + safeError, t, traceId));
            } catch (Throwable publishEx) {
                log.warn("Failed to publish SafeConfigRefreshFailureEvent for subscription dataId '{}': {}",
                        dataId, publishEx.getMessage());
            }
        }
    }

    /**
     * 编程式触发针对指定属性键集合的安全配置热更新
     *
     * @param changedKeys 发生变更的属性键名集合
     * @return 发布的强类型安全配置刷新事件，未装配引擎时返回 null
     */
    public SafeConfigRefreshEvent refreshConfig(Set<String> changedKeys) {
        return refreshConfig(changedKeys, null, null);
    }

    /**
     * 编程式触发针对指定属性键集合的安全配置热更新，并附带 Nacos 配置源信息
     *
     * @param changedKeys 发生变更的属性键名集合
     * @param dataId      Nacos 配置集唯一标识
     * @param group       Nacos 配置分组名
     * @return 发布的强类型安全配置刷新事件，未装配引擎时返回 null
     */
    public SafeConfigRefreshEvent refreshConfig(Set<String> changedKeys, String dataId, String group) {
        if (refreshEngineProvider == null) {
            return null;
        }
        NacosConfigRefreshEngine engine = refreshEngineProvider.getIfAvailable();
        if (engine != null) {
            return engine.refreshConfig(changedKeys, dataId, group);
        }
        return null;
    }

    // ==========================================
    // 4. 内部辅助与异常因果转译机制
    // ==========================================

    @FunctionalInterface
    public interface NacosAction<T> {
        T execute() throws Exception;
    }

    /**
     * 强校验 Nacos 服务注册与发现是否就绪可用
     *
     * @throws BusinessException 当 Nacos 服务注册与发现未启用或不可用时抛出 (NACOS_DISCOVERY_DISABLED)
     */
    public void ensureDiscoveryAvailable() {
        if (!isDiscoveryAvailable()) {
            throw new BusinessException(NacosResultCode.NACOS_DISCOVERY_DISABLED);
        }
    }

    /**
     * 强校验 Nacos 动态配置中心是否就绪可用
     *
     * @throws BusinessException 当 Nacos 动态配置中心未启用或不可用时抛出 (NACOS_CONFIG_DISABLED)
     */
    public void ensureConfigAvailable() {
        if (!isConfigAvailable()) {
            throw new BusinessException(NacosResultCode.NACOS_CONFIG_DISABLED);
        }
    }

    /**
     * 执行底层调用并强制进行异常因果转译，100% 传递原始因果链
     */
    protected <T> T executeWithExceptionTranslation(String operation, NacosAction<T> action) {
        try {
            return action.execute();
        } catch (NacosException e) {
            String errMsg = e.getErrMsg();
            if (errMsg != null && (errMsg.contains("no such api") || errMsg.contains("501"))) {
                errMsg = errMsg + " (提示: Nacos 3.x 默认未内置遗留 HTTP v1 OpenAPI，跨实例管理请在服务端挂载 nacos-api-legacy-adapter 插件)";
            }
            throw new BusinessException(NacosResultCode.NACOS_CLIENT_ERROR.getCode(),
                    "Nacos " + operation + " 失败: " + errMsg, e);
        } catch (BusinessException e) {
            throw e;
        } catch (Exception e) {
            throw new BusinessException(NacosResultCode.NACOS_OPERATION_FAILED.getCode(),
                    "Nacos " + operation + " 异常: " + e.getMessage(), e);
        }
    }

    /**
     * 执行配置中心底层调用并强制进行精准异常因果转译，100% 传递原始因果链
     */
    protected <T> T executeConfigWithExceptionTranslation(String operation, NacosAction<T> action) {
        try {
            return action.execute();
        } catch (NacosException e) {
            throw new BusinessException(NacosResultCode.NACOS_CLIENT_ERROR.getCode(),
                    "Nacos 配置操作 " + operation + " 失败: " + e.getErrMsg(), e);
        } catch (BusinessException e) {
            throw e;
        } catch (Exception e) {
            throw new BusinessException(NacosResultCode.NACOS_CONFIG_OPERATION_FAILED.getCode(),
                    "Nacos 配置中心运维操作 " + operation + " 失败: " + e.getMessage(), e);
        }
    }

    private Instance findOrCreateInstance(String serviceName, String groupName, String ip, int port) {
        String pureServiceName = extractPureServiceName(serviceName);
        List<Instance> instances = getAllInstances(pureServiceName, groupName);
        NacosDiscoveryProperties discoveryProperties = discoveryPropertiesProvider.getIfAvailable();
        return instances.stream()
                .filter(i -> Objects.equals(i.getIp(), ip) && i.getPort() == port)
                .findFirst()
                .map(inst -> {
                    inst.setServiceName(pureServiceName);
                    if (isCurrentInstance(ip, port) && discoveryProperties != null && discoveryProperties.getMetadata() != null) {
                        discoveryProperties.getMetadata().forEach((k, v) -> inst.getMetadata().putIfAbsent(k, v));
                    }
                    return inst;
                })
                .orElseGet(() -> {
                    Instance inst = new Instance();
                    inst.setServiceName(pureServiceName);
                    inst.setIp(ip);
                    inst.setPort(port);
                    String resolvedCluster = NacosTopologyResolver.resolveCluster(properties, environment);
                    inst.setClusterName(StringUtils.hasText(resolvedCluster) ? resolvedCluster : Constants.DEFAULT_CLUSTER_NAME);
                    inst.setEphemeral(true);
                    if (isCurrentInstance(ip, port) && discoveryProperties != null && discoveryProperties.getMetadata() != null) {
                        inst.setMetadata(new HashMap<>(discoveryProperties.getMetadata()));
                        inst.setWeight(discoveryProperties.getWeight());
                    }
                    return inst;
                });
    }

    /**
     * 判断当前 Nacos 服务发现客户端是否就绪可用（同时校验总开关、Spring Cloud Discovery 开关与客户端实例）
     *
     * @return 若服务发现已就绪返回 true，否则返回 false
     */
    public boolean isDiscoveryAvailable() {
        if (properties != null && !properties.isEnabled()) {
            return false;
        }
        if (environment != null && !environment.getProperty("spring.cloud.nacos.discovery.enabled", Boolean.class, true)) {
            return false;
        }
        NacosServiceManager serviceManager = serviceManagerProvider != null ? serviceManagerProvider.getIfAvailable() : null;
        if (serviceManager == null) {
            return false;
        }
        NacosDiscoveryProperties discoveryProperties = discoveryPropertiesProvider != null
                ? discoveryPropertiesProvider.getIfAvailable() : null;
        if (discoveryProperties != null) {
            return StringUtils.hasText(discoveryProperties.getServerAddr());
        }
        try {
            return getNamingService() != null;
        } catch (Exception ex) {
            return false;
        }
    }

    private Properties resolveNacosProperties() {
        NacosDiscoveryProperties discoveryProperties = discoveryPropertiesProvider != null
                ? discoveryPropertiesProvider.getIfAvailable() : null;
        if (discoveryProperties == null) {
            return new Properties();
        }
        try {
            Properties props = discoveryProperties.getNacosProperties();
            return props != null ? props : new Properties();
        } catch (Exception ex) {
            Properties props = new Properties();
            if (StringUtils.hasText(discoveryProperties.getServerAddr())) {
                props.put("serverAddr", discoveryProperties.getServerAddr());
            }
            if (StringUtils.hasText(discoveryProperties.getNamespace())) {
                props.put("namespace", discoveryProperties.getNamespace());
            }
            return props;
        }
    }

    private NamingService getNamingService() {
        NacosServiceManager serviceManager = serviceManagerProvider != null ? serviceManagerProvider.getIfAvailable() : null;
        if (serviceManager == null) {
            return null;
        }
        NamingService namingService = serviceManager.getNamingService();
        if (namingService != null) {
            triggerLazyConnectionScan(namingConnectionScanned);
        }
        return namingService;
    }

    private NamingMaintainService getNamingMaintainService() {
        NacosServiceManager serviceManager = serviceManagerProvider != null ? serviceManagerProvider.getIfAvailable() : null;
        if (serviceManager == null) {
            return null;
        }
        return serviceManager.getNamingMaintainService(resolveNacosProperties());
    }

    private void triggerLazyConnectionScan(AtomicBoolean scannedFlag) {
        if (connectionManagerProvider == null || !scannedFlag.compareAndSet(false, true)) {
            return;
        }
        try {
            NacosConnectionManager manager = connectionManagerProvider.getIfAvailable();
            if (manager != null && !manager.isDestroyed()) {
                manager.registerListeners();
            }
        } catch (Throwable ex) {
            log.debug("Lazy NacosConnectionManager listener scan skipped: {}", ex.getMessage());
        }
    }

    private String resolveGroupName(String groupName) {
        if (StringUtils.hasText(groupName)) {
            return groupName;
        }
        NacosDiscoveryProperties discoveryProperties = discoveryPropertiesProvider != null
                ? discoveryPropertiesProvider.getIfAvailable() : null;
        return discoveryProperties != null && StringUtils.hasText(discoveryProperties.getGroup())
                ? discoveryProperties.getGroup()
                : Constants.DEFAULT_GROUP;
    }

    /**
     * 容器关闭时统一受管自动释放所有未显式关闭的动态配置与实例订阅，防御内存与监听句柄泄露
     */
    @Override
    public void destroy() {
        for (AutoCloseable sub : activeSubscriptions) {
            try {
                sub.close();
            } catch (Exception ex) {
                log.warn("Error closing active Nacos subscription on destroy", ex);
            }
        }
        activeSubscriptions.clear();
    }

    /**
     * 获取当前处于活动受管状态的编程式订阅总数（配置订阅 + 实例订阅）
     *
     * @return 活动订阅数
     */
    public int getActiveSubscriptionCount() {
        return activeSubscriptions.size();
    }

    /**
     * 获取内部多格式配置解析引擎
     *
     * @return NacosConfigParser 实例
     */
    public NacosConfigParser getConfigParser() {
        return configParser;
    }

    private final class ManagedSubscription implements AutoCloseable {
        private final String dataId;
        private final String group;
        private final Listener listener;
        private final NacosSubscriptionDispatcher<String> dispatcher;
        private final AtomicBoolean closed = new AtomicBoolean(false);

        private ManagedSubscription(String dataId,
                                    String group,
                                    Listener listener,
                                    NacosSubscriptionDispatcher<String> dispatcher) {
            this.dataId = dataId;
            this.group = group;
            this.listener = listener;
            this.dispatcher = dispatcher;
        }

        @Override
        public void close() {
            if (closed.compareAndSet(false, true)) {
                dispatcher.close();
                activeSubscriptions.remove(this);
                removeConfigListener(dataId, group, listener);
            }
        }
    }

    private final class ManagedInstanceSubscription implements AutoCloseable {
        private final String serviceName;
        private final String group;
        private final List<String> clusters;
        private final EventListener listener;
        private final NacosSubscriptionDispatcher<List<Instance>> dispatcher;
        private final AtomicBoolean closed = new AtomicBoolean(false);

        private ManagedInstanceSubscription(String serviceName,
                                            String group,
                                            List<String> clusters,
                                            EventListener listener,
                                            NacosSubscriptionDispatcher<List<Instance>> dispatcher) {
            this.serviceName = serviceName;
            this.group = group;
            this.clusters = clusters;
            this.listener = listener;
            this.dispatcher = dispatcher;
        }

        @Override
        public void close() {
            if (closed.compareAndSet(false, true)) {
                dispatcher.close();
                activeSubscriptions.remove(this);
                unsubscribeInstances(serviceName, group, clusters, listener);
            }
        }
    }
}
