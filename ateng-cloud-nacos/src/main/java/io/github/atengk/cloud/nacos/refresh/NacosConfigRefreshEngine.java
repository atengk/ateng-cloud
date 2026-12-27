package io.github.atengk.cloud.nacos.refresh;

import com.alibaba.cloud.nacos.refresh.NacosConfigRefreshEvent;
import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.boot.core.util.ValidatorUtil;
import io.github.atengk.cloud.nacos.context.NacosContextBarrier;
import io.github.atengk.cloud.nacos.event.ConfigChangeItem;
import io.github.atengk.cloud.nacos.event.ConfigChangeType;
import io.github.atengk.cloud.nacos.event.SafeConfigRefreshEvent;
import io.github.atengk.cloud.nacos.event.SafeConfigRefreshFailureEvent;
import io.github.atengk.cloud.nacos.mask.ConfigMasker;
import io.github.atengk.cloud.nacos.metrics.NacosMetricsManager;
import io.github.atengk.cloud.nacos.properties.AtengNacosProperties;
import io.github.atengk.cloud.nacos.spi.NacosConfigChangeListener;
import jakarta.validation.ConstraintViolationException;
import jakarta.validation.NoProviderFoundException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.aop.framework.AopProxyUtils;
import org.springframework.beans.BeanUtils;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.BindException;
import org.springframework.boot.context.properties.bind.BindResult;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;
import org.springframework.cloud.context.environment.EnvironmentChangeEvent;
import org.springframework.cloud.context.properties.ConfigurationPropertiesRebinder;
import org.springframework.context.ApplicationContext;
import org.springframework.context.ApplicationContextAware;
import org.springframework.context.ApplicationEvent;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.ApplicationListener;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.AnnotationUtils;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.core.env.EnumerablePropertySource;
import org.springframework.core.env.Environment;
import org.springframework.core.env.PropertySource;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Nacos 现代配置中心安全动态热更核心引擎
 *
 * <p>微服务专属架构铁律落地：
 * <ul>
 *     <li><b>单例 Bean 状态绝对不可变</b>：严禁在 {@code @Service}/{@code @Repository} 等业务单例上标注 {@code @RefreshScope}，
 *     热更新仅增量重绑 {@code @ConfigurationProperties} 纯属性 POJO；</li>
 *     <li><b>串行化热更与预绑定前置校验</b>：依托 {@link ReentrantLock} 串行保护热更全流程；在正式生效前通过
 *     Spring {@link Binder} 对受影响 {@code @ConfigurationProperties} 构造影子副本预绑定并执行 JSR-303 校验（All-or-Nothing 原子拒收）；</li>
 *     <li><b>Last-Known Good 原子回滚守卫</b>：实现 {@link Ordered#LOWEST_PRECEDENCE} 紧随原生 {@link ConfigurationPropertiesRebinder}
 *     之后执行，即便外部 {@link EnvironmentChangeEvent} 已被原生重绑器先行写入脏值，一旦校验未通过立即基于上一次健康快照将受污染
 *     {@code @ConfigurationProperties} 单例原子回滚至 Last-Known Good 状态，且绝不推进快照基线；</li>
 *     <li><b>受管监听 SPI 过滤匹配</b>：支持注册 {@link NacosConfigChangeListener}，按属性段边界精准过滤与顺序执行；</li>
 *     <li><b>强类型安全事件通知与双错不吞并</b>：发布 {@link SafeConfigRefreshEvent}，任何监听器或事件发布异常均链式归集（{@code addSuppressed}）并广播 {@link SafeConfigRefreshFailureEvent}；</li>
 *     <li><b>全链路上下文隔离屏障与敏感脱敏</b>：依托 {@link NacosContextBarrier} 维持上下文纯净，并对审计日志、失败事件及监控记录执行敏感凭据脱敏。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-27
 */
public class NacosConfigRefreshEngine
        implements SmartInitializingSingleton, ApplicationListener<ApplicationEvent>, ApplicationContextAware, Ordered {

    private static final Logger log = LoggerFactory.getLogger(NacosConfigRefreshEngine.class);

    public static final String MDC_TRACE_ID_KEY = NacosContextBarrier.MDC_TRACE_ID_KEY;

    /**
     * NacosConfigRefreshEvent 与后续 EnvironmentChangeEvent 关联的最大时间窗（毫秒），防止陈旧上下文串染无关事件
     */
    private static final long PENDING_SOURCE_TTL_MS = 30_000L;

    private final Environment environment;
    private final ApplicationEventPublisher eventPublisher;
    private final ObjectProvider<List<NacosConfigChangeListener>> listenersProvider;
    private final ObjectProvider<ConfigurationPropertiesRebinder> rebinderProvider;
    private final AtengNacosProperties properties;
    private final ObjectProvider<NacosMetricsManager> metricsManagerProvider;

    /**
     * 热更串行互斥锁（使用 ReentrantLock 杜绝 JDK 21+ 虚拟线程 Carrier Pinning）
     */
    private final ReentrantLock refreshLock = new ReentrantLock();

    /**
     * Last-Known Good 属性快照缓存（配置属性键 -> 上一次通过校验的环境值），
     * 用于精确计算变更明细及校验失败时的原子回滚基线
     */
    private final Map<String, Object> propertySnapshot = new ConcurrentHashMap<>();

    /**
     * 待消费的 Nacos 数据源上下文（收到 EnvironmentChangeEvent 后原子消费清空，防止跨无关事件串染）
     */
    private final AtomicReference<PendingRefreshSource> pendingRefreshSource = new AtomicReference<>();

    /**
     * 最近一次热更执行状态记录（供 Actuator 运维端点读取展示）
     */
    private volatile RefreshRecord lastRefreshRecord;

    private volatile ApplicationContext applicationContext;

    @Override
    public int getOrder() {
        // 排在解密守卫与 Spring Cloud 原生 ConfigurationPropertiesRebinder 之后执行，
        // 以便对原生重绑结果实施最终 JSR-303 审计与 Last-Known Good 原子回滚守卫
        return Ordered.LOWEST_PRECEDENCE;
    }

    @Override
    public void setApplicationContext(@Nullable ApplicationContext applicationContext) {
        this.applicationContext = applicationContext;
    }

    public NacosConfigRefreshEngine(Environment environment,
                                    ApplicationEventPublisher eventPublisher,
                                    ObjectProvider<List<NacosConfigChangeListener>> listenersProvider,
                                    ObjectProvider<ConfigurationPropertiesRebinder> rebinderProvider,
                                    AtengNacosProperties properties) {
        this(environment, eventPublisher, listenersProvider, rebinderProvider, properties, ofNullable(null));
    }

    public NacosConfigRefreshEngine(Environment environment,
                                    ApplicationEventPublisher eventPublisher,
                                    ObjectProvider<List<NacosConfigChangeListener>> listenersProvider,
                                    ObjectProvider<ConfigurationPropertiesRebinder> rebinderProvider,
                                    AtengNacosProperties properties,
                                    ObjectProvider<NacosMetricsManager> metricsManagerProvider) {
        this.environment = environment;
        this.eventPublisher = eventPublisher;
        this.listenersProvider = listenersProvider;
        this.rebinderProvider = rebinderProvider;
        this.properties = properties;
        this.metricsManagerProvider = metricsManagerProvider;
    }

    public NacosConfigRefreshEngine(Environment environment,
                                    ApplicationEventPublisher eventPublisher,
                                    List<NacosConfigChangeListener> listeners,
                                    ConfigurationPropertiesRebinder rebinder,
                                    AtengNacosProperties properties) {
        this(environment, eventPublisher, ofNullable(listeners), ofNullable(rebinder), properties, ofNullable(null));
    }

    public NacosConfigRefreshEngine(Environment environment,
                                    ApplicationEventPublisher eventPublisher,
                                    List<NacosConfigChangeListener> listeners,
                                    ConfigurationPropertiesRebinder rebinder,
                                    AtengNacosProperties properties,
                                    NacosMetricsManager metricsManager) {
        this(environment, eventPublisher, ofNullable(listeners), ofNullable(rebinder), properties, ofNullable(metricsManager));
    }

    private static <T> ObjectProvider<T> ofNullable(T value) {
        return new ObjectProvider<>() {
            @Override
            public T getObject(Object... args) {
                return value;
            }

            @Override
            public T getIfAvailable() {
                return value;
            }

            @Override
            public T getIfUnique() {
                return value;
            }

            @Override
            public T getObject() {
                return value;
            }
        };
    }

    @Override
    public void afterSingletonsInstantiated() {
        // 捕获初始配置基线快照（安全兼容未解析占位符）
        capturePropertySnapshot();
        log.info("[ateng-cloud-nacos] 初始配置属性快照采集完成，共纳管 {} 个配置项", propertySnapshot.size());
    }

    @Override
    public void onApplicationEvent(ApplicationEvent event) {
        // 1. 捕获 Nacos 原生刷新事件以暂存 dataId 与 group 上下文
        if (event instanceof NacosConfigRefreshEvent nacosEvent) {
            pendingRefreshSource.set(new PendingRefreshSource(
                    nacosEvent.getDataId(), nacosEvent.getGroup(), System.currentTimeMillis()));
            log.debug("[ateng-cloud-nacos] 侦测到 NacosConfigRefreshEvent [DataId: '{}', Group: '{}']",
                    nacosEvent.getDataId(), nacosEvent.getGroup());
            return;
        }

        // 2. 捕获 Spring Cloud 标准 EnvironmentChangeEvent 并原子消费暂存上下文，驱动安全热更流程
        if (event instanceof EnvironmentChangeEvent envEvent) {
            Set<String> keys = envEvent.getKeys();
            if (keys == null || keys.isEmpty()) {
                return;
            }
            PendingRefreshSource source = pendingRefreshSource.getAndSet(null);
            String dataId = null;
            String group = null;
            if (source != null && (System.currentTimeMillis() - source.timestampMs()) <= PENDING_SOURCE_TTL_MS) {
                dataId = source.dataId();
                group = source.group();
            }
            log.info("[ateng-cloud-nacos] 捕获配置变更事件 EnvironmentChangeEvent，受影响键集: {}", keys);
            refreshConfig(keys, dataId, group);
        }
    }

    /**
     * 触发针对指定属性键集合的安全配置热更新
     *
     * @param changedKeys 发生变更的属性键名集合
     * @return 发布的强类型安全配置刷新事件
     */
    public SafeConfigRefreshEvent refreshConfig(Set<String> changedKeys) {
        return refreshConfig(changedKeys, null, null);
    }

    /**
     * 触发针对指定属性键集合的安全配置热更新，并关联 Nacos Data ID 与 Group
     *
     * @param changedKeys 发生变更的属性键名集合
     * @param dataId      Nacos 配置集唯一标识
     * @param group       Nacos 配置分组名
     * @return 发布的强类型安全配置刷新事件
     */
    public SafeConfigRefreshEvent refreshConfig(Set<String> changedKeys, String dataId, String group) {
        if (changedKeys == null || changedKeys.isEmpty()) {
            return new SafeConfigRefreshEvent(this, dataId, group, Collections.emptySet(), Collections.emptyMap(), "");
        }

        if (properties != null && properties.getConfig() != null && !properties.getConfig().isEnabled()) {
            log.debug("[ateng-cloud-nacos] Nacos 配置中心治理增强未启用，跳过安全热更执行。");
            return new SafeConfigRefreshEvent(this, dataId, group, Collections.emptySet(), Collections.emptyMap(), "");
        }

        String effectiveGroup = StringUtils.hasText(group) ? group :
                (properties != null && properties.getConfig() != null && StringUtils.hasText(properties.getConfig().getDefaultGroup())
                        ? properties.getConfig().getDefaultGroup() : "DEFAULT_GROUP");

        // 1. 依托全链路上下文隔离屏障统一捕获、注入与对称恢复
        return NacosContextBarrier.callWithTrace(traceId -> {
            refreshLock.lock();
            long startTime = System.currentTimeMillis();
            boolean anyError = false;
            String errorMessage = null;

            try {
                // 2. 靶向筛选受影响的 @ConfigurationProperties Bean，执行影子预绑定 + 重绑 + 活体校验与失败原子回滚
                rebindAndValidateConfigurationProperties(changedKeys);

                // 3. 校验全部通过后，计算变更明细并推进 Last-Known Good 属性快照基线
                Map<String, ConfigChangeItem> changeDetails = computeChangeDetailsAndAdvanceSnapshot(changedKeys);

                // 4. 构建强类型事件
                SafeConfigRefreshEvent event = new SafeConfigRefreshEvent(
                        this, dataId, effectiveGroup, changedKeys, changeDetails, traceId);

                log.info("[ateng-cloud-nacos] 开始广播配置安全热更 [DataId: '{}', Group: '{}', TraceId: '{}', ChangedCount: {}]",
                        dataId != null ? dataId : "-", effectiveGroup, traceId, changedKeys.size());

                // 审计日志打印（对敏感属性严格执行星号脱敏）
                for (ConfigChangeItem item : changeDetails.values()) {
                    log.debug("[ateng-cloud-nacos] 配置变更明细 [TraceId: '{}']: key={}, oldValue={}, newValue={}, type={}",
                            traceId, item.getKey(), item.getMaskedOldValue(), item.getMaskedNewValue(), item.getChangeType());
                }

                // 5. 调度 NacosConfigChangeListener SPI 监听器（构筑强隔离异常捕获屏障）
                Throwable listenerError = dispatchToListeners(event);

                // 6. 发布 Spring 原生强类型事件，支持 @EventListener 响应
                Throwable eventError = publishSafeEvent(event);

                // 7. 聚合监听器与事件发布异常（双错不吞并，链式 addSuppressed 保留完整根因并脱敏错误文案）
                if (listenerError != null || eventError != null) {
                    anyError = true;
                    Throwable primaryError;
                    String rawMessage;
                    if (listenerError != null && eventError != null) {
                        listenerError.addSuppressed(eventError);
                        primaryError = listenerError;
                        rawMessage = "One or more NacosConfigChangeListener failed: " + listenerError.getMessage()
                                + "; and SafeConfigRefreshEvent publication encountered errors: " + eventError.getMessage();
                    } else if (listenerError != null) {
                        primaryError = listenerError;
                        rawMessage = "One or more NacosConfigChangeListener failed: " + listenerError.getMessage();
                    } else {
                        primaryError = eventError;
                        rawMessage = "SafeConfigRefreshEvent publication encountered errors: " + eventError.getMessage();
                    }
                    errorMessage = ConfigMasker.maskMessage(rawMessage);
                    publishFailureEvent(dataId, effectiveGroup, changedKeys, errorMessage, primaryError, traceId);
                }

                log.info("[ateng-cloud-nacos] 配置安全热更新执行完成 [TraceId: '{}', ChangedKeys: {}]", traceId, changedKeys);
                return event;
            } catch (Throwable t) {
                anyError = true;
                String rawError = t.getMessage() != null ? t.getMessage() : t.getClass().getSimpleName();
                errorMessage = ConfigMasker.maskMessage(rawError);
                log.error("[ateng-cloud-nacos] 配置安全热更新执行异常（快照基线已保持 Last-Known Good） [TraceId: '{}', DataId: '{}', Group: '{}']: {}",
                        traceId, dataId, effectiveGroup, errorMessage, t);
                publishFailureEvent(dataId, effectiveGroup, changedKeys, errorMessage, t, traceId);
                return new SafeConfigRefreshEvent(this, dataId, effectiveGroup, changedKeys, Collections.emptyMap(), traceId);
            } finally {
                try {
                    long durationMs = System.currentTimeMillis() - startTime;
                    this.lastRefreshRecord = new RefreshRecord(
                            traceId, System.currentTimeMillis(), changedKeys.size(), changedKeys, !anyError, errorMessage, durationMs);

                    // 8. 向 Micrometer 上报监控标尺与耗时 Timer
                    if (metricsManagerProvider != null) {
                        NacosMetricsManager metrics = metricsManagerProvider.getIfAvailable();
                        if (metrics != null) {
                            if (anyError) {
                                metrics.recordRefreshFailure(durationMs, errorMessage);
                            } else {
                                metrics.recordRefreshSuccess(durationMs, changedKeys.size());
                            }
                        }
                    }
                } finally {
                    if (refreshLock.isHeldByCurrentThread()) {
                        refreshLock.unlock();
                    }
                }
            }
        });
    }

    /**
     * 预绑定校验 -> 正式重绑 -> 活体 JSR-303 校验 -> 失败时原子回滚至 Last-Known Good
     */
    private void rebindAndValidateConfigurationProperties(Set<String> changedKeys) {
        List<ConfigPropertiesTarget> targets = resolveTargetConfigurationBeans(changedKeys);

        // 阶段一：All-or-Nothing 影子预绑定校验（在调用 rebinder.rebind() 前拦截非法值与类型转换错误）
        try {
            preBindAndValidateShadowCopies(targets);
        } catch (Throwable ex) {
            // 若本次热更来自 EnvironmentChangeEvent，原生 ConfigurationPropertiesRebinder 可能已先行将脏值写入活体 Bean，
            // 此处必须立即基于 Last-Known Good 快照对受影响活体 Bean 执行原子回滚
            rollbackBeansToLastKnownGood(targets);
            throw ex;
        }

        // 阶段二：执行 @ConfigurationProperties 正式增量重绑
        ConfigurationPropertiesRebinder rebinder = rebinderProvider != null ? rebinderProvider.getIfAvailable() : null;
        if (rebinder != null) {
            try {
                rebinder.rebind();
                log.debug("[ateng-cloud-nacos] ConfigurationPropertiesRebinder 已完成所有 @ConfigurationProperties 属性增量重绑");
            } catch (Exception ex) {
                rollbackBeansToLastKnownGood(targets);
                throw new IllegalStateException("ConfigurationProperties rebinding failed: " + ex.getMessage(), ex);
            }
        }

        // 阶段三：对目标活体 @ConfigurationProperties 单例执行最终 JSR-303 兜底校验（覆盖无法预创建副本及外部直接变更的 Bean）
        try {
            validateLiveConfigurationPropertiesBeans(targets);
        } catch (Throwable ex) {
            rollbackBeansToLastKnownGood(targets);
            throw ex;
        }
    }

    /**
     * 解析本次变更关联的 @ConfigurationProperties 目标列表：
     * 优先精准匹配前缀命中的 Bean；若无任何前缀命中则降级扫描全部 @ConfigurationProperties Bean 作为全局兜底防线。
     */
    private List<ConfigPropertiesTarget> resolveTargetConfigurationBeans(Set<String> changedKeys) {
        ApplicationContext ctx = this.applicationContext;
        if (ctx == null) {
            return Collections.emptyList();
        }
        Map<String, Object> configBeans = ctx.getBeansWithAnnotation(ConfigurationProperties.class);
        if (configBeans.isEmpty()) {
            return Collections.emptyList();
        }

        List<ConfigPropertiesTarget> allTargets = new ArrayList<>(configBeans.size());
        List<ConfigPropertiesTarget> matchedTargets = new ArrayList<>();

        for (Map.Entry<String, Object> entry : configBeans.entrySet()) {
            String beanName = entry.getKey();
            Object bean = entry.getValue();
            if (bean == null) {
                continue;
            }
            Object unwrapped = AopProxyUtils.getSingletonTarget(bean);
            Object targetBean = unwrapped != null ? unwrapped : bean;
            Class<?> targetClass = targetBean.getClass();
            ConfigurationProperties annotation = AnnotationUtils.findAnnotation(targetClass, ConfigurationProperties.class);
            String prefix = resolvePrefix(annotation);
            boolean matched = StringUtils.hasText(prefix) && anyKeyMatchesPrefix(changedKeys, prefix);
            ConfigPropertiesTarget target = new ConfigPropertiesTarget(beanName, targetBean, targetClass, prefix, matched);
            allTargets.add(target);
            if (matched) {
                matchedTargets.add(target);
            }
        }

        return matchedTargets.isEmpty() ? allTargets : matchedTargets;
    }

    /**
     * 使用 Spring {@link Binder} 对受影响配置类构造全新影子副本（兼容 POJO / Java record / @ConstructorBinding）
     * 并执行 JSR-303 与自定义边界预检，任一失败即整批拒收（All-or-Nothing）。
     */
    private void preBindAndValidateShadowCopies(List<ConfigPropertiesTarget> targets) {
        if (targets.isEmpty() || environment == null) {
            return;
        }
        Binder envBinder = Binder.get(environment);
        for (ConfigPropertiesTarget target : targets) {
            if (!target.matchedByChangedKeys() || !StringUtils.hasText(target.prefix())) {
                continue;
            }
            Object shadowCopy;
            try {
                BindResult<?> result = envBinder.bind(target.prefix(), Bindable.of(target.targetClass()));
                if (!result.isBound()) {
                    continue;
                }
                shadowCopy = result.get();
            } catch (BindException ex) {
                // 无法构造目标类实例（如缺失无参构造或非静态内部类）时降级交给重绑后活体校验，避免误伤；
                // 但若是实际字段类型转换或属性绑定错误，则立即 Fail-Fast 阻断
                if (isInstantiationOnlyError(ex)) {
                    log.debug("[ateng-cloud-nacos] @ConfigurationProperties Bean '{}' [{}] 无法直接构造影子副本，降级为活体校验: {}",
                            target.beanName(), target.targetClass().getName(), ex.getMessage());
                    continue;
                }
                throw new IllegalStateException(
                        String.format("@ConfigurationProperties bean '%s' [%s] pre-bind validation failed: %s",
                                target.beanName(), target.targetClass().getName(), ex.getMessage()),
                        ex);
            } catch (Exception ex) {
                log.debug("[ateng-cloud-nacos] 影子副本构建跳过 [Bean: '{}']: {}", target.beanName(), ex.getMessage());
                continue;
            }

            if (shadowCopy != null) {
                validateBeanConstraints(target.beanName(), shadowCopy);
                if (shadowCopy instanceof AtengNacosProperties nacosProps) {
                    try {
                        nacosProps.validate();
                    } catch (IllegalArgumentException ex) {
                        throw new IllegalStateException(
                                String.format("@ConfigurationProperties bean '%s' [%s] boundary validation failed: %s",
                                        target.beanName(), target.targetClass().getName(), ex.getMessage()),
                                ex);
                    }
                }
            }
        }
    }

    /**
     * 对受管 @ConfigurationProperties 活体单例执行 JSR-303 约束兜底校验
     */
    private void validateLiveConfigurationPropertiesBeans(List<ConfigPropertiesTarget> targets) {
        if (targets.isEmpty()) {
            return;
        }
        boolean validationProviderAvailable = true;
        for (ConfigPropertiesTarget target : targets) {
            if (validationProviderAvailable && !validateBeanConstraints(target.beanName(), target.targetBean())) {
                // 运行时未引入 Jakarta Bean Validation 实现：仅跳过后续 JSR-303 校验，仍继续执行 AtengNacosProperties 边界自检
                validationProviderAvailable = false;
            }
            if (target.matchedByChangedKeys() && target.targetBean() instanceof AtengNacosProperties nacosProps) {
                try {
                    nacosProps.validate();
                } catch (IllegalArgumentException ex) {
                    throw new IllegalStateException(
                            String.format("@ConfigurationProperties bean '%s' [%s] boundary validation failed: %s",
                                    target.beanName(), target.targetClass().getName(), ex.getMessage()),
                            ex);
                }
            }
        }
    }

    /**
     * 执行单 Bean JSR-303 校验
     *
     * @return true 表示校验已执行且通过；false 表示运行时缺少 Jakarta Validation Provider 已跳过
     */
    private boolean validateBeanConstraints(String beanName, Object bean) {
        try {
            ValidatorUtil.validate(bean);
            return true;
        } catch (BusinessException | ConstraintViolationException ex) {
            throw new IllegalStateException(
                    String.format("@ConfigurationProperties bean '%s' [%s] JSR-303 validation failed: %s",
                            beanName, bean.getClass().getName(), ex.getMessage()),
                    ex);
        } catch (NoProviderFoundException ex) {
            log.debug("[ateng-cloud-nacos] 当前运行环境未引入 Jakarta Bean Validation 实现，跳过 JSR-303 兜底校验: {}",
                    ex.getMessage());
            return false;
        }
    }

    /**
     * 当预绑定、重绑或活体校验失败时，依托 Last-Known Good 属性快照原子回滚受影响的活体 @ConfigurationProperties 单例
     */
    private void rollbackBeansToLastKnownGood(List<ConfigPropertiesTarget> targets) {
        if (targets.isEmpty()) {
            return;
        }
        Map<String, Object> snapshotCopy = new HashMap<>(propertySnapshot);
        Binder snapshotBinder = new Binder(new MapConfigurationPropertySource(snapshotCopy));
        for (ConfigPropertiesTarget target : targets) {
            if (!target.matchedByChangedKeys() || !StringUtils.hasText(target.prefix())) {
                continue;
            }
            if (target.targetClass().isRecord()) {
                log.debug("[ateng-cloud-nacos] @ConfigurationProperties Bean '{}' 为不可变 Record 类型，无需原位属性回滚",
                        target.beanName());
                continue;
            }
            try {
                // 1. 通过 Last-Known Good 快照绑定全新实例并整体覆盖回写（同步撤销新增脏字段与篡改字段）
                Object restored = snapshotBinder.bindOrCreate(target.prefix(), Bindable.of(target.targetClass()));
                BeanUtils.copyProperties(restored, target.targetBean());
                log.warn("[ateng-cloud-nacos] 已将受污染的 @ConfigurationProperties Bean '{}' [prefix='{}'] 原子回滚至 Last-Known Good 快照",
                        target.beanName(), target.prefix());
            } catch (Exception ex) {
                try {
                    // 2. 兜底：若目标类型无法直接新建副本，则直接在既有活体单例上原位重绑 Last-Known Good 快照
                    snapshotBinder.bind(target.prefix(), Bindable.ofInstance(target.targetBean()));
                    log.warn("[ateng-cloud-nacos] 已通过原位重绑将 @ConfigurationProperties Bean '{}' [prefix='{}'] 回滚至 Last-Known Good 快照",
                            target.beanName(), target.prefix());
                } catch (Exception fallbackEx) {
                    log.error("[ateng-cloud-nacos] 回滚 @ConfigurationProperties Bean '{}' [prefix='{}'] 失败: {}",
                            target.beanName(), target.prefix(), ConfigMasker.maskMessage(fallbackEx.getMessage()), fallbackEx);
                }
            }
        }
    }

    private static boolean isInstantiationOnlyError(Throwable ex) {
        Throwable cur = ex;
        while (cur != null) {
            if (cur instanceof InstantiationException
                    || cur instanceof NoSuchMethodException
                    || cur instanceof IllegalAccessException) {
                return true;
            }
            cur = cur.getCause();
        }
        return false;
    }

    private static String resolvePrefix(@Nullable ConfigurationProperties annotation) {
        if (annotation == null) {
            return "";
        }
        return StringUtils.hasText(annotation.prefix()) ? annotation.prefix().trim() : annotation.value().trim();
    }

    private static boolean anyKeyMatchesPrefix(Set<String> changedKeys, String prefix) {
        String canonicalPrefix = canonicalizeRelaxedName(prefix);
        if (!StringUtils.hasText(canonicalPrefix)) {
            return false;
        }
        for (String key : changedKeys) {
            if (!StringUtils.hasText(key)) {
                continue;
            }
            String canonicalKey = canonicalizeRelaxedName(key);
            if (canonicalKey.equals(canonicalPrefix)
                    || canonicalKey.startsWith(canonicalPrefix + ".")
                    || canonicalKey.startsWith(canonicalPrefix + "[")) {
                return true;
            }
        }
        return false;
    }

    /**
     * 将属性名按 Spring 宽松绑定规则归一化（逐段小写并剔除连字符与下划线，保留点号与数组括号边界）
     */
    private static String canonicalizeRelaxedName(String name) {
        String trimmed = name.trim();
        StringBuilder sb = new StringBuilder(trimmed.length());
        for (int i = 0; i < trimmed.length(); i++) {
            char ch = trimmed.charAt(i);
            if (ch == '-' || ch == '_') {
                continue;
            }
            sb.append(Character.toLowerCase(ch));
        }
        return sb.toString();
    }

    private void publishFailureEvent(String dataId, String group, Set<String> changedKeys,
                                     String errorMessage, @Nullable Throwable cause, String traceId) {
        if (eventPublisher == null) {
            return;
        }
        try {
            String safeMessage = ConfigMasker.maskMessage(errorMessage);
            SafeConfigRefreshFailureEvent failureEvent = new SafeConfigRefreshFailureEvent(
                    this, dataId, group, changedKeys, safeMessage, cause, traceId);
            eventPublisher.publishEvent(failureEvent);
            log.info("[ateng-cloud-nacos] 已广播配置安全热更失败领域事件 SafeConfigRefreshFailureEvent [TraceId: '{}', Error: '{}']",
                    traceId, safeMessage);
        } catch (Throwable t) {
            log.error("[ateng-cloud-nacos] 发布 SafeConfigRefreshFailureEvent 异常: {}", t.getMessage(), t);
        }
    }

    /**
     * 精确计算新旧值对比并同步推进 Last-Known Good 属性快照（仅在全部校验通过后调用）
     */
    private Map<String, ConfigChangeItem> computeChangeDetailsAndAdvanceSnapshot(Set<String> changedKeys) {
        Map<String, ConfigChangeItem> details = new LinkedHashMap<>();
        for (String key : changedKeys) {
            if (!StringUtils.hasText(key)) {
                continue;
            }
            Object oldValue = propertySnapshot.get(key);
            Object newValue = safeGetProperty(key);

            ConfigChangeType changeType;
            if (oldValue == null && newValue != null) {
                changeType = ConfigChangeType.ADDED;
            } else if (oldValue != null && newValue == null) {
                changeType = ConfigChangeType.DELETED;
            } else {
                changeType = ConfigChangeType.MODIFIED;
            }

            details.put(key, new ConfigChangeItem(key, oldValue, newValue, changeType));

            // 更新 Last-Known Good 内存快照
            if (newValue != null) {
                propertySnapshot.put(key, newValue);
            } else {
                propertySnapshot.remove(key);
            }
        }
        return details;
    }

    /**
     * 安全读取环境属性值：当包含未解析占位符（如 {@code ${MISSING_VAR}}）抛出 {@link IllegalArgumentException} 时，
     * 自动降级返回 PropertySource 中的原始字面量，防止单个悬空占位符击穿全量快照或热更链路。
     */
    @Nullable
    private Object safeGetProperty(String key) {
        if (environment == null || !StringUtils.hasText(key)) {
            return null;
        }
        try {
            return environment.getProperty(key);
        } catch (IllegalArgumentException ex) {
            Object raw = resolveRawProperty(key);
            log.debug("[ateng-cloud-nacos] 读取配置项 '{}' 时存在未解析占位符，已安全降级为原始值: {}", key, ex.getMessage());
            return raw;
        }
    }

    @Nullable
    private Object resolveRawProperty(String key) {
        if (!(environment instanceof ConfigurableEnvironment configurableEnvironment)) {
            return null;
        }
        for (PropertySource<?> propertySource : configurableEnvironment.getPropertySources()) {
            Object raw = propertySource.getProperty(key);
            if (raw != null) {
                return raw;
            }
        }
        return null;
    }

    /**
     * 调度 SPI 监听器并构筑异常隔离屏障
     *
     * @param event 刷新事件
     * @return 若监听器执行抛错返回捕获的异常根因（若有多个监听器抛错则通过 addSuppressed 链式归集），全部成功返回 null
     */
    private Throwable dispatchToListeners(SafeConfigRefreshEvent event) {
        List<NacosConfigChangeListener> sortedListeners = getListeners();
        if (sortedListeners.isEmpty()) {
            return null;
        }

        Throwable aggregatedError = null;
        for (NacosConfigChangeListener listener : sortedListeners) {
            if (listener == null) {
                continue;
            }
            String prefix = listener.getPrefix();
            if (event.containsPrefix(prefix)) {
                try {
                    listener.onConfigChange(event);
                } catch (Throwable t) {
                    if (aggregatedError == null) {
                        aggregatedError = t;
                    } else {
                        aggregatedError.addSuppressed(t);
                    }
                    log.error("[ateng-cloud-nacos] 配置热更监听器执行异常 [Listener: {}, Prefix: '{}'], 已隔离拦截: {}",
                            listener.getClass().getName(), prefix, ConfigMasker.maskMessage(t.getMessage()), t);
                }
            } else {
                log.trace("[ateng-cloud-nacos] 监听器 '{}' 前缀 '{}' 与变更集无交集，跳过调用",
                        listener.getClass().getSimpleName(), prefix);
            }
        }
        return aggregatedError;
    }

    /**
     * 获取按优先级排序的受管监听器列表
     */
    public List<NacosConfigChangeListener> getListeners() {
        if (listenersProvider == null) {
            return Collections.emptyList();
        }
        List<NacosConfigChangeListener> listeners = listenersProvider.getIfAvailable();
        if (listeners == null || listeners.isEmpty()) {
            return Collections.emptyList();
        }

        List<NacosConfigChangeListener> sortedListeners = new ArrayList<>(listeners);
        sortedListeners.sort((l1, l2) -> {
            int o1 = l1 != null ? l1.getOrder() : 0;
            int o2 = l2 != null ? l2.getOrder() : 0;
            return Integer.compare(o1, o2);
        });
        return Collections.unmodifiableList(sortedListeners);
    }

    /**
     * 发布 Spring 强类型事件
     *
     * @param event 待发布的配置安全热更事件
     * @return 捕获的异常（null 表示正常发布完成）
     */
    private Throwable publishSafeEvent(SafeConfigRefreshEvent event) {
        if (eventPublisher == null) {
            return null;
        }
        try {
            eventPublisher.publishEvent(event);
            return null;
        } catch (Throwable t) {
            log.error("[ateng-cloud-nacos] 发布 SafeConfigRefreshEvent 事件时捕获异常: {}",
                    ConfigMasker.maskMessage(t.getMessage()), t);
            return t;
        }
    }

    /**
     * 捕获当前环境的所有可枚举属性快照（容错跳过悬空未解析占位符）
     */
    public void capturePropertySnapshot() {
        if (!(environment instanceof ConfigurableEnvironment configurableEnvironment)) {
            return;
        }
        for (PropertySource<?> propertySource : configurableEnvironment.getPropertySources()) {
            if (propertySource instanceof EnumerablePropertySource<?> enumerableSource) {
                for (String name : enumerableSource.getPropertyNames()) {
                    if (name != null && !propertySnapshot.containsKey(name)) {
                        Object val = safeGetProperty(name);
                        if (val != null) {
                            propertySnapshot.put(name, val);
                        }
                    }
                }
            }
        }
    }

    /**
     * 获取当前属性快照（只读视图）
     */
    public Map<String, Object> getPropertySnapshot() {
        return Collections.unmodifiableMap(propertySnapshot);
    }

    /**
     * 获取最近一次热更执行记录
     */
    @Nullable
    public RefreshRecord getLastRefreshRecord() {
        return lastRefreshRecord;
    }

    private record PendingRefreshSource(@Nullable String dataId, @Nullable String group, long timestampMs) {
    }

    private record ConfigPropertiesTarget(String beanName,
                                          Object targetBean,
                                          Class<?> targetClass,
                                          String prefix,
                                          boolean matchedByChangedKeys) {
    }

    /**
     * 最近一次配置热更执行明细记录
     */
    public static class RefreshRecord {

        private final String traceId;
        private final long timestamp;
        private final int changedKeysCount;
        private final Set<String> changedKeys;
        private final boolean success;
        private final String error;
        private final long durationMs;

        public RefreshRecord(String traceId,
                             long timestamp,
                             int changedKeysCount,
                             Set<String> changedKeys,
                             boolean success,
                             @Nullable String error,
                             long durationMs) {
            this.traceId = traceId;
            this.timestamp = timestamp;
            this.changedKeysCount = changedKeysCount;
            this.changedKeys = changedKeys != null ? Collections.unmodifiableSet(changedKeys) : Collections.emptySet();
            this.success = success;
            this.error = error;
            this.durationMs = durationMs;
        }

        public String getTraceId() {
            return traceId;
        }

        public long getTimestamp() {
            return timestamp;
        }

        public int getChangedKeysCount() {
            return changedKeysCount;
        }

        public Set<String> getChangedKeys() {
            return changedKeys;
        }

        public boolean isSuccess() {
            return success;
        }

        @Nullable
        public String getError() {
            return error;
        }

        public long getDurationMs() {
            return durationMs;
        }
    }
}
