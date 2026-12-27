package io.github.atengk.cloud.sentinel.datasource;

import com.alibaba.csp.sentinel.command.handler.ModifyParamFlowRulesCommandHandler;
import com.alibaba.csp.sentinel.datasource.Converter;
import com.alibaba.csp.sentinel.datasource.ReadableDataSource;
import com.alibaba.csp.sentinel.datasource.WritableDataSource;
import com.alibaba.csp.sentinel.property.SentinelProperty;
import com.alibaba.csp.sentinel.slots.block.authority.AuthorityRule;
import com.alibaba.csp.sentinel.slots.block.authority.AuthorityRuleManager;
import com.alibaba.csp.sentinel.slots.block.degrade.DegradeRule;
import com.alibaba.csp.sentinel.slots.block.degrade.DegradeRuleManager;
import com.alibaba.csp.sentinel.slots.block.flow.FlowRule;
import com.alibaba.csp.sentinel.slots.block.flow.FlowRuleManager;
import com.alibaba.csp.sentinel.slots.block.flow.param.ParamFlowRule;
import com.alibaba.csp.sentinel.slots.block.flow.param.ParamFlowRuleManager;
import com.alibaba.csp.sentinel.slots.system.SystemRule;
import com.alibaba.csp.sentinel.slots.system.SystemRuleManager;
import com.alibaba.csp.sentinel.transport.util.WritableDataSourceRegistry;
import com.alibaba.nacos.api.config.ConfigService;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.atengk.cloud.sentinel.properties.AtengSentinelNacosRuleProperties;
import io.github.atengk.cloud.sentinel.properties.AtengSentinelPropertiesValidator;
import io.github.atengk.cloud.sentinel.util.SentinelMaskingUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.core.env.Environment;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Properties;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

/**
 * Sentinel Nacos 5 大规则全家桶受管动态订阅与双向持久化聚合管理器（Managed Nacos Rule Engine）
 *
 * <p>核心架构保障：
 * <ul>
 *     <li><b>5 大规则约定订阅</b>：按 {@code ${prefix}-{type}.json} 自动订阅 Flow、Degrade、ParamFlow、System、Authority 规则；</li>
 *     <li><b>四级参数继承与共享客户端</b>：复用 {@link DefaultNacosDataSourceFactory} 单一共享 {@link ConfigService} 与零明文凭据日志；</li>
 *     <li><b>全量语义校验 + 空推送防误清空守卫</b>：委托 {@link SentinelRuleValidator} 堵死 5 类规则（含 {@code SystemRule} 全量失效缺陷），
 *     默认拦截将已有非空运行规则清空为空白/{@code []} 的误操作；</li>
 *     <li><b>本地 Failover 快照</b>：推送成功后自动原子落盘纯 JSON，冷启动 Nacos 不可达时自动回放 Last-Known-Good；</li>
 *     <li><b>可选 Dashboard 双向回写 Nacos</b>：开启 {@code writable-enabled=true} 后自动注册 5 类 {@link WritableDataSource}，
 *     并在容器销毁时对称注销全部已注册回写器与已建数据源。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-29
 */
public class SentinelNacosRuleSubscriber implements InitializingBean, DisposableBean {

    private static final Logger log = LoggerFactory.getLogger(SentinelNacosRuleSubscriber.class);

    private final AtengSentinelNacosRuleProperties properties;
    private final NacosDataSourceFactory dataSourceFactory;
    private final ObjectProvider<ObjectMapper> objectMapperProvider;
    private final String defaultAppName;
    private final Environment environment;

    private final List<ReadableDataSource<?, ?>> dataSources = new CopyOnWriteArrayList<>();
    private final List<ManagedNacosRuleDataSource<?>> managedDataSources = new CopyOnWriteArrayList<>();
    private final List<Runnable> writableCleanupActions = new CopyOnWriteArrayList<>();
    private final AtomicLong failSafeCount = new AtomicLong(0);
    private final AtomicReference<String> lastFailSafeError = new AtomicReference<>();
    private final AtomicReference<BiConsumer<String, String>> failSafeObserver = new AtomicReference<>();

    private volatile String resolvedDataIdPrefix;
    private volatile SentinelLocalSnapshotStore localSnapshotStore;
    private volatile boolean writableRegistered;

    public SentinelNacosRuleSubscriber(
            AtengSentinelNacosRuleProperties properties,
            NacosDataSourceFactory dataSourceFactory,
            ObjectProvider<ObjectMapper> objectMapperProvider,
            String defaultAppName) {
        this(properties, dataSourceFactory, objectMapperProvider, defaultAppName, null);
    }

    public SentinelNacosRuleSubscriber(
            AtengSentinelNacosRuleProperties properties,
            NacosDataSourceFactory dataSourceFactory,
            ObjectProvider<ObjectMapper> objectMapperProvider,
            String defaultAppName,
            Environment environment) {
        this.properties = properties;
        this.dataSourceFactory = dataSourceFactory;
        this.objectMapperProvider = objectMapperProvider;
        this.defaultAppName = defaultAppName;
        this.environment = environment;
    }

    /**
     * 注册 Fail-Safe 拦截观察回调（供 {@code SentinelMetricsManager} 联动上报低基数指标）
     *
     * @param observer 回调 {@code (ruleTypeName, maskedDetail)}
     */
    public void setFailSafeObserver(BiConsumer<String, String> observer) {
        this.failSafeObserver.set(observer);
    }

    @Override
    public void afterPropertiesSet() {
        if (!properties.isEnabled()) {
            log.debug("Sentinel Nacos rule subscriber is disabled.");
            return;
        }

        // 0. 启动期 Fail-Fast 配置校验
        AtengSentinelPropertiesValidator.validateNacosRules(properties, environment);

        // 1. 确定 DataId 前缀契约、四级自适应继承的 Nacos 连接参数与本地 Failover 快照目录
        this.resolvedDataIdPrefix = resolvePrefix();
        Properties nacosProps = properties.toNacosProperties(environment);
        ObjectMapper objectMapper = resolveObjectMapper();
        if (properties.getLocalSnapshot().isEnabled()) {
            this.localSnapshotStore = new SentinelLocalSnapshotStore(
                    properties.getLocalSnapshot().getDirectory(), this.resolvedDataIdPrefix);
            if (dataSourceFactory instanceof DefaultNacosDataSourceFactory defaultFactory) {
                defaultFactory.setSnapshotStore(this.localSnapshotStore);
            }
        }

        // 2. 依次注册 5 大规则数据源（部分注册发生异常时自动回滚清理已建数据源防资源泄漏）
        try {
            registerRuleDataSource(
                    properties.getFlow().isEnabled(), properties.getFlow().getDataIdSuffix(),
                    nacosProps, objectMapper, new TypeReference<List<FlowRule>>() {}, "FlowRule",
                    FlowRuleManager::register2Property,
                    WritableDataSourceRegistry::registerFlowDataSource,
                    WritableDataSourceRegistry::getFlowDataSource);

            registerRuleDataSource(
                    properties.getDegrade().isEnabled(), properties.getDegrade().getDataIdSuffix(),
                    nacosProps, objectMapper, new TypeReference<List<DegradeRule>>() {}, "DegradeRule",
                    DegradeRuleManager::register2Property,
                    WritableDataSourceRegistry::registerDegradeDataSource,
                    WritableDataSourceRegistry::getDegradeDataSource);

            registerRuleDataSource(
                    properties.getParamFlow().isEnabled(), properties.getParamFlow().getDataIdSuffix(),
                    nacosProps, objectMapper, new TypeReference<List<ParamFlowRule>>() {}, "ParamFlowRule",
                    ParamFlowRuleManager::register2Property,
                    ModifyParamFlowRulesCommandHandler::setWritableDataSource,
                    ModifyParamFlowRulesCommandHandler::getWritableDataSource);

            registerRuleDataSource(
                    properties.getSystem().isEnabled(), properties.getSystem().getDataIdSuffix(),
                    nacosProps, objectMapper, new TypeReference<List<SystemRule>>() {}, "SystemRule",
                    SystemRuleManager::register2Property,
                    WritableDataSourceRegistry::registerSystemDataSource,
                    WritableDataSourceRegistry::getSystemSource);

            registerRuleDataSource(
                    properties.getAuthority().isEnabled(), properties.getAuthority().getDataIdSuffix(),
                    nacosProps, objectMapper, new TypeReference<List<AuthorityRule>>() {}, "AuthorityRule",
                    AuthorityRuleManager::register2Property,
                    WritableDataSourceRegistry::registerAuthorityDataSource,
                    WritableDataSourceRegistry::getAuthorityDataSource);
        } catch (RuntimeException ex) {
            destroy();
            throw ex;
        }

        log.info("Sentinel Nacos 5-spectrum rules initialized. prefix=[{}], groupId=[{}], totalDataSources=[{}], writableEnabled=[{}], localSnapshotEnabled=[{}]",
                resolvedDataIdPrefix, properties.getGroupId(), dataSources.size(),
                writableRegistered, localSnapshotStore != null);
    }

    @Override
    public void destroy() {
        // 1. 对称注销本订阅器注册的 Dashboard WritableDataSource（不影响外部用户自定义注册）
        for (Runnable cleanup : writableCleanupActions) {
            try {
                cleanup.run();
            } catch (Exception ex) {
                log.warn("Error occurred when unregistering Sentinel writable data source", ex);
            }
        }
        writableCleanupActions.clear();
        writableRegistered = false;

        // 2. 逐一释放已建可读数据源监听器
        for (ReadableDataSource<?, ?> dataSource : dataSources) {
            try {
                if (dataSource instanceof AutoCloseable closeable) {
                    closeable.close();
                }
            } catch (Exception e) {
                log.warn("Error occurred when closing Sentinel Nacos data source: {}", dataSource, e);
            }
        }
        dataSources.clear();
        managedDataSources.clear();

        // 3. 统一关闭默认工厂托管的共享 ConfigService 与回调线程池
        if (dataSourceFactory instanceof AutoCloseable closeableFactory) {
            try {
                closeableFactory.close();
            } catch (Exception ex) {
                log.warn("Error occurred when closing NacosDataSourceFactory resources", ex);
            }
        }
        log.info("Sentinel Nacos rule subscriber destroyed and resources released.");
    }

    public List<ReadableDataSource<?, ?>> getDataSources() {
        return Collections.unmodifiableList(dataSources);
    }

    /**
     * 获取每类已启用受管规则数据源的实时订阅健康快照（非阻塞内存只读）
     *
     * @return 订阅健康快照列表
     */
    public List<ManagedNacosRuleDataSource.RuleSubscriptionStatus> getSubscriptionStatuses() {
        if (managedDataSources.isEmpty()) {
            return Collections.emptyList();
        }
        List<ManagedNacosRuleDataSource.RuleSubscriptionStatus> statuses = new ArrayList<>(managedDataSources.size());
        for (ManagedNacosRuleDataSource<?> ds : managedDataSources) {
            statuses.add(ds.getSubscriptionStatus());
        }
        return Collections.unmodifiableList(statuses);
    }

    /**
     * 判断当前所有受管 Nacos 规则订阅是否均处于健康状态
     *
     * @return 若存在任何未订阅成功或处于错误态的受管数据源返回 {@code false}；否则返回 {@code true}
     */
    public boolean isAllSubscriptionsHealthy() {
        if (!properties.isEnabled()) {
            return true;
        }
        if (dataSources.isEmpty()) {
            return false;
        }
        for (ManagedNacosRuleDataSource<?> ds : managedDataSources) {
            ManagedNacosRuleDataSource.RuleSubscriptionStatus status = ds.getSubscriptionStatus();
            if (!status.subscribed() || !status.healthy()) {
                return false;
            }
        }
        return true;
    }

    /**
     * 判断是否存在任何规则数据源正处于本地 Failover 快照兜底运行状态
     *
     * @return true 表示至少有一个规则数据源正在使用本地快照兜底
     */
    public boolean isAnyUsingLocalSnapshot() {
        for (ManagedNacosRuleDataSource<?> ds : managedDataSources) {
            if (ds.getSubscriptionStatus().usingLocalSnapshot()) {
                return true;
            }
        }
        return false;
    }

    /**
     * 获取当前健康的受管订阅数据源数量（用于 Micrometer Gauge）
     *
     * @return 健康订阅数
     */
    public int getHealthySubscriptionCount() {
        if (managedDataSources.isEmpty()) {
            return dataSources.size();
        }
        int healthy = 0;
        for (ManagedNacosRuleDataSource<?> ds : managedDataSources) {
            ManagedNacosRuleDataSource.RuleSubscriptionStatus status = ds.getSubscriptionStatus();
            if (status.subscribed() && status.healthy()) {
                healthy++;
            }
        }
        return healthy;
    }

    public boolean isWritableRegistered() {
        return writableRegistered;
    }

    public SentinelLocalSnapshotStore getLocalSnapshotStore() {
        return localSnapshotStore;
    }

    public String getResolvedDataIdPrefix() {
        return resolvedDataIdPrefix;
    }

    public AtengSentinelNacosRuleProperties getProperties() {
        return properties;
    }

    public Environment getEnvironment() {
        return environment;
    }

    public String getEffectiveServerAddr() {
        return properties.resolveServerAddr(environment);
    }

    public String getEffectiveNamespace() {
        return properties.resolveNamespace(environment);
    }

    /**
     * 获取累计触发 Rule Fail-Safe 防暴毙拦截的次数
     */
    public long getFailSafeCount() {
        return failSafeCount.get();
    }

    /**
     * 获取最近一次触发 Rule Fail-Safe 拦截的脱敏错误摘要快照
     */
    public String getLastFailSafeError() {
        return lastFailSafeError.get();
    }

    /**
     * 重置 Rule Fail-Safe 拦截统计状态 (常用于单元测试隔离重置)
     */
    public void resetFailSafeStats() {
        failSafeCount.set(0);
        lastFailSafeError.set(null);
    }

    void recordFailSafe(String ruleTypeName, String detail) {
        failSafeCount.incrementAndGet();
        String safeRule = ruleTypeName != null ? ruleTypeName : "Rule";
        String safeDetail = (detail != null && !detail.trim().isEmpty())
                ? SentinelMaskingUtil.maskSensitiveText(detail.trim(), 480)
                : "unknown error";
        String summary = SentinelMaskingUtil.maskSensitiveText(safeRule + ": " + safeDetail, 512);
        lastFailSafeError.set(summary);

        BiConsumer<String, String> observer = failSafeObserver.get();
        if (observer != null) {
            try {
                observer.accept(safeRule, summary);
            } catch (Throwable ignored) {
                // 观测回调异常严禁影响主链路 Fail-Safe 防线
            }
        }
    }

    private String resolvePrefix() {
        if (properties.getDataIdPrefix() != null && !properties.getDataIdPrefix().trim().isEmpty()) {
            return properties.getDataIdPrefix().trim();
        }
        if (defaultAppName != null && !defaultAppName.trim().isEmpty()) {
            return defaultAppName.trim();
        }
        if (environment != null) {
            String appName = environment.getProperty("spring.application.name");
            if (appName != null && !appName.trim().isEmpty()) {
                return appName.trim();
            }
        }
        return "sentinel";
    }

    private ObjectMapper resolveObjectMapper() {
        return objectMapperProvider.getIfAvailable(ObjectMapper::new);
    }

    private <T> void registerRuleDataSource(
            boolean enabled,
            String dataIdSuffix,
            Properties nacosProps,
            ObjectMapper mapper,
            TypeReference<List<T>> typeReference,
            String ruleTypeName,
            Consumer<SentinelProperty<List<T>>> registerAction,
            Consumer<WritableDataSource<List<T>>> writableRegisterAction,
            java.util.function.Supplier<WritableDataSource<List<T>>> writableGetter) {
        if (!enabled) {
            return;
        }
        String dataId = resolvedDataIdPrefix + dataIdSuffix;
        RuleListConverter<T> converter = new RuleListConverter<>(
                mapper, typeReference, ruleTypeName, this::recordFailSafe, properties.isAllowEmptyRules());

        ReadableDataSource<String, List<T>> dataSource;
        ManagedNacosRuleDataSource<List<T>> managedDs = null;
        if (dataSourceFactory instanceof DefaultNacosDataSourceFactory defaultFactory) {
            managedDs = defaultFactory.createManagedDataSource(
                    nacosProps, properties.getGroupId(), dataId, ruleTypeName, converter, localSnapshotStore);
            dataSource = managedDs;
        } else {
            dataSource = dataSourceFactory.createDataSource(
                    nacosProps, properties.getGroupId(), dataId, converter);
        }

        if (dataSource != null && dataSource.getProperty() != null) {
            registerAction.accept(dataSource.getProperty());
            dataSources.add(dataSource);
            if (managedDs != null) {
                managedDataSources.add(managedDs);
            }
            log.debug("Subscribed Sentinel {} from Nacos dataId: {}", ruleTypeName, dataId);
        }

        // 若启用了 Dashboard 双向回写 Nacos 且默认工厂具备可用 ConfigService，则自动注册 WritableDataSource
        if (properties.isWritableEnabled()
                && dataSourceFactory instanceof DefaultNacosDataSourceFactory defaultFactory) {
            ConfigService sharedConfigService = defaultFactory.resolveSharedConfigService(nacosProps);
            if (sharedConfigService != null) {
                NacosWritableRuleDataSource<T> writableDs = new NacosWritableRuleDataSource<>(
                        sharedConfigService,
                        properties.getGroupId(),
                        dataId,
                        ruleTypeName,
                        mapper,
                        properties.resolveWritableAllowEmptyRules(),
                        managedDs);
                writableRegisterAction.accept(writableDs);
                writableRegistered = true;
                writableCleanupActions.add(() -> {
                    if (writableGetter.get() == writableDs) {
                        writableRegisterAction.accept(null);
                    }
                });
                log.debug("Registered Dashboard WritableDataSource for Sentinel {} -> dataId: {}", ruleTypeName, dataId);
            }
        }
    }

    /**
     * 通用强类型规则反序列化转换器（带语法、5 规则全量语义与空推送防误清空三重 Rule Fail-Safe 防卫）
     *
     * @param <T> 规则类型
     */
    public static class RuleListConverter<T> implements Converter<String, List<T>> {

        private final ObjectMapper objectMapper;
        private final TypeReference<List<T>> typeReference;
        private final String ruleTypeName;
        private final BiConsumer<String, String> failSafeRecorder;
        private final boolean allowEmptyRules;
        private final AtomicBoolean hasLoadedNonEmpty = new AtomicBoolean(false);

        /**
         * 构造规则反序列化转换器（向后兼容独立调用，默认允许空列表）
         *
         * @param objectMapper  JSON 序列化器
         * @param typeReference 目标规则列表类型引用
         * @param ruleTypeName  规则类型名称
         */
        public RuleListConverter(ObjectMapper objectMapper, TypeReference<List<T>> typeReference, String ruleTypeName) {
            this(objectMapper, typeReference, ruleTypeName, null, true);
        }

        /**
         * 构造带 Fail-Safe 回调通知的规则反序列化转换器（向后兼容，默认允许空列表）
         *
         * @param objectMapper     JSON 序列化器
         * @param typeReference    目标规则列表类型引用
         * @param ruleTypeName     规则类型名称
         * @param failSafeRecorder Fail-Safe 触发回调 (可为空)
         */
        public RuleListConverter(
                ObjectMapper objectMapper,
                TypeReference<List<T>> typeReference,
                String ruleTypeName,
                BiConsumer<String, String> failSafeRecorder) {
            this(objectMapper, typeReference, ruleTypeName, failSafeRecorder, true);
        }

        /**
         * 完整构造带空规则防误清空守卫的规则反序列化转换器
         *
         * @param objectMapper     JSON 序列化器
         * @param typeReference    目标规则列表类型引用
         * @param ruleTypeName     规则类型名称
         * @param failSafeRecorder Fail-Safe 触发回调 (可为空)
         * @param allowEmptyRules  当已加载非空规则后，是否允许推送空白或空数组 {@code []} 清空运行规则
         */
        public RuleListConverter(
                ObjectMapper objectMapper,
                TypeReference<List<T>> typeReference,
                String ruleTypeName,
                BiConsumer<String, String> failSafeRecorder,
                boolean allowEmptyRules) {
            this.objectMapper = (objectMapper != null ? objectMapper : new ObjectMapper())
                    .copy().configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
            this.typeReference = Objects.requireNonNull(typeReference, "typeReference must not be null");
            this.ruleTypeName = ruleTypeName;
            this.failSafeRecorder = failSafeRecorder;
            this.allowEmptyRules = allowEmptyRules;
        }

        @Override
        public List<T> convert(String source) {
            try {
                if (source == null || source.trim().isEmpty()) {
                    return handleEmptyPayload("blank payload");
                }
                List<T> rules = objectMapper.readValue(source, typeReference);
                if (rules == null || rules.isEmpty()) {
                    return handleEmptyPayload("empty JSON array []");
                }
                SentinelRuleValidator.validate(rules, ruleTypeName);
                hasLoadedNonEmpty.set(true);
                return rules;
            } catch (IllegalArgumentException e) {
                notifyFailSafe(e.getMessage());
                throw e;
            } catch (Exception e) {
                notifyFailSafe("JSON syntax error: " + e.getMessage());
                throw new IllegalArgumentException("Failed to parse Sentinel " + ruleTypeName + " from JSON payload", e);
            }
        }

        /**
         * 标记本转换器所属规则集已存在非空生效规则（供 Dashboard 首次回写同步，防止 Anti-Echo 短路后空推送绕过防误清空守卫）
         */
        public void markLoadedNonEmpty() {
            hasLoadedNonEmpty.set(true);
        }

        private List<T> handleEmptyPayload(String kind) {
            if (!allowEmptyRules && hasLoadedNonEmpty.get()) {
                throw new IllegalArgumentException("Sentinel " + ruleTypeName
                        + " empty-rule wipe guard rejected " + kind
                        + " (allow-empty-rules=false); preserving last-known-good rules");
            }
            return Collections.emptyList();
        }

        private void notifyFailSafe(String detail) {
            if (failSafeRecorder != null) {
                failSafeRecorder.accept(ruleTypeName, detail);
            }
        }
    }
}
