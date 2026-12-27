package io.github.atengk.cloud.traffic.nacos;

import com.alibaba.nacos.api.config.listener.AbstractListener;
import com.alibaba.nacos.api.config.listener.Listener;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.atengk.boot.core.util.DigestUtil;
import io.github.atengk.cloud.nacos.template.NacosTemplate;
import io.github.atengk.cloud.traffic.metrics.TrafficMetricsManager;
import io.github.atengk.cloud.traffic.properties.AtengTrafficProperties;
import io.github.atengk.cloud.traffic.properties.TrafficNacosProperties;
import io.github.atengk.cloud.traffic.rule.model.TrafficRule;
import io.github.atengk.cloud.traffic.rule.model.TrafficRuleMergeStrategy;
import io.github.atengk.cloud.traffic.rule.provider.TrafficRuleProvider;
import io.github.atengk.cloud.traffic.rule.validator.TrafficRuleValidator;
import io.github.atengk.cloud.traffic.util.TrafficSanitizer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.ApplicationEvent;
import org.springframework.context.ApplicationListener;
import org.springframework.core.env.Environment;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;
import org.springframework.util.unit.DataSize;

import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

/**
 * 基于 Nacos 配置中心的受管动态流量分流规则引擎（Managed Nacos Rule Engine）
 *
 * <p>核心加固机制：
 * <ol>
 *     <li><b>并发与时序安全</b>：先注册 Nacos 监听器再拉取初值消除冷启动窗口；{@code destroyed} 原子标拦截销毁后迟到回调；
 *     {@link ReentrantLock} 串行守护解析、快照重算与磁盘写入，杜绝 {@code app}/{@code global} 并发推送丢失更新；
 *     当 {@code appDataId == globalDataId} 时自动去重单订阅；</li>
 *     <li><b>全量输入护栏与 Fail-Safe</b>：执行单报文容量上限（默认 {@code 1MB}）、{@code FAIL_ON_TRAILING_TOKENS} 严格解析、
 *     SHA-256 指纹防回声（Anti-Echo）及 {@link TrafficRuleValidator} 全量语义校验，任一失败保留 Last-Known-Good 快照并记录脱敏摘要与指标；</li>
 *     <li><b>防误清空守卫</b>：默认 {@code ignore-blank-config=true} 拦截已有规则时的意外空白/null 推送，
 *     同时允许合法 {@code []} 显式清空当前层回退下一级（可通过 {@code allow-empty-rules=false} 切换为严防清空模式）；</li>
 *     <li><b>本地磁盘 Failover 快照</b>：通过 {@link TrafficLocalSnapshotStore} 原子落盘纯 JSON 规则，
 *     显式 {@code []} 清空时同步覆写防重启复活，冷启动 Nacos 不可达时自动回放兜底；</li>
 *     <li><b>策略语义对齐与重连自愈</b>：精确支持 {@code prefer-app-rule=true/false} 在 {@code OVERWRITE} 与 {@code MERGE} 下的对称优先级，
 *     并反射监听 {@code NacosConnectionEvent} 在配置中心重连为 {@code CONNECTED} 时受控重拉刷新。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-29
 */
public class NacosTrafficRuleListener
        implements TrafficRuleProvider, InitializingBean, DisposableBean, ApplicationListener<ApplicationEvent> {

    private static final Logger log = LoggerFactory.getLogger(NacosTrafficRuleListener.class);

    private static final String NACOS_CONNECTION_EVENT_CLASS =
            "io.github.atengk.cloud.nacos.event.NacosConnectionEvent";
    private static final TypeReference<List<TrafficRule>> TRAFFIC_RULE_LIST_TYPE = new TypeReference<>() {
    };
    private static final ObjectMapper STRICT_OBJECT_MAPPER = createStrictObjectMapper();

    private final ObjectProvider<NacosTemplate> nacosTemplateProvider;
    private final AtengTrafficProperties properties;
    private final Environment environment;
    @Nullable
    private final ObjectProvider<TrafficMetricsManager> metricsManagerProvider;

    /**
     * 串行保护规则解析、内存快照重算与本地磁盘写入的互斥锁（ReentrantLock 杜绝虚拟线程 Pinning）
     */
    private final ReentrantLock updateLock = new ReentrantLock();

    /**
     * 内存当前生效规则快照（无锁原子读，且已按 priority 升序预排）
     */
    private final AtomicReference<List<TrafficRule>> activeRules = new AtomicReference<>(Collections.emptyList());

    /**
     * 应用专属规则缓存
     */
    private final AtomicReference<List<TrafficRule>> appRules = new AtomicReference<>(Collections.emptyList());

    /**
     * 全局通用规则缓存
     */
    private final AtomicReference<List<TrafficRule>> globalRules = new AtomicReference<>(Collections.emptyList());

    /**
     * 应用层与全局层最后一次生效的 SHA-256 报文指纹（Anti-Echo 去重）
     */
    private final AtomicReference<String> appFingerprint = new AtomicReference<>();
    private final AtomicReference<String> globalFingerprint = new AtomicReference<>();

    /**
     * 生命周期与可观测健康诊断原子状态
     */
    private final AtomicBoolean initialized = new AtomicBoolean(false);
    private final AtomicBoolean destroyed = new AtomicBoolean(false);
    private final AtomicBoolean subscriptionHealthy = new AtomicBoolean(false);
    private final AtomicBoolean usingLocalSnapshot = new AtomicBoolean(false);
    private final AtomicBoolean lastRefreshSuccess = new AtomicBoolean(true);
    private final AtomicReference<Instant> lastRefreshTime = new AtomicReference<>();
    private final AtomicReference<String> lastFailSafeError = new AtomicReference<>();
    private final AtomicLong failSafeCount = new AtomicLong(0L);

    private String resolvedAppName;
    private String resolvedAppDataId;
    private String resolvedGlobalDataId;
    private String resolvedGroup;
    private volatile boolean sameDataId;
    @Nullable
    private volatile TrafficLocalSnapshotStore localSnapshotStore;

    private volatile Listener appListener;
    private volatile Listener globalListener;

    public NacosTrafficRuleListener(ObjectProvider<NacosTemplate> nacosTemplateProvider,
                                    AtengTrafficProperties properties,
                                    Environment environment) {
        this(nacosTemplateProvider, properties, environment, null);
    }

    public NacosTrafficRuleListener(ObjectProvider<NacosTemplate> nacosTemplateProvider,
                                    AtengTrafficProperties properties,
                                    Environment environment,
                                    @Nullable ObjectProvider<TrafficMetricsManager> metricsManagerProvider) {
        this.nacosTemplateProvider = nacosTemplateProvider;
        this.properties = properties != null ? properties : new AtengTrafficProperties();
        this.environment = environment;
        this.metricsManagerProvider = metricsManagerProvider;
    }

    @Override
    public void afterPropertiesSet() {
        resolveDataIdsAndGroup();
        initLocalSnapshotStore();

        NacosTemplate nacosTemplate = nacosTemplateProvider != null ? nacosTemplateProvider.getIfAvailable() : null;
        if (nacosTemplate == null || !nacosTemplate.isConfigAvailable()) {
            subscriptionHealthy.set(false);
            boolean replayed = replayLocalSnapshotsOnColdStart();
            recomputeActiveRulesUnderLock();
            if (replayed) {
                log.warn("[TrafficNacos] Nacos 配置中心不可用，已回放本地 Failover 规则快照保底运行 [snapshotDir='{}', activeRules={}]",
                        getLocalSnapshotDirectory(), activeRules.get().size());
            } else {
                log.warn("[TrafficNacos] Nacos 配置中心不可用或未启用，流量分流规则监听平滑降级为本地静态规则兜底模式 (Hermetic Offline Mode)");
            }
            return;
        }

        try {
            initListenersAndFetch(nacosTemplate);
            initialized.set(true);
            subscriptionHealthy.set(true);
            usingLocalSnapshot.set(false);
        } catch (Exception ex) {
            subscriptionHealthy.set(false);
            recordFailSafe("初始化 Nacos 动态规则监听失败: " + ex.getMessage(), resolvedAppDataId);
            boolean replayed = replayLocalSnapshotsOnColdStart();
            recomputeActiveRulesUnderLock();
            log.warn("[TrafficNacos] 初始化 Nacos 流量分流规则监听器失败，平滑降级兜底 [usingLocalSnapshot={}, cause='{}']",
                    replayed, TrafficSanitizer.maskSensitiveText(ex.getMessage(), 256));
        }
    }

    /**
     * 解析应用专属 DataId、全局 DataId 与 Group，并识别同名 DataId 去重场景
     */
    private void resolveDataIdsAndGroup() {
        TrafficNacosProperties nacosProps = properties.getNacos();
        if (nacosProps == null) {
            nacosProps = new TrafficNacosProperties();
        }

        this.resolvedGroup = StringUtils.hasText(nacosProps.getGroup())
                ? nacosProps.getGroup().trim() : "DEFAULT_GROUP";

        this.resolvedGlobalDataId = StringUtils.hasText(nacosProps.getGlobalDataId())
                ? nacosProps.getGlobalDataId().trim() : "traffic-rules.json";

        String appName = environment != null ? environment.getProperty("spring.application.name") : null;
        if (!StringUtils.hasText(appName)) {
            appName = "application";
        }
        this.resolvedAppName = appName.trim();

        if (StringUtils.hasText(nacosProps.getAppDataId())) {
            this.resolvedAppDataId = nacosProps.getAppDataId().trim();
        } else {
            this.resolvedAppDataId = this.resolvedAppName + "-traffic-rules.json";
        }
        this.sameDataId = this.resolvedAppDataId.equals(this.resolvedGlobalDataId);
    }

    private void initLocalSnapshotStore() {
        TrafficNacosProperties nacosProps = properties.getNacos();
        TrafficNacosProperties.LocalSnapshotProperties snapProps = nacosProps != null
                ? nacosProps.getLocalSnapshot() : null;
        if (snapProps != null && snapProps.isEnabled()) {
            this.localSnapshotStore = new TrafficLocalSnapshotStore(snapProps.getDirectory(), resolvedAppName);
        } else {
            this.localSnapshotStore = null;
        }
    }

    /**
     * 严守先注册监听器、再拉取初值的无盲区冷启动顺序（且仅在未收到并发回调时应用初始值，杜绝启动竞态）
     */
    private void initListenersAndFetch(NacosTemplate nacosTemplate) {
        log.info("[TrafficNacos] 正在初始化 Nacos 动态流量分流规则监听器 [appDataId='{}', globalDataId='{}', group='{}', sameDataId={}]",
                resolvedAppDataId, resolvedGlobalDataId, resolvedGroup, sameDataId);

        // 1. 先注册应用专属规则监听器（消除拉取后至注册前的推送丢失盲区）
        if (this.appListener == null) {
            this.appListener = new AbstractListener() {
                @Override
                public void receiveConfigInfo(String configInfo) {
                    receiveAppConfig(configInfo);
                }
            };
            nacosTemplate.addConfigListener(resolvedAppDataId, resolvedGroup, this.appListener);
        }

        // 2. 当全局 DataId 与应用 DataId 不同时，注册全局规则监听器（同名自动去重防 MERGE 重复双倍规则）
        if (!sameDataId && this.globalListener == null) {
            this.globalListener = new AbstractListener() {
                @Override
                public void receiveConfigInfo(String configInfo) {
                    receiveGlobalConfig(configInfo);
                }
            };
            nacosTemplate.addConfigListener(resolvedGlobalDataId, resolvedGroup, this.globalListener);
        }

        // 3. 初始拉取配置（网络 I/O 置于锁外，避免阻塞 Nacos 推送线程）
        Optional<String> appConfigOpt = nacosTemplate.findConfig(resolvedAppDataId, resolvedGroup);
        Optional<String> globalConfigOpt = sameDataId
                ? Optional.empty()
                : nacosTemplate.findConfig(resolvedGlobalDataId, resolvedGroup);

        // 4. 串行应用初始配置（若监听器在拉取期间已抢先收到推送，则跳过过期初始值）
        updateLock.lock();
        try {
            if (destroyed.get()) {
                return;
            }
            if (appFingerprint.get() == null && appConfigOpt.isPresent()) {
                applyLayerUpdateLocked(appConfigOpt.get(), resolvedAppDataId, appRules, appFingerprint, true, true);
            }
            if (!sameDataId && globalFingerprint.get() == null && globalConfigOpt.isPresent()) {
                applyLayerUpdateLocked(globalConfigOpt.get(), resolvedGlobalDataId, globalRules, globalFingerprint, false, true);
            }
            recomputeActiveRulesLocked();
        } finally {
            if (updateLock.isHeldByCurrentThread()) {
                updateLock.unlock();
            }
        }
    }

    /**
     * 响应应用专属规则动态变更推送
     *
     * @param configInfo 新的配置内容
     */
    public void receiveAppConfig(String configInfo) {
        if (destroyed.get()) {
            log.debug("[TrafficNacos] 监听器已销毁，忽略迟到的应用规则推送 [dataId='{}']", resolvedAppDataId);
            return;
        }
        log.info("[TrafficNacos] 接收到应用专属流量规则动态变更推送 [dataId='{}', group='{}']", resolvedAppDataId, resolvedGroup);
        updateLock.lock();
        try {
            if (destroyed.get()) {
                return;
            }
            if (applyLayerUpdateLocked(configInfo, resolvedAppDataId, appRules, appFingerprint, true, true)) {
                recomputeActiveRulesLocked();
            }
        } finally {
            if (updateLock.isHeldByCurrentThread()) {
                updateLock.unlock();
            }
        }
    }

    /**
     * 响应全局通用规则动态变更推送
     *
     * @param configInfo 新的配置内容
     */
    public void receiveGlobalConfig(String configInfo) {
        if (destroyed.get()) {
            log.debug("[TrafficNacos] 监听器已销毁，忽略迟到的全局规则推送 [dataId='{}']", resolvedGlobalDataId);
            return;
        }
        if (sameDataId) {
            receiveAppConfig(configInfo);
            return;
        }
        log.info("[TrafficNacos] 接收到全局流量分流规则动态变更推送 [dataId='{}', group='{}']", resolvedGlobalDataId, resolvedGroup);
        updateLock.lock();
        try {
            if (destroyed.get()) {
                return;
            }
            if (applyLayerUpdateLocked(configInfo, resolvedGlobalDataId, globalRules, globalFingerprint, false, true)) {
                recomputeActiveRulesLocked();
            }
        } finally {
            if (updateLock.isHeldByCurrentThread()) {
                updateLock.unlock();
            }
        }
    }

    /**
     * 反射监听 {@code ateng-cloud-nacos} 的 {@code NacosConnectionEvent}，
     * 在配置中心长连接重连为 {@code CONNECTED} 时受控重拉刷新，治愈断网期间丢失的规则变更
     */
    @Override
    public void onApplicationEvent(ApplicationEvent event) {
        if (event == null || destroyed.get()) {
            return;
        }
        if (!NACOS_CONNECTION_EVENT_CLASS.equals(event.getClass().getName())) {
            return;
        }
        try {
            Method isConnectedMethod = event.getClass().getMethod("isConnected");
            Object connected = isConnectedMethod.invoke(event);
            if (!Boolean.TRUE.equals(connected)) {
                return;
            }
            Method getModuleTypeMethod = event.getClass().getMethod("getModuleType");
            Object moduleType = getModuleTypeMethod.invoke(event);
            if (moduleType != null && "NAMING".equalsIgnoreCase(String.valueOf(moduleType))) {
                return;
            }
            refreshFromNacos();
        } catch (Exception ex) {
            log.debug("[TrafficNacos] 解析 NacosConnectionEvent 重连事件跳过: {}", ex.getMessage());
        }
    }

    /**
     * 受控从 Nacos 主动重拉一次规则并经 SHA-256 Anti-Echo 幂等合并（供重连自愈与运维触发使用）
     */
    public void refreshFromNacos() {
        if (destroyed.get()) {
            return;
        }
        NacosTemplate nacosTemplate = nacosTemplateProvider != null ? nacosTemplateProvider.getIfAvailable() : null;
        if (nacosTemplate == null || !nacosTemplate.isConfigAvailable()) {
            return;
        }
        try {
            if (resolvedAppDataId == null) {
                resolveDataIdsAndGroup();
            }
            if (!subscriptionHealthy.get()) {
                initListenersAndFetch(nacosTemplate);
                initialized.set(true);
                subscriptionHealthy.set(true);
                usingLocalSnapshot.set(false);
                return;
            }
            Optional<String> appConfigOpt = nacosTemplate.findConfig(resolvedAppDataId, resolvedGroup);
            Optional<String> globalConfigOpt = sameDataId
                    ? Optional.empty()
                    : nacosTemplate.findConfig(resolvedGlobalDataId, resolvedGroup);

            updateLock.lock();
            try {
                if (destroyed.get()) {
                    return;
                }
                boolean changed = false;
                if (appConfigOpt.isPresent()) {
                    changed |= applyLayerUpdateLocked(appConfigOpt.get(), resolvedAppDataId, appRules, appFingerprint, true, true);
                }
                if (!sameDataId && globalConfigOpt.isPresent()) {
                    changed |= applyLayerUpdateLocked(globalConfigOpt.get(), resolvedGlobalDataId, globalRules, globalFingerprint, false, true);
                }
                if (changed) {
                    recomputeActiveRulesLocked();
                }
                subscriptionHealthy.set(true);
                usingLocalSnapshot.set(false);
            } finally {
                if (updateLock.isHeldByCurrentThread()) {
                    updateLock.unlock();
                }
            }
        } catch (Exception ex) {
            recordFailSafe("Nacos 重连后受控重拉规则失败: " + ex.getMessage(), resolvedAppDataId);
            log.warn("[TrafficNacos] Nacos 重连后受控重拉规则失败，继续保留当前内存快照 [cause='{}']",
                    TrafficSanitizer.maskSensitiveText(ex.getMessage(), 256));
        }
    }

    /**
     * 在持有 {@link #updateLock} 状态下执行单层规则的完整防卫解析、Anti-Echo 去重、语义校验与本地快照落盘
     *
     * @return true 表示该层规则发生了实际变更，需要触发 {@link #recomputeActiveRulesLocked()}
     */
    private boolean applyLayerUpdateLocked(@Nullable String configInfo,
                                           String dataId,
                                           AtomicReference<List<TrafficRule>> targetRef,
                                           AtomicReference<String> fingerprintRef,
                                           boolean isAppLayer,
                                           boolean persistSnapshot) {
        TrafficNacosProperties nacosProps = properties.getNacos() != null
                ? properties.getNacos() : new TrafficNacosProperties();
        List<TrafficRule> existing = targetRef.get();

        // 1. 空白/null 推送守卫（防止 Nacos 抖动或控制台误删文本导致线上灰度裸奔）
        if (!StringUtils.hasText(configInfo)) {
            if (nacosProps.isIgnoreBlankConfig() && existing != null && !existing.isEmpty()) {
                String msg = "拦截到空白/null 配置推送，依据 ignore-blank-config=true 保留上次有效规则快照 [dataId=" + dataId + "]";
                recordFailSafe(msg, dataId);
                log.warn("[TrafficNacos] {}", msg);
                return false;
            }
            String blankHash = DigestUtil.sha256Hex("");
            if (blankHash.equals(fingerprintRef.get()) && (existing == null || existing.isEmpty())) {
                return false;
            }
            targetRef.set(Collections.emptyList());
            fingerprintRef.set(blankHash);
            if (persistSnapshot && localSnapshotStore != null) {
                localSnapshotStore.save(resolvedGroup, dataId, "[]");
            }
            lastRefreshSuccess.set(true);
            lastFailSafeError.set(null);
            lastRefreshTime.set(Instant.now());
            if (persistSnapshot) {
                usingLocalSnapshot.set(false);
            }
            return true;
        }

        String trimmed = configInfo.trim();

        // 2. 单报文体积防 OOM 守卫（默认上限 1MB）
        DataSize maxSize = nacosProps.getMaxContentSize() != null
                ? nacosProps.getMaxContentSize() : DataSize.ofMegabytes(1);
        long maxBytes = maxSize.toBytes();
        byte[] utf8Bytes = trimmed.getBytes(StandardCharsets.UTF_8);
        if (maxBytes > 0 && utf8Bytes.length > maxBytes) {
            String msg = "Nacos 流量规则配置报文超限 (" + utf8Bytes.length + "B > " + maxBytes + "B)，保留上次有效快照 [dataId=" + dataId + "]";
            recordFailSafe(msg, dataId);
            log.error("[TrafficNacos] {}", msg);
            return false;
        }

        // 3. SHA-256 指纹防回声（Anti-Echo）：内容零变化直接跳过反序列化、重算与写盘
        String digest = DigestUtil.sha256Hex(trimmed);
        if (digest.equals(fingerprintRef.get())) {
            if (persistSnapshot) {
                usingLocalSnapshot.set(false);
            }
            log.debug("[TrafficNacos] 规则报文 SHA-256 指纹未变化，跳过重复解析与热更 [dataId='{}', layer={}]",
                    dataId, isAppLayer ? "app" : "global");
            return false;
        }

        // 4. 严格 JSON 反序列化（开启 FAIL_ON_TRAILING_TOKENS 防尾部垃圾字节）
        List<TrafficRule> parsed;
        try {
            parsed = STRICT_OBJECT_MAPPER.readValue(trimmed, TRAFFIC_RULE_LIST_TYPE);
            if (parsed == null) {
                parsed = Collections.emptyList();
            }
        } catch (Exception ex) {
            String msg = "解析 Nacos 流量分流规则 JSON 失败 [dataId=" + dataId + "]: " + ex.getMessage();
            recordFailSafe(msg, dataId);
            log.error("[TrafficNacos] 解析 Nacos 流量分流规则 JSON 失败，保持既有规则快照不变 [dataId='{}', cause='{}']",
                    dataId, TrafficSanitizer.maskSensitiveText(ex.getMessage(), 256));
            return false;
        }

        // 5. 显式 JSON 空数组 [] 守卫
        if (parsed.isEmpty()) {
            if (!nacosProps.isAllowEmptyRules() && existing != null && !existing.isEmpty()) {
                String msg = "拦截到空数组 [] 配置清空请求，依据 allow-empty-rules=false 保留上次有效快照 [dataId=" + dataId + "]";
                recordFailSafe(msg, dataId);
                log.warn("[TrafficNacos] {}", msg);
                return false;
            }
            targetRef.set(Collections.emptyList());
            fingerprintRef.set(digest);
            if (persistSnapshot && localSnapshotStore != null) {
                // 显式清空同步落盘 []，彻底杜绝冷重启复活已下线规则
                localSnapshotStore.save(resolvedGroup, dataId, "[]");
            }
            lastRefreshSuccess.set(true);
            lastFailSafeError.set(null);
            lastRefreshTime.set(Instant.now());
            if (persistSnapshot) {
                usingLocalSnapshot.set(false);
            }
            return true;
        }

        // 6. 全量规则语义校验（ID 唯一、targetTag 合法、百分比/时间窗/CIDR/REGEX/ReDoS 防卫）
        try {
            TrafficRuleValidator.validateRules(parsed);
        } catch (Exception ex) {
            String msg = "流量分流规则语义校验失败，保持既有快照不变 [dataId=" + dataId + "]: " + ex.getMessage();
            recordFailSafe(msg, dataId);
            log.error("[TrafficNacos] {}", TrafficSanitizer.maskSensitiveText(msg, 256));
            return false;
        }

        // 7. 预排序并原子提交内存快照，同步原子落盘本地 Failover 快照
        List<TrafficRule> sortedImmutable = sortRulesImmutable(parsed);
        targetRef.set(sortedImmutable);
        fingerprintRef.set(digest);
        if (persistSnapshot && localSnapshotStore != null) {
            localSnapshotStore.save(resolvedGroup, dataId, trimmed);
        }
        lastRefreshSuccess.set(true);
        lastFailSafeError.set(null);
        lastRefreshTime.set(Instant.now());
        if (persistSnapshot) {
            usingLocalSnapshot.set(false);
        }
        return true;
    }

    /**
     * 冷启动 Nacos 不可达/失败时，尝试从本地磁盘 Failover 快照回放最后已知有效规则
     */
    private boolean replayLocalSnapshotsOnColdStart() {
        TrafficLocalSnapshotStore store = this.localSnapshotStore;
        if (store == null) {
            return false;
        }
        updateLock.lock();
        try {
            boolean loadedAny = false;
            String appSnapshot = store.load(resolvedGroup, resolvedAppDataId);
            if (StringUtils.hasText(appSnapshot)) {
                applyLayerUpdateLocked(appSnapshot, resolvedAppDataId, appRules, appFingerprint, true, false);
                if (!appRules.get().isEmpty()) {
                    loadedAny = true;
                }
            }
            if (!sameDataId) {
                String globalSnapshot = store.load(resolvedGroup, resolvedGlobalDataId);
                if (StringUtils.hasText(globalSnapshot)) {
                    applyLayerUpdateLocked(globalSnapshot, resolvedGlobalDataId, globalRules, globalFingerprint, false, false);
                    if (!globalRules.get().isEmpty()) {
                        loadedAny = true;
                    }
                }
            }
            usingLocalSnapshot.set(loadedAny);
            return loadedAny;
        } finally {
            if (updateLock.isHeldByCurrentThread()) {
                updateLock.unlock();
            }
        }
    }

    private void recomputeActiveRulesUnderLock() {
        updateLock.lock();
        try {
            recomputeActiveRulesLocked();
        } finally {
            if (updateLock.isHeldByCurrentThread()) {
                updateLock.unlock();
            }
        }
    }

    /**
     * 依据合并策略与 {@code prefer-app-rule} 优先级对称重算并原子替换生效规则快照
     *
     * <ul>
     *     <li>{@code OVERWRITE} + {@code preferAppRule=true}：{@code app -> global -> local}；</li>
     *     <li>{@code OVERWRITE} + {@code preferAppRule=false}：{@code global -> app -> local}；</li>
     *     <li>{@code MERGE} + {@code preferAppRule=true}：三层按 {@code priority} 升序稳定排序，同优先级 {@code app -> global -> local}；</li>
     *     <li>{@code MERGE} + {@code preferAppRule=false}：三层按 {@code priority} 升序稳定排序，同优先级 {@code global -> app -> local}。</li>
     * </ul>
     */
    private void recomputeActiveRulesLocked() {
        TrafficNacosProperties nacosProps = properties.getNacos();
        boolean preferAppRule = nacosProps == null || nacosProps.isPreferAppRule();
        TrafficRuleMergeStrategy mergeStrategy = nacosProps != null && nacosProps.getMergeStrategy() != null
                ? nacosProps.getMergeStrategy()
                : TrafficRuleMergeStrategy.OVERWRITE;

        List<TrafficRule> currentAppRules = appRules.get();
        List<TrafficRule> currentGlobalRules = globalRules.get();
        List<TrafficRule> currentLocalRules = getLocalRules();

        List<TrafficRule> merged;
        if (mergeStrategy == TrafficRuleMergeStrategy.MERGE) {
            List<TrafficRule> combined = new ArrayList<>(
                    currentAppRules.size() + currentGlobalRules.size() + currentLocalRules.size());
            if (preferAppRule) {
                combined.addAll(currentAppRules);
                combined.addAll(currentGlobalRules);
            } else {
                combined.addAll(currentGlobalRules);
                combined.addAll(currentAppRules);
            }
            combined.addAll(currentLocalRules);
            combined.sort(Comparator.comparingInt(TrafficRule::getPriority));
            merged = Collections.unmodifiableList(combined);
        } else {
            // OVERWRITE 三级瀑布回退链
            if (preferAppRule) {
                if (!currentAppRules.isEmpty()) {
                    merged = currentAppRules;
                } else if (!currentGlobalRules.isEmpty()) {
                    merged = currentGlobalRules;
                } else {
                    merged = sortRulesImmutable(currentLocalRules);
                }
            } else {
                if (!currentGlobalRules.isEmpty()) {
                    merged = currentGlobalRules;
                } else if (!currentAppRules.isEmpty()) {
                    merged = currentAppRules;
                } else {
                    merged = sortRulesImmutable(currentLocalRules);
                }
            }
        }

        activeRules.set(merged);
        log.info("[TrafficNacos] 流量分流生效规则已无锁原子热更新 [activeRulesCount={}, appRulesCount={}, globalRulesCount={}, localRulesCount={}, preferApp={}, strategy={}]",
                merged.size(), currentAppRules.size(), currentGlobalRules.size(), currentLocalRules.size(), preferAppRule, mergeStrategy);
    }

    private void recordFailSafe(String rawError, @Nullable String dataId) {
        failSafeCount.incrementAndGet();
        lastRefreshSuccess.set(false);
        lastFailSafeError.set(TrafficSanitizer.maskSensitiveText(rawError, 256));
        TrafficMetricsManager metricsManager = metricsManagerProvider != null
                ? metricsManagerProvider.getIfAvailable() : null;
        if (metricsManager != null) {
            metricsManager.recordNacosFailSafe(dataId);
        }
    }

    private static List<TrafficRule> sortRulesImmutable(List<TrafficRule> source) {
        if (source == null || source.isEmpty()) {
            return Collections.emptyList();
        }
        List<TrafficRule> copy = new ArrayList<>(source.size());
        for (TrafficRule rule : source) {
            if (rule != null) {
                copy.add(rule);
            }
        }
        if (copy.isEmpty()) {
            return Collections.emptyList();
        }
        if (copy.size() > 1) {
            copy.sort(Comparator.comparingInt(TrafficRule::getPriority));
        }
        return Collections.unmodifiableList(copy);
    }

    private static ObjectMapper createStrictObjectMapper() {
        ObjectMapper mapper = new ObjectMapper();
        mapper.configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
        mapper.configure(DeserializationFeature.FAIL_ON_TRAILING_TOKENS, true);
        return mapper;
    }

    /**
     * 获取本地静态配置的三级兜底流量规则快照
     *
     * @return 本地静态配置规则列表（永不为 null）
     */
    public List<TrafficRule> getLocalRules() {
        return properties.resolveLocalRules();
    }

    @Override
    public List<TrafficRule> getRules() {
        List<TrafficRule> rules = activeRules.get();
        return rules != null ? rules : Collections.emptyList();
    }

    public List<TrafficRule> getAppRules() {
        List<TrafficRule> rules = appRules.get();
        return rules != null ? rules : Collections.emptyList();
    }

    public List<TrafficRule> getGlobalRules() {
        List<TrafficRule> rules = globalRules.get();
        return rules != null ? rules : Collections.emptyList();
    }

    /**
     * 获取当前生效的 Nacos 流量分流规则合并策略
     *
     * @return 规则合并策略（OVERWRITE 或 MERGE）
     */
    public TrafficRuleMergeStrategy getMergeStrategy() {
        return properties.getNacos().getMergeStrategy();
    }

    /**
     * 获取当前生效的 Nacos 流量分流规则合并策略（简写别名）
     *
     * @return 规则合并策略
     */
    public TrafficRuleMergeStrategy getStrategy() {
        return getMergeStrategy();
    }

    /**
     * 查询是否优先加载应用专属分流规则
     *
     * @return true 表示优先应用专属规则，false 表示优先全局规则
     */
    public boolean isPreferAppRule() {
        return properties.getNacos().isPreferAppRule();
    }

    /**
     * 查询是否优先加载应用专属分流规则（简写别名）
     *
     * @return true 表示优先应用专属规则
     */
    public boolean isPreferApp() {
        return isPreferAppRule();
    }

    public boolean isInitialized() {
        return initialized.get();
    }

    public boolean isSubscriptionHealthy() {
        return subscriptionHealthy.get();
    }

    public boolean isUsingLocalSnapshot() {
        return usingLocalSnapshot.get();
    }

    public boolean isLastRefreshSuccess() {
        return lastRefreshSuccess.get();
    }

    @Nullable
    public Instant getLastRefreshTime() {
        return lastRefreshTime.get();
    }

    @Nullable
    public String getLastFailSafeError() {
        return lastFailSafeError.get();
    }

    public long getFailSafeCount() {
        return failSafeCount.get();
    }

    @Nullable
    public String getAppFingerprint() {
        return appFingerprint.get();
    }

    @Nullable
    public String getGlobalFingerprint() {
        return globalFingerprint.get();
    }

    @Nullable
    public String getLocalSnapshotDirectory() {
        TrafficLocalSnapshotStore store = this.localSnapshotStore;
        return store != null ? store.getSnapshotDirectory().toString() : null;
    }

    public String getResolvedAppDataId() {
        return resolvedAppDataId;
    }

    public String getResolvedGlobalDataId() {
        return resolvedGlobalDataId;
    }

    public String getResolvedGroup() {
        return resolvedGroup;
    }

    @Override
    public void destroy() {
        if (!destroyed.compareAndSet(false, true)) {
            return;
        }
        NacosTemplate nacosTemplate = nacosTemplateProvider != null ? nacosTemplateProvider.getIfAvailable() : null;
        if (nacosTemplate != null && nacosTemplate.isConfigAvailable()) {
            try {
                Listener app = this.appListener;
                if (app != null) {
                    nacosTemplate.removeConfigListener(resolvedAppDataId, resolvedGroup, app);
                }
                Listener global = this.globalListener;
                if (global != null) {
                    nacosTemplate.removeConfigListener(resolvedGlobalDataId, resolvedGroup, global);
                }
                log.info("[TrafficNacos] 已成功注销 Nacos 流量分流规则监听器");
            } catch (Exception ex) {
                log.warn("[TrafficNacos] 注销 Nacos 监听器时发生异常: {}",
                        TrafficSanitizer.maskSensitiveText(ex.getMessage(), 256));
            }
        }
    }
}
