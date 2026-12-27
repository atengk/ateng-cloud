package io.github.atengk.cloud.sentinel.datasource;

import com.alibaba.csp.sentinel.datasource.AbstractDataSource;
import com.alibaba.csp.sentinel.datasource.Converter;
import com.alibaba.nacos.api.config.ConfigService;
import com.alibaba.nacos.api.config.listener.Listener;
import io.github.atengk.cloud.sentinel.util.SentinelMaskingUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.util.StringUtils;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.Collection;
import java.util.HexFormat;
import java.util.Objects;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

/**
 * 受管 Sentinel Nacos 规则数据源（Managed Nacos Rule Engine 核心载体）
 *
 * <p>彻底根治上游 {@code com.alibaba.csp.sentinel.datasource.nacos.NacosDataSource} 的五大生产缺陷：
 * <ol>
 *     <li><b>零明文凭据日志</b>：彻底杜绝向上游日志输出含 {@code password}/{@code secretKey} 的原始 {@code Properties}；</li>
 *     <li><b>共享连接与单执行器</b>：复用共享 {@link ConfigService} 与受管回调执行器，避免 5 类规则建立 5 套独立 gRPC 连接与线程池；</li>
 *     <li><b>Fail-Safe 不杀工作线程</b>：监听器完整捕获解析与校验异常，严格保留 Last-Known-Good 内存规则；</li>
 *     <li><b>内容哈希防回环（Anti-Echo）</b>：计算推送报文 SHA-256 摘要，跳过与当前生效内容完全一致的冗余回推（适配 Dashboard 双向回写 Nacos）；</li>
 *     <li><b>冷启动本地快照兜底与真实健康追踪</b>：支持配置化 {@link Duration} 读超时、本地 Failover 快照落盘/回放以及实时订阅健康快照。</li>
 * </ol>
 * </p>
 *
 * @param <T> 规则目标类型（通常为 {@code List<*Rule>}）
 * @author Ateng
 * @since 2026-12-27
 */
public class ManagedNacosRuleDataSource<T> extends AbstractDataSource<String, T> {

    private static final Logger log = LoggerFactory.getLogger(ManagedNacosRuleDataSource.class);

    private final ConfigService configService;
    private final Executor listenerExecutor;
    private final String groupId;
    private final String dataId;
    private final String ruleTypeName;
    private final long readTimeoutMs;
    private final SentinelLocalSnapshotStore snapshotStore;
    private final Listener configListener;

    private final ReentrantLock applyLock = new ReentrantLock();
    private final AtomicBoolean initialized = new AtomicBoolean(false);
    private final AtomicBoolean subscribed = new AtomicBoolean(false);
    private final AtomicBoolean healthy = new AtomicBoolean(false);
    private final AtomicBoolean usingLocalSnapshot = new AtomicBoolean(false);
    private final AtomicLong lastSyncTimestamp = new AtomicLong(0L);
    private final AtomicInteger activeRuleCount = new AtomicInteger(0);
    private final AtomicReference<String> lastError = new AtomicReference<>();
    private final AtomicReference<String> lastAppliedHash = new AtomicReference<>();

    public ManagedNacosRuleDataSource(
            ConfigService configService,
            Executor listenerExecutor,
            String groupId,
            String dataId,
            String ruleTypeName,
            Duration readTimeout,
            Converter<String, T> parser,
            SentinelLocalSnapshotStore snapshotStore) {
        super(Objects.requireNonNull(parser, "parser must not be null"));
        if (!StringUtils.hasText(groupId) || !StringUtils.hasText(dataId)) {
            throw new IllegalArgumentException(
                    "groupId and dataId must not be blank: groupId=" + groupId + ", dataId=" + dataId);
        }
        this.configService = configService;
        this.listenerExecutor = listenerExecutor;
        this.groupId = groupId.trim();
        this.dataId = dataId.trim();
        this.ruleTypeName = StringUtils.hasText(ruleTypeName) ? ruleTypeName.trim() : inferRuleType(this.dataId);
        long timeoutMs = (readTimeout != null && !readTimeout.isZero() && !readTimeout.isNegative())
                ? Math.min(readTimeout.toMillis(), Integer.MAX_VALUE)
                : 3000L;
        this.readTimeoutMs = timeoutMs;
        this.snapshotStore = snapshotStore;
        this.configListener = new Listener() {
            @Override
            public Executor getExecutor() {
                return ManagedNacosRuleDataSource.this.listenerExecutor;
            }

            @Override
            public void receiveConfigInfo(String configInfo) {
                applyIncomingPayload(configInfo, false);
            }
        };

        initListenerAndLoadInitial();
    }

    private void initListenerAndLoadInitial() {
        if (configService == null) {
            recordFailure("Nacos ConfigService is unavailable (initialization failed)");
            tryReplayLocalSnapshot();
            return;
        }
        try {
            configService.addListener(dataId, groupId, configListener);
            subscribed.set(true);
            initialized.set(true);
        } catch (Exception ex) {
            recordFailure("Failed to subscribe Nacos listener: " + ex.getMessage());
            log.warn("[ATENG-SENTINEL-NACOS] 订阅规则监听器失败 [ruleType={}, group={}, dataId={}]: {}",
                    ruleTypeName, groupId, dataId, SentinelMaskingUtil.maskSensitiveText(ex.getMessage(), 256));
        }

        try {
            String initialPayload = readSource();
            if (!StringUtils.hasText(initialPayload)) {
                // 远端初始尚无配置：尝试回放本地快照；若亦无快照则保持合法空列表且订阅健康
                if (!tryReplayLocalSnapshot()) {
                    applyIncomingPayload(initialPayload, true);
                }
            } else {
                applyIncomingPayload(initialPayload, true);
            }
        } catch (Exception ex) {
            recordFailure("Failed to load initial Nacos config: " + ex.getMessage());
            log.warn("[ATENG-SENTINEL-NACOS] 初始拉取 Nacos 规则失败 [ruleType={}, group={}, dataId={}]: {}",
                    ruleTypeName, groupId, dataId, SentinelMaskingUtil.maskSensitiveText(ex.getMessage(), 256));
            tryReplayLocalSnapshot();
        }
    }

    private void applyIncomingPayload(String rawPayload, boolean initialLoad) {
        applyLock.lock();
        try {
            String normalized = rawPayload != null ? rawPayload : "";
            String contentHash = sha256(normalized);

            // Anti-Echo：非首次加载且报文内容与最近已生效哈希完全一致时直接短路，消除 Dashboard 回写 Nacos 引发的回环重载
            if (!initialLoad && contentHash.equals(lastAppliedHash.get())) {
                lastSyncTimestamp.set(System.currentTimeMillis());
                healthy.set(subscribed.get());
                log.debug("[ATENG-SENTINEL-NACOS] 规则报文内容未变化，跳过重复加载 [ruleType={}, dataId={}]",
                        ruleTypeName, dataId);
                return;
            }

            T converted = this.parser.convert(normalized);
            getProperty().updateValue(converted);

            int size = resolveSize(converted);
            activeRuleCount.set(size);
            lastAppliedHash.set(contentHash);
            lastSyncTimestamp.set(System.currentTimeMillis());
            usingLocalSnapshot.set(false);
            healthy.set(subscribed.get());
            lastError.set(null);

            if (snapshotStore != null && size > 0) {
                snapshotStore.save(groupId, dataId, normalized);
            }

            log.info("[ATENG-SENTINEL-NACOS] 成功同步规则 [ruleType={}, group={}, dataId={}, count={}]",
                    ruleTypeName, groupId, dataId, size);
        } catch (Throwable ex) {
            // 严禁异常逃逸杀掉 Nacos 回调工作线程，严格保留 Last-Known-Good 内存规则
            recordFailure(ex.getMessage());
            log.warn("[ATENG-SENTINEL-NACOS] 规则转换或语义校验被 Fail-Safe 拦截，保留上一版有效规则 [ruleType={}, group={}, dataId={}]: {}",
                    ruleTypeName, groupId, dataId, SentinelMaskingUtil.maskSensitiveText(ex.getMessage(), 256));
        } finally {
            if (applyLock.isHeldByCurrentThread()) {
                applyLock.unlock();
            }
        }
    }

    private boolean tryReplayLocalSnapshot() {
        if (snapshotStore == null) {
            return false;
        }
        String snapshotJson = snapshotStore.load(groupId, dataId);
        if (!StringUtils.hasText(snapshotJson)) {
            return false;
        }
        applyLock.lock();
        try {
            T converted = this.parser.convert(snapshotJson);
            int size = resolveSize(converted);
            if (size <= 0) {
                return false;
            }
            getProperty().updateValue(converted);
            activeRuleCount.set(size);
            lastAppliedHash.set(sha256(snapshotJson));
            lastSyncTimestamp.set(System.currentTimeMillis());
            usingLocalSnapshot.set(true);
            log.warn("[ATENG-SENTINEL-NACOS] Nacos 暂不可达或初始为空，已回放本地 Failover 快照保底 [ruleType={}, dataId={}, count={}]",
                    ruleTypeName, dataId, size);
            return true;
        } catch (Throwable ex) {
            log.warn("[ATENG-SENTINEL-NACOS] 本地 Failover 快照回放失败 [ruleType={}, dataId={}]: {}",
                    ruleTypeName, dataId, SentinelMaskingUtil.maskSensitiveText(ex.getMessage(), 256));
            return false;
        } finally {
            if (applyLock.isHeldByCurrentThread()) {
                applyLock.unlock();
            }
        }
    }

    /**
     * 供 {@link NacosWritableRuleDataSource} 在成功回写 Nacos 后同步已生效内容摘要与本地快照，配合 Anti-Echo 杜绝回环震荡
     *
     * @param publishedJson 已成功发布至 Nacos 的规则 JSON
     * @param ruleCount     回写的规则条数
     */
    public void onExternalWritePublished(String publishedJson, int ruleCount) {
        if (publishedJson == null) {
            return;
        }
        applyLock.lock();
        try {
            lastAppliedHash.set(sha256(publishedJson));
            activeRuleCount.set(Math.max(0, ruleCount));
            lastSyncTimestamp.set(System.currentTimeMillis());
            usingLocalSnapshot.set(false);
            if (ruleCount > 0 && this.parser instanceof SentinelNacosRuleSubscriber.RuleListConverter<?> listConverter) {
                listConverter.markLoadedNonEmpty();
            }
            if (snapshotStore != null && ruleCount > 0) {
                snapshotStore.save(groupId, dataId, publishedJson);
            }
        } finally {
            if (applyLock.isHeldByCurrentThread()) {
                applyLock.unlock();
            }
        }
    }

    @Override
    public String readSource() throws Exception {
        if (configService == null) {
            throw new IllegalStateException("Nacos ConfigService is not initialized");
        }
        return configService.getConfig(dataId, groupId, readTimeoutMs);
    }

    @Override
    public void close() {
        if (configService != null && subscribed.compareAndSet(true, false)) {
            try {
                configService.removeListener(dataId, groupId, configListener);
            } catch (Exception ex) {
                log.warn("[ATENG-SENTINEL-NACOS] 移除监听器异常 [ruleType={}, dataId={}]: {}",
                        ruleTypeName, dataId, SentinelMaskingUtil.maskSensitiveText(ex.getMessage(), 256));
            }
        }
        healthy.set(false);
    }

    /**
     * 获取当前规则数据源实时订阅健康快照（纯内存无阻塞，供 HealthIndicator 与 Panorama 端点直读）
     *
     * @return 只读订阅健康快照
     */
    public RuleSubscriptionStatus getSubscriptionStatus() {
        return new RuleSubscriptionStatus(
                ruleTypeName,
                groupId,
                dataId,
                initialized.get(),
                subscribed.get(),
                healthy.get(),
                usingLocalSnapshot.get(),
                lastSyncTimestamp.get(),
                activeRuleCount.get(),
                lastError.get()
        );
    }

    public String getDataId() {
        return dataId;
    }

    public String getGroupId() {
        return groupId;
    }

    public String getRuleTypeName() {
        return ruleTypeName;
    }

    private void recordFailure(String message) {
        healthy.set(false);
        String masked = SentinelMaskingUtil.maskSensitiveText(
                StringUtils.hasText(message) ? message : "unknown Nacos error", 512);
        lastError.set(masked);
    }

    private static int resolveSize(Object value) {
        if (value instanceof Collection<?> collection) {
            return collection.size();
        }
        return value != null ? 1 : 0;
    }

    private static String sha256(String text) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] digest = md.digest(text.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (Exception ex) {
            return String.valueOf(text.hashCode());
        }
    }

    private static String inferRuleType(String dataId) {
        if (dataId.contains("param-flow")) {
            return "ParamFlowRule";
        }
        if (dataId.contains("degrade")) {
            return "DegradeRule";
        }
        if (dataId.contains("system")) {
            return "SystemRule";
        }
        if (dataId.contains("authority")) {
            return "AuthorityRule";
        }
        if (dataId.contains("flow")) {
            return "FlowRule";
        }
        return "Rule";
    }

    /**
     * 单类规则 Nacos 订阅健康状态只读快照
     */
    public record RuleSubscriptionStatus(
            String ruleType,
            String groupId,
            String dataId,
            boolean initialized,
            boolean subscribed,
            boolean healthy,
            boolean usingLocalSnapshot,
            long lastSyncTimestamp,
            int activeRuleCount,
            String lastError
    ) implements java.io.Serializable {
    }
}
