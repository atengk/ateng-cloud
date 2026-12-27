package io.github.atengk.cloud.sentinel.datasource;

import com.alibaba.csp.sentinel.datasource.Converter;
import com.alibaba.csp.sentinel.datasource.ReadableDataSource;
import com.alibaba.nacos.api.NacosFactory;
import com.alibaba.nacos.api.PropertyKeyConst;
import com.alibaba.nacos.api.config.ConfigService;
import io.github.atengk.cloud.sentinel.properties.AtengSentinelNacosRuleProperties;
import io.github.atengk.cloud.sentinel.util.SentinelMaskingUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.core.env.Environment;
import org.springframework.scheduling.concurrent.CustomizableThreadFactory;
import org.springframework.util.ClassUtils;
import org.springframework.util.StringUtils;

import java.lang.reflect.Method;
import java.time.Duration;
import java.util.Objects;
import java.util.Properties;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

/**
 * 默认受管 Sentinel Nacos 数据源构造工厂
 *
 * <p>相比旧版每次 {@code new NacosDataSource} 创建 5 套独立 gRPC 客户端与 5 个线程池、且明文打印凭据的实现：
 * <ul>
 *     <li>当连接参数与 Spring 容器内既有 {@code NacosConfigManager} 一致且开启复用时，直接复用容器 {@link ConfigService}；</li>
 *     <li>否则按需创建并跨 5 大规则共享单一 {@link ConfigService} 与单一受管有界守护执行器，并在 {@link #close()} 中统一释放；</li>
 *     <li>全部日志与错误摘要严格执行脱敏，绝不打印明文 {@code password}/{@code secretKey}；</li>
 *     <li>完整保持 {@link NacosDataSourceFactory} SPI 方法签名向后兼容。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-29
 */
public class DefaultNacosDataSourceFactory implements NacosDataSourceFactory, AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(DefaultNacosDataSourceFactory.class);

    private static final String NACOS_CONFIG_MANAGER_CLASS = "com.alibaba.cloud.nacos.NacosConfigManager";

    private final AtengSentinelNacosRuleProperties ruleProperties;
    private final ObjectProvider<?> nacosConfigManagerProvider;

    private final ReentrantLock resourceLock = new ReentrantLock();
    private volatile ConfigService sharedConfigService;
    private volatile boolean ownsConfigService;
    private volatile String sharedFingerprint;
    private volatile ExecutorService sharedExecutor;
    private volatile SentinelLocalSnapshotStore snapshotStore;

    /**
     * 兼容存量无参构造器（使用默认规则配置）
     */
    public DefaultNacosDataSourceFactory() {
        this(new AtengSentinelNacosRuleProperties(), null, null);
    }

    /**
     * 完整构造受管 Nacos 数据源工厂
     *
     * @param ruleProperties             Nacos 规则配置属性
     * @param environment                Spring 运行环境（可为 {@code null}）
     * @param nacosConfigManagerProvider 可选 Spring Cloud Nacos {@code NacosConfigManager} 提供器（弱类型防类依赖）
     */
    public DefaultNacosDataSourceFactory(
            AtengSentinelNacosRuleProperties ruleProperties,
            Environment environment,
            ObjectProvider<?> nacosConfigManagerProvider) {
        this.ruleProperties = ruleProperties != null ? ruleProperties : new AtengSentinelNacosRuleProperties();
        this.nacosConfigManagerProvider = nacosConfigManagerProvider;
    }

    @Override
    public <T> ReadableDataSource<String, T> createDataSource(
            Properties properties, String groupId, String dataId, Converter<String, T> converter) {
        return createManagedDataSource(properties, groupId, dataId, null, converter, null);
    }

    /**
     * 创建具备完整可观测状态、防回环与本地 Failover 快照能力的受管 Nacos 数据源
     */
    public <T> ManagedNacosRuleDataSource<T> createManagedDataSource(
            Properties properties,
            String groupId,
            String dataId,
            String ruleTypeName,
            Converter<String, T> converter,
            SentinelLocalSnapshotStore overrideSnapshotStore) {
        ConfigService configService = resolveSharedConfigService(properties);
        ExecutorService executor = resolveSharedExecutor();
        Duration readTimeout = ruleProperties.getReadTimeout();
        SentinelLocalSnapshotStore effectiveSnapshotStore = overrideSnapshotStore != null
                ? overrideSnapshotStore
                : this.snapshotStore;
        return new ManagedNacosRuleDataSource<>(
                configService, executor, groupId, dataId, ruleTypeName, readTimeout, converter, effectiveSnapshotStore);
    }

    /**
     * 解析或初始化共享 {@link ConfigService}（优先复用 Spring 容器内连接参数一致的 {@code NacosConfigManager}）
     *
     * @param properties 解析后的 Nacos 原生属性
     * @return 共享 {@link ConfigService}；初始化失败时返回 {@code null}（由数据源记录健康异常并触发本地快照兜底）
     */
    public ConfigService resolveSharedConfigService(Properties properties) {
        String fingerprint = buildFingerprint(properties);
        if (sharedConfigService != null && Objects.equals(sharedFingerprint, fingerprint)) {
            return sharedConfigService;
        }
        resourceLock.lock();
        try {
            if (sharedConfigService != null && Objects.equals(sharedFingerprint, fingerprint)) {
                return sharedConfigService;
            }
            // 1. 若允许复用且 Spring 容器中存在连接参数完全一致的 NacosConfigManager，则直接复用其 ConfigService
            if (ruleProperties.isReuseSpringNacosConfigService()) {
                ConfigService reused = tryReuseSpringConfigService(properties);
                if (reused != null) {
                    closeOwnedConfigServiceQuietly();
                    sharedConfigService = reused;
                    ownsConfigService = false;
                    sharedFingerprint = fingerprint;
                    log.info("[ATENG-SENTINEL-NACOS] 复用 Spring Cloud NacosConfigManager 共享 ConfigService，params={}",
                            SentinelMaskingUtil.formatMaskedNacosProperties(properties));
                    return sharedConfigService;
                }
            }
            // 2. 否则创建由当前工厂托管生命周期的单一共享 ConfigService（切换指纹前先安全释放旧连接防泄漏）
            try {
                ConfigService created = NacosFactory.createConfigService(properties);
                closeOwnedConfigServiceQuietly();
                sharedConfigService = created;
                ownsConfigService = true;
                sharedFingerprint = fingerprint;
                log.info("[ATENG-SENTINEL-NACOS] 创建单一共享 Sentinel Nacos ConfigService，params={}",
                        SentinelMaskingUtil.formatMaskedNacosProperties(properties));
                return sharedConfigService;
            } catch (Exception ex) {
                log.warn("[ATENG-SENTINEL-NACOS] 创建共享 Nacos ConfigService 失败（params={}）: {}",
                        SentinelMaskingUtil.formatMaskedNacosProperties(properties),
                        SentinelMaskingUtil.maskSensitiveText(ex.getMessage(), 256));
                return null;
            }
        } finally {
            if (resourceLock.isHeldByCurrentThread()) {
                resourceLock.unlock();
            }
        }
    }

    /**
     * 供订阅器统一设置本地快照存储器
     */
    void setSnapshotStore(SentinelLocalSnapshotStore snapshotStore) {
        this.snapshotStore = snapshotStore;
    }

    private ExecutorService resolveSharedExecutor() {
        if (sharedExecutor != null && !sharedExecutor.isShutdown()) {
            return sharedExecutor;
        }
        resourceLock.lock();
        try {
            if (sharedExecutor == null || sharedExecutor.isShutdown()) {
                CustomizableThreadFactory threadFactory = new CustomizableThreadFactory("ateng-sentinel-nacos-ds-");
                threadFactory.setDaemon(true);
                sharedExecutor = new ThreadPoolExecutor(
                        1,
                        1,
                        0L,
                        TimeUnit.MILLISECONDS,
                        new ArrayBlockingQueue<>(32),
                        threadFactory,
                        new ThreadPoolExecutor.DiscardOldestPolicy()
                );
            }
            return sharedExecutor;
        } finally {
            if (resourceLock.isHeldByCurrentThread()) {
                resourceLock.unlock();
            }
        }
    }

    private ConfigService tryReuseSpringConfigService(Properties targetProps) {
        if (nacosConfigManagerProvider == null
                || !ClassUtils.isPresent(NACOS_CONFIG_MANAGER_CLASS, getClass().getClassLoader())) {
            return null;
        }
        try {
            Object manager = nacosConfigManagerProvider.getIfAvailable();
            if (manager == null) {
                return null;
            }
            Method getPropsMethod = manager.getClass().getMethod("getNacosConfigProperties");
            Object springPropsObj = getPropsMethod.invoke(manager);
            if (springPropsObj == null) {
                return null;
            }
            Method assembleMethod = springPropsObj.getClass().getMethod("assembleConfigServiceProperties");
            Object springPropsRaw = assembleMethod.invoke(springPropsObj);
            if (!(springPropsRaw instanceof Properties springProps)) {
                return null;
            }
            if (!matchesConnectionParameters(targetProps, springProps)) {
                return null;
            }
            Method getConfigServiceMethod = manager.getClass().getMethod("getConfigService");
            Object service = getConfigServiceMethod.invoke(manager);
            return service instanceof ConfigService cs ? cs : null;
        } catch (Throwable ex) {
            log.debug("Unable to reuse Spring NacosConfigManager, falling back to dedicated ConfigService: {}",
                    SentinelMaskingUtil.maskSensitiveText(ex.getMessage(), 128));
            return null;
        }
    }

    static boolean matchesConnectionParameters(Properties target, Properties springProps) {
        if (target == null || springProps == null) {
            return false;
        }
        return sameProp(target, springProps, PropertyKeyConst.SERVER_ADDR)
                && sameProp(target, springProps, PropertyKeyConst.NAMESPACE)
                && sameProp(target, springProps, PropertyKeyConst.USERNAME)
                && sameProp(target, springProps, PropertyKeyConst.PASSWORD)
                && sameProp(target, springProps, PropertyKeyConst.CONTEXT_PATH)
                && sameProp(target, springProps, PropertyKeyConst.ACCESS_KEY)
                && sameProp(target, springProps, PropertyKeyConst.SECRET_KEY);
    }

    private static boolean sameProp(Properties a, Properties b, String key) {
        String va = normalizeProp(a.getProperty(key));
        String vb = normalizeProp(b.getProperty(key));
        return va.equals(vb);
    }

    private static String normalizeProp(String value) {
        return StringUtils.hasText(value) ? value.trim() : "";
    }

    private static String buildFingerprint(Properties props) {
        if (props == null) {
            return "";
        }
        return normalizeProp(props.getProperty(PropertyKeyConst.SERVER_ADDR))
                + "|" + normalizeProp(props.getProperty(PropertyKeyConst.NAMESPACE))
                + "|" + normalizeProp(props.getProperty(PropertyKeyConst.USERNAME))
                + "|" + normalizeProp(props.getProperty(PropertyKeyConst.CONTEXT_PATH))
                + "|" + normalizeProp(props.getProperty(PropertyKeyConst.ACCESS_KEY));
    }

    private void closeOwnedConfigServiceQuietly() {
        if (sharedConfigService != null && ownsConfigService) {
            try {
                sharedConfigService.shutDown();
            } catch (Exception ex) {
                log.warn("[ATENG-SENTINEL-NACOS] 关闭共享 ConfigService 异常: {}",
                        SentinelMaskingUtil.maskSensitiveText(ex.getMessage(), 256));
            }
        }
        sharedConfigService = null;
        ownsConfigService = false;
        sharedFingerprint = null;
    }

    @Override
    public void close() {
        resourceLock.lock();
        try {
            closeOwnedConfigServiceQuietly();
            if (sharedExecutor != null) {
                sharedExecutor.shutdownNow();
                sharedExecutor = null;
            }
        } finally {
            if (resourceLock.isHeldByCurrentThread()) {
                resourceLock.unlock();
            }
        }
    }
}
