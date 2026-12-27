package io.github.atengk.cloud.dubbo.actuator;

import io.github.atengk.cloud.dubbo.metrics.DubboMetricsManager;
import io.github.atengk.cloud.dubbo.properties.AtengDubboProperties;
import io.github.atengk.cloud.dubbo.support.DubboMaskingSupport;
import io.github.atengk.cloud.dubbo.support.DubboNacosCoexistenceDiagnostics;
import org.apache.dubbo.common.URL;
import org.apache.dubbo.common.utils.SerializeSecurityManager;
import org.apache.dubbo.config.ApplicationConfig;
import org.apache.dubbo.config.ReferenceConfigBase;
import org.apache.dubbo.config.ServiceConfigBase;
import org.apache.dubbo.rpc.model.ApplicationModel;
import org.apache.dubbo.rpc.model.ConsumerModel;
import org.apache.dubbo.rpc.model.FrameworkModel;
import org.apache.dubbo.rpc.model.ModuleModel;
import org.apache.dubbo.rpc.model.ProviderModel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.actuate.endpoint.annotation.Endpoint;
import org.springframework.boot.actuate.endpoint.annotation.ReadOperation;
import org.springframework.lang.Nullable;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Dubbo 运行期治理全景只读诊断端点 ({@code /actuator/dubboServices})
 * <p>
 * 零敏感凭据输出（全部 URL 经 {@link DubboMaskingSupport#sanitizeUrl} 清洗，不输出任何 Same-Token 或注册中心账号密码），
 * 一站式返回：
 * <ul>
 *     <li>全局治理配置摘要；</li>
 *     <li>已导出 {@code @DubboService} 列表（接口、协议、端口、标签、超时与重试）；</li>
 *     <li>已引用 {@code @DubboReference} 列表（含 {@code retries > 0} 雪崩风险标识）；</li>
 *     <li>实时 Provider / Consumer / 虚拟线程过载保护池水位快照；</li>
 *     <li>反序列化安全策略与已触发告警类名列表（{@code warnedClasses}）；</li>
 *     <li>Dubbo 与 Spring Cloud Nacos 同名共存诊断报告；</li>
 *     <li>6 大治理事件累计计数器快照。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
@Endpoint(id = "dubboServices")
public class DubboServicesEndpoint {

    private static final Logger log = LoggerFactory.getLogger(DubboServicesEndpoint.class);

    private final AtengDubboProperties properties;
    @Nullable
    private final DubboMetricsManager metricsManager;
    @Nullable
    private final DubboNacosCoexistenceDiagnostics coexistenceDiagnostics;

    public DubboServicesEndpoint(AtengDubboProperties properties,
                                 @Nullable DubboMetricsManager metricsManager,
                                 @Nullable DubboNacosCoexistenceDiagnostics coexistenceDiagnostics) {
        this.properties = properties;
        this.metricsManager = metricsManager;
        this.coexistenceDiagnostics = coexistenceDiagnostics;
    }

    /**
     * 读取当前应用 Dubbo 服务治理全景只读快照
     *
     * @return 结构化诊断 JSON 视图
     */
    @ReadOperation
    public Map<String, Object> dubboServices() {
        Map<String, Object> root = new LinkedHashMap<>();
        root.put("summary", buildSummary());
        root.put("exportedServices", collectExportedServices());
        root.put("referredServices", collectReferredServices());
        root.put("threadPools", metricsManager != null ? metricsManager.getThreadPoolsSnapshot() : List.of());
        root.put("serializeSecurity", buildSerializeSecuritySnapshot());
        root.put("nacosCoexistence", buildCoexistenceSnapshot());
        root.put("governanceCounters", metricsManager != null ? metricsManager.getGovernanceCountersSnapshot() : Map.of());
        return Collections.unmodifiableMap(root);
    }

    private Map<String, Object> buildSummary() {
        Map<String, Object> summary = new LinkedHashMap<>();
        summary.put("enabled", properties.isEnabled());
        summary.put("timeoutMs", properties.getTimeout() != null ? properties.getTimeout().toMillis() : null);
        summary.put("retries", properties.getRetries());
        summary.put("payloadBytes", properties.getPayload() != null ? properties.getPayload().toBytes() : null);
        if (properties.getProtocol() != null) {
            summary.put("protocol", properties.getProtocol().getName());
            summary.put("port", properties.getProtocol().getPort());
            summary.put("serialization", properties.getProtocol().getSerialization());
        }
        if (properties.getApplication() != null) {
            summary.put("registerMode", properties.getApplication().getRegisterMode());
            summary.put("shutWaitMs", properties.getApplication().getShutWait() != null
                    ? properties.getApplication().getShutWait().toMillis() : null);
            summary.put("qosEnable", properties.getApplication().getQosEnable());
        }
        if (properties.getOverload() != null) {
            summary.put("overloadEnabled", properties.getOverload().isEnabled());
            summary.put("virtualThreads", properties.getOverload().isVirtualThreads());
        }
        if (properties.getLogging() != null) {
            summary.put("loggingMode", properties.getLogging().getMode() != null
                    ? properties.getLogging().getMode().name() : "OFF");
        }
        if (properties.getSameToken() != null) {
            summary.put("sameTokenEnabled", properties.getSameToken().isEnabled());
            summary.put("sameTokenCheck", properties.getSameToken().isCheck());
            summary.put("failClosedOnMissingProvider", properties.getSameToken().isFailClosedOnMissingProvider());
        }
        summary.put("meterRegistryAvailable", metricsManager != null && metricsManager.isMeterRegistryAvailable());
        return summary;
    }

    private List<Map<String, Object>> collectExportedServices() {
        List<Map<String, Object>> result = new ArrayList<>();
        try {
            ApplicationModel appModel = ApplicationModel.defaultModel();
            if (appModel == null || appModel.isDestroyed()) {
                return result;
            }
            Collection<ProviderModel> providerModels = appModel.getApplicationServiceRepository().allProviderModels();
            if (providerModels != null && !providerModels.isEmpty()) {
                for (ProviderModel model : providerModels) {
                    if (model == null) {
                        continue;
                    }
                    Map<String, Object> item = new LinkedHashMap<>();
                    item.put("serviceKey", model.getServiceKey());
                    item.put("interfaceName", model.getServiceName());
                    ServiceConfigBase<?> config = model.getServiceConfig();
                    if (config != null) {
                        item.put("group", config.getGroup());
                        item.put("version", config.getVersion());
                        item.put("tag", config.getTag());
                        item.put("timeout", config.getTimeout());
                        item.put("retries", config.getRetries());
                        item.put("exported", config.isExported());
                    }
                    List<String> sanitizedUrls = new ArrayList<>();
                    if (model.getServiceUrls() != null) {
                        for (URL url : model.getServiceUrls()) {
                            if (url != null) {
                                sanitizedUrls.add(DubboMaskingSupport.sanitizeUrl(url.toIdentityString()));
                            }
                        }
                    }
                    item.put("urls", sanitizedUrls);
                    result.add(Collections.unmodifiableMap(item));
                }
            }
        } catch (Throwable ex) {
            log.debug("[DUBBO-ACTUATOR] 采集已导出 Provider 服务列表时降级跳过: {}", ex.getMessage(), ex);
        }
        return Collections.unmodifiableList(result);
    }

    private List<Map<String, Object>> collectReferredServices() {
        List<Map<String, Object>> result = new ArrayList<>();
        try {
            ApplicationModel appModel = ApplicationModel.defaultModel();
            if (appModel == null || appModel.isDestroyed()) {
                return result;
            }
            Collection<ConsumerModel> consumerModels = appModel.getApplicationServiceRepository().allConsumerModels();
            if (consumerModels != null && !consumerModels.isEmpty()) {
                for (ConsumerModel model : consumerModels) {
                    if (model == null) {
                        continue;
                    }
                    Map<String, Object> item = new LinkedHashMap<>();
                    item.put("serviceKey", model.getServiceKey());
                    item.put("interfaceName", model.getServiceName());
                    ReferenceConfigBase<?> ref = model.getReferenceConfig();
                    Integer retries = null;
                    if (ref != null) {
                        retries = ref.getRetries();
                        item.put("group", ref.getGroup());
                        item.put("version", ref.getVersion());
                        item.put("timeout", ref.getTimeout());
                        item.put("retries", retries);
                        item.put("check", ref.isCheck());
                        item.put("mock", ref.getMock());
                    }
                    item.put("retriesRisk", retries != null && retries > 0);
                    result.add(Collections.unmodifiableMap(item));
                }
            } else {
                // 若尚无 ConsumerModel 缓存，回退扫描 ModuleConfigManager
                for (ModuleModel moduleModel : appModel.getModuleModels()) {
                    if (moduleModel == null || moduleModel.isDestroyed() || moduleModel.getConfigManager() == null) {
                        continue;
                    }
                    for (ReferenceConfigBase<?> ref : moduleModel.getConfigManager().getReferences()) {
                        if (ref == null) {
                            continue;
                        }
                        Map<String, Object> item = new LinkedHashMap<>();
                        item.put("interfaceName", ref.getInterface());
                        item.put("group", ref.getGroup());
                        item.put("version", ref.getVersion());
                        item.put("timeout", ref.getTimeout());
                        item.put("retries", ref.getRetries());
                        item.put("check", ref.isCheck());
                        item.put("mock", ref.getMock());
                        item.put("retriesRisk", ref.getRetries() != null && ref.getRetries() > 0);
                        result.add(Collections.unmodifiableMap(item));
                    }
                }
            }
        } catch (Throwable ex) {
            log.debug("[DUBBO-ACTUATOR] 采集已引用 Consumer 服务列表时降级跳过: {}", ex.getMessage(), ex);
        }
        return Collections.unmodifiableList(result);
    }

    private Map<String, Object> buildSerializeSecuritySnapshot() {
        Map<String, Object> sec = new LinkedHashMap<>();
        String configuredStatus = null;
        if (properties.getSecurity() != null && properties.getSecurity().getSerialize() != null) {
            var s = properties.getSecurity().getSerialize();
            configuredStatus = s.getCheckStatus();
            sec.put("configuredCheckStatus", configuredStatus);
            sec.put("autoTrustSerializeClass", s.getAutoTrustSerializeClass());
            sec.put("trustSerializeClassLevel", s.getTrustSerializeClassLevel());
            sec.put("allowPackages", s.getAllowPackages());
            sec.put("disallowPackages", s.getDisallowPackages());
        }
        try {
            ApplicationModel appModel = ApplicationModel.defaultModel();
            if (appModel != null && !appModel.isDestroyed()) {
                appModel.getApplicationConfigManager().getApplication()
                        .map(ApplicationConfig::getSerializeCheckStatus)
                        .ifPresent(st -> sec.put("effectiveApplicationCheckStatus", st));
            }
            SerializeSecurityManager securityManager = FrameworkModel.defaultModel()
                    .getBeanFactory()
                    .getBean(SerializeSecurityManager.class);
            if (securityManager != null) {
                Set<String> warned = securityManager.getWarnedClasses();
                sec.put("warnedClassesCount", warned != null ? warned.size() : 0);
                sec.put("warnedClasses", warned != null ? List.copyOf(warned) : List.of());
            }
        } catch (Throwable ex) {
            log.debug("[DUBBO-ACTUATOR] 采集反序列化安全告警快照时降级跳过: {}", ex.getMessage(), ex);
            sec.putIfAbsent("warnedClassesCount", 0);
            sec.putIfAbsent("warnedClasses", List.of());
        }
        return Collections.unmodifiableMap(sec);
    }

    private Map<String, Object> buildCoexistenceSnapshot() {
        if (coexistenceDiagnostics == null) {
            return Map.of("available", false);
        }
        DubboNacosCoexistenceDiagnostics.CoexistenceReport report = coexistenceDiagnostics.evaluate();
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("riskDetected", report.riskDetected());
        map.put("applicationName", report.applicationName());
        map.put("dubboApplicationName", report.dubboApplicationName());
        map.put("effectiveRegisterMode", report.effectiveRegisterMode());
        map.put("guardActive", report.guardActive());
        map.put("reason", report.reason());
        map.put("activeRegistries", report.activeRegistries());
        return Collections.unmodifiableMap(map);
    }
}
