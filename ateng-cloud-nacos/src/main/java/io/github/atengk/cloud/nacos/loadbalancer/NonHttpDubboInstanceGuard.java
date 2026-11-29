package io.github.atengk.cloud.nacos.loadbalancer;

import io.github.atengk.cloud.nacos.properties.AtengNacosProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.cloud.client.ServiceInstance;
import org.springframework.core.env.Environment;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

/**
 * Spring Cloud LoadBalancer 非 HTTP 纯 Dubbo 应用级实例识别与过滤防线
 *
 * <p>当业务微服务沿用相同应用名向 Nacos 同时注册 Spring Cloud HTTP 实例与 Apache Dubbo 3 应用级 RPC 实例时，
 * 仅当实例元数据包含 Dubbo 应用级发现特征键且 {@code preserved.register.source != SPRING_CLOUD} 时判定为纯 Dubbo 实例并剔除，
 * 对不带 {@code preserved.register.source} 的第三方或手工注册普通 HTTP 实例绝不误杀。</p>
 *
 * @author Ateng
 * @since 2026-11-29
 */
public final class NonHttpDubboInstanceGuard {

    private static final Logger log = LoggerFactory.getLogger(NonHttpDubboInstanceGuard.class);

    /**
     * 负载均衡过滤非 HTTP Dubbo 实例开关配置键
     */
    public static final String PROPERTY_EXCLUDE_NON_HTTP_DUBBO_INSTANCES =
            "ateng.cloud.nacos.loadbalancer.exclude-non-http-dubbo-instances";

    /**
     * Spring Cloud Alibaba Nacos 实例注册来源元数据键名
     */
    public static final String METADATA_KEY_REGISTER_SOURCE = "preserved.register.source";

    /**
     * Spring Cloud HTTP 服务标准注册来源值
     */
    public static final String REGISTER_SOURCE_SPRING_CLOUD = "SPRING_CLOUD";

    /**
     * Apache Dubbo 3 应用级服务发现注入 Nacos 的特征元数据键集合
     */
    public static final List<String> DUBBO_APP_DISCOVERY_METADATA_KEYS = List.of(
            "dubbo.metadata-service.url-params",
            "dubbo.endpoints",
            "dubbo.metadata.revision",
            "dubbo.metadata.storage-type",
            "dubbo.metadata-service.urls"
    );

    private NonHttpDubboInstanceGuard() {
    }

    /**
     * 解析当前环境是否启用非 HTTP Dubbo 实例过滤防线
     *
     * @param properties  Nacos 配置属性（可为 null）
     * @param environment Spring 环境抽象（可为 null）
     * @return 开启过滤返回 true，显式关闭返回 false
     */
    public static boolean isExcludeEnabled(@Nullable AtengNacosProperties properties,
                                           @Nullable Environment environment) {
        if (properties != null && properties.getLoadbalancer() != null) {
            return properties.getLoadbalancer().isExcludeNonHttpDubboInstances();
        }
        if (environment != null) {
            Boolean enabled = environment.getProperty(PROPERTY_EXCLUDE_NON_HTTP_DUBBO_INSTANCES, Boolean.class);
            if (enabled != null) {
                return enabled;
            }
        }
        return true;
    }

    /**
     * 判定服务实例是否为 Nacos 同名服务下非 HTTP 的纯 Dubbo 应用级实例
     *
     * @param instance 服务实例（可为 null）
     * @return 为纯 Dubbo 应用级实例返回 true，否则返回 false
     */
    public static boolean isNonHttpDubboInstance(@Nullable ServiceInstance instance) {
        if (instance == null) {
            return false;
        }
        return isNonHttpDubboInstance(instance.getMetadata());
    }

    /**
     * 依据实例元数据判定是否为非 HTTP 的纯 Dubbo 应用级实例
     *
     * @param metadata 实例元数据映射（可为 null）
     * @return 命中 Dubbo 应用级特征键且非 {@code SPRING_CLOUD} 来源返回 true，否则返回 false
     */
    public static boolean isNonHttpDubboInstance(@Nullable Map<String, String> metadata) {
        if (metadata == null || metadata.isEmpty()) {
            return false;
        }

        String registerSource = metadata.get(METADATA_KEY_REGISTER_SOURCE);
        if (StringUtils.hasText(registerSource)
                && REGISTER_SOURCE_SPRING_CLOUD.equalsIgnoreCase(registerSource.trim())) {
            return false;
        }

        for (String key : DUBBO_APP_DISCOVERY_METADATA_KEYS) {
            if (StringUtils.hasText(metadata.get(key))) {
                return true;
            }
        }
        return false;
    }

    /**
     * 从候选实例集合中剥离非 HTTP 的纯 Dubbo 应用级实例
     *
     * @param instances 候选服务实例集合
     * @param serviceId 目标服务标识（用于诊断日志）
     * @return 过滤后的 HTTP 可路由实例不可变列表；全过滤为空时 Fail-Closed 返回空列表
     */
    public static List<ServiceInstance> filterHttpInstances(@Nullable List<ServiceInstance> instances,
                                                            @Nullable String serviceId) {
        if (instances == null || instances.isEmpty()) {
            return Collections.emptyList();
        }

        List<ServiceInstance> filtered = new ArrayList<>(instances.size());
        int excludedCount = 0;

        for (ServiceInstance instance : instances) {
            if (instance == null) {
                continue;
            }
            if (isNonHttpDubboInstance(instance)) {
                excludedCount++;
            } else {
                filtered.add(instance);
            }
        }

        if (excludedCount > 0) {
            String targetService = StringUtils.hasText(serviceId) ? serviceId : "unknown";
            if (filtered.isEmpty()) {
                log.warn("[ateng-cloud-nacos] 服务 '{}' 的全部 {} 个候选实例均为非 HTTP 的纯 Dubbo 应用级实例，"
                                + "已执行 Fail-Closed 剥离并返回空列表（绝不向 Dubbo RPC 端口投递 HTTP 流量）。",
                        targetService, excludedCount);
                return Collections.emptyList();
            }
            log.debug("[ateng-cloud-nacos] 已从服务 '{}' 候选实例中过滤 {} 个非 HTTP 的纯 Dubbo 应用级实例，剩余 {} 个 HTTP 实例。",
                    targetService, excludedCount, filtered.size());
        }

        return filtered.isEmpty() ? Collections.emptyList() : Collections.unmodifiableList(filtered);
    }
}
