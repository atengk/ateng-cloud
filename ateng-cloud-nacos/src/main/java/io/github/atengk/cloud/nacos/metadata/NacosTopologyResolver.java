package io.github.atengk.cloud.nacos.metadata;

import io.github.atengk.cloud.nacos.properties.AtengNacosProperties;
import org.springframework.core.env.Environment;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;

import java.util.Map;

/**
 * Nacos 可用区（Zone）与集群（Cluster）唯一权威优先级解析器
 *
 * <p>收口元数据提供者、属性后置处理器、健康诊断器、Actuator 端点与同机房负载均衡器之间的多头配置判定，
 * 严格遵循单一真值来源优先级链：
 * <ul>
 *     <li><b>Zone 优先级</b>：{@code metadata.zone} &gt; {@code ateng.cloud.nacos.zone}
 *     &gt; {@code spring.cloud.loadbalancer.zone} &gt; {@code ZONE} &gt; {@code REGION}；</li>
 *     <li><b>Cluster 优先级</b>：{@code metadata.cluster} &gt; {@code ateng.cloud.nacos.cluster}
 *     &gt; {@code spring.cloud.nacos.discovery.cluster-name}。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public final class NacosTopologyResolver {

    private NacosTopologyResolver() {
    }

    /**
     * 按统一优先级链解析当前节点所属可用区（Zone）
     *
     * @param properties  Nacos 治理配置属性（可为 null）
     * @param environment Spring 环境（可为 null）
     * @return 裁剪后的可用区标识；未配置时返回空字符串 {@code ""}
     */
    public static String resolveZone(@Nullable AtengNacosProperties properties, @Nullable Environment environment) {
        return resolveEffectiveZone(null, properties, environment);
    }

    /**
     * 综合运行时元数据快照与配置优先级链解析可用区（Zone）
     *
     * @param metadata    已采集的实例元数据快照（可为 null）
     * @param properties  Nacos 治理配置属性（可为 null）
     * @param environment Spring 环境（可为 null）
     * @return 裁剪后的可用区标识；未配置时返回空字符串 {@code ""}
     */
    public static String resolveEffectiveZone(@Nullable Map<String, String> metadata,
                                              @Nullable AtengNacosProperties properties,
                                              @Nullable Environment environment) {
        if (metadata != null) {
            String fromMeta = metadata.get(DefaultNacosMetadataProvider.KEY_ZONE);
            if (StringUtils.hasText(fromMeta)) {
                return fromMeta.trim();
            }
        }
        if (properties != null) {
            if (properties.getMetadata() != null && StringUtils.hasText(properties.getMetadata().getZone())) {
                return properties.getMetadata().getZone().trim();
            }
            if (StringUtils.hasText(properties.getZone())) {
                return properties.getZone().trim();
            }
        }
        if (environment != null) {
            String lbZone = environment.getProperty("spring.cloud.loadbalancer.zone");
            if (StringUtils.hasText(lbZone)) {
                return lbZone.trim();
            }
            String envZone = environment.getProperty("ZONE");
            if (StringUtils.hasText(envZone)) {
                return envZone.trim();
            }
            String envRegion = environment.getProperty("REGION");
            if (StringUtils.hasText(envRegion)) {
                return envRegion.trim();
            }
        }
        return "";
    }

    /**
     * 按统一优先级链解析当前节点所属集群名称（Cluster）
     *
     * @param properties  Nacos 治理配置属性（可为 null）
     * @param environment Spring 环境（可为 null）
     * @return 裁剪后的集群标识；未配置时返回空字符串 {@code ""}
     */
    public static String resolveCluster(@Nullable AtengNacosProperties properties, @Nullable Environment environment) {
        return resolveEffectiveCluster(null, properties, environment);
    }

    /**
     * 综合运行时元数据快照与配置优先级链解析集群名称（Cluster）
     *
     * @param metadata    已采集的实例元数据快照（可为 null）
     * @param properties  Nacos 治理配置属性（可为 null）
     * @param environment Spring 环境（可为 null）
     * @return 裁剪后的集群标识；未配置时返回空字符串 {@code ""}
     */
    public static String resolveEffectiveCluster(@Nullable Map<String, String> metadata,
                                                 @Nullable AtengNacosProperties properties,
                                                 @Nullable Environment environment) {
        if (metadata != null) {
            String fromMeta = metadata.get(DefaultNacosMetadataProvider.KEY_CLUSTER);
            if (StringUtils.hasText(fromMeta)) {
                return fromMeta.trim();
            }
        }
        if (properties != null) {
            if (properties.getMetadata() != null && StringUtils.hasText(properties.getMetadata().getCluster())) {
                return properties.getMetadata().getCluster().trim();
            }
            if (StringUtils.hasText(properties.getCluster())) {
                return properties.getCluster().trim();
            }
        }
        if (environment != null) {
            String discoveryCluster = environment.getProperty("spring.cloud.nacos.discovery.cluster-name");
            if (StringUtils.hasText(discoveryCluster)) {
                return discoveryCluster.trim();
            }
        }
        return "";
    }
}
