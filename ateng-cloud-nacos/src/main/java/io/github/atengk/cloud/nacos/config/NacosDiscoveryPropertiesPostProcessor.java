package io.github.atengk.cloud.nacos.config;

import com.alibaba.cloud.nacos.NacosDiscoveryProperties;
import io.github.atengk.cloud.nacos.metadata.NacosMetadataProvider;
import io.github.atengk.cloud.nacos.metadata.NacosTopologyResolver;
import io.github.atengk.cloud.nacos.network.NacosNetworkAddressDetector;
import io.github.atengk.cloud.nacos.properties.AtengNacosProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.BeansException;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.core.Ordered;
import org.springframework.core.PriorityOrdered;
import org.springframework.core.env.Environment;
import org.springframework.util.StringUtils;

/**
 * Nacos 服务发现属性后置处理器
 *
 * <p>实现 {@link PriorityOrdered} 精确锚定在 {@code ConfigurationPropertiesBindingPostProcessor} 之后、
 * {@code CommonAnnotationBeanPostProcessor}（{@code NacosDiscoveryProperties.@PostConstruct init()}）之前执行，
 * 确保智能检测的注册网卡 IP、集群名称（覆盖默认 {@code DEFAULT} 占位值）与多维基础元数据在 Nacos 客户端初始化前生效。</p>
 *
 * @author Ateng
 * @since 2026-10-27
 */
public class NacosDiscoveryPropertiesPostProcessor implements BeanPostProcessor, PriorityOrdered {

    private static final Logger log = LoggerFactory.getLogger(NacosDiscoveryPropertiesPostProcessor.class);

    private static final String DEFAULT_CLUSTER_NAME = "DEFAULT";

    private final ObjectProvider<AtengNacosProperties> propertiesProvider;
    private final ObjectProvider<NacosNetworkAddressDetector> networkAddressDetectorProvider;
    private final ObjectProvider<NacosMetadataProvider> metadataProvider;
    private final ObjectProvider<Environment> environmentProvider;

    public NacosDiscoveryPropertiesPostProcessor(ObjectProvider<AtengNacosProperties> propertiesProvider,
                                                ObjectProvider<NacosNetworkAddressDetector> networkAddressDetectorProvider,
                                                ObjectProvider<NacosMetadataProvider> metadataProvider,
                                                ObjectProvider<Environment> environmentProvider) {
        this.propertiesProvider = propertiesProvider;
        this.networkAddressDetectorProvider = networkAddressDetectorProvider;
        this.metadataProvider = metadataProvider;
        this.environmentProvider = environmentProvider;
    }

    @Override
    public int getOrder() {
        // 晚于 ConfigurationPropertiesBindingPostProcessor (HIGHEST_PRECEDENCE + 1)，
        // 早于 CommonAnnotationBeanPostProcessor (LOWEST_PRECEDENCE - 3，执行 NacosDiscoveryProperties.init())
        return Ordered.HIGHEST_PRECEDENCE + 200;
    }

    @Override
    public Object postProcessBeforeInitialization(Object bean, String beanName) throws BeansException {
        if (bean instanceof NacosDiscoveryProperties discoveryProperties) {
            // 若显式关闭了 Nacos 注册发现 (如 spring.cloud.nacos.discovery.enabled: false)，则平滑 No-Op
            Environment environment = environmentProvider.getIfAvailable();
            boolean discoveryEnabled = environment == null || environment.getProperty("spring.cloud.nacos.discovery.enabled", Boolean.class, true);
            if (!discoveryEnabled) {
                log.debug("Nacos discovery is disabled. Skipping NacosDiscoveryProperties post processing.");
                return bean;
            }

            AtengNacosProperties properties = propertiesProvider.getIfAvailable();
            NacosNetworkAddressDetector networkAddressDetector = networkAddressDetectorProvider.getIfAvailable();
            NacosMetadataProvider metadata = metadataProvider.getIfAvailable();

            // 1. 智能注入精准注册 IP（若未在 YAML 中手动配置 spring.cloud.nacos.discovery.ip）
            if (!StringUtils.hasText(discoveryProperties.getIp()) && networkAddressDetector != null) {
                try {
                    AtengNacosProperties.NetworkProperties netProps = properties != null ? properties.getNetwork() : null;
                    String detectedIp = networkAddressDetector.detectIp(netProps);
                    discoveryProperties.setIp(detectedIp);
                    log.info("Injected detected network IP into NacosDiscoveryProperties: {}", detectedIp);
                } catch (Exception ex) {
                    throw new IllegalStateException("Failed to detect IP for NacosDiscoveryProperties: " + ex.getMessage(), ex);
                }
            }

            // 2. 注入集群标识（当用户未显式配置 spring.cloud.nacos.discovery.cluster-name 且当前为默认 DEFAULT 或空值时生效）
            String configuredCluster = NacosTopologyResolver.resolveCluster(properties, null);
            if (StringUtils.hasText(configuredCluster)) {
                String currentCluster = discoveryProperties.getClusterName();
                boolean explicitDiscoveryCluster = environment != null
                        && StringUtils.hasText(environment.getProperty("spring.cloud.nacos.discovery.cluster-name"));
                if (!StringUtils.hasText(currentCluster)
                        || (DEFAULT_CLUSTER_NAME.equals(currentCluster) && !explicitDiscoveryCluster)) {
                    discoveryProperties.setClusterName(configuredCluster);
                    log.info("Injected cluster name into NacosDiscoveryProperties: {}", configuredCluster);
                }
            }

            // 3. 预先注入基础元数据
            if (metadata != null) {
                if (discoveryProperties.getMetadata() == null) {
                    discoveryProperties.setMetadata(new java.util.LinkedHashMap<>());
                }
                metadata.populateMetadata(discoveryProperties.getMetadata());
            }
        }
        return bean;
    }
}
