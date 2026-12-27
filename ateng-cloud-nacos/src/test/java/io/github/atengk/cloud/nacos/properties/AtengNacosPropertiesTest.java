package io.github.atengk.cloud.nacos.properties;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.ConfigurationPropertySource;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;
import org.springframework.util.unit.DataSize;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Nacos 配置属性单元测试
 *
 * @author Ateng
 * @since 2026-10-27
 */
class AtengNacosPropertiesTest {

    @Test
    @DisplayName("测试默认配置属性基线符合生产标准")
    void testDefaultValues() {
        AtengNacosProperties props = new AtengNacosProperties();

        assertThat(props.isEnabled()).isTrue();
        assertThat(props.getDrainTimeout()).isEqualTo(Duration.ofSeconds(10));
        assertThat(props.getZone()).isEmpty();
        assertThat(props.getCluster()).isEmpty();

        // 默认元数据配置
        AtengNacosProperties.MetadataProperties meta = props.getMetadata();
        assertThat(meta.isStartupTime()).isTrue();
        assertThat(meta.getWarmupDuration()).isEqualTo(Duration.ofSeconds(60));
        assertThat(meta.getVersion()).isEmpty();
        assertThat(meta.getEnv()).isEmpty();
        assertThat(meta.getTrafficTag()).isEmpty();
        assertThat(meta.getCustom()).isEmpty();

        // 默认网络配置
        AtengNacosProperties.NetworkProperties net = props.getNetwork();
        assertThat(net.isFailOnLoopback()).isTrue();
        assertThat(net.getNetworkInterface()).isEmpty();
        assertThat(net.getIgnoredInterfaces()).contains("docker0");

        // 默认端点配置
        AtengNacosProperties.EndpointProperties ep = props.getEndpoint();
        assertThat(ep.isEnabled()).isTrue();

        // 默认配置中心治理配置
        AtengNacosProperties.ConfigProperties cfg = props.getConfig();
        assertThat(cfg.isEnabled()).isTrue();
        assertThat(cfg.getTimeout()).isEqualTo(Duration.ofSeconds(3));
        assertThat(cfg.getDefaultGroup()).isEqualTo("DEFAULT_GROUP");
        assertThat(cfg.isCheckOnStartup()).isTrue();
        assertThat(cfg.isEnforceBeanImmutability()).isTrue();

        // 默认监控指标配置
        AtengNacosProperties.MetricsProperties metrics = props.getMetrics();
        assertThat(metrics.isEnabled()).isTrue();

        // 默认负载均衡防线开关
        assertThat(props.getLoadbalancer().isExcludeNonHttpDubboInstances()).isTrue();
        assertThat(props.isExcludeNonHttpDubboInstances()).isTrue();
        assertThat(props.getLoadbalancer().getCacheTtl()).isEqualTo(Duration.ofSeconds(3));
        assertThat(props.getLoadbalancer().isFallbackOnAllZeroWeight()).isTrue();
        assertThat(props.isFallbackOnAllZeroWeight()).isTrue();

        // 新增生产护栏默认值
        assertThat(props.getNetwork().isFailOnMissingInterface()).isFalse();
        assertThat(props.getNetwork().getIgnoredInterfaces()).contains("cali.*", "utun.*", "tailscale.*", "wsl.*");
        assertThat(props.getEndpoint().isWriteEnabled()).isTrue();
        assertThat(props.getHealth().isIndicatorEnabled()).isTrue();
        assertThat(props.getHealth().isDownOnDisconnected()).isFalse();
        assertThat(props.getConfig().getMaxContentSize()).isEqualTo(DataSize.ofMegabytes(2));
        assertThat(props.getConfig().getSensitiveKeys()).isEmpty();
        assertThatCode(props::afterPropertiesSet).doesNotThrowAnyException();
    }

    @Test
    @DisplayName("测试强类型 Duration 与嵌套属性增量热绑")
    void testPropertyBinding() {
        Map<String, Object> map = new HashMap<>();
        map.put("ateng.cloud.nacos.enabled", "true");
        map.put("ateng.cloud.nacos.drain-timeout", "15s");
        map.put("ateng.cloud.nacos.zone", "beijing-az1");
        map.put("ateng.cloud.nacos.metadata.startup-time", "true");
        map.put("ateng.cloud.nacos.metadata.warmup-duration", "120s");
        map.put("ateng.cloud.nacos.metadata.version", "2.1.0");
        map.put("ateng.cloud.nacos.metadata.custom.region", "cn-north-1");
        map.put("ateng.cloud.nacos.network.fail-on-loopback", "true");
        map.put("ateng.cloud.nacos.network.preferred-networks[0]", "10.0.");
        map.put("ateng.cloud.nacos.config.enabled", "true");
        map.put("ateng.cloud.nacos.config.timeout", "5s");
        map.put("ateng.cloud.nacos.config.default-group", "MY_GROUP");
        map.put("ateng.cloud.nacos.config.check-on-startup", "false");
        map.put("ateng.cloud.nacos.loadbalancer.exclude-non-http-dubbo-instances", "false");

        ConfigurationPropertySource source = new MapConfigurationPropertySource(map);
        Binder binder = new Binder(source);

        AtengNacosProperties props = binder.bind("ateng.cloud.nacos", Bindable.of(AtengNacosProperties.class)).get();

        assertThat(props.getDrainTimeout()).isEqualTo(Duration.ofSeconds(15));
        assertThat(props.getZone()).isEqualTo("beijing-az1");
        assertThat(props.getMetadata().getWarmupDuration()).isEqualTo(Duration.ofSeconds(120));
        assertThat(props.getMetadata().getVersion()).isEqualTo("2.1.0");
        assertThat(props.getMetadata().getCustom()).containsEntry("region", "cn-north-1");
        assertThat(props.getNetwork().isFailOnLoopback()).isTrue();
        assertThat(props.getNetwork().getPreferredNetworks()).containsExactly("10.0.");
        assertThat(props.getConfig().isEnabled()).isTrue();
        assertThat(props.getConfig().getTimeout()).isEqualTo(Duration.ofSeconds(5));
        assertThat(props.getConfig().getDefaultGroup()).isEqualTo("MY_GROUP");
        assertThat(props.getConfig().isCheckOnStartup()).isFalse();
        assertThat(props.getLoadbalancer().isExcludeNonHttpDubboInstances()).isFalse();
        assertThat(props.isExcludeNonHttpDubboInstances()).isFalse();
    }

    @Test
    @DisplayName("测试新增配置属性强类型绑定（DataSize / Duration / Health / Endpoint / Network）")
    void testExtendedPropertyBinding() {
        Map<String, Object> map = new HashMap<>();
        map.put("ateng.cloud.nacos.network.fail-on-missing-interface", "true");
        map.put("ateng.cloud.nacos.endpoint.write-enabled", "false");
        map.put("ateng.cloud.nacos.health.indicator-enabled", "false");
        map.put("ateng.cloud.nacos.health.down-on-disconnected", "true");
        map.put("ateng.cloud.nacos.config.max-content-size", "512KB");
        map.put("ateng.cloud.nacos.config.sensitive-keys[0]", "merchant-sign");
        map.put("ateng.cloud.nacos.loadbalancer.cache-ttl", "5s");
        map.put("ateng.cloud.nacos.loadbalancer.fallback-on-all-zero-weight", "false");

        Binder binder = new Binder(new MapConfigurationPropertySource(map));
        AtengNacosProperties props = binder.bind("ateng.cloud.nacos", Bindable.of(AtengNacosProperties.class)).get();

        assertThat(props.getNetwork().isFailOnMissingInterface()).isTrue();
        assertThat(props.getEndpoint().isWriteEnabled()).isFalse();
        assertThat(props.getHealth().isIndicatorEnabled()).isFalse();
        assertThat(props.getHealth().isDownOnDisconnected()).isTrue();
        assertThat(props.getConfig().getMaxContentSize()).isEqualTo(DataSize.ofKilobytes(512));
        assertThat(props.getConfig().getSensitiveKeys()).containsExactly("merchant-sign");
        assertThat(props.getLoadbalancer().getCacheTtl()).isEqualTo(Duration.ofSeconds(5));
        assertThat(props.getLoadbalancer().isFallbackOnAllZeroWeight()).isFalse();
        assertThat(props.isFallbackOnAllZeroWeight()).isFalse();
        assertThatCode(props::validate).doesNotThrowAnyException();
    }

    @Test
    @DisplayName("测试启动期 Fail-Fast 配置边界校验阻断非法参数")
    void testValidateFailFastBoundaries() {
        // 1. 负数 drainTimeout
        AtengNacosProperties p1 = new AtengNacosProperties();
        p1.setDrainTimeout(Duration.ofSeconds(-1));
        assertThatThrownBy(p1::validate)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("drain-timeout");

        // 2. 非正 config.timeout
        AtengNacosProperties p2 = new AtengNacosProperties();
        p2.getConfig().setTimeout(Duration.ZERO);
        assertThatThrownBy(p2::validate)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("config.timeout");

        // 3. 非正 maxContentSize
        AtengNacosProperties p3 = new AtengNacosProperties();
        p3.getConfig().setMaxContentSize(DataSize.ofBytes(0));
        assertThatThrownBy(p3::validate)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("max-content-size");

        // 4. 越界 warmupFloorWeightRatio
        AtengNacosProperties p4 = new AtengNacosProperties();
        p4.getLoadbalancer().setWarmupFloorWeightRatio(0.0);
        assertThatThrownBy(p4::validate)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("warmup-floor-weight-ratio");

        // 5. 反转 adaptiveWeight 阈值 (high <= medium)
        AtengNacosProperties p5 = new AtengNacosProperties();
        p5.getLoadbalancer().getAdaptiveWeight().setMediumLoadThreshold(0.85);
        p5.getLoadbalancer().getAdaptiveWeight().setHighLoadThreshold(0.70);
        assertThatThrownBy(p5::validate)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("high-load-threshold");

        // 6. 越界 dampingRatio / sampleInterval
        AtengNacosProperties p6 = new AtengNacosProperties();
        p6.getLoadbalancer().getAdaptiveWeight().setDampingRatio(1.5);
        assertThatThrownBy(p6::validate)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("damping-ratio");

        AtengNacosProperties p7 = new AtengNacosProperties();
        p7.getLoadbalancer().getAdaptiveWeight().setSampleInterval(Duration.ZERO);
        assertThatThrownBy(p7::validate)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("sample-interval");

        // 7. 负数 cacheTtl
        AtengNacosProperties p8 = new AtengNacosProperties();
        p8.getLoadbalancer().setCacheTtl(Duration.ofSeconds(-5));
        assertThatThrownBy(p8::validate)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("cache-ttl");
    }
}
