package io.github.atengk.cloud.nacos.network;

import io.github.atengk.cloud.nacos.properties.AtengNacosProperties;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 网卡智能清洗与 IP 选择器单元测试
 *
 * @author Ateng
 * @since 2026-10-27
 */
class NacosNetworkAddressDetectorTest {

    private final NacosNetworkAddressDetector detector = new NacosNetworkAddressDetector();

    @Test
    @DisplayName("测试常见虚拟网卡黑名单模式匹配")
    void testIgnoredInterfaceMatching() {
        List<String> ignoredPatterns = Arrays.asList(
                "docker0", "flannel.*", "cni.*", "veth.*", "vmnet.*", "virbr.*", "br-.*"
        );

        assertThat(detector.isIgnoredInterface("docker0", ignoredPatterns)).isTrue();
        assertThat(detector.isIgnoredInterface("DOCKER0", ignoredPatterns)).isTrue();
        assertThat(detector.isIgnoredInterface("flannel.1", ignoredPatterns)).isTrue();
        assertThat(detector.isIgnoredInterface("cni0", ignoredPatterns)).isTrue();
        assertThat(detector.isIgnoredInterface("veth12345", ignoredPatterns)).isTrue();
        assertThat(detector.isIgnoredInterface("br-9876", ignoredPatterns)).isTrue();
        assertThat(detector.isIgnoredInterface("vmnet8", ignoredPatterns)).isTrue();
        assertThat(detector.isIgnoredInterface("VirtualBox Host-Only Ethernet Adapter", Arrays.asList(".*vbox.*", ".*virtualbox.*"))).isTrue();
        assertThat(detector.isIgnoredInterface("vEthernet (FSE HostVnic)", Arrays.asList(".*vethernet.*"))).isTrue();

        // 真实物理网卡绝不能被误伤忽略（且严格全串匹配，eth0 不得误匹配 veth0）
        assertThat(detector.isIgnoredInterface("eth0", ignoredPatterns)).isFalse();
        assertThat(detector.isIgnoredInterface("ens33", ignoredPatterns)).isFalse();
        assertThat(detector.isIgnoredInterface("en0", ignoredPatterns)).isFalse();
        assertThat(detector.isIgnoredInterface("wlan0", ignoredPatterns)).isFalse();
        assertThat(detector.isIgnoredInterface("veth0", Collections.singletonList("eth0"))).isFalse();

        // 默认黑名单覆盖 K8s CNI、VPN 与桌面虚拟网卡
        AtengNacosProperties.NetworkProperties defaultProps = new AtengNacosProperties.NetworkProperties();
        assertThat(detector.isIgnoredInterface("cali123456", defaultProps.getIgnoredInterfaces())).isTrue();
        assertThat(detector.isIgnoredInterface("tailscale0", defaultProps.getIgnoredInterfaces())).isTrue();
        assertThat(detector.isIgnoredInterface("utun3", defaultProps.getIgnoredInterfaces())).isTrue();
        assertThat(detector.isIgnoredInterface("clash-meta", defaultProps.getIgnoredInterfaces())).isTrue();
    }

    @Test
    @DisplayName("测试首选网段规则兼容 CIDR、通配符与传统前缀，以及全口径回环判定")
    void testPreferredNetworkAndLoopbackChecks() {
        assertThat(NacosNetworkAddressDetector.matchesPreferredNetwork("10.20.30.40", "10.0.0.0/8")).isTrue();
        assertThat(NacosNetworkAddressDetector.matchesPreferredNetwork("192.168.1.55", "192.168.1.0/24")).isTrue();
        assertThat(NacosNetworkAddressDetector.matchesPreferredNetwork("192.168.2.55", "192.168.1.0/24")).isFalse();
        assertThat(NacosNetworkAddressDetector.matchesPreferredNetwork("192.168.3.99", "192.168.3.*")).isTrue();
        assertThat(NacosNetworkAddressDetector.matchesPreferredNetwork("172.16.8.1", "172.16.")).isTrue();

        assertThat(NacosNetworkAddressDetector.isLoopbackAddress("127.0.0.1")).isTrue();
        assertThat(NacosNetworkAddressDetector.isLoopbackAddress("127.0.1.1")).isTrue();
        assertThat(NacosNetworkAddressDetector.isLoopbackAddress("::1")).isTrue();
        assertThat(NacosNetworkAddressDetector.isLoopbackAddress("[::1]")).isTrue();
        assertThat(NacosNetworkAddressDetector.isLoopbackAddress("localhost")).isTrue();
        assertThat(NacosNetworkAddressDetector.isLoopbackAddress("10.0.0.1")).isFalse();
    }

    @Test
    @DisplayName("测试开启 failOnMissingInterface 时显式指定不存在网卡立即 Fail-Fast 阻断")
    void testFailFastWhenSpecifiedInterfaceMissing() {
        AtengNacosProperties.NetworkProperties props = new AtengNacosProperties.NetworkProperties();
        props.setNetworkInterface("non_existent_interface_xyz_999");
        props.setFailOnMissingInterface(true);

        assertThatThrownBy(() -> detector.detect(props))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("fail-on-missing-interface is enabled");
    }

    @Test
    @DisplayName("测试在当前运行环境中能侦测到有效的非回环或安全保底 IP")
    void testDetectIpInCurrentEnvironment() {
        AtengNacosProperties.NetworkProperties props = new AtengNacosProperties.NetworkProperties();
        props.setFailOnLoopback(false);

        String ip = detector.detectIp(props);

        assertThat(ip).isNotBlank();
        // 校验返回的是有效的 IPv4 格式
        assertThat(ip.split("\\.")).hasSize(4);
    }

    @Test
    @DisplayName("测试指定不存在网卡时优雅降级自动侦测")
    void testFallbackWhenSpecifiedInterfaceNotFound() {
        AtengNacosProperties.NetworkProperties props = new AtengNacosProperties.NetworkProperties();
        props.setNetworkInterface("non_existent_interface_xyz_999");
        props.setFailOnLoopback(false);

        String ip = detector.detectIp(props);

        assertThat(ip).isNotBlank();
        assertThat(ip.split("\\.")).hasSize(4);
    }

    @Test
    @DisplayName("测试当全部网卡被过滤仅剩回环且开启 failOnLoopback 时强校验 Fail-Fast 阻断")
    void testFailFastWhenOnlyLoopbackAvailable() {
        AtengNacosProperties.NetworkProperties props = new AtengNacosProperties.NetworkProperties();
        props.setIgnoredInterfaces(Collections.singletonList(".*")); // 忽略所有网卡强制回环
        props.setFailOnLoopback(true);

        assertThatThrownBy(() -> detector.detectIp(props))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("fail-on-loopback is enabled");
    }

    @Test
    @DisplayName("测试 detect 返回包含 IP、物理网卡与回环标记的结构化侦测结果")
    void testDetectReturnsStructuredResult() {
        AtengNacosProperties.NetworkProperties props = new AtengNacosProperties.NetworkProperties();
        props.setFailOnLoopback(false);

        NetworkAddressResult result = detector.detect(props);

        assertThat(result).isNotNull();
        assertThat(result.getIp()).isNotBlank();
        assertThat(result.getNetworkInterface()).isNotBlank();
        assertThat(result.toString()).contains("NetworkAddressResult");
    }

    @Test
    @DisplayName("测试忽略全部网卡且允许回环时返回 loopback 结构化结果")
    void testDetectFallbackToLoopbackResult() {
        AtengNacosProperties.NetworkProperties props = new AtengNacosProperties.NetworkProperties();
        props.setIgnoredInterfaces(Collections.singletonList(".*"));
        props.setFailOnLoopback(false);

        NetworkAddressResult result = detector.detect(props);

        assertThat(result).isNotNull();
        assertThat(result.getIp()).isEqualTo("127.0.0.1");
        assertThat(result.getNetworkInterface()).isEqualTo("lo");
        assertThat(result.isLoopback()).isTrue();
    }
}
