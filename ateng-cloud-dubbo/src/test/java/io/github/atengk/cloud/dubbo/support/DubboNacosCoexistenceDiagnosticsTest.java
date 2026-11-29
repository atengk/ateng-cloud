package io.github.atengk.cloud.dubbo.support;

import io.github.atengk.cloud.dubbo.properties.AtengDubboProperties;
import org.apache.dubbo.config.ApplicationConfig;
import org.apache.dubbo.config.RegistryConfig;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.mock.env.MockEnvironment;

import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link DubboNacosCoexistenceDiagnostics} 启动诊断防线单元测试
 *
 * @author Ateng
 * @since 2026-11-29
 */
@ExtendWith(OutputCaptureExtension.class)
class DubboNacosCoexistenceDiagnosticsTest {

    @Test
    @DisplayName("同名共存且禁用过滤防线（exclude-non-http-dubbo-instances=false）时输出清晰 WARN 告警")
    void testWarnWhenSameNameAndExcludeDisabled(CapturedOutput output) {
        MockEnvironment env = new MockEnvironment()
                .withProperty("spring.application.name", "order-service")
                .withProperty("dubbo.application.name", "order-service")
                .withProperty("dubbo.registry.address", "nacos://127.0.0.1:8848")
                .withProperty("ateng.cloud.nacos.loadbalancer.exclude-non-http-dubbo-instances", "false");

        DubboNacosCoexistenceDiagnostics diagnostics = new DubboNacosCoexistenceDiagnostics(
                new AtengDubboProperties(),
                env,
                providerOf(new ApplicationConfig("order-service")),
                providerOf(new RegistryConfig("nacos://127.0.0.1:8848")),
                () -> true,
                () -> true
        );

        assertThat(diagnostics.diagnose()).isTrue();
        assertThat(output.getOut() + output.getErr())
                .contains("[DUBBO-NACOS-DIAG]")
                .contains("order-service")
                .contains("exclude-non-http-dubbo-instances=false");
    }

    @Test
    @DisplayName("同名共存且注册模式为 all、LoadBalancer 关闭或缺失 Nacos 过滤防线时均输出 WARN 告警")
    void testWarnWhenModeAllOrGuardMissingOrLoadBalancerDisabled(CapturedOutput output) {
        // 1. 注册模式为 all 且 loadbalancer.enabled=false
        AtengDubboProperties allModeProps = new AtengDubboProperties();
        allModeProps.getApplication().setRegisterMode("all");
        MockEnvironment lbDisabledEnv = new MockEnvironment()
                .withProperty("spring.application.name", "pay-service")
                .withProperty("dubbo.application.name", "pay-service")
                .withProperty("ateng.cloud.nacos.loadbalancer.enabled", "false");

        DubboNacosCoexistenceDiagnostics lbDisabledDiag = new DubboNacosCoexistenceDiagnostics(
                allModeProps, lbDisabledEnv, null, null, () -> true, () -> true);
        assertThat(lbDisabledDiag.diagnose()).isTrue();

        // 2. 缺失 ateng-cloud-nacos 过滤防线但配置了 Nacos Discovery server-addr
        MockEnvironment missingGuardEnv = new MockEnvironment()
                .withProperty("spring.application.name", "inventory-service")
                .withProperty("spring.cloud.nacos.discovery.server-addr", "127.0.0.1:8848");
        RegistryConfig nacosReg = new RegistryConfig("127.0.0.1:8848");
        nacosReg.setProtocol("nacos");
        ApplicationConfig appConfig = new ApplicationConfig("inventory-service");
        appConfig.setRegisterMode("instance");

        DubboNacosCoexistenceDiagnostics missingGuardDiag = new DubboNacosCoexistenceDiagnostics(
                new AtengDubboProperties(),
                missingGuardEnv,
                providerOf(appConfig),
                providerOf(nacosReg),
                () -> false,
                () -> false
        );
        assertThat(missingGuardDiag.diagnose()).isTrue();
        assertThat(output.getOut() + output.getErr())
                .contains("pay-service")
                .contains("inventory-service")
                .contains("类路径未引入 ateng-cloud-nacos");
    }

    @Test
    @DisplayName("开启过滤防线、切换 interface 模式、N/A 离线或异名等场景绝不误报")
    void testNoFalsePositives() {
        // 1. 默认过滤防线开启 -> 不告警
        MockEnvironment defaultSafeEnv = new MockEnvironment()
                .withProperty("spring.application.name", "order-service")
                .withProperty("dubbo.application.name", "order-service")
                .withProperty("dubbo.registry.address", "nacos://127.0.0.1:8848");
        assertThat(new DubboNacosCoexistenceDiagnostics(
                new AtengDubboProperties(), defaultSafeEnv, null, null, () -> true, () -> true).diagnose()).isFalse();

        // 2. register-mode=interface（通过属性或 RegistryConfig）-> 不告警
        MockEnvironment unsafeGuardEnv = new MockEnvironment()
                .withProperty("spring.application.name", "order-service")
                .withProperty("dubbo.application.name", "order-service")
                .withProperty("dubbo.registry.address", "nacos://127.0.0.1:8848")
                .withProperty("ateng.cloud.nacos.loadbalancer.exclude-non-http-dubbo-instances", "false");
        AtengDubboProperties interfaceProps = new AtengDubboProperties();
        interfaceProps.getApplication().setRegisterMode("interface");
        assertThat(new DubboNacosCoexistenceDiagnostics(
                interfaceProps, unsafeGuardEnv, null, null, () -> true, () -> true).diagnose()).isFalse();

        RegistryConfig interfaceRegistry = new RegistryConfig("nacos://127.0.0.1:8848");
        interfaceRegistry.setRegisterMode("interface");
        assertThat(new DubboNacosCoexistenceDiagnostics(
                new AtengDubboProperties(), unsafeGuardEnv, null, providerOf(interfaceRegistry), () -> true, () -> true).diagnose()).isFalse();

        // 3. dubbo.registry.address=N/A 或 zookeeper:// -> 不告警
        MockEnvironment naEnv = new MockEnvironment()
                .withProperty("spring.application.name", "order-service")
                .withProperty("dubbo.application.name", "order-service")
                .withProperty("dubbo.registry.address", "N/A")
                .withProperty("ateng.cloud.nacos.loadbalancer.exclude-non-http-dubbo-instances", "false");
        assertThat(new DubboNacosCoexistenceDiagnostics(
                new AtengDubboProperties(), naEnv, null, null, () -> true, () -> true).diagnose()).isFalse();

        MockEnvironment zkEnv = new MockEnvironment()
                .withProperty("spring.application.name", "order-service")
                .withProperty("dubbo.application.name", "order-service")
                .withProperty("dubbo.registry.address", "zookeeper://127.0.0.1:2181")
                .withProperty("ateng.cloud.nacos.loadbalancer.exclude-non-http-dubbo-instances", "false");
        assertThat(new DubboNacosCoexistenceDiagnostics(
                new AtengDubboProperties(), zkEnv, null, null, () -> true, () -> true).diagnose()).isFalse();

        // 4. spring.cloud.nacos.discovery.enabled=false -> 不告警
        MockEnvironment discoveryDisabledEnv = new MockEnvironment()
                .withProperty("spring.application.name", "order-service")
                .withProperty("dubbo.application.name", "order-service")
                .withProperty("spring.cloud.nacos.discovery.enabled", "false")
                .withProperty("ateng.cloud.nacos.loadbalancer.exclude-non-http-dubbo-instances", "false");
        assertThat(new DubboNacosCoexistenceDiagnostics(
                new AtengDubboProperties(), discoveryDisabledEnv, null, null, () -> true, () -> true).diagnose()).isFalse();

        // 5. 应用名不同 / 为空 / DEFAULT_DUBBO_APP -> 不告警
        MockEnvironment diffNameEnv = new MockEnvironment()
                .withProperty("spring.application.name", "order-http")
                .withProperty("dubbo.application.name", "order-rpc")
                .withProperty("ateng.cloud.nacos.loadbalancer.exclude-non-http-dubbo-instances", "false");
        assertThat(new DubboNacosCoexistenceDiagnostics(
                new AtengDubboProperties(), diffNameEnv, null, null, () -> true, () -> true).diagnose()).isFalse();

        MockEnvironment defaultDubboAppEnv = new MockEnvironment()
                .withProperty("spring.application.name", "DEFAULT_DUBBO_APP")
                .withProperty("dubbo.application.name", "DEFAULT_DUBBO_APP")
                .withProperty("ateng.cloud.nacos.loadbalancer.exclude-non-http-dubbo-instances", "false");
        assertThat(new DubboNacosCoexistenceDiagnostics(
                new AtengDubboProperties(), defaultDubboAppEnv, null, null, () -> true, () -> true).diagnose()).isFalse();

        // 6. ateng.cloud.dubbo.enabled=false -> 不告警
        AtengDubboProperties disabledProps = new AtengDubboProperties();
        disabledProps.setEnabled(false);
        assertThat(new DubboNacosCoexistenceDiagnostics(
                disabledProps, unsafeGuardEnv, null, null, () -> true, () -> true).diagnose()).isFalse();
    }

    private static <T> ObjectProvider<T> providerOf(T instance) {
        return new ObjectProvider<>() {
            @Override
            public T getObject(Object... args) {
                return instance;
            }

            @Override
            public T getIfAvailable() {
                return instance;
            }

            @Override
            public T getIfUnique() {
                return instance;
            }

            @Override
            public T getObject() {
                return instance;
            }

            @Override
            public Stream<T> orderedStream() {
                return instance != null ? Stream.of(instance) : Stream.empty();
            }
        };
    }
}
