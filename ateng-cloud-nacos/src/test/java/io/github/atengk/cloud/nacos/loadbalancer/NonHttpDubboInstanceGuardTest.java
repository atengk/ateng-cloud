package io.github.atengk.cloud.nacos.loadbalancer;

import io.github.atengk.cloud.nacos.properties.AtengNacosProperties;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.cloud.client.DefaultServiceInstance;
import org.springframework.cloud.client.ServiceInstance;
import org.springframework.cloud.client.loadbalancer.DefaultRequest;
import org.springframework.cloud.loadbalancer.core.ServiceInstanceListSupplier;
import org.springframework.mock.env.MockEnvironment;
import reactor.core.publisher.Flux;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link NonHttpDubboInstanceGuard} 与 {@link NonHttpDubboServiceInstanceListSupplier} 单元测试
 *
 * @author Ateng
 * @since 2026-11-29
 */
@ExtendWith(OutputCaptureExtension.class)
class NonHttpDubboInstanceGuardTest {

    @Test
    @DisplayName("精确识别全部 5 个 Dubbo 应用级发现特征元数据键且非 SPRING_CLOUD 来源实例")
    void testIdentifyAllDubboAppDiscoveryKeys() {
        for (String dubboKey : NonHttpDubboInstanceGuard.DUBBO_APP_DISCOVERY_METADATA_KEYS) {
            ServiceInstance dubboInstance = createInstance(
                    "dubbo-" + dubboKey, 50051, Map.of(dubboKey, "mock-value"));
            assertThat(NonHttpDubboInstanceGuard.isNonHttpDubboInstance(dubboInstance))
                    .as("应识别包含 %s 的纯 Dubbo 实例", dubboKey)
                    .isTrue();
        }
    }

    @Test
    @DisplayName("空白 Dubbo 特征值、空元数据和 null 实例不被误判为纯 Dubbo 实例")
    void testBlankAndNullMetadataNotMisclassified() {
        assertThat(NonHttpDubboInstanceGuard.isNonHttpDubboInstance((ServiceInstance) null)).isFalse();
        assertThat(NonHttpDubboInstanceGuard.isNonHttpDubboInstance((Map<String, String>) null)).isFalse();
        assertThat(NonHttpDubboInstanceGuard.isNonHttpDubboInstance(Collections.emptyMap())).isFalse();

        ServiceInstance blankDubboMeta = createInstance("http-blank", 8080, Map.of(
                "dubbo.endpoints", "   ",
                "dubbo.metadata.revision", ""
        ));
        assertThat(NonHttpDubboInstanceGuard.isNonHttpDubboInstance(blankDubboMeta)).isFalse();
    }

    @Test
    @DisplayName("带 preserved.register.source=SPRING_CLOUD（含大小写与空白）或无来源标记的普通 HTTP 实例绝不误杀")
    void testSpringCloudAndThirdPartyHttpInstancesPreserved() {
        ServiceInstance springCloudHttp = createInstance("sc-http", 8080, Map.of(
                "preserved.register.source", "SPRING_CLOUD",
                "dubbo.endpoints", "[{\"port\":50051,\"protocol\":\"tri\"}]"
        ));
        ServiceInstance springCloudLowerHttp = createInstance("sc-http-lower", 8081, Map.of(
                "preserved.register.source", " spring_cloud ",
                "dubbo.metadata.revision", "rev-1"
        ));
        ServiceInstance thirdPartyHttp = createInstance("third-party-http", 8082, Map.of(
                "zone", "beijing-az1",
                "version", "1.0.0"
        ));
        ServiceInstance dubboWithOtherSource = createInstance("dubbo-rpc", 50051, Map.of(
                "preserved.register.source", "DUBBO",
                "dubbo.endpoints", "[{\"port\":50051,\"protocol\":\"tri\"}]",
                "dubbo.metadata.storage-type", "local"
        ));

        assertThat(NonHttpDubboInstanceGuard.isNonHttpDubboInstance(springCloudHttp)).isFalse();
        assertThat(NonHttpDubboInstanceGuard.isNonHttpDubboInstance(springCloudLowerHttp)).isFalse();
        assertThat(NonHttpDubboInstanceGuard.isNonHttpDubboInstance(thirdPartyHttp)).isFalse();
        assertThat(NonHttpDubboInstanceGuard.isNonHttpDubboInstance(dubboWithOtherSource)).isTrue();

        List<ServiceInstance> filtered = NonHttpDubboInstanceGuard.filterHttpInstances(
                List.of(springCloudHttp, springCloudLowerHttp, thirdPartyHttp, dubboWithOtherSource),
                "order-service");
        assertThat(filtered)
                .extracting(ServiceInstance::getInstanceId)
                .containsExactlyInAnyOrder("sc-http", "sc-http-lower", "third-party-http");
    }

    @Test
    @DisplayName("全为纯 Dubbo 实例时严格 Fail-Closed 返回空列表并输出清晰 WARN 日志")
    void testAllDubboInstancesFailClosedWithWarn(CapturedOutput output) {
        ServiceInstance dubbo1 = createInstance("dubbo-1", 50051, Map.of(
                "dubbo.metadata-service.url-params", "{\"protocol\":\"tri\"}"));
        ServiceInstance dubbo2 = createInstance("dubbo-2", 50052, Map.of(
                "dubbo.metadata-service.urls", "[\"tri://127.0.0.1:50052\"]"));

        List<ServiceInstance> filtered = NonHttpDubboInstanceGuard.filterHttpInstances(
                List.of(dubbo1, dubbo2), "billing-service");

        assertThat(filtered).isEmpty();
        assertThat(output.getOut() + output.getErr())
                .contains("billing-service")
                .contains("Fail-Closed");
    }

    @Test
    @DisplayName("Supplier 开关控制：默认开启过滤，properties 或 Environment 显式关闭时保持不过滤回退")
    void testSupplierToggleWithPropertiesAndEnvironment() {
        ServiceInstance scHttp = createInstance("sc-http", 8080, Map.of(
                "preserved.register.source", "SPRING_CLOUD"));
        ServiceInstance dubboInst = createInstance("dubbo-tri", 50051, Map.of(
                "dubbo.endpoints", "[{\"port\":50051,\"protocol\":\"tri\"}]"));
        List<ServiceInstance> mixed = List.of(scHttp, dubboInst);

        // 1. 默认开启
        AtengNacosProperties enabledProps = new AtengNacosProperties();
        assertThat(enabledProps.isExcludeNonHttpDubboInstances()).isTrue();
        NonHttpDubboServiceInstanceListSupplier defaultSupplier = new NonHttpDubboServiceInstanceListSupplier(
                stubSupplier("order-service", mixed), enabledProps);
        assertThat(defaultSupplier.get().blockFirst())
                .extracting(ServiceInstance::getInstanceId)
                .containsExactly("sc-http");
        assertThat(defaultSupplier.get(new DefaultRequest<>()).blockFirst())
                .extracting(ServiceInstance::getInstanceId)
                .containsExactly("sc-http");

        // 2. 通过 AtengNacosProperties 显式关闭
        AtengNacosProperties disabledProps = new AtengNacosProperties();
        disabledProps.getLoadbalancer().setExcludeNonHttpDubboInstances(false);
        assertThat(disabledProps.isExcludeNonHttpDubboInstances()).isFalse();
        NonHttpDubboServiceInstanceListSupplier disabledByProps = new NonHttpDubboServiceInstanceListSupplier(
                stubSupplier("order-service", mixed), disabledProps);
        assertThat(disabledByProps.filterInstances(mixed)).hasSize(2);

        // 3. properties 为 null 时回退 Environment 开关
        MockEnvironment envDisabled = new MockEnvironment()
                .withProperty(NonHttpDubboInstanceGuard.PROPERTY_EXCLUDE_NON_HTTP_DUBBO_INSTANCES, "false");
        NonHttpDubboServiceInstanceListSupplier disabledByEnv = new NonHttpDubboServiceInstanceListSupplier(
                stubSupplier("order-service", mixed), null, envDisabled);
        assertThat(disabledByEnv.filterInstances(mixed)).hasSize(2);

        // 4. properties 为 null 且 Environment 未配置时默认开启
        NonHttpDubboServiceInstanceListSupplier enabledByDefault = new NonHttpDubboServiceInstanceListSupplier(
                stubSupplier("order-service", mixed), null, new MockEnvironment());
        assertThat(enabledByDefault.filterInstances(mixed))
                .extracting(ServiceInstance::getInstanceId)
                .containsExactly("sc-http");
    }

    private ServiceInstance createInstance(String id, int port, Map<String, String> metadata) {
        return new DefaultServiceInstance(id, "order-service", "127.0.0.1", port, false, new HashMap<>(metadata));
    }

    private ServiceInstanceListSupplier stubSupplier(String serviceId, List<ServiceInstance> instances) {
        return new ServiceInstanceListSupplier() {
            @Override
            public String getServiceId() {
                return serviceId;
            }

            @Override
            public Flux<List<ServiceInstance>> get() {
                return Flux.just(instances);
            }
        };
    }
}
