package io.github.atengk.cloud.nacos.config;

import io.github.atengk.cloud.nacos.actuator.NacosServiceEndpoint;
import io.github.atengk.cloud.nacos.filter.ZoneAffinityInstanceFilter;
import io.github.atengk.cloud.nacos.guard.SingletonImmutabilityGuard;
import io.github.atengk.cloud.nacos.lifecycle.NacosGracefulShutdownLifecycle;
import io.github.atengk.cloud.nacos.lifecycle.NacosLifecycleStateMachine;
import io.github.atengk.cloud.nacos.metadata.NacosMetadataProvider;
import io.github.atengk.cloud.nacos.network.NacosNetworkAddressDetector;
import io.github.atengk.cloud.nacos.properties.AtengNacosProperties;
import io.github.atengk.cloud.nacos.refresh.NacosConfigRefreshEngine;
import io.github.atengk.cloud.nacos.template.NacosTemplate;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 自动装配行为与条件装配守卫单元测试
 *
 * @author Ateng
 * @since 2026-10-27
 */
class AtengNacosAutoConfigurationTest {

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(AtengNacosAutoConfiguration.class));

    @Test
    @DisplayName("测试默认配置下核心 Bean 成功按需装配")
    void testDefaultAutoconfiguration() {
        contextRunner
                .withPropertyValues("ateng.cloud.nacos.drain-timeout=10ms")
                .run(context -> {
            assertThat(context).hasSingleBean(AtengNacosProperties.class);
            assertThat(context).hasSingleBean(NacosNetworkAddressDetector.class);
            assertThat(context).hasSingleBean(io.github.atengk.cloud.nacos.spi.DefaultNacosMetadataCustomizer.class);
            assertThat(context).hasSingleBean(NacosMetadataProvider.class);
            assertThat(context).hasSingleBean(NacosDiscoveryPropertiesPostProcessor.class);
            assertThat(context).hasSingleBean(NacosLifecycleStateMachine.class);
            assertThat(context).hasSingleBean(NacosGracefulShutdownLifecycle.class);
            assertThat(context).hasSingleBean(NacosServiceEndpoint.class);
            assertThat(context).hasSingleBean(ZoneAffinityInstanceFilter.class);
            assertThat(context).hasSingleBean(NacosTemplate.class);
            assertThat(context).hasSingleBean(io.github.atengk.cloud.nacos.health.NacosHealthChecker.class);
            assertThat(context).hasSingleBean(NacosConfigRefreshEngine.class);
            assertThat(context).hasSingleBean(SingletonImmutabilityGuard.class);
            assertThat(context).hasSingleBean(io.github.atengk.cloud.nacos.metrics.NacosMetricsManager.class);
            assertThat(context).hasSingleBean(io.github.atengk.cloud.nacos.event.NacosConnectionManager.class);
            assertThat(context).hasSingleBean(NacosConfigParser.class);
            assertThat(context).hasSingleBean(io.github.atengk.cloud.nacos.health.NacosHealthIndicator.class);
        });
    }

    @Test
    @DisplayName("测试显式关闭健康探针开关 ateng.cloud.nacos.health.indicator-enabled=false 时不装配 HealthIndicator")
    void testHealthIndicatorToggle() {
        contextRunner
                .withPropertyValues(
                        "ateng.cloud.nacos.drain-timeout=10ms",
                        "ateng.cloud.nacos.health.indicator-enabled=false")
                .run(context -> {
                    assertThat(context).hasSingleBean(NacosConfigParser.class);
                    assertThat(context).doesNotHaveBean(io.github.atengk.cloud.nacos.health.NacosHealthIndicator.class);
                });
    }

    @Test
    @DisplayName("测试显式禁用 ateng.cloud.nacos.enabled=false 时装配静默关闭")
    void testDisabledAutoconfiguration() {
        contextRunner
                .withPropertyValues("ateng.cloud.nacos.enabled=false")
                .run(context -> {
                    assertThat(context).doesNotHaveBean(AtengNacosProperties.class);
                    assertThat(context).doesNotHaveBean(NacosNetworkAddressDetector.class);
                    assertThat(context).doesNotHaveBean(NacosMetadataProvider.class);
                    assertThat(context).doesNotHaveBean(NacosLifecycleStateMachine.class);
                    assertThat(context).doesNotHaveBean(NacosGracefulShutdownLifecycle.class);
                    assertThat(context).doesNotHaveBean(NacosServiceEndpoint.class);
                    assertThat(context).doesNotHaveBean(ZoneAffinityInstanceFilter.class);
                    assertThat(context).doesNotHaveBean(NacosTemplate.class);
                    assertThat(context).doesNotHaveBean(io.github.atengk.cloud.nacos.health.NacosHealthChecker.class);
                    assertThat(context).doesNotHaveBean(NacosConfigRefreshEngine.class);
                    assertThat(context).doesNotHaveBean(SingletonImmutabilityGuard.class);
                    assertThat(context).doesNotHaveBean(io.github.atengk.cloud.nacos.metrics.NacosMetricsManager.class);
                    assertThat(context).doesNotHaveBean(io.github.atengk.cloud.nacos.event.NacosConnectionManager.class);
                });
    }
}
