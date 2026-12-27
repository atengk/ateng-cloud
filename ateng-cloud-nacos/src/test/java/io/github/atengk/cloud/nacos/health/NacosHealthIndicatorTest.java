package io.github.atengk.cloud.nacos.health;

import io.github.atengk.cloud.nacos.lifecycle.NacosInstanceLifecycleState;
import io.github.atengk.cloud.nacos.lifecycle.NacosLifecycleStateMachine;
import io.github.atengk.cloud.nacos.metadata.NacosMetadataProvider;
import io.github.atengk.cloud.nacos.metrics.NacosMetricsManager;
import io.github.atengk.cloud.nacos.properties.AtengNacosProperties;
import io.github.atengk.cloud.nacos.template.NacosTemplate;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.Status;
import org.springframework.mock.env.MockEnvironment;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * {@link NacosHealthIndicator} K8s 优雅降级健康探针单元测试
 *
 * @author Ateng
 * @since 2026-12-27
 */
class NacosHealthIndicatorTest {

    @Test
    @DisplayName("双关离线模式返回 UP 并标注 mode=OFFLINE/DISABLED")
    void testOfflineDisabledModeReturnsUp() {
        AtengNacosProperties props = new AtengNacosProperties();
        MockEnvironment env = new MockEnvironment();
        env.setProperty("spring.cloud.nacos.discovery.enabled", "false");
        env.setProperty("spring.cloud.nacos.config.enabled", "false");

        NacosLifecycleStateMachine sm = mock(NacosLifecycleStateMachine.class);
        when(sm.getState()).thenReturn(NacosInstanceLifecycleState.UP);
        StaticListableBeanFactory bf = new StaticListableBeanFactory();
        bf.addBean("sm", sm);

        NacosHealthIndicator indicator = new NacosHealthIndicator(
                props, env, bf.getBeanProvider(NacosLifecycleStateMachine.class),
                null, null, null, null);

        Health health = indicator.health();
        assertThat(health.getStatus()).isEqualTo(Status.UP);
        assertThat(health.getDetails()).containsEntry("mode", "OFFLINE/DISABLED");
        assertThat(health.getDetails()).containsEntry("degraded", false);
    }

    @Test
    @DisplayName("生命周期处于 DRAINING 或 OUT_OF_SERVICE 时准确返回 OUT_OF_SERVICE")
    void testDrainingAndOutOfServiceReturnOutOfService() {
        AtengNacosProperties props = new AtengNacosProperties();
        MockEnvironment env = new MockEnvironment();
        NacosLifecycleStateMachine sm = mock(NacosLifecycleStateMachine.class);
        when(sm.getState()).thenReturn(NacosInstanceLifecycleState.DRAINING);
        StaticListableBeanFactory bf = new StaticListableBeanFactory();
        bf.addBean("sm", sm);

        NacosHealthIndicator indicator = new NacosHealthIndicator(
                props, env, bf.getBeanProvider(NacosLifecycleStateMachine.class),
                null, null, null, null);

        Health health = indicator.health();
        assertThat(health.getStatus()).isEqualTo(Status.OUT_OF_SERVICE);
        assertThat(health.getDetails()).containsEntry("lifecycleState", "DRAINING");
    }

    @Test
    @DisplayName("默认降级防雪崩模式：gRPC 断连时返回 UP + degraded=true；显式开启 down-on-disconnected 后返回 DOWN")
    void testDegradedSafeAndStrictDownModes() {
        AtengNacosProperties props = new AtengNacosProperties();
        MockEnvironment env = new MockEnvironment();

        NacosLifecycleStateMachine sm = mock(NacosLifecycleStateMachine.class);
        when(sm.getState()).thenReturn(NacosInstanceLifecycleState.UP);
        NacosHealthChecker checker = mock(NacosHealthChecker.class);
        when(checker.detectServerStatus()).thenReturn("DISCONNECTED");
        when(checker.checkActiveSnapshotDirectoriesWritable()).thenReturn(true);
        NacosMetricsManager metrics = mock(NacosMetricsManager.class);
        when(metrics.getGrpcConnectionStatus()).thenReturn(0.0);
        NacosTemplate template = mock(NacosTemplate.class);
        when(template.getActiveSubscriptionCount()).thenReturn(2);

        StaticListableBeanFactory bf = new StaticListableBeanFactory();
        bf.addBean("sm", sm);
        bf.addBean("checker", checker);
        bf.addBean("metrics", metrics);
        bf.addBean("template", template);

        NacosHealthIndicator indicator = new NacosHealthIndicator(
                props, env,
                bf.getBeanProvider(NacosLifecycleStateMachine.class),
                bf.getBeanProvider(NacosHealthChecker.class),
                bf.getBeanProvider(NacosMetricsManager.class),
                bf.getBeanProvider(NacosMetadataProvider.class),
                bf.getBeanProvider(NacosTemplate.class));

        // 1. 默认 downOnDisconnected=false -> UP + degraded=true
        Health degradedUp = indicator.health();
        assertThat(degradedUp.getStatus()).isEqualTo(Status.UP);
        assertThat(degradedUp.getDetails()).containsEntry("degraded", true);
        assertThat(degradedUp.getDetails()).containsEntry("serverStatus", "DISCONNECTED");
        assertThat(degradedUp.getDetails()).containsEntry("activeSubscriptions", 2);
        assertThat(degradedUp.getDetails()).containsKey("warnings");

        // 2. 显式开启 downOnDisconnected=true -> DOWN
        props.getHealth().setDownOnDisconnected(true);
        Health strictDown = indicator.health();
        assertThat(strictDown.getStatus()).isEqualTo(Status.DOWN);
        assertThat(strictDown.getDetails()).containsEntry("degraded", true);

        // 3. 恢复连通 -> UP + degraded=false
        when(checker.detectServerStatus()).thenReturn("UP");
        when(metrics.getGrpcConnectionStatus()).thenReturn(1.0);
        Health healthy = indicator.health();
        assertThat(healthy.getStatus()).isEqualTo(Status.UP);
        assertThat(healthy.getDetails()).containsEntry("degraded", false);
    }
}
