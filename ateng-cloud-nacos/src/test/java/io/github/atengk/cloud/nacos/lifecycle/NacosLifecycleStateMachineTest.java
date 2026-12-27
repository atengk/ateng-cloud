package io.github.atengk.cloud.nacos.lifecycle;

import io.github.atengk.cloud.nacos.properties.AtengNacosProperties;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import org.springframework.boot.availability.AvailabilityChangeEvent;
import org.springframework.boot.availability.ReadinessState;
import org.springframework.cloud.client.serviceregistry.AbstractAutoServiceRegistration;
import org.springframework.context.ApplicationEvent;
import org.springframework.context.ApplicationEventPublisher;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.*;

/**
 * 生命周期状态机与双阶段优雅下线单元测试
 *
 * @author Ateng
 * @since 2026-10-27
 */
class NacosLifecycleStateMachineTest {

    @Test
    @DisplayName("测试状态机优雅下线与幂等防重流转")
    void testMarkOfflineAndIdempotency() {
        AtengNacosProperties properties = new AtengNacosProperties();
        // 设置极短排空时间，保障单测秒级执行
        properties.setDrainTimeout(Duration.ofMillis(20));

        List<ApplicationEvent> publishedEvents = new ArrayList<>();
        ApplicationEventPublisher publisher = event -> {
            if (event instanceof ApplicationEvent ae) {
                publishedEvents.add(ae);
            }
        };

        StaticListableBeanFactory beanFactory = new StaticListableBeanFactory();
        NacosLifecycleStateMachine stateMachine = new NacosLifecycleStateMachine(
                properties, publisher, beanFactory.getBeanProvider(AbstractAutoServiceRegistration.class)
        );

        // 1. 初始状态为 UP
        assertThat(stateMachine.getState()).isEqualTo(NacosInstanceLifecycleState.UP);
        assertThat(stateMachine.isDraining()).isFalse();

        // 2. 首次下线：成功触发排空
        boolean firstResult = stateMachine.markOffline();
        assertThat(firstResult).isTrue();
        assertThat(stateMachine.getState()).isEqualTo(NacosInstanceLifecycleState.OUT_OF_SERVICE);

        // 验证探针切换事件被正确发布
        assertThat(publishedEvents)
                .anyMatch(e -> e instanceof AvailabilityChangeEvent<?> ace && ace.getState() == ReadinessState.REFUSING_TRAFFIC);

        // 3. 重复下线：幂等返回 false，绝不重复睡眠
        boolean secondResult = stateMachine.markOffline();
        assertThat(secondResult).isFalse();
        assertThat(stateMachine.getState()).isEqualTo(NacosInstanceLifecycleState.OUT_OF_SERVICE);

        // 4. 恢复上线：成功恢复为 UP
        boolean onlineResult = stateMachine.markOnline();
        assertThat(onlineResult).isTrue();
        assertThat(stateMachine.getState()).isEqualTo(NacosInstanceLifecycleState.UP);

        assertThat(publishedEvents)
                .anyMatch(e -> e instanceof AvailabilityChangeEvent<?> ace && ace.getState() == ReadinessState.ACCEPTING_TRAFFIC);
        assertThat(publishedEvents)
                .anyMatch(e -> e instanceof NacosLifecycleStateChangeEvent sce
                        && sce.getPreviousState() == NacosInstanceLifecycleState.UP
                        && sce.getCurrentState() == NacosInstanceLifecycleState.DRAINING);
        assertThat(publishedEvents)
                .anyMatch(e -> e instanceof NacosLifecycleStateChangeEvent sce
                        && sce.getPreviousState() == NacosInstanceLifecycleState.OUT_OF_SERVICE
                        && sce.getCurrentState() == NacosInstanceLifecycleState.UP);
    }

    @Test
    @DisplayName("并发排空停机等待收敛 + 停机锁止防复活：SmartLifecycle.stop 等待在途 DRAINING 结束且阻断 markOnline")
    void testConcurrentDrainingShutdownWaitsAndLocksOutOnline() throws Exception {
        AtengNacosProperties properties = new AtengNacosProperties();
        properties.setDrainTimeout(Duration.ofMillis(180));

        CountDownLatch enteredDraining = new CountDownLatch(1);
        List<NacosLifecycleStateChangeEvent> events = Collections.synchronizedList(new ArrayList<>());
        ApplicationEventPublisher publisher = event -> {
            if (event instanceof NacosLifecycleStateChangeEvent sce) {
                events.add(sce);
                if (sce.getCurrentState() == NacosInstanceLifecycleState.DRAINING) {
                    enteredDraining.countDown();
                }
            }
        };

        StaticListableBeanFactory beanFactory = new StaticListableBeanFactory();
        NacosLifecycleStateMachine stateMachine = new NacosLifecycleStateMachine(
                properties, publisher, beanFactory.getBeanProvider(AbstractAutoServiceRegistration.class));

        Thread offlineThread = new Thread(stateMachine::markOffline, "test-offline-worker");
        offlineThread.start();
        assertThat(enteredDraining.await(2, TimeUnit.SECONDS)).isTrue();
        assertThat(stateMachine.isDraining()).isTrue();

        long stopStart = System.currentTimeMillis();
        boolean didOwnDrain = stateMachine.markOfflineForShutdown();
        long stopElapsed = System.currentTimeMillis() - stopStart;

        offlineThread.join(2000);
        // 停机线程不重复睡眠，而是等待正在进行的排空窗口自然完成
        assertThat(didOwnDrain).isFalse();
        assertThat(stopElapsed).isGreaterThanOrEqualTo(50L);
        assertThat(stateMachine.getState()).isEqualTo(NacosInstanceLifecycleState.OUT_OF_SERVICE);
        assertThat(stateMachine.isShuttingDown()).isTrue();

        // 停机后并发 markOnline 必须被拒绝
        assertThat(stateMachine.markOnline()).isFalse();
        assertThat(stateMachine.getState()).isEqualTo(NacosInstanceLifecycleState.OUT_OF_SERVICE);
    }

    @Test
    @DisplayName("严格上线语义：向 Nacos 重新注册抛错时保持 OUT_OF_SERVICE 并返回 false")
    void testMarkOnlineFailureStaysOutOfService() {
        AtengNacosProperties properties = new AtengNacosProperties();
        properties.setDrainTimeout(Duration.ZERO);

        AbstractAutoServiceRegistration<?> registration = mock(AbstractAutoServiceRegistration.class);
        when(registration.isRunning()).thenReturn(true, false);
        doThrow(new RuntimeException("Nacos server unreachable")).when(registration).start();

        StaticListableBeanFactory beanFactory = new StaticListableBeanFactory();
        beanFactory.addBean("autoReg", registration);

        List<ApplicationEvent> events = new ArrayList<>();
        NacosLifecycleStateMachine stateMachine = new NacosLifecycleStateMachine(
                properties, e -> {
            if (e instanceof ApplicationEvent ae) {
                events.add(ae);
            }
        }, beanFactory.getBeanProvider(AbstractAutoServiceRegistration.class));

        assertThat(stateMachine.markOffline()).isTrue();
        assertThat(stateMachine.getState()).isEqualTo(NacosInstanceLifecycleState.OUT_OF_SERVICE);

        assertThat(stateMachine.markOnline()).isFalse();
        assertThat(stateMachine.getState()).isEqualTo(NacosInstanceLifecycleState.OUT_OF_SERVICE);
        assertThat(events).noneMatch(e -> e instanceof AvailabilityChangeEvent<?> ace
                && ace.getState() == ReadinessState.ACCEPTING_TRAFFIC);
    }
}
