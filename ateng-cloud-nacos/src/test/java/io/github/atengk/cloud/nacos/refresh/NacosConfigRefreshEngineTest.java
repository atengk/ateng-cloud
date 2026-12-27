package io.github.atengk.cloud.nacos.refresh;

import com.alibaba.cloud.nacos.refresh.NacosConfigRefreshEvent;
import io.github.atengk.boot.core.context.TenantContextHolder;
import io.github.atengk.boot.core.context.UserContextHolder;
import io.github.atengk.cloud.nacos.event.ConfigChangeItem;
import io.github.atengk.cloud.nacos.event.ConfigChangeType;
import io.github.atengk.cloud.nacos.event.SafeConfigRefreshEvent;
import io.github.atengk.cloud.nacos.event.SafeConfigRefreshFailureEvent;
import io.github.atengk.cloud.nacos.properties.AtengNacosProperties;
import io.github.atengk.cloud.nacos.spi.NacosConfigChangeListener;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.PositiveOrZero;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;
import org.mockito.ArgumentCaptor;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.cloud.context.environment.EnvironmentChangeEvent;
import org.springframework.cloud.context.properties.ConfigurationPropertiesRebinder;
import org.springframework.context.ApplicationEvent;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.support.GenericApplicationContext;
import org.springframework.core.Ordered;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.env.StandardEnvironment;

import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

/**
 * {@link NacosConfigRefreshEngine} 核心引擎单元测试
 *
 * @author Ateng
 * @since 2026-10-27
 */
class NacosConfigRefreshEngineTest {

    @AfterEach
    void tearDown() {
        MDC.clear();
        UserContextHolder.clear();
        TenantContextHolder.clear();
    }

    @Test
    @DisplayName("基线快照与精准新旧值对比：准确计算 ADDED / MODIFIED / DELETED 变更类型")
    void testComputeChangeDetails() {
        StandardEnvironment environment = new StandardEnvironment();
        Map<String, Object> initialProps = new HashMap<>();
        initialProps.put("sample.datasource.url", "jdbc:mysql://host1/db");
        initialProps.put("sample.cache.ttl", "60s");
        initialProps.put("sample.deprecated.key", "old-val");
        environment.getPropertySources().addFirst(new MapPropertySource("initialSource", initialProps));

        ApplicationEventPublisher publisher = mock(ApplicationEventPublisher.class);
        AtengNacosProperties properties = new AtengNacosProperties();

        NacosConfigRefreshEngine engine = new NacosConfigRefreshEngine(
                environment,
                publisher,
                Collections.emptyList(),
                null,
                properties
        );

        // 1. 初始化快照
        engine.afterSingletonsInstantiated();
        assertThat(engine.getPropertySnapshot()).containsKeys("sample.datasource.url", "sample.cache.ttl", "sample.deprecated.key");

        // 2. 模拟环境属性发生更新：修改 url，新增 new-feature，删除 deprecated.key
        initialProps.put("sample.datasource.url", "jdbc:mysql://host2/db");
        initialProps.put("sample.new-feature.enabled", "true");
        initialProps.remove("sample.deprecated.key");

        Set<String> changedKeys = Set.of("sample.datasource.url", "sample.new-feature.enabled", "sample.deprecated.key");
        SafeConfigRefreshEvent event = engine.refreshConfig(changedKeys, "app.yml", "DEFAULT_GROUP");

        assertThat(event.getChangedKeys()).containsExactlyInAnyOrderElementsOf(changedKeys);

        // 校验变更类型
        ConfigChangeItem modItem = event.getChange("sample.datasource.url");
        assertThat(modItem.getChangeType()).isEqualTo(ConfigChangeType.MODIFIED);
        assertThat(modItem.getOldValue()).isEqualTo("jdbc:mysql://host1/db");
        assertThat(modItem.getNewValue()).isEqualTo("jdbc:mysql://host2/db");

        ConfigChangeItem addItem = event.getChange("sample.new-feature.enabled");
        assertThat(addItem.getChangeType()).isEqualTo(ConfigChangeType.ADDED);
        assertThat(addItem.getOldValue()).isNull();
        assertThat(addItem.getNewValue()).isEqualTo("true");

        ConfigChangeItem delItem = event.getChange("sample.deprecated.key");
        assertThat(delItem.getChangeType()).isEqualTo(ConfigChangeType.DELETED);
        assertThat(delItem.getOldValue()).isEqualTo("old-val");
        assertThat(delItem.getNewValue()).isNull();

        // 验证快照同步更新
        assertThat(engine.getPropertySnapshot().get("sample.datasource.url")).isEqualTo("jdbc:mysql://host2/db");
        assertThat(engine.getPropertySnapshot().get("sample.new-feature.enabled")).isEqualTo("true");
        assertThat(engine.getPropertySnapshot()).doesNotContainKey("sample.deprecated.key");
    }

    @Test
    @DisplayName("SPI 前缀过滤与排序：精确匹配前缀且依 getOrder() 严格顺序执行")
    void testListenerPrefixFilteringAndOrdering() {
        StandardEnvironment environment = new StandardEnvironment();
        ApplicationEventPublisher publisher = mock(ApplicationEventPublisher.class);
        AtengNacosProperties properties = new AtengNacosProperties();

        List<String> executionOrder = new ArrayList<>();

        // 监听器 1: 关注 order.pay，优先级 10
        NacosConfigChangeListener payListener = new NacosConfigChangeListener() {
            @Override
            public void onConfigChange(SafeConfigRefreshEvent event) {
                executionOrder.add("payListener");
            }

            @Override
            public String getPrefix() {
                return "order.pay";
            }

            @Override
            public int getOrder() {
                return 10;
            }
        };

        // 监听器 2: 关注 全局，优先级 5 (先执行)
        NacosConfigChangeListener globalListener = new NacosConfigChangeListener() {
            @Override
            public void onConfigChange(SafeConfigRefreshEvent event) {
                executionOrder.add("globalListener");
            }

            @Override
            public int getOrder() {
                return 5;
            }
        };

        // 监听器 3: 关注 order.inventory，优先级 1 (前缀不匹配，不执行)
        NacosConfigChangeListener invListener = new NacosConfigChangeListener() {
            @Override
            public void onConfigChange(SafeConfigRefreshEvent event) {
                executionOrder.add("invListener");
            }

            @Override
            public String getPrefix() {
                return "order.inventory";
            }

            @Override
            public int getOrder() {
                return 1;
            }
        };

        List<NacosConfigChangeListener> listeners = List.of(payListener, globalListener, invListener);

        NacosConfigRefreshEngine engine = new NacosConfigRefreshEngine(
                environment,
                publisher,
                listeners,
                null,
                properties
        );

        // 触发变更集仅包含 order.pay.timeout
        engine.refreshConfig(Set.of("order.pay.timeout"), "order.yml", "DEFAULT_GROUP");

        // 期望执行顺序：globalListener (order 5) -> payListener (order 10)；invListener 被过滤跳过
        assertThat(executionOrder).containsExactly("globalListener", "payListener");
    }

    @Test
    @DisplayName("强隔离异常捕获屏障：单个监听器抛出异常绝不阻断后续监听器与事件发布")
    void testExceptionIsolationBarrier() {
        StandardEnvironment environment = new StandardEnvironment();
        ApplicationEventPublisher publisher = mock(ApplicationEventPublisher.class);
        AtengNacosProperties properties = new AtengNacosProperties();

        AtomicBoolean healthyListenerExecuted = new AtomicBoolean(false);

        // 故障监听器：抛出严重异常
        NacosConfigChangeListener faultyListener = new NacosConfigChangeListener() {
            @Override
            public void onConfigChange(SafeConfigRefreshEvent event) {
                throw new IllegalStateException("Simulated faulty listener crash");
            }

            @Override
            public int getOrder() {
                return 1;
            }
        };

        // 健康监听器：正常执行
        NacosConfigChangeListener healthyListener = new NacosConfigChangeListener() {
            @Override
            public void onConfigChange(SafeConfigRefreshEvent event) {
                healthyListenerExecuted.set(true);
            }

            @Override
            public int getOrder() {
                return 2;
            }
        };

        List<NacosConfigChangeListener> listeners = List.of(faultyListener, healthyListener);

        NacosConfigRefreshEngine engine = new NacosConfigRefreshEngine(
                environment,
                publisher,
                listeners,
                null,
                properties
        );

        // 执行热更，故障监听器的异常被屏障捕获隔离，healthyListener 依然正常被调用
        SafeConfigRefreshEvent event = engine.refreshConfig(Set.of("sample.config"), "app.yml", "DEFAULT_GROUP");

        assertThat(healthyListenerExecuted.get()).isTrue();
        verify(publisher).publishEvent(eq(event));
    }

    @Test
    @DisplayName("MDC 链路穿透与确定性清理：回调期间自动维持 traceId，并在 finally 彻底清理防污染")
    void testMdcTraceIdPropagationAndCleanup() {
        StandardEnvironment environment = new StandardEnvironment();
        ApplicationEventPublisher publisher = mock(ApplicationEventPublisher.class);
        AtengNacosProperties properties = new AtengNacosProperties();

        AtomicReference<String> capturedTraceIdInListener = new AtomicReference<>();

        NacosConfigChangeListener listener = event -> {
            capturedTraceIdInListener.set(MDC.get(NacosConfigRefreshEngine.MDC_TRACE_ID_KEY));
        };
        List<NacosConfigChangeListener> listeners = List.of(listener);

        NacosConfigRefreshEngine engine = new NacosConfigRefreshEngine(
                environment,
                publisher,
                listeners,
                null,
                properties
        );

        // 确保执行前 MDC 无 traceId
        MDC.remove(NacosConfigRefreshEngine.MDC_TRACE_ID_KEY);

        SafeConfigRefreshEvent event = engine.refreshConfig(Set.of("sample.key"), "app.yml", "DEFAULT_GROUP");

        // 验证监听器内部获取到了注入的 traceId
        assertThat(capturedTraceIdInListener.get()).isNotBlank();
        assertThat(event.getTraceId()).isEqualTo(capturedTraceIdInListener.get());

        // 验证执行后 MDC 已被确定性清理，绝无线程池污染
        assertThat(MDC.get(NacosConfigRefreshEngine.MDC_TRACE_ID_KEY)).isNull();
    }

    @Test
    @DisplayName("事件监听与属性重绑集成：捕获 NacosConfigRefreshEvent 与 EnvironmentChangeEvent")
    void testApplicationEventListenerIntegration() {
        StandardEnvironment environment = new StandardEnvironment();
        ApplicationEventPublisher publisher = mock(ApplicationEventPublisher.class);
        ConfigurationPropertiesRebinder rebinder = mock(ConfigurationPropertiesRebinder.class);

        AtengNacosProperties properties = new AtengNacosProperties();

        NacosConfigRefreshEngine engine = new NacosConfigRefreshEngine(
                environment,
                publisher,
                Collections.emptyList(),
                rebinder,
                properties
        );

        // 1. 模拟收到 NacosConfigRefreshEvent，记录数据源标识
        NacosConfigRefreshEvent nacosEvent = mock(NacosConfigRefreshEvent.class);
        when(nacosEvent.getDataId()).thenReturn("order-service.yml");
        when(nacosEvent.getGroup()).thenReturn("ORDER_GROUP");
        engine.onApplicationEvent(nacosEvent);

        // 2. 模拟收到 EnvironmentChangeEvent，触发增量热更与 rebinder.rebind()
        EnvironmentChangeEvent envChangeEvent = new EnvironmentChangeEvent(Set.of("order.timeout"));
        engine.onApplicationEvent(envChangeEvent);

        verify(rebinder, times(1)).rebind();
        verify(publisher, times(1)).publishEvent(any(SafeConfigRefreshEvent.class));
    }

    @Test
    @DisplayName("Micrometer 指标上报与执行记录：热更成功时记录 RefreshRecord 并上报 success 标尺")
    void testRefreshRecordAndMetricsReporting() {
        StandardEnvironment environment = new StandardEnvironment();
        ApplicationEventPublisher publisher = mock(ApplicationEventPublisher.class);
        io.github.atengk.cloud.nacos.metrics.NacosMetricsManager metricsManager = mock(io.github.atengk.cloud.nacos.metrics.NacosMetricsManager.class);
        AtengNacosProperties properties = new AtengNacosProperties();

        NacosConfigRefreshEngine engine = new NacosConfigRefreshEngine(
                environment,
                publisher,
                Collections.emptyList(),
                null,
                properties,
                metricsManager
        );

        assertThat(engine.getLastRefreshRecord()).isNull();

        engine.refreshConfig(Set.of("app.name", "app.version"), "demo.yml", "DEFAULT_GROUP");

        NacosConfigRefreshEngine.RefreshRecord record = engine.getLastRefreshRecord();
        assertThat(record).isNotNull();
        assertThat(record.getTraceId()).isNotBlank();
        assertThat(record.getChangedKeysCount()).isEqualTo(2);
        assertThat(record.getChangedKeys()).containsExactlyInAnyOrder("app.name", "app.version");
        assertThat(record.isSuccess()).isTrue();
        assertThat(record.getError()).isNull();
        assertThat(record.getDurationMs()).isGreaterThanOrEqualTo(0);

        verify(metricsManager, times(1)).recordRefreshSuccess(anyLong(), eq(2));
        verify(metricsManager, never()).recordRefreshFailure(anyLong(), any());
    }

    @Test
    @DisplayName("监听器失败时：上报 failure 标尺并标记 record.isSuccess 为 false")
    void testListenerFailureReporting() {
        StandardEnvironment environment = new StandardEnvironment();
        ApplicationEventPublisher publisher = mock(ApplicationEventPublisher.class);
        io.github.atengk.cloud.nacos.metrics.NacosMetricsManager metricsManager = mock(io.github.atengk.cloud.nacos.metrics.NacosMetricsManager.class);
        AtengNacosProperties properties = new AtengNacosProperties();

        NacosConfigChangeListener faultyListener = new NacosConfigChangeListener() {
            @Override
            public void onConfigChange(SafeConfigRefreshEvent event) {
                throw new RuntimeException("Simulated error in listener");
            }
        };

        NacosConfigRefreshEngine engine = new NacosConfigRefreshEngine(
                environment,
                publisher,
                List.of(faultyListener),
                null,
                properties,
                metricsManager
        );

        engine.refreshConfig(Set.of("app.name"), "demo.yml", "DEFAULT_GROUP");

        NacosConfigRefreshEngine.RefreshRecord record = engine.getLastRefreshRecord();
        assertThat(record).isNotNull();
        assertThat(record.isSuccess()).isFalse();
        assertThat(record.getError()).contains("One or more NacosConfigChangeListener failed");

        verify(metricsManager, times(1)).recordRefreshFailure(anyLong(), contains("One or more NacosConfigChangeListener failed"));
        verify(metricsManager, never()).recordRefreshSuccess(anyLong(), anyInt());

        org.mockito.ArgumentCaptor<org.springframework.context.ApplicationEvent> eventCaptor =
                org.mockito.ArgumentCaptor.forClass(org.springframework.context.ApplicationEvent.class);
        verify(publisher, atLeastOnce()).publishEvent(eventCaptor.capture());
        java.util.Optional<io.github.atengk.cloud.nacos.event.SafeConfigRefreshFailureEvent> failureEvent = eventCaptor.getAllValues().stream()
                .filter(e -> e instanceof io.github.atengk.cloud.nacos.event.SafeConfigRefreshFailureEvent)
                .map(e -> (io.github.atengk.cloud.nacos.event.SafeConfigRefreshFailureEvent) e)
                .findFirst();
        assertThat(failureEvent).isPresent();
        assertThat(failureEvent.get().getCause()).isNotNull();
        assertThat(failureEvent.get().getCause().getMessage()).contains("Simulated error in listener");
    }

    @Test
    @DisplayName("重绑异常防卫：属性校验或重绑失败时发布 SafeConfigRefreshFailureEvent 且异常不击穿容器")
    void testRebindFailurePublishesFailureEventAndGuardsContainer() {
        StandardEnvironment environment = new StandardEnvironment();
        ApplicationEventPublisher publisher = mock(ApplicationEventPublisher.class);
        ConfigurationPropertiesRebinder rebinder = mock(ConfigurationPropertiesRebinder.class);
        doThrow(new RuntimeException("Simulated validation error on server.port"))
                .when(rebinder).rebind();
        io.github.atengk.cloud.nacos.metrics.NacosMetricsManager metricsManager = mock(io.github.atengk.cloud.nacos.metrics.NacosMetricsManager.class);
        AtengNacosProperties properties = new AtengNacosProperties();

        NacosConfigRefreshEngine engine = new NacosConfigRefreshEngine(
                environment,
                publisher,
                Collections.emptyList(),
                rebinder,
                properties,
                metricsManager
        );

        SafeConfigRefreshEvent event = engine.refreshConfig(Set.of("server.port"), "demo.yml", "DEFAULT_GROUP");
        assertThat(event).isNotNull();

        NacosConfigRefreshEngine.RefreshRecord record = engine.getLastRefreshRecord();
        assertThat(record).isNotNull();
        assertThat(record.isSuccess()).isFalse();
        assertThat(record.getError()).contains("Simulated validation error on server.port");

        org.mockito.ArgumentCaptor<org.springframework.context.ApplicationEvent> eventCaptor =
                org.mockito.ArgumentCaptor.forClass(org.springframework.context.ApplicationEvent.class);
        verify(publisher).publishEvent(eventCaptor.capture());
        assertThat(eventCaptor.getValue()).isInstanceOf(io.github.atengk.cloud.nacos.event.SafeConfigRefreshFailureEvent.class);
        io.github.atengk.cloud.nacos.event.SafeConfigRefreshFailureEvent failureEvent =
                (io.github.atengk.cloud.nacos.event.SafeConfigRefreshFailureEvent) eventCaptor.getValue();
        assertThat(failureEvent.getDataId()).isEqualTo("demo.yml");
        assertThat(failureEvent.getGroup()).isEqualTo("DEFAULT_GROUP");
        assertThat(failureEvent.getChangedKeys()).containsExactly("server.port");
        assertThat(failureEvent.getErrorMessage()).contains("Simulated validation error on server.port");
        assertThat(failureEvent.getCause()).isNotNull();

        verify(metricsManager, times(1)).recordRefreshFailure(anyLong(), any());
    }

    @Test
    @DisplayName("Spring 事件发布异常：指标准确上报失败并记录状态")
    void testEventPublisherFailureReporting() {
        StandardEnvironment environment = new StandardEnvironment();
        ApplicationEventPublisher publisher = mock(ApplicationEventPublisher.class);
        doThrow(new RuntimeException("Simulated error in @EventListener")).when(publisher).publishEvent(any());
        io.github.atengk.cloud.nacos.metrics.NacosMetricsManager metricsManager = mock(io.github.atengk.cloud.nacos.metrics.NacosMetricsManager.class);
        AtengNacosProperties properties = new AtengNacosProperties();

        NacosConfigRefreshEngine engine = new NacosConfigRefreshEngine(
                environment,
                publisher,
                Collections.emptyList(),
                null,
                properties,
                metricsManager
        );

        engine.refreshConfig(Set.of("app.name"), "demo.yml", "DEFAULT_GROUP");

        NacosConfigRefreshEngine.RefreshRecord record = engine.getLastRefreshRecord();
        assertThat(record).isNotNull();
        assertThat(record.isSuccess()).isFalse();
        assertThat(record.getError()).contains("SafeConfigRefreshEvent publication encountered errors");

        verify(metricsManager, times(1)).recordRefreshFailure(anyLong(), contains("SafeConfigRefreshEvent publication encountered errors"));
        verify(metricsManager, never()).recordRefreshSuccess(anyLong(), anyInt());
    }

    @Test
    @DisplayName("MDC 链路注入时序前置：重绑属性期间已成功持有 traceId 上下文")
    void testMdcTraceIdAvailableDuringRebind() {
        StandardEnvironment environment = new StandardEnvironment();
        ApplicationEventPublisher publisher = mock(ApplicationEventPublisher.class);
        ConfigurationPropertiesRebinder rebinder = mock(ConfigurationPropertiesRebinder.class);
        AtengNacosProperties properties = new AtengNacosProperties();

        AtomicReference<String> traceIdDuringRebind = new AtomicReference<>();
        doAnswer(invocation -> {
            traceIdDuringRebind.set(MDC.get(NacosConfigRefreshEngine.MDC_TRACE_ID_KEY));
            return null;
        }).when(rebinder).rebind();

        NacosConfigRefreshEngine engine = new NacosConfigRefreshEngine(
                environment,
                publisher,
                Collections.emptyList(),
                rebinder,
                properties
        );

        SafeConfigRefreshEvent event = engine.refreshConfig(Set.of("app.name"), "demo.yml", "DEFAULT_GROUP");

        assertThat(traceIdDuringRebind.get()).isNotBlank();
        assertThat(traceIdDuringRebind.get()).isEqualTo(event.getTraceId());
    }

    @Test
    @DisplayName("Safe Hot-Reload 三元上下文快照屏障：热更期间修改 MDC、User 与 Tenant 上下文后，出口精确还原或清空")
    void testRefreshTernaryContextIsolationAndRestoration() {
        StandardEnvironment environment = new StandardEnvironment();
        ApplicationEventPublisher publisher = mock(ApplicationEventPublisher.class);
        AtengNacosProperties properties = new AtengNacosProperties();

        NacosConfigChangeListener pollutingListener = event -> {
            MDC.put(NacosConfigRefreshEngine.MDC_TRACE_ID_KEY, "listener-dirty-trace");
            UserContextHolder.setUserId("listener-dirty-user");
            TenantContextHolder.setTenantId("listener-dirty-tenant");
            TenantContextHolder.setIgnoreTenant(false);
        };

        NacosConfigRefreshEngine engine = new NacosConfigRefreshEngine(
                environment,
                publisher,
                List.of(pollutingListener),
                null,
                properties
        );

        // 1. 原生业务请求线程已有快照 -> 热更结束精确还原
        MDC.put(NacosConfigRefreshEngine.MDC_TRACE_ID_KEY, "req-trace-123");
        UserContextHolder.setUserId("req-user-456");
        TenantContextHolder.setTenantId("req-tenant-789");
        TenantContextHolder.setIgnoreTenant(true);

        engine.refreshConfig(Set.of("app.rate"), "app.yml", "DEFAULT_GROUP");

        assertThat(MDC.get(NacosConfigRefreshEngine.MDC_TRACE_ID_KEY)).isEqualTo("req-trace-123");
        assertThat(UserContextHolder.getUserId()).isEqualTo("req-user-456");
        assertThat(TenantContextHolder.getTenantId()).isEqualTo("req-tenant-789");
        assertThat(TenantContextHolder.isIgnoreTenant()).isTrue();

        // 2. 无上下文后台线程 -> 热更结束彻底清空
        MDC.clear();
        UserContextHolder.clear();
        TenantContextHolder.clear();

        engine.refreshConfig(Set.of("app.rate"), "app.yml", "DEFAULT_GROUP");

        assertThat(MDC.get(NacosConfigRefreshEngine.MDC_TRACE_ID_KEY)).isNull();
        assertThat(UserContextHolder.getUserId()).isNull();
        assertThat(TenantContextHolder.getTenantId()).isNull();
        assertThat(TenantContextHolder.isIgnoreTenant()).isFalse();
    }

    @Test
    @DisplayName("Safe Hot-Reload JSR-303 兜底校验：受管 @ConfigurationProperties 违例时拦截并广播 SafeConfigRefreshFailureEvent")
    void testJsr303ValidationFailureTriggersFailureEvent() {
        StandardEnvironment environment = new StandardEnvironment();
        ApplicationEventPublisher publisher = mock(ApplicationEventPublisher.class);
        io.github.atengk.cloud.nacos.metrics.NacosMetricsManager metricsManager =
                mock(io.github.atengk.cloud.nacos.metrics.NacosMetricsManager.class);
        AtengNacosProperties properties = new AtengNacosProperties();

        GenericApplicationContext ctx = new GenericApplicationContext();
        InvalidOrderConfigProperties invalidProps = new InvalidOrderConfigProperties();
        invalidProps.setFreightRate(-5.0);
        invalidProps.setMaxItemsPerOrder(0);
        ctx.registerBean("invalidOrderConfigProperties", InvalidOrderConfigProperties.class, () -> invalidProps);
        ctx.refresh();

        try {
            NacosConfigRefreshEngine engine = new NacosConfigRefreshEngine(
                    environment,
                    publisher,
                    Collections.emptyList(),
                    null,
                    properties,
                    metricsManager
            );
            engine.setApplicationContext(ctx);

            SafeConfigRefreshEvent result = engine.refreshConfig(
                    Set.of("sample.order.config.freight-rate"),
                    "order-service.yml",
                    "DEFAULT_GROUP"
            );
            assertThat(result).isNotNull();

            NacosConfigRefreshEngine.RefreshRecord record = engine.getLastRefreshRecord();
            assertThat(record).isNotNull();
            assertThat(record.isSuccess()).isFalse();
            assertThat(record.getError()).contains("JSR-303 validation failed");

            verify(metricsManager, times(1)).recordRefreshFailure(anyLong(), contains("JSR-303 validation failed"));
            verify(metricsManager, never()).recordRefreshSuccess(anyLong(), anyInt());

            org.mockito.ArgumentCaptor<org.springframework.context.ApplicationEvent> eventCaptor =
                    org.mockito.ArgumentCaptor.forClass(org.springframework.context.ApplicationEvent.class);
            verify(publisher, times(1)).publishEvent(eventCaptor.capture());
            assertThat(eventCaptor.getValue()).isInstanceOf(SafeConfigRefreshFailureEvent.class);
            SafeConfigRefreshFailureEvent failureEvent = (SafeConfigRefreshFailureEvent) eventCaptor.getValue();
            assertThat(failureEvent.getCause()).isInstanceOf(IllegalStateException.class);
            assertThat(failureEvent.getCause().getCause()).isNotNull();
        } finally {
            ctx.close();
        }
    }

    @ConfigurationProperties(prefix = "test.sample.order")
    static class InvalidOrderConfigProperties {

        @NotNull(message = "freightRate must not be null")
        @PositiveOrZero(message = "freightRate must be zero or positive")
        private Double freightRate = 10.0;

        @NotNull(message = "maxItemsPerOrder must not be null")
        @Min(value = 1, message = "maxItemsPerOrder must be at least 1")
        private Integer maxItemsPerOrder = 10;

        public Double getFreightRate() {
            return freightRate;
        }

        public void setFreightRate(Double freightRate) {
            this.freightRate = freightRate;
        }

        public Integer getMaxItemsPerOrder() {
            return maxItemsPerOrder;
        }

        public void setMaxItemsPerOrder(Integer maxItemsPerOrder) {
            this.maxItemsPerOrder = maxItemsPerOrder;
        }
    }

    @ConfigurationProperties(prefix = "test.record.quota")
    record ImmutableQuotaConfig(@Min(1) int maxQps) {
    }

    @Test
    @DisplayName("悬空未解析占位符容错：capturePropertySnapshot 与 refreshConfig 不崩溃并回退原始字面量")
    void testUnresolvedPlaceholderSafety() {
        StandardEnvironment environment = new StandardEnvironment();
        Map<String, Object> props = new LinkedHashMap<>();
        props.put("app.normal", "ok");
        props.put("app.unresolved", "${MISSING_ENV_VAR_XYZ}");
        environment.getPropertySources().addFirst(new MapPropertySource("unresolvedSource", props));

        ApplicationEventPublisher publisher = mock(ApplicationEventPublisher.class);
        NacosConfigRefreshEngine engine = new NacosConfigRefreshEngine(
                environment, publisher, Collections.emptyList(), null, new AtengNacosProperties());

        engine.afterSingletonsInstantiated();
        assertThat(engine.getPropertySnapshot())
                .containsEntry("app.normal", "ok")
                .containsEntry("app.unresolved", "${MISSING_ENV_VAR_XYZ}");

        props.put("app.unresolved", "${ANOTHER_MISSING_VAR}");
        SafeConfigRefreshEvent event = engine.refreshConfig(Set.of("app.unresolved"), "app.yml", "DEFAULT_GROUP");
        assertThat(engine.getLastRefreshRecord().isSuccess()).isTrue();
        assertThat(event.getChange("app.unresolved").getOldValue()).isEqualTo("${MISSING_ENV_VAR_XYZ}");
        assertThat(event.getChange("app.unresolved").getNewValue()).isEqualTo("${ANOTHER_MISSING_VAR}");
    }

    @Test
    @DisplayName("NacosConfigRefreshEvent 数据源上下文单次消费防串染：后续无关 EnvironmentChangeEvent 不沿用陈旧 DataId")
    void testPendingDataIdGroupConsumedOnce() {
        StandardEnvironment environment = new StandardEnvironment();
        ApplicationEventPublisher publisher = mock(ApplicationEventPublisher.class);
        NacosConfigRefreshEngine engine = new NacosConfigRefreshEngine(
                environment, publisher, Collections.emptyList(), null, new AtengNacosProperties());

        NacosConfigRefreshEvent nacosEvent = mock(NacosConfigRefreshEvent.class);
        when(nacosEvent.getDataId()).thenReturn("order-service.yaml");
        when(nacosEvent.getGroup()).thenReturn("ORDER_GROUP");
        engine.onApplicationEvent(nacosEvent);

        // 第一次 EnvironmentChangeEvent 消费 order-service.yaml / ORDER_GROUP
        engine.onApplicationEvent(new EnvironmentChangeEvent(Set.of("order.timeout")));
        // 第二次独立 EnvironmentChangeEvent（无前序 NacosConfigRefreshEvent）必须清空 dataId 并回退 DEFAULT_GROUP
        engine.onApplicationEvent(new EnvironmentChangeEvent(Set.of("other.flag")));

        ArgumentCaptor<ApplicationEvent> captor = ArgumentCaptor.forClass(ApplicationEvent.class);
        verify(publisher, times(2)).publishEvent(captor.capture());
        SafeConfigRefreshEvent first = (SafeConfigRefreshEvent) captor.getAllValues().get(0);
        SafeConfigRefreshEvent second = (SafeConfigRefreshEvent) captor.getAllValues().get(1);
        assertThat(first.getDataId()).isEqualTo("order-service.yaml");
        assertThat(first.getGroup()).isEqualTo("ORDER_GROUP");
        assertThat(second.getDataId()).isNull();
        assertThat(second.getGroup()).isEqualTo("DEFAULT_GROUP");
    }

    @Test
    @DisplayName("影子预绑定 + 原生 Rebinder 污染后 Last-Known Good 原子回滚与不推进快照防线")
    void testPreBindValidationAndLastKnownGoodRollback() {
        StandardEnvironment environment = new StandardEnvironment();
        Map<String, Object> envMap = new HashMap<>();
        envMap.put("test.sample.order.freight-rate", "15.0");
        envMap.put("test.sample.order.max-items-per-order", "5");
        environment.getPropertySources().addFirst(new MapPropertySource("nacosMock", envMap));

        InvalidOrderConfigProperties liveProps = new InvalidOrderConfigProperties();
        liveProps.setFreightRate(15.0);
        liveProps.setMaxItemsPerOrder(5);

        GenericApplicationContext ctx = new GenericApplicationContext();
        ctx.registerBean("orderProps", InvalidOrderConfigProperties.class, () -> liveProps);
        ctx.refresh();

        try {
            ApplicationEventPublisher publisher = mock(ApplicationEventPublisher.class);
            ConfigurationPropertiesRebinder rebinder = mock(ConfigurationPropertiesRebinder.class);
            NacosConfigRefreshEngine engine = new NacosConfigRefreshEngine(
                    environment, publisher, Collections.emptyList(), rebinder, new AtengNacosProperties());
            engine.setApplicationContext(ctx);
            assertThat(engine.getOrder()).isEqualTo(Ordered.LOWEST_PRECEDENCE);

            // 1. 启动基线采集 Last-Known Good = {15.0, 5}
            engine.afterSingletonsInstantiated();

            // 2. 模拟 Nacos 推入非法配置，且原生 ConfigurationPropertiesRebinder 已先行把脏值写入活体 Bean
            envMap.put("test.sample.order.freight-rate", "-9.5");
            envMap.put("test.sample.order.max-items-per-order", "0");
            liveProps.setFreightRate(-9.5);
            liveProps.setMaxItemsPerOrder(0);

            engine.onApplicationEvent(new EnvironmentChangeEvent(
                    Set.of("test.sample.order.freight-rate", "test.sample.order.max-items-per-order")));

            // 校验失败：绝不调用 rebinder.rebind()，且活体 Bean 已原子回滚至 Last-Known Good
            verify(rebinder, never()).rebind();
            assertThat(liveProps.getFreightRate()).isEqualTo(15.0);
            assertThat(liveProps.getMaxItemsPerOrder()).isEqualTo(5);
            // 属性快照基线不得推进为脏值
            assertThat(engine.getPropertySnapshot().get("test.sample.order.freight-rate")).isEqualTo("15.0");
            assertThat(engine.getPropertySnapshot().get("test.sample.order.max-items-per-order")).isEqualTo("5");
            assertThat(engine.getLastRefreshRecord().isSuccess()).isFalse();

            ArgumentCaptor<ApplicationEvent> captor = ArgumentCaptor.forClass(ApplicationEvent.class);
            verify(publisher, times(1)).publishEvent(captor.capture());
            assertThat(captor.getValue()).isInstanceOf(SafeConfigRefreshFailureEvent.class);
        } finally {
            ctx.close();
        }
    }

    @Test
    @DisplayName("不可变 Java Record 配置类预绑定 JSR-303 拦截")
    void testImmutableRecordPreBindValidation() {
        StandardEnvironment environment = new StandardEnvironment();
        Map<String, Object> envMap = new HashMap<>();
        envMap.put("test.record.quota.max-qps", "0");
        environment.getPropertySources().addFirst(new MapPropertySource("recordSource", envMap));

        GenericApplicationContext ctx = new GenericApplicationContext();
        ctx.registerBean("quotaConfig", ImmutableQuotaConfig.class, () -> new ImmutableQuotaConfig(100));
        ctx.refresh();

        try {
            ApplicationEventPublisher publisher = mock(ApplicationEventPublisher.class);
            ConfigurationPropertiesRebinder rebinder = mock(ConfigurationPropertiesRebinder.class);
            NacosConfigRefreshEngine engine = new NacosConfigRefreshEngine(
                    environment, publisher, Collections.emptyList(), rebinder, new AtengNacosProperties());
            engine.setApplicationContext(ctx);

            engine.refreshConfig(Set.of("test.record.quota.max-qps"), "quota.yml", "DEFAULT_GROUP");

            verify(rebinder, never()).rebind();
            assertThat(engine.getLastRefreshRecord().isSuccess()).isFalse();
            assertThat(engine.getLastRefreshRecord().getError()).contains("JSR-303 validation failed");
        } finally {
            ctx.close();
        }
    }

    @Test
    @DisplayName("双错归集不吞并 + 错误消息敏感凭据脱敏")
    void testDualErrorAggregationAndErrorMasking() {
        StandardEnvironment environment = new StandardEnvironment();
        ApplicationEventPublisher publisher = mock(ApplicationEventPublisher.class);
        doAnswer(invocation -> {
            ApplicationEvent ev = invocation.getArgument(0);
            if (ev instanceof SafeConfigRefreshEvent) {
                throw new RuntimeException("Event boom with api_key=sk-secret-999");
            }
            return null;
        }).when(publisher).publishEvent(any(ApplicationEvent.class));

        NacosConfigChangeListener faultyListener = event -> {
            throw new IllegalStateException("Listener boom with spring.datasource.password=Root@Secret888");
        };

        NacosConfigRefreshEngine engine = new NacosConfigRefreshEngine(
                environment, publisher, List.of(faultyListener), null, new AtengNacosProperties());

        engine.refreshConfig(Set.of("spring.datasource.password"), "db.yml", "DEFAULT_GROUP");

        NacosConfigRefreshEngine.RefreshRecord record = engine.getLastRefreshRecord();
        assertThat(record.isSuccess()).isFalse();
        assertThat(record.getError())
                .contains("One or more NacosConfigChangeListener failed")
                .contains("SafeConfigRefreshEvent publication encountered errors")
                .doesNotContain("Root@Secret888")
                .doesNotContain("sk-secret-999")
                .contains("******");

        ArgumentCaptor<ApplicationEvent> captor = ArgumentCaptor.forClass(ApplicationEvent.class);
        verify(publisher, times(2)).publishEvent(captor.capture());
        SafeConfigRefreshFailureEvent failureEvent = (SafeConfigRefreshFailureEvent) captor.getAllValues().get(1);
        assertThat(failureEvent.getCause()).isNotNull();
        assertThat(failureEvent.getCause().getSuppressed()).hasSize(1);
        assertThat(failureEvent.getErrorMessage()).doesNotContain("Root@Secret888").doesNotContain("sk-secret-999");
    }
}
