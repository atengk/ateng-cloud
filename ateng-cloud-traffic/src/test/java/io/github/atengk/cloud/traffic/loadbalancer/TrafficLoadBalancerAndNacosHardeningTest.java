package io.github.atengk.cloud.traffic.loadbalancer;

import com.alibaba.nacos.api.config.listener.Listener;
import io.github.atengk.boot.core.util.JsonUtil;
import io.github.atengk.cloud.nacos.event.NacosConnectionEvent;
import io.github.atengk.cloud.nacos.template.NacosTemplate;
import io.github.atengk.cloud.traffic.autoconfigure.AtengTrafficEnvironmentPostProcessor;
import io.github.atengk.cloud.traffic.constant.TrafficConstants;
import io.github.atengk.cloud.traffic.context.TrafficContext;
import io.github.atengk.cloud.traffic.context.TrafficContextHolder;
import io.github.atengk.cloud.traffic.exception.TrafficRoutingException;
import io.github.atengk.cloud.traffic.metrics.TrafficMetricsManager;
import io.github.atengk.cloud.traffic.nacos.NacosTrafficRuleListener;
import io.github.atengk.cloud.traffic.properties.AtengTrafficProperties;
import io.github.atengk.cloud.traffic.rule.model.TrafficRule;
import io.github.atengk.cloud.traffic.rule.model.TrafficRuleMergeStrategy;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.InOrder;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.SpringApplication;
import org.springframework.cloud.client.DefaultServiceInstance;
import org.springframework.cloud.client.ServiceInstance;
import org.springframework.cloud.client.loadbalancer.DefaultRequest;
import org.springframework.cloud.client.loadbalancer.RequestData;
import org.springframework.cloud.client.loadbalancer.RequestDataContext;
import org.springframework.cloud.loadbalancer.core.ServiceInstanceListSupplier;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.util.unit.DataSize;
import reactor.core.publisher.Flux;

import java.net.URI;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 负载均衡可路由健康防线、选路优先级、EPP 总开关退让与受管 Nacos 规则引擎并发/快照/自愈对抗性单元测试
 *
 * @author Ateng
 * @since 2026-12-27
 */
class TrafficLoadBalancerAndNacosHardeningTest {

    @TempDir
    Path tempSnapshotDir;

    @AfterEach
    void tearDown() {
        TrafficContextHolder.clear();
    }

    @Test
    @DisplayName("Routable Health Guard：灰度池仅剩僵尸节点时前置剔除并触发平滑降级或 4210 强阻断，杜绝 503")
    void testRoutableHealthGuardEliminatesZombiesBeforeTagRouting() {
        ServiceInstance zombieUnhealthy = new DefaultServiceInstance("gray-unhealthy", "order-service", "10.0.0.1", 8080, false,
                Map.of("tag", "v2", "nacos.healthy", "false", "nacos.weight", "1.0"));
        ServiceInstance zombieZeroWeight = new DefaultServiceInstance("gray-zero", "order-service", "10.0.0.2", 8080, false,
                Map.of("tag", "v2", "nacos.healthy", "true", "nacos.weight", "0"));
        ServiceInstance zombieDisabled = new DefaultServiceInstance("gray-disabled", "order-service", "10.0.0.3", 8080, false,
                Map.of("tag", "v2", "nacos.enabled", "false", "nacos.weight", "1.0"));
        ServiceInstance healthyBaseline = new DefaultServiceInstance("base-none", "order-service", "10.0.0.4", 8080, false,
                Map.of("tag", "none", "nacos.healthy", "true", "nacos.weight", "1.0"));

        ServiceInstanceListSupplier rawSupplier = stubSupplier("order-service",
                List.of(zombieUnhealthy, zombieZeroWeight, zombieDisabled, healthyBaseline));
        TrafficRoutableHealthServiceInstanceListSupplier healthGuard =
                new TrafficRoutableHealthServiceInstanceListSupplier(rawSupplier);

        AtengTrafficProperties props = new AtengTrafficProperties();
        TrafficMetricsManager metrics = new TrafficMetricsManager();
        TrafficTagServiceInstanceListSupplier tagSupplier =
                new TrafficTagServiceInstanceListSupplier(healthGuard, props, metrics);

        // 1. 默认 fallbackToDefault=true：灰度僵尸全剔除后立即平滑降级至健康基线（且 none 元数据归一为基线）
        List<ServiceInstance> fallbackSelected = tagSupplier.get(new DefaultRequest<>("v2")).blockFirst();
        assertThat(fallbackSelected).extracting(ServiceInstance::getInstanceId).containsExactly("base-none");
        assertThat(metrics.getStatusCount(TrafficMetricsManager.STATUS_FALLBACK)).isEqualTo(1L);

        // 2. strict-lane=true：灰度僵尸全剔除后立即 4210 Fail-Fast 阻断
        props.setStrictLane(true);
        assertThatThrownBy(() -> tagSupplier.get(new DefaultRequest<>("v2")).blockFirst())
                .isInstanceOf(TrafficRoutingException.class);
        assertThat(metrics.getStatusCount(TrafficMetricsManager.STATUS_STRICT_BLOCKED)).isEqualTo(1L);

        // 3. fallback-to-default=false：返回空列表并上报 fallback_denied 指标
        props.setStrictLane(false);
        props.setFallbackToDefault(false);
        List<ServiceInstance> deniedSelected = tagSupplier.get(new DefaultRequest<>("v2")).blockFirst();
        assertThat(deniedSelected).isEmpty();
        assertThat(metrics.getStatusCount(TrafficMetricsManager.STATUS_FALLBACK_DENIED)).isEqualTo(1L);
    }

    @Test
    @DisplayName("选路标签优先级与防穿透：显式 RequestData 覆写 > Reactor Context > ThreadLocal，及 lane-continuity=false 阻断")
    void testTagExtractionPrecedenceAndLaneContinuityOff() {
        ServiceInstance baseInst = new DefaultServiceInstance("base-1", "order-service", "10.0.0.1", 8080, false, Map.of("tag", "default"));
        ServiceInstance v2Inst = new DefaultServiceInstance("gray-v2", "order-service", "10.0.0.2", 8080, false, Map.of("tag", "v2"));
        ServiceInstance v3Inst = new DefaultServiceInstance("gray-v3", "order-service", "10.0.0.3", 8080, false, Map.of("tag", "v3"));

        ServiceInstanceListSupplier rawSupplier = stubSupplier("order-service", List.of(baseInst, v2Inst, v3Inst));
        AtengTrafficProperties props = new AtengTrafficProperties();
        TrafficTagServiceInstanceListSupplier supplier = new TrafficTagServiceInstanceListSupplier(rawSupplier, props);

        // 1. ThreadLocal 为 v2，但出站 RequestData 显式覆盖为 v3 -> 命中 v3
        TrafficContextHolder.setTag("v2");
        HttpHeaders v3Headers = new HttpHeaders();
        v3Headers.set(TrafficConstants.HEADER_TRAFFIC_TAG, "v3");
        DefaultRequest<RequestDataContext> explicitV3Req = new DefaultRequest<>(
                new RequestDataContext(new RequestData(HttpMethod.GET, URI.create("http://order-service"), v3Headers, null, Map.of())));
        assertThat(supplier.get(explicitV3Req).blockFirst())
                .extracting(ServiceInstance::getInstanceId).containsExactly("gray-v3");

        // 2. 出站 RequestData 显式覆盖为基线别名 "baseline" -> 归基线不回退 ThreadLocal v2
        HttpHeaders baselineHeaders = new HttpHeaders();
        baselineHeaders.set(TrafficConstants.HEADER_TRAFFIC_TAG, "baseline");
        DefaultRequest<RequestDataContext> explicitBaseReq = new DefaultRequest<>(
                new RequestDataContext(new RequestData(HttpMethod.GET, URI.create("http://order-service"), baselineHeaders, null, Map.of())));
        assertThat(supplier.get(explicitBaseReq).blockFirst())
                .extracting(ServiceInstance::getInstanceId).containsExactly("base-1");

        // 3. Reactor Context 优先于 ThreadLocal
        List<ServiceInstance> reactiveSelected = supplier.get(new DefaultRequest<>())
                .contextWrite(ctx -> ctx.put(TrafficContext.class, TrafficContext.of("v3")))
                .blockFirst();
        assertThat(reactiveSelected).extracting(ServiceInstance::getInstanceId).containsExactly("gray-v3");

        // 4. lane-continuity=false 时禁止隐式读取 ThreadLocal 与 Reactor Context，仅认显式 RequestData
        props.setLaneContinuity(false);
        List<ServiceInstance> continuityOffSelected = supplier.get(new DefaultRequest<>())
                .contextWrite(ctx -> ctx.put(TrafficContext.class, TrafficContext.of("v3")))
                .blockFirst();
        assertThat(continuityOffSelected).extracting(ServiceInstance::getInstanceId).containsExactly("base-1");
        assertThat(supplier.get(explicitV3Req).blockFirst())
                .extracting(ServiceInstance::getInstanceId).containsExactly("gray-v3");

        // 5. RoutableHealth 支持重试失败实例避让（并在全量排除时平滑保底）
        TrafficRoutableHealthServiceInstanceListSupplier healthGuard =
                new TrafficRoutableHealthServiceInstanceListSupplier(stubSupplier("order-service", List.of(baseInst, v2Inst)));
        DefaultRequest<RequestDataContext> retryReq = new DefaultRequest<>(
                new RequestDataContext(new RequestData(HttpMethod.GET, URI.create("http://order-service"), new HttpHeaders(), null,
                        Map.of(TrafficConstants.ATTR_RETRY_EXCLUDED_INSTANCES, Set.of("base-1")))));
        assertThat(healthGuard.get(retryReq).blockFirst())
                .extracting(ServiceInstance::getInstanceId).containsExactly("gray-v2");
    }

    @Test
    @DisplayName("AtengTrafficEnvironmentPostProcessor 总开关退让：enabled=false 时绝不篡改 Nacos 或缓存 TTL 默认值")
    void testEnvironmentPostProcessorBacksOffWhenDisabled() {
        MockEnvironment env = new MockEnvironment();
        env.setProperty("ateng.cloud.traffic.enabled", "false");
        new AtengTrafficEnvironmentPostProcessor().postProcessEnvironment(env, new SpringApplication());

        assertThat(env.getPropertySources().contains(AtengTrafficEnvironmentPostProcessor.PROPERTY_SOURCE_NAME)).isFalse();
        assertThat(env.getProperty("ateng.cloud.nacos.loadbalancer.client-supplier-enabled")).isNull();
        assertThat(env.getProperty("spring.cloud.loadbalancer.cache.ttl")).isNull();
    }

    @Test
    @DisplayName("受管 Nacos 规则引擎四件套：先监听后拉取、同名去重、Fail-Safe、防误清空、本地快照冷启回放、preferApp=false 与重连自愈")
    @SuppressWarnings("unchecked")
    void testManagedNacosRuleEngineHardening() throws Exception {
        NacosTemplate nacosTemplate = mock(NacosTemplate.class);
        ObjectProvider<NacosTemplate> nacosProvider = mock(ObjectProvider.class);
        when(nacosProvider.getIfAvailable()).thenReturn(nacosTemplate);
        when(nacosTemplate.isConfigAvailable()).thenReturn(true);
        when(nacosTemplate.findConfig(anyString(), anyString())).thenReturn(Optional.empty());

        TrafficMetricsManager metrics = new TrafficMetricsManager();
        ObjectProvider<TrafficMetricsManager> metricsProvider = mock(ObjectProvider.class);
        when(metricsProvider.getIfAvailable()).thenReturn(metrics);

        AtengTrafficProperties props = new AtengTrafficProperties();
        props.getNacos().setGroup("TRAFFIC_GROUP");
        props.getNacos().setGlobalDataId("global-rules.json");
        props.getNacos().setMaxContentSize(DataSize.ofBytes(2048));
        props.getNacos().getLocalSnapshot().setEnabled(true);
        props.getNacos().getLocalSnapshot().setDirectory(tempSnapshotDir.toString());

        MockEnvironment env = new MockEnvironment();
        env.setProperty("spring.application.name", "checkout-service");

        NacosTrafficRuleListener listener = new NacosTrafficRuleListener(nacosProvider, props, env, metricsProvider);
        listener.afterPropertiesSet();

        // 1. 验证先注册监听器、后拉取初值
        InOrder order = inOrder(nacosTemplate);
        order.verify(nacosTemplate).addConfigListener(eq("checkout-service-traffic-rules.json"), eq("TRAFFIC_GROUP"), any(Listener.class));
        order.verify(nacosTemplate).addConfigListener(eq("global-rules.json"), eq("TRAFFIC_GROUP"), any(Listener.class));
        order.verify(nacosTemplate).findConfig("checkout-service-traffic-rules.json", "TRAFFIC_GROUP");
        order.verify(nacosTemplate).findConfig("global-rules.json", "TRAFFIC_GROUP");
        assertThat(listener.isSubscriptionHealthy()).isTrue();

        // 2. 推送合法规则 -> 成功生效并生成 SHA-256 指纹与本地快照
        TrafficRule validRule = TrafficRule.builder().id("r-app-1").priority(10).targetTag("v2").build();
        String validJson = JsonUtil.toJsonString(List.of(validRule));
        listener.receiveAppConfig(validJson);
        assertThat(listener.getRules()).extracting(TrafficRule::getId).containsExactly("r-app-1");
        String fp1 = listener.getAppFingerprint();
        assertThat(fp1).isNotBlank();

        // 3. Anti-Echo：推送完全一致内容跳过更新
        listener.receiveAppConfig(validJson);
        assertThat(listener.getAppFingerprint()).isEqualTo(fp1);

        // 4. Fail-Safe 护栏矩阵：空白推送、超长报文、尾部垃圾字节、语义非法规则均保留 LKG 并记录指标
        listener.receiveAppConfig("   "); // ignore-blank-config=true
        listener.receiveAppConfig("[" + " ".repeat(3000) + "]"); // > 2048B
        listener.receiveAppConfig(validJson + " trailing-garbage"); // FAIL_ON_TRAILING_TOKENS
        listener.receiveAppConfig("[{\"id\":\"bad\",\"targetTag\":\"bad tag with space\"}]"); // TrafficRuleValidator
        assertThat(listener.getRules()).extracting(TrafficRule::getId).containsExactly("r-app-1");
        assertThat(listener.getFailSafeCount()).isEqualTo(4L);
        assertThat(metrics.getStatusCount(TrafficMetricsManager.STATUS_NACOS_FAILSAFE)).isEqualTo(4L);
        assertThat(listener.isLastRefreshSuccess()).isFalse();

        // 5. allow-empty-rules=false 严防清空模式拦截 []
        props.getNacos().setAllowEmptyRules(false);
        listener.receiveAppConfig("[]");
        assertThat(listener.getRules()).extracting(TrafficRule::getId).containsExactly("r-app-1");
        props.getNacos().setAllowEmptyRules(true);

        // 6. 冷启动 Nacos 不可达时，新实例自动从本地快照回放 Last-Known-Good
        ObjectProvider<NacosTemplate> offlineProvider = mock(ObjectProvider.class);
        when(offlineProvider.getIfAvailable()).thenReturn(null);
        NacosTrafficRuleListener coldListener = new NacosTrafficRuleListener(offlineProvider, props, env, null);
        coldListener.afterPropertiesSet();
        assertThat(coldListener.isUsingLocalSnapshot()).isTrue();
        assertThat(coldListener.getRules()).extracting(TrafficRule::getId).containsExactly("r-app-1");

        // 7. prefer-app-rule=false 策略校验（OVERWRITE: global -> app -> local; MERGE: global -> app -> local）
        props.getNacos().setPreferAppRule(false);
        TrafficRule globalRule = TrafficRule.builder().id("r-global-1").priority(10).targetTag("v3").build();
        listener.receiveGlobalConfig(JsonUtil.toJsonString(List.of(globalRule)));
        assertThat(listener.getRules()).extracting(TrafficRule::getId).containsExactly("r-global-1");

        props.getNacos().setMergeStrategy(TrafficRuleMergeStrategy.MERGE);
        TrafficRule globalRule2 = TrafficRule.builder().id("r-global-2").priority(10).targetTag("v3").build();
        listener.receiveGlobalConfig(JsonUtil.toJsonString(List.of(globalRule2)));
        assertThat(listener.getRules()).extracting(TrafficRule::getId).containsExactly("r-global-2", "r-app-1");

        // 8. NacosConnectionEvent(CONFIG, CONNECTED) 重连自愈重拉
        TrafficRule healedRule = TrafficRule.builder().id("r-healed").priority(1).targetTag("v4").build();
        when(nacosTemplate.findConfig("checkout-service-traffic-rules.json", "TRAFFIC_GROUP"))
                .thenReturn(Optional.of(JsonUtil.toJsonString(List.of(healedRule))));
        listener.onApplicationEvent(new NacosConnectionEvent(
                this, NacosConnectionEvent.ModuleType.CONFIG, NacosConnectionEvent.ConnectionStatus.CONNECTED, "127.0.0.1:8848", "cfg"));
        assertThat(listener.getAppRules()).extracting(TrafficRule::getId).containsExactly("r-healed");

        // 9. 显式 [] 清空同步覆写本地快照，防止重启复活
        listener.receiveAppConfig("[]");
        listener.receiveGlobalConfig("[]");
        NacosTrafficRuleListener coldAfterClear = new NacosTrafficRuleListener(offlineProvider, props, env, null);
        coldAfterClear.afterPropertiesSet();
        assertThat(coldAfterClear.getRules()).isEmpty();

        // 10. destroy 后忽略迟到回调
        listener.destroy();
        listener.receiveAppConfig(validJson);
        assertThat(listener.getAppRules()).isEmpty();

        // 11. 同名 appDataId == globalDataId 自动去重单订阅
        NacosTemplate dedupTemplate = mock(NacosTemplate.class);
        when(dedupTemplate.isConfigAvailable()).thenReturn(true);
        when(dedupTemplate.findConfig(anyString(), anyString())).thenReturn(Optional.empty());
        ObjectProvider<NacosTemplate> dedupProvider = mock(ObjectProvider.class);
        when(dedupProvider.getIfAvailable()).thenReturn(dedupTemplate);
        AtengTrafficProperties sameIdProps = new AtengTrafficProperties();
        sameIdProps.getNacos().setAppDataId("shared-rules.json");
        sameIdProps.getNacos().setGlobalDataId("shared-rules.json");
        sameIdProps.getNacos().getLocalSnapshot().setEnabled(false);
        NacosTrafficRuleListener dedupListener = new NacosTrafficRuleListener(dedupProvider, sameIdProps, env);
        dedupListener.afterPropertiesSet();
        verify(dedupTemplate, times(1)).addConfigListener(eq("shared-rules.json"), anyString(), any(Listener.class));
    }

    @Test
    @DisplayName("NacosTrafficRuleListener 并发推送压力测试：多线程交替推送 app 与 global 零 Lost Update")
    @SuppressWarnings("unchecked")
    void testNacosConcurrentPushThreadSafety() throws Exception {
        NacosTemplate nacosTemplate = mock(NacosTemplate.class);
        when(nacosTemplate.isConfigAvailable()).thenReturn(true);
        when(nacosTemplate.findConfig(anyString(), anyString())).thenReturn(Optional.empty());
        ObjectProvider<NacosTemplate> provider = mock(ObjectProvider.class);
        when(provider.getIfAvailable()).thenReturn(nacosTemplate);

        AtengTrafficProperties props = new AtengTrafficProperties();
        props.getNacos().setMergeStrategy(TrafficRuleMergeStrategy.MERGE);
        props.getNacos().getLocalSnapshot().setEnabled(false);
        MockEnvironment env = new MockEnvironment().withProperty("spring.application.name", "concurrent-svc");
        NacosTrafficRuleListener listener = new NacosTrafficRuleListener(provider, props, env);
        listener.afterPropertiesSet();

        ExecutorService pool = Executors.newFixedThreadPool(8);
        CountDownLatch latch = new CountDownLatch(40);
        AtomicInteger errors = new AtomicInteger(0);
        try {
            for (int i = 0; i < 40; i++) {
                int idx = i;
                pool.submit(() -> {
                    try {
                        TrafficRule rule = TrafficRule.builder()
                                .id("r-" + idx).priority(idx % 5).targetTag("v" + (idx % 3)).build();
                        String json = JsonUtil.toJsonString(List.of(rule));
                        if (idx % 2 == 0) {
                            listener.receiveAppConfig(json);
                        } else {
                            listener.receiveGlobalConfig(json);
                        }
                    } catch (Throwable t) {
                        errors.incrementAndGet();
                    } finally {
                        latch.countDown();
                    }
                });
            }
            assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
            assertThat(errors.get()).isZero();
            assertThat(listener.getAppRules()).hasSize(1);
            assertThat(listener.getGlobalRules()).hasSize(1);
            assertThat(listener.getRules()).hasSize(2);
        } finally {
            pool.shutdownNow();
            listener.destroy();
        }
    }

    private static ServiceInstanceListSupplier stubSupplier(String serviceId, List<ServiceInstance> instances) {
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
