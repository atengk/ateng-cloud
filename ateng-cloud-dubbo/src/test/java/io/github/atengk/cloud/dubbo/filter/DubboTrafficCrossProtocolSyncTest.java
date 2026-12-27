package io.github.atengk.cloud.dubbo.filter;

import io.github.atengk.cloud.dubbo.autoconfigure.AtengDubboAutoConfiguration;
import io.github.atengk.cloud.dubbo.properties.AtengDubboProperties;
import io.github.atengk.cloud.dubbo.support.DubboPropertiesHolder;
import io.github.atengk.cloud.dubbo.support.DubboTrafficPropagationSupport;
import org.apache.dubbo.common.URL;
import org.apache.dubbo.common.constants.CommonConstants;
import org.apache.dubbo.config.ProviderConfig;
import org.apache.dubbo.rpc.AppResponse;
import org.apache.dubbo.rpc.Constants;
import org.apache.dubbo.rpc.Invoker;
import org.apache.dubbo.rpc.RpcContext;
import org.apache.dubbo.rpc.RpcInvocation;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;
import org.springframework.mock.env.MockEnvironment;

import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Dubbo 与 ateng-cloud-traffic 跨协议协同（Provider 标签回退链、多粒度 strict-lane 联动、入站基线归一与消毒）单元测试
 *
 * @author Ateng
 * @since 2026-12-27
 */
class DubboTrafficCrossProtocolSyncTest {

    @AfterEach
    void tearDown() {
        DubboPropertiesHolder.set(null);
        DubboPropertiesHolder.setEnvironment(null);
        DubboTrafficPropagationSupport.clear();
        RpcContext.removeClientAttachment();
        RpcContext.removeServerAttachment();
        MDC.clear();
    }

    @Test
    @DisplayName("ProviderConfig.tag 统一回退链：dubbo.provider.tag > dubbo.traffic.provider-tag > traffic.tag > X_TRAFFIC_TAG > nacos.metadata.traffic-tag")
    void testProviderTagFallbackChain() {
        AtengDubboProperties props = new AtengDubboProperties();

        // 1. 回退至 ateng.cloud.traffic.tag
        MockEnvironment env1 = new MockEnvironment()
                .withProperty("ateng.cloud.traffic.tag", "canary-v2")
                .withProperty("X_TRAFFIC_TAG", "env-v3");
        ProviderConfig p1 = new ProviderConfig();
        new AtengDubboAutoConfiguration.AtengDubboConfigBeanCustomizer(props, env1).customize("providerConfig", p1);
        assertThat(p1.getTag()).isEqualTo("canary-v2");

        // 2. 回退至 X_TRAFFIC_TAG 与 ateng.cloud.nacos.metadata.traffic-tag
        MockEnvironment env2 = new MockEnvironment().withProperty("X_TRAFFIC_TAG", "env-v3");
        ProviderConfig p2 = new ProviderConfig();
        new AtengDubboAutoConfiguration.AtengDubboConfigBeanCustomizer(props, env2).customize("providerConfig", p2);
        assertThat(p2.getTag()).isEqualTo("env-v3");

        MockEnvironment env3 = new MockEnvironment().withProperty("ateng.cloud.nacos.metadata.traffic-tag", "nacos-v4");
        ProviderConfig p3 = new ProviderConfig();
        new AtengDubboAutoConfiguration.AtengDubboConfigBeanCustomizer(props, env3).customize("providerConfig", p3);
        assertThat(p3.getTag()).isEqualTo("nacos-v4");

        // 3. 基线别名 baseline 不作为灰度 tag 注入
        MockEnvironment envBaseline = new MockEnvironment().withProperty("ateng.cloud.traffic.tag", "baseline");
        ProviderConfig pBase = new ProviderConfig();
        new AtengDubboAutoConfiguration.AtengDubboConfigBeanCustomizer(props, envBaseline).customize("providerConfig", pBase);
        assertThat(pBase.getTag()).isNull();
    }

    @Test
    @DisplayName("DubboTrafficTagClusterFilter 多粒度联动 ateng.cloud.traffic.strict-lane / strict-lane-services / strict-lane-tags / fallback-to-default")
    void testClusterFilterTagForceSyncWithGlobalTrafficProperties() {
        DubboTrafficTagClusterFilter clusterFilter = new DubboTrafficTagClusterFilter();
        AtengDubboProperties dubboProps = new AtengDubboProperties();
        DubboPropertiesHolder.set(dubboProps);

        Invoker<?> invoker = mock(Invoker.class);
        URL consumerUrl = URL.valueOf("tri://127.0.0.1:50051/com.demo.PaymentDubboService?side=consumer&remote.application=payment-service");
        when(invoker.getUrl()).thenReturn(consumerUrl);
        when(invoker.invoke(any())).thenReturn(new AppResponse("ok"));

        // 1. 命中 strict-lane-services (匹配 remote.application) -> dubbo.force.tag=true
        DubboPropertiesHolder.setEnvironment(new MockEnvironment()
                .withProperty("ateng.cloud.traffic.strict-lane-services", "payment-service"));
        MDC.put(DubboTrafficPropagationSupport.TRAFFIC_TAG, "v2");
        RpcInvocation inv1 = new RpcInvocation("pay", "com.demo.PaymentDubboService", "", new Class<?>[0], new Object[0]);
        clusterFilter.invoke(invoker, inv1);
        assertThat(inv1.getAttachment(Constants.FORCE_USE_TAG)).isEqualTo("true");

        // 2. 命中 strict-lane-tags -> dubbo.force.tag=true
        DubboPropertiesHolder.setEnvironment(new MockEnvironment()
                .withProperty("ateng.cloud.traffic.strict-lane-tags", "vip-v3"));
        MDC.put(DubboTrafficPropagationSupport.TRAFFIC_TAG, "VIP-V3");
        RpcInvocation inv2 = new RpcInvocation("pay", "com.demo.PaymentDubboService", "", new Class<?>[0], new Object[0]);
        clusterFilter.invoke(invoker, inv2);
        assertThat(inv2.getAttachment(Constants.FORCE_USE_TAG)).isEqualTo("true");

        // 3. fallback-to-default=false -> dubbo.force.tag=true
        DubboPropertiesHolder.setEnvironment(new MockEnvironment()
                .withProperty("ateng.cloud.traffic.fallback-to-default", "false"));
        MDC.put(DubboTrafficPropagationSupport.TRAFFIC_TAG, "v2");
        RpcInvocation inv3 = new RpcInvocation("pay", "com.demo.PaymentDubboService", "", new Class<?>[0], new Object[0]);
        clusterFilter.invoke(invoker, inv3);
        assertThat(inv3.getAttachment(Constants.FORCE_USE_TAG)).isEqualTo("true");

        // 4. baseline 标签归一化不发送 dubbo.tag
        MDC.put(DubboTrafficPropagationSupport.TRAFFIC_TAG, "baseline");
        RpcInvocation inv4 = new RpcInvocation("pay", "com.demo.PaymentDubboService", "", new Class<?>[0], new Object[0]);
        clusterFilter.invoke(invoker, inv4);
        assertThat(inv4.getAttachment(CommonConstants.TAG_KEY)).isNull();
    }

    @Test
    @DisplayName("DubboContextPropagationFilter 入站基线别名归一化与非法格式标签安全消毒")
    void testInboundTrafficTagBaselineNormalizationAndSanitization() {
        assertThat(DubboContextPropagationFilter.sanitizeInboundTrafficTag("default")).isNull();
        assertThat(DubboContextPropagationFilter.sanitizeInboundTrafficTag("BASELINE")).isNull();
        assertThat(DubboContextPropagationFilter.sanitizeInboundTrafficTag("none")).isNull();
        assertThat(DubboContextPropagationFilter.sanitizeInboundTrafficTag("null")).isNull();
        assertThat(DubboContextPropagationFilter.sanitizeInboundTrafficTag("v2\r\nevil")).isNull();
        assertThat(DubboContextPropagationFilter.sanitizeInboundTrafficTag("bad tag")).isNull();
        assertThat(DubboContextPropagationFilter.sanitizeInboundTrafficTag("v2.1_canary-a")).isEqualTo("v2.1_canary-a");

        // Provider 端收到 baseline 别名时不向业务线程绑定脏 tag 与伪造 lane
        DubboContextPropagationFilter filter = new DubboContextPropagationFilter();
        AtengDubboProperties dubboProps = new AtengDubboProperties();
        DubboPropertiesHolder.set(dubboProps);
        DubboPropertiesHolder.setEnvironment(new MockEnvironment());

        Invoker<?> providerInvoker = mock(Invoker.class);
        when(providerInvoker.getUrl()).thenReturn(URL.valueOf("tri://127.0.0.1:50051/com.demo.OrderService?side=provider"));
        AtomicReference<String> seenMdcTag = new AtomicReference<>("init");
        AtomicReference<String> seenMdcLane = new AtomicReference<>("init");
        when(providerInvoker.invoke(any())).thenAnswer(invocation -> {
            seenMdcTag.set(MDC.get(DubboTrafficPropagationSupport.TRAFFIC_TAG));
            seenMdcLane.set(MDC.get(DubboTrafficPropagationSupport.TRAFFIC_LANE));
            return new AppResponse("ok");
        });

        RpcInvocation inboundInv = new RpcInvocation("query", "com.demo.OrderService", "", new Class<?>[0], new Object[0]);
        inboundInv.setAttachment(DubboTrafficPropagationSupport.TRAFFIC_TAG, "baseline");
        inboundInv.setAttachment(DubboTrafficPropagationSupport.TRAFFIC_LANE, "forged-lane");
        filter.invoke(providerInvoker, inboundInv);

        assertThat(seenMdcTag.get()).isNull();
        assertThat(seenMdcLane.get()).isNull();
    }
}
