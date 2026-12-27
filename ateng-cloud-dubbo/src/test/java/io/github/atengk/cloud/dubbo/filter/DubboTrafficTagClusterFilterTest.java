package io.github.atengk.cloud.dubbo.filter;

import io.github.atengk.cloud.dubbo.properties.AtengDubboProperties;
import io.github.atengk.cloud.dubbo.support.DubboPropertiesHolder;
import io.github.atengk.cloud.dubbo.support.DubboTrafficPropagationSupport;
import io.github.atengk.cloud.traffic.context.TrafficContext;
import io.github.atengk.cloud.traffic.context.TrafficContextHolder;
import org.apache.dubbo.common.URL;
import org.apache.dubbo.common.constants.CommonConstants;
import org.apache.dubbo.rpc.AppResponse;
import org.apache.dubbo.rpc.Constants;
import org.apache.dubbo.rpc.Invoker;
import org.apache.dubbo.rpc.Result;
import org.apache.dubbo.rpc.RpcContext;
import org.apache.dubbo.rpc.RpcInvocation;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;
import org.springframework.mock.env.MockEnvironment;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Dubbo 集群层金丝雀流量染色前置路由器 ({@link DubboTrafficTagClusterFilter}) 与节点层协同单元测试
 *
 * @author Ateng
 * @since 2026-12-27
 */
class DubboTrafficTagClusterFilterTest {

    private final DubboTrafficTagClusterFilter clusterFilter = new DubboTrafficTagClusterFilter();
    private final DubboTrafficTagFilter nodeFilter = new DubboTrafficTagFilter();

    @BeforeEach
    void setUp() {
        DubboPropertiesHolder.set(new AtengDubboProperties());
        TrafficContextHolder.clear();
        MDC.clear();
        RpcContext.removeClientAttachment();
    }

    @AfterEach
    void tearDown() {
        DubboPropertiesHolder.reset();
        TrafficContextHolder.clear();
        MDC.clear();
        RpcContext.removeClientAttachment();
    }

    @Test
    @DisplayName("集群选址前注入 dubbo.tag/dubbo.force.tag 与泳道三元组，并在 onResponse 对称清理")
    void testClusterPreRoutingInjectionAndCleanup() {
        TrafficContextHolder.setContext(TrafficContext.of("gray-v2", "canary-lane", "rule-vip"));

        Invoker<?> invoker = mock(Invoker.class);
        when(invoker.getUrl()).thenReturn(URL.valueOf("tri://127.0.0.1:50051/DemoService?side=consumer"));
        when(invoker.invoke(any())).thenReturn(new AppResponse("routed"));

        RpcInvocation invocation = new RpcInvocation();
        invocation.setMethodName("getOrder");

        Result result = clusterFilter.invoke(invoker, invocation);
        assertThat(result.getValue()).isEqualTo("routed");
        assertThat(invocation.getAttachment(CommonConstants.TAG_KEY)).isEqualTo("gray-v2");
        assertThat(invocation.getAttachment(Constants.FORCE_USE_TAG)).isEqualTo("false");
        assertThat(invocation.getAttachment(DubboTrafficPropagationSupport.TRAFFIC_TAG)).isEqualTo("gray-v2");
        assertThat(invocation.getAttachment(DubboTrafficPropagationSupport.TRAFFIC_LANE)).isEqualTo("canary-lane");
        assertThat(invocation.getAttachment(DubboTrafficPropagationSupport.TRAFFIC_RULE)).isEqualTo("rule-vip");

        clusterFilter.onResponse(result, invoker, invocation);
        assertThat(RpcContext.getClientAttachment().getAttachment(CommonConstants.TAG_KEY)).isNull();
        assertThat(RpcContext.getClientAttachment().getAttachment(Constants.FORCE_USE_TAG)).isNull();
    }

    @Test
    @DisplayName("严格对齐全局 ateng.cloud.traffic.enabled / lane-continuity / header-name")
    void testAlignsWithGlobalTrafficProperties() {
        // 1. 自定义全局 header-name
        MockEnvironment customHeaderEnv = new MockEnvironment()
                .withProperty("ateng.cloud.traffic.header-name", "X-Custom-Canary");
        DubboPropertiesHolder.setEnvironment(customHeaderEnv);
        MDC.put("X-Custom-Canary", "beta-9");

        Invoker<?> invoker = mock(Invoker.class);
        when(invoker.getUrl()).thenReturn(URL.valueOf("tri://127.0.0.1:50051/DemoService?side=consumer"));
        when(invoker.invoke(any())).thenReturn(new AppResponse("ok"));

        RpcInvocation inv1 = new RpcInvocation();
        clusterFilter.invoke(invoker, inv1);
        assertThat(inv1.getAttachment(CommonConstants.TAG_KEY)).isEqualTo("beta-9");
        assertThat(inv1.getAttachment("X-Custom-Canary")).isEqualTo("beta-9");

        // 2. 全局 lane-continuity=false 时完全停止传播
        DubboPropertiesHolder.setEnvironment(new MockEnvironment()
                .withProperty("ateng.cloud.traffic.lane-continuity", "false"));
        RpcInvocation inv2 = new RpcInvocation();
        clusterFilter.invoke(invoker, inv2);
        assertThat(inv2.getAttachment(CommonConstants.TAG_KEY)).isNull();
    }

    @Test
    @DisplayName("集群层与节点层协同: 通过 Invocation 显式传参注入后进入 DubboTrafficTagFilter 绝不被误判为陈旧镜像清除")
    void testClusterAndNodeFilterCooperation() {
        Invoker<?> clusterInvoker = mock(Invoker.class);
        when(clusterInvoker.getUrl()).thenReturn(URL.valueOf("tri://127.0.0.1:50051/DemoService?side=consumer"));

        Invoker<?> nodeInvoker = mock(Invoker.class);
        when(nodeInvoker.getUrl()).thenReturn(URL.valueOf("tri://127.0.0.1:50051/DemoService?side=consumer&dubbo.tag=gray-v3"));
        when(nodeInvoker.invoke(any())).thenReturn(new AppResponse("node-ok"));
        when(clusterInvoker.invoke(any())).thenAnswer(inv -> nodeFilter.invoke(nodeInvoker, inv.getArgument(0)));

        RpcInvocation invocation = new RpcInvocation();
        invocation.setAttachment(DubboTrafficPropagationSupport.TRAFFIC_TAG, "gray-v3");
        invocation.setAttachment(Constants.FORCE_USE_TAG, "true");

        Result result = clusterFilter.invoke(clusterInvoker, invocation);
        assertThat(result.getValue()).isEqualTo("node-ok");
        assertThat(invocation.getAttachment(CommonConstants.TAG_KEY)).isEqualTo("gray-v3");
        assertThat(invocation.getAttachment(Constants.FORCE_USE_TAG)).isEqualTo("true");
    }
}
