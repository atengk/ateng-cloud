package io.github.atengk.cloud.dubbo.filter;

import io.github.atengk.boot.core.constant.MessageHeaderConstants;
import io.github.atengk.boot.core.context.TenantContextHolder;
import io.github.atengk.boot.core.context.UserContextHolder;
import io.github.atengk.cloud.dubbo.properties.AtengDubboProperties;
import io.github.atengk.cloud.dubbo.support.DubboPropertiesHolder;
import io.github.atengk.cloud.dubbo.support.DubboSeataPropagationSupport;
import io.github.atengk.cloud.dubbo.support.DubboTrafficPropagationSupport;
import io.github.atengk.cloud.traffic.context.TrafficContext;
import io.github.atengk.cloud.traffic.context.TrafficContextHolder;
import org.apache.dubbo.common.URL;
import org.apache.dubbo.common.constants.CommonConstants;
import org.apache.dubbo.rpc.AppResponse;
import org.apache.dubbo.rpc.Invocation;
import org.apache.dubbo.rpc.Invoker;
import org.apache.dubbo.rpc.Result;
import org.apache.dubbo.rpc.RpcContext;
import org.apache.dubbo.rpc.RpcContextAttachment;
import org.apache.dubbo.rpc.RpcInvocation;
import org.apache.seata.core.context.RootContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.slf4j.MDC;
import org.springframework.context.i18n.LocaleContextHolder;
import org.springframework.context.i18n.SimpleLocaleContext;

import java.util.Locale;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Dubbo 全链路四维上下文、Seata XID 与流量染色透传过滤器单元测试
 *
 * @author Ateng
 * @since 2026-10-31
 */
class DubboContextPropagationFilterTest {

    private final DubboContextPropagationFilter filter = new DubboContextPropagationFilter();

    @BeforeEach
    void setUp() {
        DubboPropertiesHolder.set(new AtengDubboProperties());
        cleanAllContexts();
    }

    @AfterEach
    void tearDown() {
        DubboPropertiesHolder.reset();
        cleanAllContexts();
    }

    private void cleanAllContexts() {
        LocaleContextHolder.resetLocaleContext();
        UserContextHolder.clear();
        TenantContextHolder.clear();
        TrafficContextHolder.clear();
        MDC.clear();
        RpcContext.removeClientAttachment();
        RpcContext.removeServerAttachment();
        DubboSeataPropagationSupport.unbind(true);
    }

    @Test
    @DisplayName("消费端出站: 透明捕获本地四维上下文、Seata XID 与流量染色注入 RPC 附件")
    void testConsumerOutboundPropagation() {
        // 1. 本地线程模拟注入上下文
        MDC.put(MessageHeaderConstants.TRACE_ID, "trace-client-12345");
        UserContextHolder.setUserId("user-8888");
        TenantContextHolder.setTenantId("tenant-666");
        TenantContextHolder.setIgnoreTenant(true);
        TrafficContextHolder.setContext(TrafficContext.of("gray-canary-v2"));
        RootContext.bind("192.168.1.100:8091:202610310001");

        // 2. 构造消费端 Invoker 与 Invocation
        Invoker<?> invoker = mock(Invoker.class);
        URL url = URL.valueOf("tri://127.0.0.1:50051/io.github.atengk.cloud.dubbo.api.DemoService?side=consumer");
        when(invoker.getUrl()).thenReturn(url);

        RpcInvocation invocation = new RpcInvocation();
        invocation.setMethodName("queryUser");

        when(invoker.invoke(any())).thenReturn(new AppResponse("ok"));

        // 3. 执行过滤调用
        Result result = filter.invoke(invoker, invocation);
        assertThat(result).isNotNull();

        // 4. 断言出站 RPC Attachment 已成功挂载全链路凭据
        var clientAttachment = RpcContext.getClientAttachment();
        assertThat(clientAttachment.getAttachment(MessageHeaderConstants.TRACE_ID)).isEqualTo("trace-client-12345");
        assertThat(clientAttachment.getAttachment(MessageHeaderConstants.USER_ID)).isEqualTo("user-8888");
        assertThat(clientAttachment.getAttachment(MessageHeaderConstants.TENANT_ID)).isEqualTo("tenant-666");
        assertThat(clientAttachment.getAttachment(MessageHeaderConstants.IGNORE_TENANT)).isEqualTo("true");
        assertThat(clientAttachment.getAttachment(DubboContextPropagationFilter.TRAFFIC_TAG)).isEqualTo("gray-canary-v2");
        assertThat(clientAttachment.getAttachment(DubboSeataPropagationSupport.TX_XID)).isEqualTo("192.168.1.100:8091:202610310001");
    }

    @Test
    @DisplayName("服务端入站: 正确还原全链路上下文并在执行后 finally 确定性绝对清理")
    void testProviderInboundAndDeterministicCleanup() {
        Invoker<?> invoker = mock(Invoker.class);
        URL url = URL.valueOf("tri://127.0.0.1:50051/io.github.atengk.cloud.dubbo.api.DemoService?side=provider");
        when(invoker.getUrl()).thenReturn(url);

        RpcInvocation invocation = new RpcInvocation();
        invocation.setMethodName("processOrder");
        invocation.put(DubboSameTokenFilter.SAME_TOKEN_VERIFIED_ATTR, Boolean.TRUE);
        invocation.setAttachment(MessageHeaderConstants.TRACE_ID, "trace-provider-9999");
        invocation.setAttachment(MessageHeaderConstants.USER_ID, "user-9999");
        invocation.setAttachment(MessageHeaderConstants.TENANT_ID, "tenant-9999");
        invocation.setAttachment(MessageHeaderConstants.IGNORE_TENANT, "true");
        invocation.setAttachment(DubboContextPropagationFilter.TRAFFIC_TAG, "tag-provider-prod");
        invocation.setAttachment(DubboSeataPropagationSupport.TX_XID, "10.0.0.5:8091:202610318888");

        when(invoker.invoke(any())).thenAnswer(invocationOnMock -> {
            // 校验在 Provider 业务线程执行期间，上下文被完整还原
            assertThat(MDC.get(MessageHeaderConstants.TRACE_ID)).isEqualTo("trace-provider-9999");
            assertThat(UserContextHolder.getUserId()).isEqualTo("user-9999");
            assertThat(TenantContextHolder.getTenantId()).isEqualTo("tenant-9999");
            assertThat(TenantContextHolder.isIgnoreTenant()).isTrue();
            assertThat(TrafficContextHolder.getTag()).isEqualTo("tag-provider-prod");
            assertThat(RootContext.getXID()).isEqualTo("10.0.0.5:8091:202610318888");
            return new AppResponse("success");
        });

        // 执行调用
        Result result = filter.invoke(invoker, invocation);
        assertThat(result).isNotNull();

        // 校验方法结束后，finally 块必须彻底排空清理所有上下文，杜绝线程污染
        assertThat(UserContextHolder.getUserId()).isNull();
        assertThat(TenantContextHolder.getTenantId()).isNull();
        assertThat(TenantContextHolder.isIgnoreTenant()).isFalse();
        assertThat(TrafficContextHolder.getTag()).isNull();
        assertThat(RootContext.getXID()).isNull();
        assertThat(MDC.getCopyOfContextMap()).isNullOrEmpty();
    }

    @Test
    @DisplayName("服务端入站异常时: finally 确定性清理依然绝对生效")
    void testProviderInboundExceptionCleanup() {
        Invoker<?> invoker = mock(Invoker.class);
        URL url = URL.valueOf("tri://127.0.0.1:50051/io.github.atengk.cloud.dubbo.api.DemoService?side=provider");
        when(invoker.getUrl()).thenReturn(url);

        RpcInvocation invocation = new RpcInvocation();
        invocation.setMethodName("throwError");
        invocation.setAttachment(MessageHeaderConstants.USER_ID, "user-error");
        invocation.setAttachment(DubboSeataPropagationSupport.TX_XID, "10.0.0.1:8091:111111");

        when(invoker.invoke(any())).thenThrow(new RuntimeException("Simulated business failure"));

        assertThatThrownBy(() -> filter.invoke(invoker, invocation))
                .isInstanceOf(RuntimeException.class)
                .hasMessage("Simulated business failure");

        // 异常退出后上下文依然必须被 100% 清理
        assertThat(UserContextHolder.getUserId()).isNull();
        assertThat(RootContext.getXID()).isNull();
    }

    @Test
    @DisplayName("Injvm 本地短路调用协议直接放行，跳过出入站透传")
    void testInjvmBypass() {
        Invoker<?> invoker = mock(Invoker.class);
        URL url = URL.valueOf("injvm://127.0.0.1/io.github.atengk.cloud.dubbo.api.DemoService");
        when(invoker.getUrl()).thenReturn(url);

        RpcInvocation invocation = new RpcInvocation();
        when(invoker.invoke(any())).thenReturn(new AppResponse("injvm-pass"));

        Result result = filter.invoke(invoker, invocation);
        assertThat(result.getValue()).isEqualTo("injvm-pass");
    }

    @Test
    @DisplayName("当配置属性禁用上下文透传时，直接短路放行")
    void testDisabledProperties() {
        AtengDubboProperties props = new AtengDubboProperties();
        props.getContext().setEnabled(false);
        DubboPropertiesHolder.set(props);

        Invoker<?> invoker = mock(Invoker.class);
        URL url = URL.valueOf("tri://127.0.0.1:50051/io.github.atengk.cloud.dubbo.api.DemoService?side=consumer");
        when(invoker.getUrl()).thenReturn(url);

        UserContextHolder.setUserId("user-should-not-propagate");

        RpcInvocation invocation = new RpcInvocation();
        when(invoker.invoke(any())).thenReturn(new AppResponse("ok"));

        filter.invoke(invoker, invocation);

        assertThat(RpcContext.getClientAttachment().getAttachment(MessageHeaderConstants.USER_ID)).isNull();
    }

    @Test
    @DisplayName("消费端出站前置对称对齐: 同线程清空本地上下文后二次调用彻底消除前次残留附件并保留业务自定义附件")
    void testConsumerPreInvokeReconciliationRemovesStaleManagedAttachments() {
        Invoker<?> invoker = mock(Invoker.class);
        URL url = URL.valueOf("tri://127.0.0.1:50051/io.github.atengk.cloud.dubbo.api.DemoService?side=consumer");
        when(invoker.getUrl()).thenReturn(url);
        when(invoker.invoke(any())).thenReturn(new AppResponse("ok"));

        // 1. 第 1 次调用：挂载全量四维上下文、IgnoreTenant、Traffic 泳道与 Seata XID，以及业务方非受管附件
        MDC.put(MessageHeaderConstants.TRACE_ID, "trace-call-1");
        UserContextHolder.setUserId("user-call-1");
        TenantContextHolder.setTenantId("tenant-call-1");
        TenantContextHolder.setIgnoreTenant(true);
        TrafficContextHolder.setContext(TrafficContext.of("gray-v1", "lane-1", "rule-1"));
        RootContext.bind("10.0.0.1:8091:111111");
        RpcContext.getClientAttachment().setAttachment("X-Custom-Biz", "biz-keep");

        RpcInvocation firstInvocation = new RpcInvocation();
        firstInvocation.setMethodName("step1");
        filter.invoke(invoker, firstInvocation);

        assertThat(RpcContext.getClientAttachment().getAttachment(MessageHeaderConstants.IGNORE_TENANT)).isEqualTo("true");
        assertThat(RpcContext.getClientAttachment().getAttachment(DubboSeataPropagationSupport.TX_XID))
                .isEqualTo("10.0.0.1:8091:111111");

        // 2. 清空全部本地上下文（模拟未经过 onResponse 直接同线程复用，且二次 invocation 预带脏附件）
        UserContextHolder.clear();
        TenantContextHolder.clear();
        TrafficContextHolder.clear();
        MDC.clear();
        RootContext.unbind();

        RpcInvocation secondInvocation = new RpcInvocation();
        secondInvocation.setMethodName("step2");
        secondInvocation.setAttachment(MessageHeaderConstants.TRACE_ID, "trace-call-1");
        secondInvocation.setAttachment(MessageHeaderConstants.USER_ID, "user-call-1");
        secondInvocation.setAttachment(MessageHeaderConstants.TENANT_ID, "tenant-call-1");
        secondInvocation.setAttachment(MessageHeaderConstants.IGNORE_TENANT, "true");
        secondInvocation.setAttachment(DubboContextPropagationFilter.TRAFFIC_TAG, "gray-v1");
        secondInvocation.setAttachment(DubboTrafficPropagationSupport.TRAFFIC_LANE, "lane-1");
        secondInvocation.setAttachment(DubboTrafficPropagationSupport.TRAFFIC_RULE, "rule-1");
        secondInvocation.setAttachment(DubboSeataPropagationSupport.TX_XID, "10.0.0.1:8091:111111");
        secondInvocation.setAttachment(DubboSeataPropagationSupport.TX_XID_LOWERCASE, "10.0.0.1:8091:111111");
        secondInvocation.setAttachment("X-Req-Biz", "req-keep");

        filter.invoke(invoker, secondInvocation);

        // 3. 断言 ClientAttachment 与 RpcInvocation 受管键全部清除，非受管业务附件完好保留
        var clientAttachment = RpcContext.getClientAttachment();
        assertConsumerManagedAttachmentsNull(clientAttachment);
        assertThat(clientAttachment.getAttachment("X-Custom-Biz")).isEqualTo("biz-keep");

        assertConsumerManagedAttachmentsNull(secondInvocation);
        assertThat(secondInvocation.getAttachment("X-Req-Biz")).isEqualTo("req-keep");
    }

    @Test
    @DisplayName("消费端切换新 Seata TX_XID 与显式 Invocation X-Traffic-Tag：清洗旧 tx_xid 且保留非镜像单次请求头")
    void testConsumerReconcilesLowercaseXidSwitchAndPreservesExplicitInvocationTag() {
        Invoker<?> invoker = mock(Invoker.class);
        URL url = URL.valueOf("tri://127.0.0.1:50051/io.github.atengk.cloud.dubbo.api.DemoService?side=consumer");
        when(invoker.getUrl()).thenReturn(url);
        when(invoker.invoke(any())).thenReturn(new AppResponse("ok"));

        // 1. 激活新 XID 时，旧 tx_xid 必须被彻底清洗，避免与新 TX_XID 双值并发
        RootContext.bind("10.0.0.2:8091:999999");
        RpcContext.getClientAttachment().setAttachment(DubboSeataPropagationSupport.TX_XID_LOWERCASE, "10.0.0.1:8091:111111");
        RpcInvocation invocation = new RpcInvocation();
        invocation.setAttachment(DubboSeataPropagationSupport.TX_XID_LOWERCASE, "10.0.0.1:8091:111111");
        invocation.setAttachment(DubboContextPropagationFilter.TRAFFIC_TAG, "explicit-inv-tag");

        filter.invoke(invoker, invocation);

        assertThat(RpcContext.getClientAttachment().getAttachment(DubboSeataPropagationSupport.TX_XID))
                .isEqualTo("10.0.0.2:8091:999999");
        assertThat(invocation.getAttachment(DubboSeataPropagationSupport.TX_XID))
                .isEqualTo("10.0.0.2:8091:999999");
        assertThat(RpcContext.getClientAttachment().getAttachment(DubboSeataPropagationSupport.TX_XID_LOWERCASE)).isNull();
        assertThat(invocation.getAttachment(DubboSeataPropagationSupport.TX_XID_LOWERCASE)).isNull();
        // 非 ClientAttachment 镜像拷贝的 Invocation 显式标签应保留给下游 DubboTrafficTagFilter 解析
        assertThat(invocation.getAttachment(DubboContextPropagationFilter.TRAFFIC_TAG)).isEqualTo("explicit-inv-tag");
    }

    @Test
    @DisplayName("消费端只读 Invocation 包装对象执行前置清理不抛异常")
    void testConsumerReadOnlyInvocationAttachmentsSafeCleanup() {
        Invoker<?> invoker = mock(Invoker.class);
        URL url = URL.valueOf("tri://127.0.0.1:50051/io.github.atengk.cloud.dubbo.api.DemoService?side=consumer");
        when(invoker.getUrl()).thenReturn(url);
        when(invoker.invoke(any())).thenReturn(new AppResponse("ok"));

        Invocation readOnlyInvocation = mock(Invocation.class);
        java.util.Map<String, Object> frozenMap = java.util.Collections.unmodifiableMap(
                java.util.Map.of(MessageHeaderConstants.IGNORE_TENANT, "true"));
        when(readOnlyInvocation.getObjectAttachments()).thenReturn(frozenMap);
        when(readOnlyInvocation.getAttachment(any())).thenAnswer(inv -> {
            Object v = frozenMap.get(inv.getArgument(0, String.class));
            return v != null ? v.toString() : null;
        });

        Result result = filter.invoke(invoker, readOnlyInvocation);
        assertThat(result.getValue()).isEqualTo("ok");
        assertThat(RpcContext.getClientAttachment().getAttachment(MessageHeaderConstants.IGNORE_TENANT)).isNull();
    }

    @Test
    @DisplayName("消费端 onResponse 与 onError 回调闭环清理受管出站附件键，同时保留业务方自定义非受管附件")
    void testConsumerOnResponseAndOnErrorCleanManagedClientAttachments() {
        Invoker<?> invoker = mock(Invoker.class);
        URL url = URL.valueOf("tri://127.0.0.1:50051/io.github.atengk.cloud.dubbo.api.DemoService?side=consumer");
        when(invoker.getUrl()).thenReturn(url);
        when(invoker.invoke(any())).thenReturn(new AppResponse("ok"));

        // 1. onResponse 场景
        UserContextHolder.setUserId("user-resp");
        TenantContextHolder.setIgnoreTenant(true);
        TrafficContextHolder.setContext(TrafficContext.of("gray-resp", "lane-resp", "rule-resp"));
        RootContext.bind("10.0.0.2:8091:222222");
        RpcContext.getClientAttachment().setAttachment("X-Custom-Header", "keep-on-response");

        RpcInvocation respInvocation = new RpcInvocation();
        Result result = filter.invoke(invoker, respInvocation);
        filter.onResponse(result, invoker, respInvocation);

        assertConsumerManagedAttachmentsNull(RpcContext.getClientAttachment());
        assertThat(RpcContext.getClientAttachment().getAttachment("X-Custom-Header")).isEqualTo("keep-on-response");

        // 2. onError 场景
        RpcContext.getClientAttachment().setAttachment("X-Custom-Header", "keep-on-error");
        RpcInvocation errInvocation = new RpcInvocation();
        filter.invoke(invoker, errInvocation);
        filter.onError(new org.apache.dubbo.rpc.RpcException("rpc timeout"), invoker, errInvocation);

        assertConsumerManagedAttachmentsNull(RpcContext.getClientAttachment());
        assertThat(RpcContext.getClientAttachment().getAttachment("X-Custom-Header")).isEqualTo("keep-on-error");
    }

    private void assertConsumerManagedAttachmentsNull(RpcContextAttachment attachment) {
        assertConsumerManagedAttachmentsNull(attachment::getAttachment);
    }

    private void assertConsumerManagedAttachmentsNull(Invocation invocation) {
        assertConsumerManagedAttachmentsNull(invocation::getAttachment);
    }

    private void assertConsumerManagedAttachmentsNull(Function<String, String> attachmentGetter) {
        assertThat(attachmentGetter.apply(MessageHeaderConstants.TRACE_ID)).isNull();
        assertThat(attachmentGetter.apply(MessageHeaderConstants.USER_ID)).isNull();
        assertThat(attachmentGetter.apply(MessageHeaderConstants.TENANT_ID)).isNull();
        assertThat(attachmentGetter.apply(MessageHeaderConstants.IGNORE_TENANT)).isNull();
        assertThat(attachmentGetter.apply(DubboContextPropagationFilter.TRAFFIC_TAG)).isNull();
        assertThat(attachmentGetter.apply(DubboTrafficPropagationSupport.TRAFFIC_LANE)).isNull();
        assertThat(attachmentGetter.apply(DubboTrafficPropagationSupport.TRAFFIC_RULE)).isNull();
        assertThat(attachmentGetter.apply(DubboSeataPropagationSupport.TX_XID)).isNull();
        assertThat(attachmentGetter.apply(DubboSeataPropagationSupport.TX_XID_LOWERCASE)).isNull();
        assertThat(attachmentGetter.apply(DubboContextPropagationFilter.ACCEPT_LANGUAGE)).isNull();
    }

    @Test
    @DisplayName("语种上下文双向透传: Consumer en-US 写入 Accept-Language 并在 Provider 还原 Locale.US 后无污染清理")
    void testLocalePropagationConsumerToProviderAndReset() {
        // 1. Consumer 侧设置 Locale.US 出站写入 Accept-Language
        LocaleContextHolder.setLocale(Locale.US);
        Invoker<?> consumerInvoker = mock(Invoker.class);
        when(consumerInvoker.getUrl()).thenReturn(
                URL.valueOf("tri://127.0.0.1:50051/io.github.atengk.cloud.dubbo.api.DemoService?side=consumer"));
        when(consumerInvoker.invoke(any())).thenReturn(new AppResponse("ok"));

        RpcInvocation consumerInvocation = new RpcInvocation();
        filter.invoke(consumerInvoker, consumerInvocation);

        String propagatedTag = RpcContext.getClientAttachment().getAttachment(DubboContextPropagationFilter.ACCEPT_LANGUAGE);
        assertThat(propagatedTag).isEqualTo("en-US");
        assertThat(consumerInvocation.getAttachment(DubboContextPropagationFilter.ACCEPT_LANGUAGE)).isEqualTo("en-US");

        // 2. 清空线程上下文模拟跨进程到达 Provider
        LocaleContextHolder.resetLocaleContext();
        RpcContext.removeClientAttachment();

        Invoker<?> providerInvoker = mock(Invoker.class);
        when(providerInvoker.getUrl()).thenReturn(
                URL.valueOf("tri://127.0.0.1:50051/io.github.atengk.cloud.dubbo.api.DemoService?side=provider"));
        RpcInvocation providerInvocation = new RpcInvocation();
        providerInvocation.setAttachment(DubboContextPropagationFilter.ACCEPT_LANGUAGE, propagatedTag);

        when(providerInvoker.invoke(any())).thenAnswer(inv -> {
            assertThat(LocaleContextHolder.getLocale()).isEqualTo(Locale.US);
            return new AppResponse("ok");
        });

        Result providerResult = filter.invoke(providerInvoker, providerInvocation);
        filter.onResponse(providerResult, providerInvoker, providerInvocation);
        assertThat(LocaleContextHolder.getLocaleContext()).isNull();
    }

    @Test
    @DisplayName("Provider 语种上下文恢复: 执行前后（含异常与 onResponse 回调）精准还原原线程 LocaleContext")
    void testProviderRestoresExistingLocaleContextOnSuccessAndError() {
        LocaleContextHolder.setLocale(Locale.JAPAN);

        Invoker<?> invoker = mock(Invoker.class);
        when(invoker.getUrl()).thenReturn(
                URL.valueOf("tri://127.0.0.1:50051/io.github.atengk.cloud.dubbo.api.DemoService?side=provider"));
        RpcInvocation invocation = new RpcInvocation();
        invocation.setAttachment(DubboContextPropagationFilter.ACCEPT_LANGUAGE, "zh-CN,zh;q=0.9,en;q=0.8");

        when(invoker.invoke(any())).thenAnswer(inv -> {
            assertThat(LocaleContextHolder.getLocale()).isEqualTo(Locale.SIMPLIFIED_CHINESE);
            return new AppResponse("ok");
        });

        Result result = filter.invoke(invoker, invocation);
        filter.onResponse(result, invoker, invocation);
        assertThat(LocaleContextHolder.getLocaleContext()).isNotNull();
        assertThat(LocaleContextHolder.getLocale()).isEqualTo(Locale.JAPAN);

        // 异常路径同样必须精准恢复原线程 Locale.JAPAN（使用 doThrow 避免 re-stub 触发前次 thenAnswer）
        Mockito.doThrow(new RuntimeException("boom")).when(invoker).invoke(any());
        assertThatThrownBy(() -> filter.invoke(invoker, invocation))
                .isInstanceOf(RuntimeException.class)
                .hasMessage("boom");
        filter.onError(new RuntimeException("boom"), invoker, invocation);
        assertThat(LocaleContextHolder.getLocale()).isEqualTo(Locale.JAPAN);
    }

    @Test
    @DisplayName("propagateLocale=false 时零介入: Consumer 跳过写入与清理，Provider 跳过覆写")
    void testPropagateLocaleDisabledSkipsBothSides() {
        AtengDubboProperties props = new AtengDubboProperties();
        props.getContext().setPropagateLocale(false);
        DubboPropertiesHolder.set(props);

        // Consumer 侧零介入：不写入本地语种，也不清理调用方手工设置的附件
        LocaleContextHolder.setLocale(Locale.FRANCE);
        RpcContext.getClientAttachment().setAttachment(DubboContextPropagationFilter.ACCEPT_LANGUAGE, "manual-keep");

        Invoker<?> consumerInvoker = mock(Invoker.class);
        when(consumerInvoker.getUrl()).thenReturn(
                URL.valueOf("tri://127.0.0.1:50051/io.github.atengk.cloud.dubbo.api.DemoService?side=consumer"));
        when(consumerInvoker.invoke(any())).thenReturn(new AppResponse("ok"));

        RpcInvocation consumerInvocation = new RpcInvocation();
        consumerInvocation.setAttachment(DubboContextPropagationFilter.ACCEPT_LANGUAGE, "manual-keep");
        filter.invoke(consumerInvoker, consumerInvocation);
        assertThat(RpcContext.getClientAttachment().getAttachment(DubboContextPropagationFilter.ACCEPT_LANGUAGE))
                .isEqualTo("manual-keep");
        assertThat(consumerInvocation.getAttachment(DubboContextPropagationFilter.ACCEPT_LANGUAGE))
                .isEqualTo("manual-keep");

        // Provider 侧零介入：保持原线程语种不被覆写
        LocaleContextHolder.setLocaleContext(new SimpleLocaleContext(Locale.GERMANY));
        Invoker<?> providerInvoker = mock(Invoker.class);
        when(providerInvoker.getUrl()).thenReturn(
                URL.valueOf("tri://127.0.0.1:50051/io.github.atengk.cloud.dubbo.api.DemoService?side=provider"));
        RpcInvocation providerInvocation = new RpcInvocation();
        providerInvocation.setAttachment(DubboContextPropagationFilter.ACCEPT_LANGUAGE, "en-US");
        when(providerInvoker.invoke(any())).thenAnswer(inv -> {
            assertThat(LocaleContextHolder.getLocale()).isEqualTo(Locale.GERMANY);
            return new AppResponse("ok");
        });

        filter.invoke(providerInvoker, providerInvocation);
        assertThat(LocaleContextHolder.getLocale()).isEqualTo(Locale.GERMANY);
    }

    @Test
    @DisplayName("Provider 语种防卫与 Consumer 同线程清理: 忽略畸形/空值/und 标签且二次调用自动清洗旧 Accept-Language")
    void testMalformedLocaleIgnoredAndConsumerReconcilesStaleLocale() {
        // 1. Provider 安全忽略畸形与无意义标签
        LocaleContextHolder.setLocale(Locale.KOREA);
        Invoker<?> providerInvoker = mock(Invoker.class);
        when(providerInvoker.getUrl()).thenReturn(
                URL.valueOf("tri://127.0.0.1:50051/io.github.atengk.cloud.dubbo.api.DemoService?side=provider"));
        when(providerInvoker.invoke(any())).thenAnswer(inv -> {
            assertThat(LocaleContextHolder.getLocale()).isEqualTo(Locale.KOREA);
            return new AppResponse("ok");
        });

        for (String badTag : new String[]{"", "   ", "null", "und", "invalid@@@", "*, *;q=0.5"}) {
            RpcInvocation badInv = new RpcInvocation();
            badInv.setAttachment(DubboContextPropagationFilter.ACCEPT_LANGUAGE, badTag);
            filter.invoke(providerInvoker, badInv);
            assertThat(LocaleContextHolder.getLocale()).isEqualTo(Locale.KOREA);
        }

        // 2. Consumer 同线程清空 LocaleContext 后二次调用彻底清除残留 Accept-Language
        LocaleContextHolder.resetLocaleContext();
        Invoker<?> consumerInvoker = mock(Invoker.class);
        when(consumerInvoker.getUrl()).thenReturn(
                URL.valueOf("tri://127.0.0.1:50051/io.github.atengk.cloud.dubbo.api.DemoService?side=consumer"));
        when(consumerInvoker.invoke(any())).thenReturn(new AppResponse("ok"));

        RpcContext.getClientAttachment().setAttachment(DubboContextPropagationFilter.ACCEPT_LANGUAGE, "en-US");
        RpcInvocation staleInv = new RpcInvocation();
        staleInv.setAttachment(DubboContextPropagationFilter.ACCEPT_LANGUAGE, "en-US");
        filter.invoke(consumerInvoker, staleInv);

        assertThat(RpcContext.getClientAttachment().getAttachment(DubboContextPropagationFilter.ACCEPT_LANGUAGE)).isNull();
        assertThat(staleInv.getAttachment(DubboContextPropagationFilter.ACCEPT_LANGUAGE)).isNull();
    }

    @Test
    @DisplayName("三态 allow-inbound-ignore-tenant 门控: 默认 null 仅 Same-Token 验真放行，true 放行，false 强拒绝")
    void testThreeStateAllowInboundIgnoreTenant() {
        Invoker<?> invoker = mock(Invoker.class);
        when(invoker.getUrl()).thenReturn(
                URL.valueOf("tri://127.0.0.1:50051/io.github.atengk.cloud.dubbo.api.DemoService?side=provider"));
        boolean[] seenIgnore = new boolean[1];
        when(invoker.invoke(any())).thenAnswer(inv -> {
            seenIgnore[0] = TenantContextHolder.isIgnoreTenant();
            return new AppResponse("ok");
        });

        // 1. 默认 null 且未通过 Same-Token 验真 -> 拒绝越权
        RpcInvocation unverifiedInv = new RpcInvocation();
        unverifiedInv.setMethodName("queryAll");
        unverifiedInv.setAttachment(MessageHeaderConstants.IGNORE_TENANT, "true");
        filter.invoke(invoker, unverifiedInv);
        assertThat(seenIgnore[0]).isFalse();

        // 2. 默认 null 且通过 Same-Token 验真 -> 放行
        RpcInvocation verifiedInv = new RpcInvocation();
        verifiedInv.setMethodName("queryAll");
        verifiedInv.put(DubboSameTokenFilter.SAME_TOKEN_VERIFIED_ATTR, Boolean.TRUE);
        verifiedInv.setAttachment(MessageHeaderConstants.IGNORE_TENANT, "true");
        filter.invoke(invoker, verifiedInv);
        assertThat(seenIgnore[0]).isTrue();

        // 3. 显式 false：即便 Same-Token 验真通过也强拒绝
        AtengDubboProperties denyProps = new AtengDubboProperties();
        denyProps.getContext().setAllowInboundIgnoreTenant(Boolean.FALSE);
        DubboPropertiesHolder.set(denyProps);
        filter.invoke(invoker, verifiedInv);
        assertThat(seenIgnore[0]).isFalse();

        // 4. 显式 true：即使无 Same-Token 验真也放行
        AtengDubboProperties allowProps = new AtengDubboProperties();
        allowProps.getContext().setAllowInboundIgnoreTenant(Boolean.TRUE);
        DubboPropertiesHolder.set(allowProps);
        filter.invoke(invoker, unverifiedInv);
        assertThat(seenIgnore[0]).isTrue();
    }

    @Test
    @DisplayName("入站安全防卫: 非法 X-Tenant-Id 立即 400 Fail-Fast；非法 X-Trace-Id 丢弃并支持 W3C traceparent 严格回退")
    void testInboundTenantValidationAndW3cTraceparentFallback() {
        Invoker<?> invoker = mock(Invoker.class);
        when(invoker.getUrl()).thenReturn(
                URL.valueOf("tri://127.0.0.1:50051/io.github.atengk.cloud.dubbo.api.DemoService?side=provider"));
        when(invoker.invoke(any())).thenAnswer(inv -> new AppResponse(MDC.get("traceId")));

        // 1. 非法租户 ID（路径穿越 / 含空格 / 控制字符 / 超长）全部 400 Fail-Fast
        for (String badTenant : new String[]{"../etc", "tenant..bad", "tenant.", "bad tenant!", "a\r\nb", "a".repeat(65)}) {
            RpcInvocation badInv = new RpcInvocation();
            badInv.setMethodName("op");
            badInv.setAttachment(MessageHeaderConstants.TENANT_ID, badTenant);
            assertThatThrownBy(() -> filter.invoke(invoker, badInv))
                    .isInstanceOf(io.github.atengk.boot.core.exception.BusinessException.class)
                    .satisfies(e -> assertThat(((io.github.atengk.boot.core.exception.BusinessException) e).getCode())
                            .isEqualTo(io.github.atengk.boot.core.code.CommonResultCode.BAD_REQUEST.getCode()));
        }

        // 2. 非法 X-Trace-Id 被忽略，同时合法 W3C traceparent 回退提取 32 位 traceId
        RpcInvocation traceInv = new RpcInvocation();
        traceInv.setMethodName("op");
        traceInv.setAttachment(MessageHeaderConstants.TRACE_ID, "bad trace\r\n");
        traceInv.setAttachment("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01");
        Result res = filter.invoke(invoker, traceInv);
        assertThat(res.getValue()).isEqualTo("4bf92f3577b34da6a3ce929d0e0e4736");
        assertThat(MDC.get("traceId")).isNull();
    }

    @Test
    @DisplayName("X-Origin-Service 双向透传、白名单 passthrough-attachments 多跳续传（含硬黑名单防卫）、出站排除与无损快照恢复")
    void testOriginServicePassthroughExclusionsAndNonDestructiveRestore() {
        org.springframework.mock.env.MockEnvironment env = new org.springframework.mock.env.MockEnvironment()
                .withProperty("spring.application.name", "order-service");
        DubboPropertiesHolder.setEnvironment(env);

        AtengDubboProperties props = new AtengDubboProperties();
        props.getContext().setPassthroughAttachments(java.util.List.of("X-App-Channel", "Same-Token", "Authorization", "dubbo.tag"));
        props.getContext().setExcludeInterfaces(java.util.List.of("com.partner.*"));
        DubboPropertiesHolder.set(props);

        // 1. 消费端出站：注入 X-Origin-Service + 白名单 X-App-Channel（从上游 ServerAttachment 读取），硬黑名单被拦截
        RpcContext.getServerAttachment().setAttachment("X-App-Channel", "miniapp-ios");
        RpcContext.getServerAttachment().setAttachment("Authorization", "Bearer secret-must-not-pass");
        UserContextHolder.setUserId("u-100");

        Invoker<?> internalInvoker = mock(Invoker.class);
        when(internalInvoker.getUrl()).thenReturn(
                URL.valueOf("tri://127.0.0.1:50051/io.github.atengk.cloud.InternalService?side=consumer"));
        when(internalInvoker.invoke(any())).thenReturn(new AppResponse("ok"));
        RpcInvocation internalInv = new RpcInvocation();
        filter.invoke(internalInvoker, internalInv);

        assertThat(internalInv.getAttachment(DubboContextPropagationFilter.ORIGIN_SERVICE)).isEqualTo("order-service");
        assertThat(internalInv.getAttachment("X-App-Channel")).isEqualTo("miniapp-ios");
        assertThat(internalInv.getAttachment("Authorization")).isNull();
        filter.onResponse(new AppResponse("ok"), internalInvoker, internalInv);
        assertThat(RpcContext.getClientAttachment().getAttachment("X-App-Channel")).isNull();

        // 2. 外部排除接口命中 context.exclude-interfaces：清洗全部内部身份与自定义透传附件防外泄
        Invoker<?> partnerInvoker = mock(Invoker.class);
        when(partnerInvoker.getUrl()).thenReturn(
                URL.valueOf("tri://127.0.0.1:50051/com.partner.ExternalPayService?side=consumer"));
        when(partnerInvoker.invoke(any())).thenReturn(new AppResponse("ok"));
        RpcInvocation partnerInv = new RpcInvocation();
        filter.invoke(partnerInvoker, partnerInv);
        assertThat(partnerInv.getAttachment(MessageHeaderConstants.USER_ID)).isNull();
        assertThat(partnerInv.getAttachment(DubboContextPropagationFilter.ORIGIN_SERVICE)).isNull();
        assertThat(partnerInv.getAttachment("X-App-Channel")).isNull();

        // 3. Provider 无损快照恢复（RunAs / 嵌套调用）：外层已绑定用户/租户/MDC 在入站执行完毕后原封不动恢复
        UserContextHolder.setUserId("outer-user");
        TenantContextHolder.setTenantId("outer-tenant");
        MDC.put("traceId", "outer-trace");

        Invoker<?> providerInvoker = mock(Invoker.class);
        when(providerInvoker.getUrl()).thenReturn(
                URL.valueOf("tri://127.0.0.1:50051/io.github.atengk.cloud.InternalService?side=provider"));
        when(providerInvoker.invoke(any())).thenAnswer(inv -> {
            assertThat(UserContextHolder.getUserId()).isEqualTo("inner-user");
            assertThat(TenantContextHolder.getTenantId()).isEqualTo("inner-tenant");
            assertThat(MDC.get(DubboContextPropagationFilter.ORIGIN_SERVICE)).isEqualTo("order-service");
            return new AppResponse("inner-ok");
        });

        RpcInvocation providerInv = new RpcInvocation();
        providerInv.setAttachment(MessageHeaderConstants.USER_ID, "inner-user");
        providerInv.setAttachment(MessageHeaderConstants.TENANT_ID, "inner-tenant");
        providerInv.setAttachment(DubboContextPropagationFilter.ORIGIN_SERVICE, "order-service");
        filter.invoke(providerInvoker, providerInv);

        assertThat(UserContextHolder.getUserId()).isEqualTo("outer-user");
        assertThat(TenantContextHolder.getTenantId()).isEqualTo("outer-tenant");
        assertThat(MDC.get("traceId")).isEqualTo("outer-trace");
        assertThat(MDC.get(DubboContextPropagationFilter.ORIGIN_SERVICE)).isNull();
    }
}
