package io.github.atengk.cloud.seata.context;

import io.github.atengk.cloud.seata.constant.SeataConstants;
import io.github.atengk.cloud.seata.dubbo.SeataDubboFilter;
import io.github.atengk.cloud.seata.http.SeataClientHttpRequestInterceptor;
import io.github.atengk.cloud.seata.http.SeataWebClientExchangeFilterFunction;
import io.github.atengk.cloud.seata.interceptor.SeataFeignContextInterceptor;
import io.github.atengk.cloud.seata.interceptor.SeataWebHandlerInterceptor;
import io.github.atengk.cloud.seata.properties.SeataProperties;
import feign.RequestTemplate;
import org.apache.dubbo.common.URL;
import org.apache.dubbo.common.constants.CommonConstants;
import org.apache.dubbo.rpc.Invoker;
import org.apache.dubbo.rpc.Result;
import org.apache.dubbo.rpc.RpcContext;
import org.apache.dubbo.rpc.RpcInvocation;
import org.apache.seata.core.context.RootContext;
import org.apache.seata.core.model.BranchType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpRequest;
import org.springframework.http.client.ClientHttpResponse;
import org.springframework.mock.http.client.MockClientHttpRequest;
import org.springframework.mock.http.client.MockClientHttpResponse;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.web.reactive.function.client.ClientRequest;
import org.springframework.web.reactive.function.client.ClientResponse;
import reactor.core.publisher.Mono;

import java.net.URI;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * 全链路多协议透传（HTTP/Feign/RestClient/WebClient/Dubbo）与 XID 安全校验单测
 *
 * @author Ateng
 * @since 2026-12-27
 */
@DisplayName("Seata 多协议上下文透传与安全校验单测")
class SeataContextPropagationSupportTest {

    @BeforeEach
    @AfterEach
    void cleanup() {
        RootContext.unbind();
        RootContext.unbindBranchType();
        MDC.remove(SeataConstants.MDC_KEY_XID);
        RpcContext.removeClientAttachment();
        RpcContext.removeServerAttachment();
        RpcContext.removeContext();
    }

    @Test
    @DisplayName("非法 XID（CRLF 控制字符、字面量 null、超长值）必须被拦截丢弃")
    void shouldRejectMalformedOrOversizedXid() {
        assertThat(SeataContextPropagationSupport.normalizeXid("null", 128)).isNull();
        assertThat(SeataContextPropagationSupport.normalizeXid("   ", 128)).isNull();
        assertThat(SeataContextPropagationSupport.normalizeXid("127.0.0.1:8091:1\r\nInjected: bad", 128)).isNull();
        assertThat(SeataContextPropagationSupport.normalizeXid("x".repeat(129), 128)).isNull();
        assertThat(SeataContextPropagationSupport.normalizeXid("  127.0.0.1:8091:12345  ", 128))
                .isEqualTo("127.0.0.1:8091:12345");
    }

    @Test
    @DisplayName("Servlet 入站拦截器支持 TX-XID 与 TX_BRANCH_TYPE 透传并在出口精确还原")
    void shouldPropagateHyphenXidAndBranchTypeInWebInterceptor() {
        SeataWebHandlerInterceptor interceptor = new SeataWebHandlerInterceptor(new SeataProperties());
        MockHttpServletRequest request = new MockHttpServletRequest();
        request.addHeader(SeataConstants.TX_XID_HYPHEN, "10.0.0.1:8091:555");
        request.addHeader(SeataConstants.TX_BRANCH_TYPE, "TCC");
        MockHttpServletResponse response = new MockHttpServletResponse();

        interceptor.preHandle(request, response, new Object());
        assertThat(RootContext.getXID()).isEqualTo("10.0.0.1:8091:555");
        assertThat(SeataContextPropagationSupport.getExplicitBranchType()).isEqualTo(BranchType.TCC);
        assertThat(MDC.get(SeataConstants.MDC_KEY_XID)).isEqualTo("10.0.0.1:8091:555");

        interceptor.afterCompletion(request, response, new Object(), null);
        assertThat(RootContext.getXID()).isNull();
        assertThat(SeataContextPropagationSupport.getExplicitBranchType()).isNull();
        assertThat(MDC.get(SeataConstants.MDC_KEY_XID)).isNull();
    }

    @Test
    @DisplayName("RestTemplate/RestClient 拦截器与 Feign 拦截器透明注入 TX_XID 与 TX_BRANCH_TYPE 且大小写无关去重")
    void shouldInjectHeadersInClientHttpAndFeignInterceptors() throws Exception {
        RootContext.bind("10.0.0.1:8091:888");
        RootContext.bindBranchType(BranchType.XA);

        SeataClientHttpRequestInterceptor httpInterceptor = new SeataClientHttpRequestInterceptor(new SeataProperties());
        HttpRequest req = new MockClientHttpRequest(HttpMethod.POST, URI.create("http://order-svc/api/orders"));
        AtomicReference<HttpHeaders> captured = new AtomicReference<>();

        ClientHttpResponse resp = httpInterceptor.intercept(req, new byte[0], (request, body) -> {
            captured.set(request.getHeaders());
            return new MockClientHttpResponse(new byte[0], 200);
        });
        assertThat(resp.getStatusCode().value()).isEqualTo(200);
        assertThat(captured.get().getFirst(SeataConstants.TX_XID_HEADER)).isEqualTo("10.0.0.1:8091:888");
        assertThat(captured.get().getFirst(SeataConstants.TX_BRANCH_TYPE)).isEqualTo("XA");

        SeataFeignContextInterceptor feignInterceptor = new SeataFeignContextInterceptor(new SeataProperties());
        RequestTemplate template = new RequestTemplate();
        template.header("tx_xid", "already-present");
        feignInterceptor.apply(template);
        assertThat(template.headers().get("tx_xid")).containsExactly("already-present");
        assertThat(template.headers().get(SeataConstants.TX_BRANCH_TYPE)).containsExactly("XA");
    }

    @Test
    @DisplayName("WebClient 响应式出站过滤器捕获活跃 XID 与 BranchType 注入 ClientRequest")
    void shouldInjectHeadersInWebClientFilter() {
        RootContext.bind("10.0.0.1:8091:999");
        RootContext.bindBranchType(BranchType.TCC);

        SeataWebClientExchangeFilterFunction filter = new SeataWebClientExchangeFilterFunction(new SeataProperties());
        ClientRequest origin = ClientRequest.create(HttpMethod.GET, URI.create("http://inventory/api/stock")).build();
        AtomicReference<ClientRequest> captured = new AtomicReference<>();

        ClientResponse response = filter.filter(origin, mutated -> {
            captured.set(mutated);
            return Mono.just(mock(ClientResponse.class));
        }).block();

        assertThat(response).isNotNull();
        assertThat(captured.get().headers().getFirst(SeataConstants.TX_XID_HEADER)).isEqualTo("10.0.0.1:8091:999");
        assertThat(captured.get().headers().getFirst(SeataConstants.TX_BRANCH_TYPE)).isEqualTo("TCC");
    }

    @Test
    @DisplayName("Dubbo 过滤器消费端在调用期间透传 TX_XID 与 TX_BRANCH_TYPE 并在出口 finally 确定性清理 ClientAttachment")
    @SuppressWarnings("unchecked")
    void shouldCleanDubboConsumerAttachmentOnResponse() {
        RootContext.bind("10.0.0.1:8091:777");
        RootContext.bindBranchType(BranchType.TCC);

        SeataDubboFilter filter = new SeataDubboFilter();
        Invoker<Object> invoker = mock(Invoker.class);
        URL consumerUrl = URL.valueOf("tri://127.0.0.1:20880/Demo?" + CommonConstants.SIDE_KEY + "=" + CommonConstants.CONSUMER_SIDE);
        when(invoker.getUrl()).thenReturn(consumerUrl);

        RpcInvocation invocation = new RpcInvocation();
        Result mockResult = mock(Result.class);
        AtomicReference<String> clientXidDuringInvoke = new AtomicReference<>();
        AtomicReference<String> clientBranchTypeDuringInvoke = new AtomicReference<>();
        when(invoker.invoke(invocation)).thenAnswer(inv -> {
            clientXidDuringInvoke.set(RpcContext.getClientAttachment().getAttachment(SeataConstants.TX_XID));
            clientBranchTypeDuringInvoke.set(RpcContext.getClientAttachment().getAttachment(SeataConstants.TX_BRANCH_TYPE));
            return mockResult;
        });

        filter.invoke(invoker, invocation);
        assertThat(invocation.getAttachment(SeataConstants.TX_XID)).isEqualTo("10.0.0.1:8091:777");
        assertThat(invocation.getAttachment(SeataConstants.TX_BRANCH_TYPE)).isEqualTo("TCC");
        assertThat(clientXidDuringInvoke.get()).isEqualTo("10.0.0.1:8091:777");
        assertThat(clientBranchTypeDuringInvoke.get()).isEqualTo("TCC");
        assertThat(RpcContext.getClientAttachment().getAttachment(SeataConstants.TX_XID)).isNull();
        assertThat(RpcContext.getClientAttachment().getAttachment(SeataConstants.TX_BRANCH_TYPE)).isNull();

        filter.onResponse(mockResult, invoker, invocation);
        assertThat(RpcContext.getClientAttachment().getAttachment(SeataConstants.TX_XID)).isNull();
        assertThat(RpcContext.getClientAttachment().getAttachment(SeataConstants.TX_BRANCH_TYPE)).isNull();
    }
}
