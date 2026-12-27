package io.github.atengk.cloud.sentinel.policy;

import com.alibaba.csp.sentinel.slots.block.flow.FlowException;
import feign.FeignException;
import feign.Request;
import feign.RequestTemplate;
import feign.codec.DecodeException;
import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.cloud.sentinel.code.SentinelResultCode;
import io.github.atengk.cloud.sentinel.properties.AtengSentinelProperties;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.HttpServerErrorException;

import java.io.EOFException;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletionException;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link SentinelTracePolicy} 跨入口对称异常豁免策略单元测试
 *
 * @author Ateng
 * @since 2026-12-27
 */
class SentinelTracePolicyTest {

    @Test
    @DisplayName("默认应豁免 BlockException、SentinelResultCode、普通 BusinessException（含 DecodeException/异步包装）")
    void shouldExemptBlockAndBusinessExceptionsByDefault() {
        SentinelTracePolicy policy = new SentinelTracePolicy(new AtengSentinelProperties());

        assertThat(policy.shouldTrace(null)).isFalse();
        assertThat(policy.shouldTrace(new FlowException("flow"))).isFalse();
        assertThat(policy.shouldTrace(new BusinessException(SentinelResultCode.FLOW_LIMIT))).isFalse();

        BusinessException normalBiz = new BusinessException(10001, "库存不足");
        assertThat(policy.shouldTrace(normalBiz)).isFalse();
        assertThat(policy.isExemptBusinessException(normalBiz)).isTrue();

        Request dummyReq = Request.create(Request.HttpMethod.GET, "http://svc/api", Collections.emptyMap(), null, StandardCharsets.UTF_8, new RequestTemplate());
        DecodeException wrappedBiz = new DecodeException(200, "decode", dummyReq, normalBiz);
        assertThat(policy.shouldTrace(wrappedBiz)).isFalse();
        assertThat(policy.shouldTrace(new CompletionException(normalBiz))).isFalse();

        // 真实系统故障必须追踪
        assertThat(policy.shouldTrace(new IllegalStateException("db down"))).isTrue();
    }

    @Test
    @DisplayName("OpenFeign 与 RestClient 4xx 豁免但严格保留 408/429/5xx 与网络超时计入熔断统计")
    void shouldExemptClient4xxExcept408And429() {
        SentinelTracePolicy policy = new SentinelTracePolicy(new AtengSentinelProperties());
        Request dummyReq = Request.create(Request.HttpMethod.GET, "http://svc/api", Collections.emptyMap(), null, StandardCharsets.UTF_8, new RequestTemplate());

        // 400 / 404 客户端错误默认豁免
        assertThat(policy.shouldTrace(new FeignException.NotFound("404", dummyReq, null, null))).isFalse();
        assertThat(policy.shouldTrace(new FeignException.BadRequest("400", dummyReq, null, null))).isFalse();
        assertThat(policy.shouldTrace(HttpClientErrorException.create(HttpStatus.NOT_FOUND, "Not Found", null, null, null))).isFalse();

        // 408 超时、429 限流、500 服务异常必须追踪（含 AtengFeignErrorDecoder 包裹在 BusinessException 内的下游 5xx/429 故障）
        FeignException.InternalServerError feign500 = new FeignException.InternalServerError("500", dummyReq, null, null);
        FeignException.NotFound feign404 = new FeignException.NotFound("404", dummyReq, null, null);
        assertThat(policy.shouldTrace(new FeignException.TooManyRequests("429", dummyReq, null, null))).isTrue();
        assertThat(policy.shouldTrace(feign500)).isTrue();
        assertThat(policy.shouldTrace(new BusinessException(500, "下游 500 崩溃", feign500))).isTrue();
        assertThat(policy.isExemptBusinessException(new BusinessException(500, "下游 500 崩溃", feign500))).isFalse();
        assertThat(policy.shouldTrace(new BusinessException(404, "下游 404 不存在", feign404))).isFalse();
        assertThat(policy.shouldTrace(HttpClientErrorException.create(HttpStatus.REQUEST_TIMEOUT, "Timeout", null, null, null))).isTrue();
        assertThat(policy.shouldTrace(HttpClientErrorException.create(HttpStatus.TOO_MANY_REQUESTS, "429", null, null, null))).isTrue();
        assertThat(policy.shouldTrace(HttpServerErrorException.create(HttpStatus.BAD_GATEWAY, "502", null, null, null))).isTrue();

        assertThat(policy.shouldTraceHttpStatus(404)).isFalse();
        assertThat(policy.shouldTraceHttpStatus(408)).isTrue();
        assertThat(policy.shouldTraceHttpStatus(429)).isTrue();
        assertThat(policy.shouldTraceHttpStatus(503)).isTrue();
    }

    @Test
    @DisplayName("默认应豁免客户端主动断连异常（Broken pipe / EOFException），开启 traceClientAbort 后恢复追踪")
    void shouldExemptClientAbortExceptionsUnlessEnabled() {
        AtengSentinelProperties props = new AtengSentinelProperties();
        SentinelTracePolicy policy = new SentinelTracePolicy(props);

        assertThat(policy.shouldTrace(new EOFException("client closed"))).isFalse();
        assertThat(policy.shouldTrace(new IOException("Broken pipe"))).isFalse();
        assertThat(policy.shouldTrace(new IOException("Connection reset by peer"))).isFalse();
        assertThat(policy.shouldTrace(new IOException("Read timed out"))).isTrue();

        props.getTrace().setTraceClientAbort(true);
        assertThat(policy.shouldTrace(new IOException("Broken pipe"))).isTrue();
    }

    @Test
    @DisplayName("支持 traceBusinessException、traceClientError 与 ignoreExceptions 开关定制")
    void shouldHonorCustomTraceSwitches() {
        AtengSentinelProperties props = new AtengSentinelProperties();
        props.getTrace().setTraceBusinessException(true);
        props.getTrace().setTraceClientError(true);
        props.getTrace().setIgnoreExceptions(List.of(IllegalArgumentException.class));
        SentinelTracePolicy policy = new SentinelTracePolicy(props);

        assertThat(policy.shouldTrace(new BusinessException(10001, "biz"))).isTrue();
        // SentinelResultCode 始终强制豁免
        assertThat(policy.shouldTrace(new BusinessException(SentinelResultCode.DEGRADE))).isFalse();
        assertThat(policy.shouldTraceHttpStatus(404)).isTrue();
        assertThat(policy.shouldTrace(new IllegalArgumentException("ignored"))).isFalse();
    }
}
