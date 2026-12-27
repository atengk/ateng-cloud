package io.github.atengk.cloud.sentinel.http;

import com.alibaba.csp.sentinel.slots.block.RuleConstant;
import com.alibaba.csp.sentinel.slots.block.degrade.DegradeRule;
import com.alibaba.csp.sentinel.slots.block.degrade.DegradeRuleManager;
import com.alibaba.csp.sentinel.slots.block.flow.FlowRule;
import com.alibaba.csp.sentinel.slots.block.flow.FlowRuleManager;
import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.cloud.sentinel.cleaner.AtengUrlCleaner;
import io.github.atengk.cloud.sentinel.code.SentinelResultCode;
import io.github.atengk.cloud.sentinel.endpoint.SentinelBlockCounter;
import io.github.atengk.cloud.sentinel.policy.SentinelTracePolicy;
import io.github.atengk.cloud.sentinel.properties.AtengSentinelProperties;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.mock.http.client.MockClientHttpRequest;
import org.springframework.mock.http.client.MockClientHttpResponse;
import org.springframework.test.web.client.MockRestServiceServer;
import org.springframework.web.client.RestClient;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.requestTo;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withStatus;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withSuccess;

/**
 * {@link AtengSentinelHttpRequestInterceptor}（RestClient / RestTemplate）单元测试
 *
 * @author Ateng
 * @since 2026-12-27
 */
class AtengSentinelHttpRequestInterceptorTest {

    @AfterEach
    void tearDown() {
        FlowRuleManager.loadRules(Collections.emptyList());
        DegradeRuleManager.loadRules(Collections.emptyList());
    }

    @Test
    @DisplayName("应剥离 URL userInfo 与查询串并通过 UrlCleaner 归一化动态 ID，白名单路径直接放行")
    void shouldNormalizeResourceNameAndStripCredentials() {
        AtengSentinelProperties props = new AtengSentinelProperties();
        AtengSentinelHttpRequestInterceptor interceptor = new AtengSentinelHttpRequestInterceptor(
                props, new AtengUrlCleaner(props), new SentinelTracePolicy(props), new SentinelBlockCounter());

        MockClientHttpRequest req = new MockClientHttpRequest(
                HttpMethod.GET, URI.create("http://admin:secret@order-service:8080/api/orders/123456?token=abc"));
        assertThat(interceptor.resolveResourceName(req))
                .isEqualTo("GET:http://order-service:8080/api/orders/{id}");

        MockClientHttpRequest excluded = new MockClientHttpRequest(
                HttpMethod.GET, URI.create("http://order-service:8080/actuator/health"));
        assertThat(interceptor.resolveResourceName(excluded)).isEmpty();
    }

    @Test
    @DisplayName("适配 Spring 6.1 RestClient：限流抛出 4201 受管异常，非抛错 500 触发熔断而 404 豁免不熔断")
    void shouldProtectRestClientWithFlowAndDegradeRules() throws Exception {
        AtengSentinelProperties props = new AtengSentinelProperties();
        SentinelBlockCounter counter = new SentinelBlockCounter();
        AtengSentinelHttpRequestInterceptor interceptor = new AtengSentinelHttpRequestInterceptor(
                props, new AtengUrlCleaner(props), new SentinelTracePolicy(props), counter);

        RestClient.Builder builder = RestClient.builder().requestInterceptor(interceptor);
        MockRestServiceServer server = MockRestServiceServer.bindTo(builder).build();
        RestClient restClient = builder.build();

        // 1. 流控命中：不同数字 ID 归一化为同一资源 GET:http://order-svc/orders/{id}
        FlowRuleManager.loadRules(List.of(
                new FlowRule("GET:http://order-svc/orders/{id}")
                        .setGrade(RuleConstant.FLOW_GRADE_QPS)
                        .setCount(1)));
        server.expect(requestTo("http://order-svc/orders/1001"))
                .andRespond(withSuccess("{\"ok\":true}", MediaType.APPLICATION_JSON));

        String first = restClient.get().uri("http://order-svc/orders/1001").retrieve().body(String.class);
        assertThat(first).contains("ok");

        assertThatThrownBy(() -> restClient.get().uri("http://order-svc/orders/2002").retrieve().body(String.class))
                .isInstanceOf(BusinessException.class)
                .satisfies(ex -> assertThat(((BusinessException) ex).getResultCode()).isEqualTo(SentinelResultCode.FLOW_LIMIT));
        assertThat(counter.getFlowCount()).isEqualTo(1L);
        server.verify();

        // 2. 熔断测试：404 豁免不触发熔断，500 立即触发熔断
        FlowRuleManager.loadRules(Collections.emptyList());
        String degradeResource = "GET:http://pay-svc/pay/{id}";
        DegradeRuleManager.loadRules(List.of(new DegradeRule(degradeResource)
                .setGrade(RuleConstant.DEGRADE_GRADE_EXCEPTION_COUNT)
                .setCount(0)
                .setMinRequestAmount(1)
                .setStatIntervalMs(60_000)
                .setTimeWindow(10)));

        MockClientHttpRequest req404 = new MockClientHttpRequest(HttpMethod.GET, URI.create("http://pay-svc/pay/10"));
        interceptor.intercept(req404, new byte[0],
                (r, b) -> new MockClientHttpResponse("not found".getBytes(StandardCharsets.UTF_8), HttpStatus.NOT_FOUND));
        interceptor.intercept(req404, new byte[0],
                (r, b) -> new MockClientHttpResponse("not found".getBytes(StandardCharsets.UTF_8), HttpStatus.NOT_FOUND));

        // 仍未熔断，单次 500（超过阈值 0）后立即打开熔断器
        MockClientHttpRequest req500 = new MockClientHttpRequest(HttpMethod.GET, URI.create("http://pay-svc/pay/11"));
        interceptor.intercept(req500, new byte[0],
                (r, b) -> new MockClientHttpResponse("error".getBytes(StandardCharsets.UTF_8), HttpStatus.INTERNAL_SERVER_ERROR));

        assertThatThrownBy(() -> interceptor.intercept(req500, new byte[0],
                (r, b) -> new MockClientHttpResponse("ok".getBytes(StandardCharsets.UTF_8), HttpStatus.OK)))
                .isInstanceOf(BusinessException.class)
                .satisfies(ex -> assertThat(((BusinessException) ex).getResultCode()).isEqualTo(SentinelResultCode.DEGRADE));
    }
}
