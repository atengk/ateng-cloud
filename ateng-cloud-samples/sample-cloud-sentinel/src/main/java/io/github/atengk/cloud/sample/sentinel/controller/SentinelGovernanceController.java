package io.github.atengk.cloud.sample.sentinel.controller;

import com.alibaba.csp.sentinel.annotation.SentinelResource;
import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.boot.core.model.Result;
import io.github.atengk.cloud.sample.sentinel.client.PaymentFallbackFactory;
import io.github.atengk.cloud.sample.sentinel.client.RemotePaymentClient;
import io.github.atengk.cloud.sample.sentinel.model.governance.GovernanceSummaryVO;
import io.github.atengk.cloud.sample.sentinel.model.payment.PaymentResultVO;
import io.github.atengk.cloud.sentinel.event.SentinelCircuitBreakerObserver;
import io.github.atengk.cloud.sentinel.fallback.SeataTransactionGuard;
import io.github.atengk.cloud.sentinel.http.AtengSentinelHttpRequestInterceptor;
import io.github.atengk.cloud.sentinel.metrics.SentinelMetricsManager;
import io.github.atengk.cloud.sentinel.parser.OriginCardinalityStats;
import io.github.atengk.cloud.sentinel.template.AtengSentinelTemplate;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.client.AbstractClientHttpRequest;
import org.springframework.http.client.ClientHttpRequestFactory;
import org.springframework.http.client.ClientHttpResponse;
import org.springframework.util.StringUtils;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.client.RestClient;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.concurrent.CompletableFuture;

/**
 * Sentinel 编程式门面、对称异常豁免、HTTP 客户端保护与遥测观测演练控制器
 *
 * @author Ateng
 * @since 2026-12-27
 */
@RestController
@RequestMapping("/sample/cloud/sentinel/governance")
public class SentinelGovernanceController {

    private final AtengSentinelTemplate sentinelTemplate;
    private final ObjectProvider<OriginCardinalityStats> originStatsProvider;
    private final ObjectProvider<SentinelCircuitBreakerObserver> circuitBreakerObserverProvider;
    private final ObjectProvider<SentinelMetricsManager> metricsManagerProvider;
    private final ObjectProvider<AtengSentinelHttpRequestInterceptor> httpInterceptorProvider;
    private final ObjectProvider<PaymentFallbackFactory> paymentFallbackFactoryProvider;

    public SentinelGovernanceController(
            AtengSentinelTemplate sentinelTemplate,
            ObjectProvider<OriginCardinalityStats> originStatsProvider,
            ObjectProvider<SentinelCircuitBreakerObserver> circuitBreakerObserverProvider,
            ObjectProvider<SentinelMetricsManager> metricsManagerProvider,
            ObjectProvider<AtengSentinelHttpRequestInterceptor> httpInterceptorProvider,
            ObjectProvider<PaymentFallbackFactory> paymentFallbackFactoryProvider) {
        this.sentinelTemplate = sentinelTemplate;
        this.originStatsProvider = originStatsProvider;
        this.circuitBreakerObserverProvider = circuitBreakerObserverProvider;
        this.metricsManagerProvider = metricsManagerProvider;
        this.httpInterceptorProvider = httpInterceptorProvider;
        this.paymentFallbackFactoryProvider = paymentFallbackFactoryProvider;
    }

    /**
     * 编程式同步保护示例（支持普通 BusinessException 豁免与流控受管转译）
     */
    @GetMapping("/programmatic/sync")
    public Result<String> programmaticSync(
            @RequestParam(defaultValue = "false") boolean bizError,
            @RequestParam(defaultValue = "false") boolean sysError) {
        String data = sentinelTemplate.execute("sample-programmatic-sync", () -> {
            if (bizError) {
                throw new BusinessException(10001, "库存不足，业务校验失败");
            }
            if (sysError) {
                throw new IllegalStateException("模拟下游基础设施故障");
            }
            return "programmatic-sync-ok";
        });
        return Result.success(data);
    }

    /**
     * 编程式 CompletableFuture 异步保护示例（基于 SphU.asyncEntry）
     */
    @GetMapping("/programmatic/async")
    public Result<String> programmaticAsync(@RequestParam(defaultValue = "false") boolean failAsync) {
        CompletableFuture<String> future = sentinelTemplate.executeAsync("sample-programmatic-async", () -> {
            if (failAsync) {
                return CompletableFuture.failedFuture(new IllegalStateException("模拟异步任务执行异常"));
            }
            return CompletableFuture.completedFuture("programmatic-async-ok");
        });
        return Result.success(future.join());
    }

    /**
     * {@code @SentinelResource} 对称豁免普通 BusinessException 示例（跳过追踪与 fallback 原样透传）
     */
    @GetMapping("/aspect/business-error")
    @SentinelResource(value = "sample-aspect-biz-exempt", fallback = "aspectFallback")
    public Result<String> aspectBusinessError(
            @RequestParam(defaultValue = "false") boolean bizError,
            @RequestParam(defaultValue = "false") boolean sysError) {
        if (bizError) {
            throw new BusinessException(10002, "优惠券已过期");
        }
        if (sysError) {
            throw new IllegalStateException("核心服务内部异常");
        }
        return Result.success("aspect-ok");
    }

    public Result<String> aspectFallback(boolean bizError, boolean sysError, Throwable ex) {
        return Result.success("aspect-fallback:" + ex.getClass().getSimpleName());
    }

    /**
     * 演示 RestClient / RestTemplate 出站资源归一化结果查询
     */
    @GetMapping("/http-client/preview/{id}")
    public Result<String> previewHttpClientResource(@PathVariable String id) {
        AtengSentinelHttpRequestInterceptor interceptor = httpInterceptorProvider.getIfAvailable();
        if (interceptor == null) {
            return Result.success("interceptor-disabled");
        }
        java.net.URI targetUri = java.net.URI.create("http://order-service/api/orders/" + id + "?secret=mask");
        org.springframework.http.HttpRequest previewRequest = new org.springframework.http.HttpRequest() {
            @Override
            public org.springframework.http.HttpMethod getMethod() {
                return org.springframework.http.HttpMethod.GET;
            }

            @Override
            public java.net.URI getURI() {
                return targetUri;
            }

            @Override
            public org.springframework.http.HttpHeaders getHeaders() {
                return org.springframework.http.HttpHeaders.EMPTY;
            }
        };
        return Result.success(interceptor.resolveResourceName(previewRequest));
    }

    /**
     * 演示真实 Spring {@link RestClient} 挂载 {@link AtengSentinelHttpRequestInterceptor} 执行受保护出站调用
     */
    @GetMapping("/http-client/call/{id}")
    public Result<String> callOrderViaRestClient(
            @PathVariable String id,
            @RequestParam(defaultValue = "200") int simulateStatus) {
        AtengSentinelHttpRequestInterceptor interceptor = httpInterceptorProvider.getIfAvailable();
        ClientHttpRequestFactory loopbackFactory = (uri, httpMethod) -> new InMemoryClientHttpRequest(uri, httpMethod, simulateStatus);
        RestClient.Builder builder = RestClient.builder().requestFactory(loopbackFactory);
        if (interceptor != null) {
            builder.requestInterceptor(interceptor);
        }
        String body = builder.build()
                .get()
                .uri("http://order-service/api/orders/{id}?token=secret", id)
                .retrieve()
                .body(String.class);
        return Result.success(body);
    }

    /**
     * 演示活跃 Seata 分布式全局事务内的柔性降级自动防卫（{@link SeataTransactionGuard}）
     */
    @GetMapping("/seata-guard/demo")
    public Result<PaymentResultVO> seataGuardDemo(@RequestParam(required = false) String activeXid) {
        PaymentFallbackFactory fallbackFactory = paymentFallbackFactoryProvider.getIfAvailable();
        if (fallbackFactory == null) {
            return Result.success(PaymentResultVO.fallback("DEMO", "no-factory"));
        }
        boolean simulateXid = StringUtils.hasText(activeXid);
        if (simulateXid) {
            SeataTransactionGuard.setXidSupplierOverride(() -> activeXid.trim());
        }
        try {
            RemotePaymentClient degradedProxy = fallbackFactory.create(new IllegalStateException("downstream timeout"));
            return degradedProxy.queryPaymentStatus("PAY-SEATA-001", true);
        } finally {
            if (simulateXid) {
                SeataTransactionGuard.setXidSupplierOverride(null);
            }
        }
    }

    /**
     * 查询当前内存遥测计数、熔断器活跃态与来源基数水位摘要
     */
    @GetMapping("/telemetry")
    public Result<GovernanceSummaryVO> telemetrySummary() {
        OriginCardinalityStats originStats = originStatsProvider.getIfAvailable();
        SentinelCircuitBreakerObserver cb = circuitBreakerObserverProvider.getIfAvailable();
        SentinelMetricsManager metrics = metricsManagerProvider.getIfAvailable();
        return Result.success(new GovernanceSummaryVO(
                originStats != null ? originStats.getTrackedOriginCount() : 0,
                originStats != null ? originStats.getOverflowCount() : 0L,
                cb != null ? cb.getOpenCount() : 0,
                cb != null ? cb.getHalfOpenCount() : 0,
                metrics != null && metrics.isMicrometerBound(),
                metrics != null ? metrics.snapshotCounters() : Collections.emptyMap()
        ));
    }

    private static final class InMemoryClientHttpRequest extends AbstractClientHttpRequest {

        private final URI uri;
        private final HttpMethod method;
        private final int status;
        private final ByteArrayOutputStream body = new ByteArrayOutputStream();

        private InMemoryClientHttpRequest(URI uri, HttpMethod method, int status) {
            this.uri = uri;
            this.method = method;
            this.status = status;
        }

        @Override
        public HttpMethod getMethod() {
            return method;
        }

        @Override
        public URI getURI() {
            return uri;
        }

        @Override
        protected OutputStream getBodyInternal(HttpHeaders headers) {
            return body;
        }

        @Override
        protected ClientHttpResponse executeInternal(HttpHeaders headers) {
            HttpStatusCode statusCode = HttpStatusCode.valueOf(status >= 100 && status <= 599 ? status : HttpStatus.OK.value());
            byte[] payload = ("order-remote-ok:" + uri.getPath()).getBytes(StandardCharsets.UTF_8);
            return new ClientHttpResponse() {
                @Override
                public HttpStatusCode getStatusCode() {
                    return statusCode;
                }

                @Override
                public String getStatusText() {
                    return statusCode.toString();
                }

                @Override
                public void close() {
                    // 无外部网络句柄
                }

                @Override
                public InputStream getBody() {
                    return new ByteArrayInputStream(payload);
                }

                @Override
                public HttpHeaders getHeaders() {
                    HttpHeaders respHeaders = new HttpHeaders();
                    respHeaders.set(HttpHeaders.CONTENT_TYPE, "text/plain;charset=UTF-8");
                    return respHeaders;
                }
            };
        }
    }
}
