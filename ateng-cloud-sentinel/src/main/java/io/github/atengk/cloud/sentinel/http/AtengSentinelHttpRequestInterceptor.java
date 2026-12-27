package io.github.atengk.cloud.sentinel.http;

import com.alibaba.csp.sentinel.Entry;
import com.alibaba.csp.sentinel.EntryType;
import com.alibaba.csp.sentinel.ResourceTypeConstants;
import com.alibaba.csp.sentinel.SphU;
import com.alibaba.csp.sentinel.Tracer;
import com.alibaba.csp.sentinel.adapter.web.common.UrlCleaner;
import com.alibaba.csp.sentinel.slots.block.BlockException;
import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.cloud.sentinel.cleaner.AtengUrlCleaner;
import io.github.atengk.cloud.sentinel.code.SentinelResultCode;
import io.github.atengk.cloud.sentinel.endpoint.SentinelBlockCounter;
import io.github.atengk.cloud.sentinel.fallback.SentinelBlockTracked;
import io.github.atengk.cloud.sentinel.policy.SentinelTracePolicy;
import io.github.atengk.cloud.sentinel.properties.AtengSentinelProperties;
import io.github.atengk.cloud.sentinel.util.SentinelServletUtil;
import org.springframework.http.HttpRequest;
import org.springframework.http.client.ClientHttpRequestExecution;
import org.springframework.http.client.ClientHttpRequestInterceptor;
import org.springframework.http.client.ClientHttpResponse;
import org.springframework.util.StringUtils;

import java.io.IOException;
import java.net.URI;
import java.util.Locale;

/**
 * Spring {@code RestClient} / {@code RestTemplate} 受管 Sentinel 出站流量防卫拦截器
 *
 * <p>弥补 Spring Cloud Alibaba 原生 {@code @SentinelRestTemplate} 不支持 Spring 6.1 {@code RestClient}、
 * 缺省未接入 {@link UrlCleaner} 导致 RESTful 资源爆炸，以及被阻断时返回空 200 响应体等缺陷：
 * <ul>
 *     <li><b>资源名防爆与凭据剥离</b>：剥离 URI 中可能存在的 {@code userInfo}，通过 {@link UrlCleaner} 归一化动态路径段
 *     （命中排除白名单返回空串时直接放行不建资源），并按配置拼接 HTTP 动词前缀（如 {@code GET:http://order-svc/orders/{id}}）；</li>
 *     <li><b>统一异常豁免与状态码追踪</b>：依托 {@link SentinelTracePolicy} 自动豁免 4xx（不含 408/429），
 *     对下游 408/429/5xx 响应（即便未抛异常）与 IO/超时异常精准调用 {@link Tracer#traceEntry(Throwable, Entry)}；</li>
 *     <li><b>强类型阻断契约</b>：触发限流或熔断时联动 {@link SentinelBlockCounter}，并抛出实现 {@link SentinelBlockTracked}
 *     的受管 {@link BusinessException}（携带 {@link SentinelResultCode} 与原始 {@link BlockException} 因果链）。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class AtengSentinelHttpRequestInterceptor implements ClientHttpRequestInterceptor {

    private final AtengSentinelProperties properties;
    private final UrlCleaner urlCleaner;
    private final SentinelTracePolicy tracePolicy;
    private final SentinelBlockCounter blockCounter;

    public AtengSentinelHttpRequestInterceptor(
            AtengSentinelProperties properties,
            UrlCleaner urlCleaner,
            SentinelTracePolicy tracePolicy,
            SentinelBlockCounter blockCounter) {
        this.properties = properties != null ? properties : new AtengSentinelProperties();
        this.urlCleaner = urlCleaner != null ? urlCleaner : new AtengUrlCleaner(this.properties);
        this.tracePolicy = tracePolicy != null ? tracePolicy : new SentinelTracePolicy(this.properties);
        this.blockCounter = blockCounter;
    }

    @Override
    public ClientHttpResponse intercept(
            HttpRequest request,
            byte[] body,
            ClientHttpRequestExecution execution) throws IOException {
        if (!properties.getHttpClient().isEnabled()) {
            return execution.execute(request, body);
        }

        String resourceName = resolveResourceName(request);
        if (!StringUtils.hasText(resourceName)) {
            return execution.execute(request, body);
        }

        Entry entry = null;
        try {
            entry = SphU.entry(resourceName, ResourceTypeConstants.COMMON_WEB, EntryType.OUT);
            ClientHttpResponse response = execution.execute(request, body);
            if (response != null) {
                int statusCode = response.getStatusCode().value();
                if (tracePolicy.shouldTraceHttpStatus(statusCode)) {
                    Tracer.traceEntry(new HttpClientStatusException(statusCode, resourceName), entry);
                }
            }
            return response;
        } catch (BlockException blockEx) {
            boolean counted = recordBlock(blockEx, resourceName);
            SentinelResultCode resultCode = SentinelServletUtil.determineResultCode(blockEx);
            String ruleType = SentinelServletUtil.determineRuleType(resultCode);
            throw new TrackedHttpClientBlockException(
                    resultCode,
                    "HTTP 客户端调用 [" + resourceName + "] 触发 Sentinel 阻断 (" + ruleType + ")",
                    blockEx,
                    counted);
        } catch (Throwable ex) {
            if (tracePolicy.shouldTrace(ex)) {
                Tracer.traceEntry(ex, entry);
            }
            if (ex instanceof IOException ioException) {
                throw ioException;
            }
            if (ex instanceof RuntimeException runtimeException) {
                throw runtimeException;
            }
            if (ex instanceof Error error) {
                throw error;
            }
            throw new IOException("Unexpected error during Sentinel HTTP client execution", ex);
        } finally {
            if (entry != null) {
                entry.exit();
            }
        }
    }

    /**
     * 解析并归一化 HTTP 出站资源名称（剥离 URL userInfo、通过 {@link UrlCleaner} 归一化动态路径、可选附加 HTTP 动词前缀）
     *
     * @param request 出站 HTTP 请求
     * @return 归一化后的 Sentinel 资源名；命中排除白名单时返回空字符串
     */
    public String resolveResourceName(HttpRequest request) {
        if (request == null || request.getURI() == null) {
            return "";
        }
        URI uri = request.getURI();
        String rawPath = StringUtils.hasText(uri.getRawPath()) ? uri.getRawPath() : "/";
        String cleanedPath = urlCleaner != null ? urlCleaner.clean(rawPath) : rawPath;
        if (!StringUtils.hasText(cleanedPath)) {
            return "";
        }

        AtengSentinelProperties.HttpClientProperties clientProps = properties.getHttpClient();
        StringBuilder target = new StringBuilder(64);
        if (clientProps.isHttpMethodSpecify() && request.getMethod() != null) {
            target.append(request.getMethod().name().toUpperCase(Locale.ROOT)).append(':');
        }
        if (StringUtils.hasText(uri.getScheme())) {
            target.append(uri.getScheme()).append("://");
        }
        if (StringUtils.hasText(uri.getHost())) {
            target.append(uri.getHost());
            if (uri.getPort() > 0) {
                target.append(':').append(uri.getPort());
            }
        }
        if (!cleanedPath.startsWith("/")) {
            target.append('/');
        }
        target.append(cleanedPath);
        if (clientProps.isIncludeQueryString() && StringUtils.hasText(uri.getRawQuery())) {
            target.append('?').append(uri.getRawQuery());
        }
        return target.toString();
    }

    private boolean recordBlock(BlockException blockEx, String resourceName) {
        if (blockCounter == null) {
            return false;
        }
        blockCounter.recordBlock(
                blockEx,
                resourceName,
                "http-client",
                SentinelServletUtil.resolveTraceId(),
                null);
        return true;
    }

    /**
     * 当下游返回 408/429/5xx 但客户端未抛异常时用于向 Sentinel {@link Tracer} 汇报故障的内部标记异常
     */
    static final class HttpClientStatusException extends RuntimeException {
        HttpClientStatusException(int statusCode, String resource) {
            super("Outbound HTTP call [" + resource + "] returned fault status " + statusCode);
        }
    }

    private static final class TrackedHttpClientBlockException extends BusinessException implements SentinelBlockTracked {

        private final boolean sourceCounted;

        private TrackedHttpClientBlockException(
                SentinelResultCode resultCode,
                String message,
                Throwable cause,
                boolean sourceCounted) {
            super(resultCode, message, cause);
            this.sourceCounted = sourceCounted;
        }

        @Override
        public boolean isSourceCounted() {
            return sourceCounted;
        }
    }
}
