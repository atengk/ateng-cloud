package io.github.atengk.cloud.feign.metrics;

import feign.Capability;
import feign.Client;
import feign.Feign;
import feign.Logger;
import feign.Request;
import feign.RequestTemplate;
import feign.Response;
import io.github.atengk.cloud.feign.logger.AtengFeignLogger;
import io.github.atengk.cloud.feign.properties.AtengFeignProperties;
import io.github.atengk.cloud.feign.support.FeignTargetSupport;
import org.slf4j.LoggerFactory;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;

import java.io.IOException;
import java.lang.reflect.Method;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Feign 独立慢调用探测与治理度量扩展能力
 * <p>
 * 1. 通过 {@link #enrich(Client)} 在传输层精确计量单次 HTTP RPC 耗时，彻底脱离 {@code logger-level} 限制：
 * 即便配置 {@code logger-level=NONE} 或请求最终触发读超时 {@link IOException}，依然稳定输出结构化慢调用 {@code WARN} 并累加 Micrometer 计数；
 * 2. 通过 {@link #enrich(Logger)} 自动向 {@link AtengFeignLogger} 传递外部慢调用托管标记，
 * 零 ThreadLocal、无状态确保生产每次慢调用严格只打印 1 条告警且只计 1 次指标。
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class AtengFeignMetricsCapability implements Capability {

    private final AtengFeignProperties properties;
    @Nullable
    private final FeignMetricsManager metricsManager;

    public AtengFeignMetricsCapability(AtengFeignProperties properties,
                                       @Nullable FeignMetricsManager metricsManager) {
        this.properties = properties;
        this.metricsManager = metricsManager;
    }

    @Override
    public Client enrich(Client client) {
        if (client == null || client instanceof SlowCallObservingClient) {
            return client;
        }
        return new SlowCallObservingClient(client, properties, metricsManager);
    }

    @Override
    public Logger enrich(Logger logger) {
        if (logger instanceof AtengFeignLogger atengLogger) {
            return atengLogger.withExternalSlowCallDetection();
        }
        return logger;
    }

    private static final class SlowCallObservingClient implements Client {

        private final Client delegate;
        private final AtengFeignProperties properties;
        @Nullable
        private final FeignMetricsManager metricsManager;

        private SlowCallObservingClient(Client delegate,
                                        AtengFeignProperties properties,
                                        @Nullable FeignMetricsManager metricsManager) {
            this.delegate = delegate;
            this.properties = properties;
            this.metricsManager = metricsManager;
        }

        @Override
        public Response execute(Request request, Request.Options options) throws IOException {
            long startNanos = System.nanoTime();
            Response response = null;
            IOException ioException = null;
            RuntimeException runtimeException = null;
            try {
                response = delegate.execute(request, options);
                return response;
            } catch (IOException ex) {
                ioException = ex;
                throw ex;
            } catch (RuntimeException ex) {
                runtimeException = ex;
                throw ex;
            } finally {
                long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
                evaluateSlowCall(request, response, ioException != null ? ioException : runtimeException, elapsedMs);
            }
        }

        private void evaluateSlowCall(Request request,
                                      @Nullable Response response,
                                      @Nullable Throwable error,
                                      long elapsedMs) {
            if (request == null || elapsedMs < 0) {
                return;
            }
            RequestTemplate template = request.requestTemplate();
            List<String> candidateNames = FeignTargetSupport.resolveCandidateNames(template);
            Duration effectiveThreshold = FeignTargetSupport.resolveSlowCallThreshold(properties, candidateNames);
            if (effectiveThreshold == null || effectiveThreshold.compareTo(Duration.ZERO) <= 0) {
                return;
            }
            if (Duration.ofMillis(elapsedMs).compareTo(effectiveThreshold) < 0) {
                return;
            }

            String clientName = FeignTargetSupport.resolvePrimaryClientName(candidateNames);
            if (!StringUtils.hasText(clientName)) {
                clientName = "unknown";
            }
            String methodKey = resolveMethodKey(request, template);
            String outcome;
            Object statusDisplay;
            if (error != null) {
                outcome = "io_error";
                statusDisplay = error.getClass().getSimpleName();
            } else if (response != null && response.status() >= 400) {
                outcome = "error";
                statusDisplay = response.status();
            } else {
                outcome = "success";
                statusDisplay = response != null ? response.status() : "unknown";
            }

            if (metricsManager != null) {
                metricsManager.recordSlowCall(clientName, methodKey, outcome);
            }

            Class<?> targetType = FeignTargetSupport.resolveTargetType(template);
            org.slf4j.Logger targetLogger = LoggerFactory.getLogger(
                    targetType != null ? targetType : AtengFeignMetricsCapability.class);
            targetLogger.warn("Feign 慢调用告警: client={}, method={}, status={}, elapsed={}ms, threshold={}ms",
                    clientName, methodKey, statusDisplay, elapsedMs, effectiveThreshold.toMillis());
        }

        private static String resolveMethodKey(Request request, @Nullable RequestTemplate template) {
            if (template != null && template.methodMetadata() != null) {
                String configKey = template.methodMetadata().configKey();
                if (StringUtils.hasText(configKey)) {
                    return configKey;
                }
                Class<?> targetType = template.methodMetadata().targetType();
                Method method = template.methodMetadata().method();
                if (targetType != null && method != null) {
                    return Feign.configKey(targetType, method);
                }
            }
            return request.httpMethod() != null ? request.httpMethod().name() : "unknown";
        }
    }
}
