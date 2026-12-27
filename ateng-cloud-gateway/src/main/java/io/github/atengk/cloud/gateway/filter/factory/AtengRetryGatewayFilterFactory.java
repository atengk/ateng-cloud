package io.github.atengk.cloud.gateway.filter.factory;

import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import io.github.atengk.cloud.gateway.loadbalancer.RoutableHealthServiceInstanceListSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.cloud.client.ServiceInstance;
import org.springframework.cloud.client.loadbalancer.Response;
import org.springframework.cloud.gateway.filter.GatewayFilter;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.cloud.gateway.filter.factory.RetryGatewayFilterFactory;
import org.springframework.cloud.gateway.support.ServerWebExchangeUtils;
import org.springframework.http.HttpMethod;
import org.springframework.util.StringUtils;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.net.ConnectException;
import java.net.NoRouteToHostException;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 弹性防雪崩安全重试过滤器工厂
 *
 * <p>核心加固架构铁律：
 * <ol>
 *     <li><b>纯读白名单防重放不变量</b>：仅允许纯幂等读请求（{@code GET / HEAD}）进入重试路径，
 *     对 {@code POST / PUT / PATCH / DELETE} 及一切非标准方法强制执行 0 次重试，彻底杜绝重复落库与资损风险；</li>
 *     <li><b>尊重 {@code retries=0} 语义与上限封顶</b>：显式配置 {@code retries=0} 时直接零重试透传；
 *     正数收敛至最大 1 次建连重试，并完整保留原配置的 {@code routeId} 与 {@code backoff} 策略；</li>
 *     <li><b>仅建连失败跨节点避让重试</b>：仅针对 {@link ConnectException}、{@code ConnectTimeoutException} 与
 *     {@link NoRouteToHostException} 触发重试（严禁对 5xx 或读超时重试），响应已提交绝不重试，
 *     并将本次建连失败的下游实例写入 {@link GatewayConstants#ATTR_RETRY_EXCLUDED_INSTANCES}，
 *     联动 {@link RoutableHealthServiceInstanceListSupplier} 在重试时优先避让死节点。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class AtengRetryGatewayFilterFactory extends RetryGatewayFilterFactory {

    private static final Logger log = LoggerFactory.getLogger(AtengRetryGatewayFilterFactory.class);

    public AtengRetryGatewayFilterFactory() {
        super();
    }

    @Override
    public GatewayFilter apply(RetryConfig config) {
        // 1. 严格尊重显式 retries=0 禁用重试语义；否则收敛至最大 1 次建连重试防雪崩
        if (config != null && config.getRetries() <= 0) {
            return (exchange, chain) -> chain.filter(exchange);
        }
        int maxRetries = (config != null) ? Math.min(config.getRetries(), 1) : 1;

        // 2. 构造仅针对纯读请求建连失败的安全重试配置，完整保留 routeId 与 backoff 策略
        RetryConfig safeReadConfig = new RetryConfig();
        safeReadConfig.setRetries(maxRetries);
        safeReadConfig.setMethods(HttpMethod.GET, HttpMethod.HEAD);
        safeReadConfig.setExceptions(
                ConnectException.class,
                io.netty.channel.ConnectTimeoutException.class,
                NoRouteToHostException.class
        );
        // 严禁对下游已接收处理的 HTTP 5xx 状态码触发重试，显式置空默认 SERVER_ERROR 与状态码集合
        safeReadConfig.setStatuses();
        safeReadConfig.setSeries();
        if (config != null) {
            if (StringUtils.hasText(config.getRouteId())) {
                safeReadConfig.setRouteId(config.getRouteId());
            }
            if (config.getBackoff() != null) {
                safeReadConfig.setBackoff(config.getBackoff());
            }
        }

        GatewayFilter readRetryFilter = super.apply(safeReadConfig);

        return (exchange, chain) -> {
            HttpMethod method = exchange.getRequest().getMethod();
            // 铁律：采用严格只读白名单（仅 GET / HEAD），一切写操作或扩展方法绝对零重试
            if (!isSafeReadOnlyMethod(method)) {
                log.debug("[Gateway] 探测到非只读请求 method={}, 强制执行零重试防雪崩铁律", method);
                return chain.filter(exchange);
            }
            // 响应已提交时禁止进入重试链路
            if (exchange.getResponse().isCommitted()) {
                return chain.filter(exchange);
            }
            GatewayFilterChain recordingChain = ex -> chain.filter(ex)
                    .doOnError(err -> recordFailedInstanceOnConnectError(ex, err));
            return readRetryFilter.filter(exchange, recordingChain);
        };
    }

    private static boolean isSafeReadOnlyMethod(HttpMethod method) {
        return method == HttpMethod.GET || method == HttpMethod.HEAD;
    }

    @SuppressWarnings("unchecked")
    private static void recordFailedInstanceOnConnectError(ServerWebExchange exchange, Throwable error) {
        if (exchange == null || !isConnectionEstablishmentError(error)) {
            return;
        }
        Object lbRespObj = exchange.getAttribute(ServerWebExchangeUtils.GATEWAY_LOADBALANCER_RESPONSE_ATTR);
        if (lbRespObj instanceof Response<?> lbResponse && lbResponse.hasServer()) {
            Object server = lbResponse.getServer();
            if (server instanceof ServiceInstance instance) {
                String instanceKey = RoutableHealthServiceInstanceListSupplier.instanceKey(instance);
                if (StringUtils.hasText(instanceKey)) {
                    Set<String> excluded = (Set<String>) exchange.getAttributes()
                            .computeIfAbsent(GatewayConstants.ATTR_RETRY_EXCLUDED_INSTANCES,
                                    k -> ConcurrentHashMap.newKeySet());
                    excluded.add(instanceKey);
                    log.debug("[GatewayRetry] 记录建连失败实例以供重试避让: instanceKey={}", instanceKey);
                }
            }
        }
    }

    private static boolean isConnectionEstablishmentError(Throwable error) {
        Throwable current = error;
        int depth = 0;
        while (current != null && depth < 32) {
            if (current instanceof ConnectException
                    || current instanceof io.netty.channel.ConnectTimeoutException
                    || current instanceof NoRouteToHostException) {
                return true;
            }
            current = current.getCause();
            depth++;
        }
        return false;
    }
}
