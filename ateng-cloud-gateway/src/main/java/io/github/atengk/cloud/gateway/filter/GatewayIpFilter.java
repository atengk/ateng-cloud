package io.github.atengk.cloud.gateway.filter;

import io.github.atengk.boot.core.code.CommonResultCode;
import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import io.github.atengk.cloud.gateway.metrics.GatewayMetricsManager;
import io.github.atengk.cloud.gateway.properties.AtengGatewaySecurityProperties;
import io.github.atengk.cloud.gateway.provider.PropertiesIpFilterProvider;
import io.github.atengk.cloud.gateway.spi.IpFilterProvider;
import io.github.atengk.cloud.gateway.spi.ReactiveIpFilterProvider;
import io.github.atengk.cloud.gateway.util.ClientIpResolver;
import io.github.atengk.cloud.gateway.util.GatewayPathNormalizer;
import io.github.atengk.cloud.gateway.util.IpMatcher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.Ordered;
import org.springframework.http.HttpStatus;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.time.Duration;
import java.util.List;

/**
 * IP 黑白名单防卫边缘 WebFilter
 *
 * <p>升阶至 {@link WebFilter}（{@link GatewayConstants#ORDER_IP_FILTER}，早于动态 CORS SPI、OpenAPI 守卫、
 * Actuator 与路由匹配执行）：
 * <ul>
 *     <li>优先支持非阻塞 {@link ReactiveIpFilterProvider} SPI，并强制绑定有界超时与 Fail-Closed 503 保护；</li>
 *     <li>完全兼容旧版同步 {@link IpFilterProvider} SPI：本地配置提供者零切换微秒级纯字节校验，
 *     自定义同步扩展自动卸载至 {@link Schedulers#boundedElastic()} 并尊重用户覆写的 {@link IpFilterProvider#isAllowed(String)} 契约；</li>
 *     <li>命中黑名单或未命中非空白名单时立即以 HTTP 403 Forbidden 熔断。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class GatewayIpFilter implements WebFilter, Ordered {

    private static final Logger log = LoggerFactory.getLogger(GatewayIpFilter.class);
    private static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(3);

    @Nullable
    private final IpFilterProvider ipFilterProvider;
    @Nullable
    private final ReactiveIpFilterProvider reactiveIpFilterProvider;
    @Nullable
    private final AtengGatewaySecurityProperties securityProperties;
    @Nullable
    private final GatewayMetricsManager metricsManager;

    public GatewayIpFilter(@Nullable IpFilterProvider ipFilterProvider) {
        this(ipFilterProvider, null, null, null);
    }

    public GatewayIpFilter(@Nullable IpFilterProvider ipFilterProvider,
                           @Nullable ReactiveIpFilterProvider reactiveIpFilterProvider,
                           @Nullable AtengGatewaySecurityProperties securityProperties) {
        this(ipFilterProvider, reactiveIpFilterProvider, securityProperties, null);
    }

    public GatewayIpFilter(@Nullable IpFilterProvider ipFilterProvider,
                           @Nullable ReactiveIpFilterProvider reactiveIpFilterProvider,
                           @Nullable AtengGatewaySecurityProperties securityProperties,
                           @Nullable GatewayMetricsManager metricsManager) {
        this.ipFilterProvider = ipFilterProvider;
        this.reactiveIpFilterProvider = reactiveIpFilterProvider;
        this.securityProperties = securityProperties;
        this.metricsManager = metricsManager;
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        if (reactiveIpFilterProvider == null && ipFilterProvider == null) {
            return chain.filter(exchange);
        }

        // 1. 读取已解析的权威真实 IP，缺失时按实际配置的 proxyCount / trustedProxyCidrs 兜底解析
        String clientIp = exchange.getAttribute(GatewayConstants.ATTR_CLIENT_IP);
        if (!StringUtils.hasText(clientIp)) {
            int proxyCount = securityProperties != null ? securityProperties.getTrustedProxyCount() : 1;
            List<String> proxyCidrs = securityProperties != null ? securityProperties.getTrustedProxyCidrs() : null;
            clientIp = ClientIpResolver.resolveClientIp(exchange.getRequest(), proxyCount, proxyCidrs);
        }
        final String resolvedIp = clientIp;

        // 2. 优先走非阻塞响应式 SPI
        if (reactiveIpFilterProvider != null) {
            return evaluateReactiveProvider(exchange, chain, resolvedIp);
        }

        // 3. 本地默认配置实现：纯内存零阻塞快速路径（保留精确黑/白名单提示文案）
        if (ipFilterProvider instanceof PropertiesIpFilterProvider) {
            return evaluatePropertiesProvider(exchange, chain, resolvedIp);
        }

        // 4. 用户自定义同步 IpFilterProvider：卸载至 boundedElastic + 有界超时并调用 isAllowed() 尊重覆写契约
        Duration timeout = resolveTimeout();
        boolean failClosed = isFailClosed();
        return Mono.fromCallable(() -> ipFilterProvider.isAllowed(resolvedIp))
                .subscribeOn(Schedulers.boundedElastic())
                .timeout(timeout)
                .flatMap(allowed -> {
                    if (Boolean.TRUE.equals(allowed)) {
                        return chain.filter(exchange);
                    }
                    return rejectForbidden(exchange, resolvedIp, "访问受限：IP未通过访问控制校验");
                })
                .onErrorResume(ex -> !(ex instanceof ResponseStatusException || ex instanceof BusinessException), ex -> {
                    if (failClosed) {
                        log.error("网关边缘防卫：同步 IP 访问控制 SPI 异常，执行 Fail-Closed 503 拒止: ip=[{}], err={}",
                                GatewayPathNormalizer.sanitizeForLog(resolvedIp, 64), ex.getMessage());
                        recordBlocked(503);
                        return Mono.error(new BusinessException(CommonResultCode.SERVICE_UNAVAILABLE, "IP访问控制服务暂不可用", ex));
                    }
                    log.warn("网关边缘防卫：同步 IP 访问控制 SPI 异常，因 ip-filter-fail-closed=false 放行: ip=[{}], err={}",
                            GatewayPathNormalizer.sanitizeForLog(resolvedIp, 64), ex.getMessage());
                    return chain.filter(exchange);
                });
    }

    private Mono<Void> evaluateReactiveProvider(ServerWebExchange exchange, WebFilterChain chain, String clientIp) {
        Duration timeout = resolveTimeout();
        boolean failClosed = isFailClosed();
        Mono<Boolean> decision;
        try {
            decision = reactiveIpFilterProvider.isAllowed(exchange, clientIp);
        } catch (Throwable ex) {
            decision = Mono.error(ex);
        }
        if (decision == null) {
            decision = Mono.just(Boolean.FALSE);
        }
        return decision
                .timeout(timeout)
                .defaultIfEmpty(Boolean.FALSE)
                .flatMap(allowed -> {
                    if (Boolean.TRUE.equals(allowed)) {
                        return chain.filter(exchange);
                    }
                    return rejectForbidden(exchange, clientIp, "访问受限：IP未通过动态访问控制校验");
                })
                .onErrorResume(ex -> !(ex instanceof ResponseStatusException || ex instanceof BusinessException), ex -> {
                    if (failClosed) {
                        log.error("网关边缘防卫：响应式 IP 访问控制 SPI 异常，执行 Fail-Closed 503 拒止: ip=[{}], err={}",
                                GatewayPathNormalizer.sanitizeForLog(clientIp, 64), ex.getMessage());
                        recordBlocked(503);
                        return Mono.error(new BusinessException(CommonResultCode.SERVICE_UNAVAILABLE, "IP访问控制服务暂不可用", ex));
                    }
                    log.warn("网关边缘防卫：响应式 IP 访问控制 SPI 异常，因 ip-filter-fail-closed=false 放行: ip=[{}], err={}",
                            GatewayPathNormalizer.sanitizeForLog(clientIp, 64), ex.getMessage());
                    return chain.filter(exchange);
                });
    }

    private Mono<Void> evaluatePropertiesProvider(ServerWebExchange exchange, WebFilterChain chain, String clientIp) {
        List<String> blacklist = ipFilterProvider.getBlacklist();
        if (blacklist != null && !blacklist.isEmpty() && IpMatcher.matchesAny(clientIp, blacklist)) {
            return rejectForbidden(exchange, clientIp, "访问受限：IP已被列入黑名单");
        }
        List<String> whitelist = ipFilterProvider.getWhitelist();
        if (whitelist != null && !whitelist.isEmpty() && !IpMatcher.matchesAny(clientIp, whitelist)) {
            return rejectForbidden(exchange, clientIp, "访问受限：IP未在白名单授权范围");
        }
        return chain.filter(exchange);
    }

    private Mono<Void> rejectForbidden(ServerWebExchange exchange, String clientIp, String reason) {
        log.warn("网关边缘防卫：客户端 IP [{}] 访问被拦截，reason=[{}], URI=[{}]",
                GatewayPathNormalizer.sanitizeForLog(clientIp, 64),
                reason,
                GatewayPathNormalizer.sanitizeForLog(exchange.getRequest().getURI().getRawPath(), 256));
        recordBlocked(403);
        return Mono.error(new ResponseStatusException(HttpStatus.FORBIDDEN, reason));
    }

    private void recordBlocked(int statusCode) {
        GatewayMetricsManager manager = metricsManager != null ? metricsManager : GatewayMetricsManager.getActiveInstance();
        if (manager != null) {
            manager.recordSecurityBlocked("ip", statusCode);
        }
    }

    private Duration resolveTimeout() {
        if (securityProperties != null
                && securityProperties.getIpFilterTimeout() != null
                && !securityProperties.getIpFilterTimeout().isZero()
                && !securityProperties.getIpFilterTimeout().isNegative()) {
            return securityProperties.getIpFilterTimeout();
        }
        return DEFAULT_TIMEOUT;
    }

    private boolean isFailClosed() {
        return securityProperties == null || securityProperties.isIpFilterFailClosed();
    }

    @Override
    public int getOrder() {
        return GatewayConstants.ORDER_IP_FILTER;
    }
}
