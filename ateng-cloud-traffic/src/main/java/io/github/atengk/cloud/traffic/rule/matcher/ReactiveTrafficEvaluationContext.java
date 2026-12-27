package io.github.atengk.cloud.traffic.rule.matcher;

import io.github.atengk.cloud.traffic.properties.AtengTrafficProperties;
import org.springframework.http.HttpCookie;
import org.springframework.http.HttpMethod;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.lang.Nullable;

import java.net.InetSocketAddress;
import java.util.List;
import java.util.Map;

/**
 * 基于 Spring WebFlux {@link ServerHttpRequest} 的响应式流量规则评估上下文适配器
 *
 * <p>与 {@link ServletTrafficEvaluationContext} 遵循完全对称的可信代理 IP 解析（CIDR Fail-Closed / 跳数倒推）
 * 与受控身份头回退安全策略，保障 Servlet 与 WebFlux 双栈判定语义 100% 一致。</p>
 *
 * @author Ateng
 * @since 2026-11-13
 */
public class ReactiveTrafficEvaluationContext implements TrafficEvaluationContext {

    private final ServerHttpRequest request;
    private final AtengTrafficProperties properties;

    /**
     * 构造响应式流量规则评估上下文（默认使用 Fail-Closed 安全基线配置）
     *
     * @param request WebFlux 服务端请求
     */
    public ReactiveTrafficEvaluationContext(ServerHttpRequest request) {
        this(request, new AtengTrafficProperties());
    }

    /**
     * 构造响应式流量规则评估上下文
     *
     * @param request    WebFlux 服务端请求
     * @param properties 流量治理安全配置属性
     */
    public ReactiveTrafficEvaluationContext(ServerHttpRequest request, @Nullable AtengTrafficProperties properties) {
        this.request = request;
        this.properties = properties != null ? properties : new AtengTrafficProperties();
    }

    /**
     * 基于 {@link ServerHttpRequest} 创建响应式评估上下文实例
     *
     * @param request WebFlux 服务端请求
     * @return 评估上下文适配器
     */
    public static ReactiveTrafficEvaluationContext from(ServerHttpRequest request) {
        return new ReactiveTrafficEvaluationContext(request);
    }

    /**
     * 基于 {@link ServerHttpRequest} 与流量配置属性创建响应式评估上下文实例
     *
     * @param request    WebFlux 服务端请求
     * @param properties 流量治理安全配置属性
     * @return 评估上下文适配器
     */
    public static ReactiveTrafficEvaluationContext from(ServerHttpRequest request,
                                                        @Nullable AtengTrafficProperties properties) {
        return new ReactiveTrafficEvaluationContext(request, properties);
    }

    @Override
    public String getHeader(String name) {
        if (request == null || name == null) {
            return null;
        }
        return request.getHeaders().getFirst(name);
    }

    @Override
    public String getQueryParam(String name) {
        if (request == null || name == null) {
            return null;
        }
        return request.getQueryParams().getFirst(name);
    }

    @Override
    public String getCookie(String name) {
        if (request == null || name == null) {
            return null;
        }
        HttpCookie directMatch = request.getCookies().getFirst(name);
        if (directMatch != null) {
            return directMatch.getValue();
        }
        for (Map.Entry<String, List<HttpCookie>> entry : request.getCookies().entrySet()) {
            if (name.equalsIgnoreCase(entry.getKey()) && entry.getValue() != null && !entry.getValue().isEmpty()) {
                return entry.getValue().get(0).getValue();
            }
        }
        return null;
    }

    @Override
    public String getPath() {
        return request != null ? request.getURI().getPath() : null;
    }

    @Override
    public String getMethod() {
        if (request == null) {
            return null;
        }
        HttpMethod httpMethod = request.getMethod();
        return httpMethod != null ? httpMethod.name() : null;
    }

    @Override
    public String getUserId() {
        return TrafficEvaluationContext.resolveUserId(
                request != null ? request.getHeaders().getFirst("X-User-Id") : null,
                request != null ? request.getQueryParams().getFirst("userId") : null,
                properties.isAllowHeaderIdentityFallback(),
                properties.isAllowQueryIdentityFallback());
    }

    @Override
    public String getTenantId() {
        return TrafficEvaluationContext.resolveTenantId(
                request != null ? request.getHeaders().getFirst("X-Tenant-Id") : null,
                request != null ? request.getQueryParams().getFirst("tenantId") : null,
                properties.isAllowHeaderIdentityFallback(),
                properties.isAllowQueryIdentityFallback());
    }

    @Override
    public String getClientIp() {
        if (request == null) {
            return null;
        }
        InetSocketAddress remoteAddress = request.getRemoteAddress();
        String remoteHost = null;
        if (remoteAddress != null) {
            remoteHost = remoteAddress.getAddress() != null
                    ? remoteAddress.getAddress().getHostAddress()
                    : remoteAddress.getHostString();
        }
        List<String> forwardedHeaders = request.getHeaders().get("X-Forwarded-For");
        if (forwardedHeaders == null || forwardedHeaders.isEmpty()) {
            forwardedHeaders = request.getHeaders().get("X-Original-Forwarded-For");
        }
        return TrafficEvaluationContext.resolveClientIp(
                remoteHost,
                forwardedHeaders,
                request.getHeaders().getFirst("X-Real-IP"),
                properties.getTrustedProxyCidrs(),
                properties.getTrustedProxyCount());
    }
}
