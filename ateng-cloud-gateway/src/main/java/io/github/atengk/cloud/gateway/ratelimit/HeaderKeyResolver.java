package io.github.atengk.cloud.gateway.ratelimit;

import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import io.github.atengk.cloud.gateway.properties.AtengGatewayRateLimiterProperties;
import org.springframework.cloud.gateway.filter.ratelimit.KeyResolver;
import org.springframework.http.HttpHeaders;
import org.springframework.util.StringUtils;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * 基于 HTTP 请求头维度的分布式限流键解析器
 *
 * <p>适用于开放平台按 {@code X-App-Key} / {@code X-App-Id} 等请求头对接入方实施隔离令牌桶限流：
 * <ul>
 *     <li><b>可配置目标请求头与备选链</b>：默认读取 {@code X-App-Key}，支持配置自定义主标头与候选备选标头列表；</li>
 *     <li><b>可选路径组合维度</b>：支持仅按 {@code Header} 值隔离或按 {@code Header + ":" + Path} 精细隔离热点接口；</li>
 *     <li><b>缺省安全回退 IP</b>：当请求未携带有效请求头时，默认安全降级为 {@link IpKeyResolver#resolveClientIp(ServerWebExchange)}，
 *     防止匿名流量绕过限流桶或产生碰撞（亦可关闭 {@code fallbackToIp} 返回空序列触发网关拒绝空键策略）。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-12-10
 */
public class HeaderKeyResolver implements KeyResolver {

    private final List<String> candidateHeaders;
    private final boolean includePath;
    private final boolean fallbackToIp;

    /**
     * 使用默认配置构建解析器（读取 {@code X-App-Key}，仅按请求头隔离，缺省回退真实 IP）
     */
    public HeaderKeyResolver() {
        this(GatewayConstants.X_APP_KEY, Collections.emptyList(), false, true);
    }

    /**
     * 指定目标请求头构建解析器（仅按请求头隔离，缺省回退真实 IP）
     *
     * @param headerName 目标 HTTP 请求头名称
     */
    public HeaderKeyResolver(String headerName) {
        this(headerName, Collections.emptyList(), false, true);
    }

    /**
     * 指定目标请求头与路径组合开关构建解析器（缺省回退真实 IP）
     *
     * @param headerName  目标 HTTP 请求头名称
     * @param includePath 是否组合请求路径（{@code Header + ":" + Path}）
     */
    public HeaderKeyResolver(String headerName, boolean includePath) {
        this(headerName, Collections.emptyList(), includePath, true);
    }

    /**
     * 指定目标请求头、路径组合开关与 IP 降级策略构建解析器
     *
     * @param headerName   目标 HTTP 请求头名称
     * @param includePath  是否组合请求路径（{@code Header + ":" + Path}）
     * @param fallbackToIp 缺失有效请求头时是否安全降级至客户端真实 IP
     */
    public HeaderKeyResolver(String headerName, boolean includePath, boolean fallbackToIp) {
        this(headerName, Collections.emptyList(), includePath, fallbackToIp);
    }

    /**
     * 基于网关限流配置属性构建解析器
     *
     * @param properties 网关限流配置属性（允许为空，空时使用默认值）
     */
    public HeaderKeyResolver(AtengGatewayRateLimiterProperties properties) {
        this(
                properties != null ? properties.getHeaderName() : GatewayConstants.X_APP_KEY,
                properties != null ? properties.getHeaderFallbackNames() : Collections.emptyList(),
                properties != null && properties.isHeaderIncludePath(),
                properties == null || properties.isHeaderFallbackToIp()
        );
    }

    /**
     * 完整构造器
     *
     * @param headerName          主目标请求头名称（空白时回退 {@code X-App-Key}）
     * @param fallbackHeaderNames 备选候选请求头名称列表
     * @param includePath         是否组合请求路径（{@code Header + ":" + Path}）
     * @param fallbackToIp        缺失有效请求头时是否安全降级至客户端真实 IP
     */
    public HeaderKeyResolver(String headerName,
                             List<String> fallbackHeaderNames,
                             boolean includePath,
                             boolean fallbackToIp) {
        this.candidateHeaders = normalizeCandidateHeaders(headerName, fallbackHeaderNames);
        this.includePath = includePath;
        this.fallbackToIp = fallbackToIp;
    }

    @Override
    public Mono<String> resolve(ServerWebExchange exchange) {
        if (exchange == null) {
            return fallbackToIp ? Mono.just(IpKeyResolver.resolveClientIp(null)) : Mono.empty();
        }

        String headerValue = extractHeaderValue(exchange.getRequest().getHeaders());
        if (StringUtils.hasText(headerValue)) {
            if (!includePath) {
                return Mono.just(headerValue);
            }
            String path = exchange.getRequest().getURI().getPath();
            if (!StringUtils.hasText(path)) {
                path = "/";
            }
            return Mono.just(headerValue + ":" + path);
        }

        if (fallbackToIp) {
            return Mono.just(IpKeyResolver.resolveClientIp(exchange));
        }
        return Mono.empty();
    }

    private String extractHeaderValue(HttpHeaders headers) {
        if (headers == null || candidateHeaders.isEmpty()) {
            return null;
        }
        for (String headerName : candidateHeaders) {
            String value = headers.getFirst(headerName);
            if (StringUtils.hasText(value)) {
                return value.trim();
            }
        }
        return null;
    }

    private static List<String> normalizeCandidateHeaders(String headerName, List<String> fallbackHeaderNames) {
        Set<String> ordered = new LinkedHashSet<>();
        String primary = StringUtils.hasText(headerName) ? headerName.trim() : GatewayConstants.X_APP_KEY;
        ordered.add(primary);
        if (fallbackHeaderNames != null) {
            for (String candidate : fallbackHeaderNames) {
                if (StringUtils.hasText(candidate)) {
                    ordered.add(candidate.trim());
                }
            }
        }
        return List.copyOf(new ArrayList<>(ordered));
    }

    public List<String> getCandidateHeaders() {
        return candidateHeaders;
    }

    public boolean isIncludePath() {
        return includePath;
    }

    public boolean isFallbackToIp() {
        return fallbackToIp;
    }
}
