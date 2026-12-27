package io.github.atengk.cloud.traffic.rule.matcher;

import io.github.atengk.boot.core.context.TenantContextHolder;
import io.github.atengk.boot.core.context.UserContextHolder;
import io.github.atengk.cloud.traffic.util.TrafficSanitizer;
import org.springframework.lang.Nullable;

import java.util.Collection;

/**
 * 流量规则评估请求上下文抽象契约
 *
 * <p>解耦底层传输协议，天然兼容 Servlet 阻塞容器与 WebFlux 响应式网关。</p>
 *
 * @author Ateng
 * @since 2026-10-29
 */
public interface TrafficEvaluationContext {

    /**
     * 获取指定名称的 HTTP 标头
     *
     * @param name 标头名称
     * @return 标头值，不存在返回 null
     */
    String getHeader(String name);

    /**
     * 获取指定名称的 URL Query 查询参数
     *
     * @param name 参数名称
     * @return 参数值，不存在返回 null
     */
    String getQueryParam(String name);

    /**
     * 获取指定名称的 Cookie 值
     *
     * @param name Cookie 名称
     * @return Cookie 值，不存在返回 null
     */
    String getCookie(String name);

    /**
     * 获取 HTTP 请求路径 URI
     *
     * @return 请求路径，如 {@code /api/v1/orders}
     */
    String getPath();

    /**
     * 获取 HTTP 请求方法（如 {@code GET}、{@code POST}、{@code PUT}）
     *
     * @return 请求方法，缺省返回 null
     */
    @Nullable
    default String getMethod() {
        return null;
    }

    /**
     * 获取当前业务用户 ID（未显式注入时按策略回退至 {@link UserContextHolder} 或受控请求头/参数）
     *
     * @return 用户唯一标识
     */
    String getUserId();

    /**
     * 获取当前业务租户 ID（未显式注入时按策略回退至 {@link TenantContextHolder} 或受控请求头/参数）
     *
     * @return 租户标识
     */
    String getTenantId();

    /**
     * 获取客户端真实 IP 地址
     *
     * @return 客户端真实 IP
     */
    String getClientIp();

    /**
     * 统一解析当前用户 ID（默认开启 Header 回退、关闭 Query 回退，防御 URL 拼接越权）
     *
     * @param headerUserId 请求头中的用户标识
     * @param queryUserId  查询参数中的用户标识
     * @return 规范化后的用户 ID，无则返回 null
     */
    static String resolveUserId(String headerUserId, String queryUserId) {
        return resolveUserId(headerUserId, queryUserId, true, false);
    }

    /**
     * 按细粒度安全开关解析当前用户 ID（优先 {@link UserContextHolder}，次选受控 Header，最后受控 Query）
     *
     * @param headerUserId        请求头中的用户标识
     * @param queryUserId         查询参数中的用户标识
     * @param allowHeaderFallback 是否允许回退读取请求头
     * @param allowQueryFallback  是否允许回退读取 URL Query 参数
     * @return 规范化后的用户 ID，无则返回 null
     */
    static String resolveUserId(@Nullable String headerUserId,
                                @Nullable String queryUserId,
                                boolean allowHeaderFallback,
                                boolean allowQueryFallback) {
        String uid = UserContextHolder.getUserId();
        if (uid != null && !uid.isBlank()) {
            return uid.trim();
        }
        if (allowHeaderFallback && headerUserId != null && !headerUserId.isBlank()) {
            return headerUserId.trim();
        }
        if (allowQueryFallback && queryUserId != null && !queryUserId.isBlank()) {
            return queryUserId.trim();
        }
        return null;
    }

    /**
     * 统一解析当前租户 ID（默认开启 Header 回退、关闭 Query 回退，防御 URL 拼接越权）
     *
     * @param headerTenantId 请求头中的租户标识
     * @param queryTenantId  查询参数中的租户标识
     * @return 规范化后的租户 ID，无则返回 null
     */
    static String resolveTenantId(String headerTenantId, String queryTenantId) {
        return resolveTenantId(headerTenantId, queryTenantId, true, false);
    }

    /**
     * 按细粒度安全开关解析当前租户 ID（优先 {@link TenantContextHolder}，次选受控 Header，最后受控 Query）
     *
     * @param headerTenantId      请求头中的租户标识
     * @param queryTenantId       查询参数中的租户标识
     * @param allowHeaderFallback 是否允许回退读取请求头
     * @param allowQueryFallback  是否允许回退读取 URL Query 参数
     * @return 规范化后的租户 ID，无则返回 null
     */
    static String resolveTenantId(@Nullable String headerTenantId,
                                  @Nullable String queryTenantId,
                                  boolean allowHeaderFallback,
                                  boolean allowQueryFallback) {
        String tid = TenantContextHolder.getTenantId();
        if (tid != null && !tid.isBlank()) {
            return tid.trim();
        }
        if (allowHeaderFallback && headerTenantId != null && !headerTenantId.isBlank()) {
            return headerTenantId.trim();
        }
        if (allowQueryFallback && queryTenantId != null && !queryTenantId.isBlank()) {
            return queryTenantId.trim();
        }
        return null;
    }

    /**
     * 安全解析客户端真实 IP（默认 Fail-Closed 模式：未声明可信代理时仅信任物理连接对端 {@code remoteAddress}）
     *
     * @param xForwardedFor {@code X-Forwarded-For} 请求头值
     * @param xRealIp       {@code X-Real-IP} 请求头值
     * @param remoteAddress 底层网络连接远端地址
     * @return 客户端真实 IP，无法解析返回 null
     */
    static String resolveClientIp(String xForwardedFor, String xRealIp, String remoteAddress) {
        return resolveClientIp(
                remoteAddress,
                xForwardedFor != null ? java.util.List.of(xForwardedFor) : null,
                xRealIp,
                null,
                0);
    }

    /**
     * 结合可信代理 CIDR 白名单与前置可信跳数安全解析客户端真实 IP
     *
     * @param remoteAddress     底层物理连接远端地址
     * @param forwardedHeaders  {@code X-Forwarded-For} 等代理链头集合
     * @param xRealIp           {@code X-Real-IP} 请求头值
     * @param trustedProxyCidrs 可信代理 CIDR 白名单
     * @param trustedProxyCount 可信代理跳数（<= 0 表示 Fail-Closed 仅信任物理直连对端）
     * @return 规范化客户端真实 IP，无法解析返回 null
     */
    @Nullable
    static String resolveClientIp(@Nullable String remoteAddress,
                                  @Nullable Collection<String> forwardedHeaders,
                                  @Nullable String xRealIp,
                                  @Nullable Collection<String> trustedProxyCidrs,
                                  int trustedProxyCount) {
        return TrafficSanitizer.resolveClientIp(
                remoteAddress, forwardedHeaders, xRealIp, trustedProxyCidrs, trustedProxyCount);
    }
}
