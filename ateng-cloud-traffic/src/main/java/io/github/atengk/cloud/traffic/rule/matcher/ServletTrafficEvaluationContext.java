package io.github.atengk.cloud.traffic.rule.matcher;

import io.github.atengk.cloud.traffic.properties.AtengTrafficProperties;
import jakarta.servlet.http.Cookie;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.lang.Nullable;

import java.util.ArrayList;
import java.util.Enumeration;
import java.util.List;

/**
 * 基于 Jakarta Servlet {@link HttpServletRequest} 的流量规则评估上下文适配器
 *
 * <p>遵循可信代理与身份防伪安全防线：
 * <ul>
 *     <li>客户端 IP 解析默认 Fail-Closed（仅信任物理直连 {@code remoteAddr}），
 *     仅在显式配置 {@code trusted-proxy-cidrs} 或 {@code trusted-proxy-count > 0} 时按受控策略采信代理头；</li>
 *     <li>{@code USER_ID} / {@code TENANT_ID} 提取受 {@code allow-header-identity-fallback} 与
 *     {@code allow-query-identity-fallback} 开关精细管控，默认阻断 URL Query 越权拼接。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-29
 */
public class ServletTrafficEvaluationContext implements TrafficEvaluationContext {

    private final HttpServletRequest request;
    private final AtengTrafficProperties properties;

    public ServletTrafficEvaluationContext(HttpServletRequest request) {
        this(request, new AtengTrafficProperties());
    }

    public ServletTrafficEvaluationContext(HttpServletRequest request, @Nullable AtengTrafficProperties properties) {
        this.request = request;
        this.properties = properties != null ? properties : new AtengTrafficProperties();
    }

    public static ServletTrafficEvaluationContext from(HttpServletRequest request) {
        return new ServletTrafficEvaluationContext(request);
    }

    public static ServletTrafficEvaluationContext from(HttpServletRequest request,
                                                       @Nullable AtengTrafficProperties properties) {
        return new ServletTrafficEvaluationContext(request, properties);
    }

    @Override
    public String getHeader(String name) {
        if (request == null || name == null) {
            return null;
        }
        return request.getHeader(name);
    }

    @Override
    public String getQueryParam(String name) {
        if (request == null || name == null) {
            return null;
        }
        return request.getParameter(name);
    }

    @Override
    public String getCookie(String name) {
        if (request == null || name == null) {
            return null;
        }
        Cookie[] cookies = request.getCookies();
        if (cookies != null) {
            for (Cookie cookie : cookies) {
                if (name.equalsIgnoreCase(cookie.getName())) {
                    return cookie.getValue();
                }
            }
        }
        return null;
    }

    @Override
    public String getPath() {
        return request != null ? request.getRequestURI() : null;
    }

    @Override
    public String getMethod() {
        return request != null ? request.getMethod() : null;
    }

    @Override
    public String getUserId() {
        return TrafficEvaluationContext.resolveUserId(
                request != null ? request.getHeader("X-User-Id") : null,
                request != null ? request.getParameter("userId") : null,
                properties.isAllowHeaderIdentityFallback(),
                properties.isAllowQueryIdentityFallback());
    }

    @Override
    public String getTenantId() {
        return TrafficEvaluationContext.resolveTenantId(
                request != null ? request.getHeader("X-Tenant-Id") : null,
                request != null ? request.getParameter("tenantId") : null,
                properties.isAllowHeaderIdentityFallback(),
                properties.isAllowQueryIdentityFallback());
    }

    @Override
    public String getClientIp() {
        if (request == null) {
            return null;
        }
        List<String> forwardedHeaders = collectHeaders("X-Forwarded-For");
        if (forwardedHeaders.isEmpty()) {
            forwardedHeaders = collectHeaders("X-Original-Forwarded-For");
        }
        return TrafficEvaluationContext.resolveClientIp(
                request.getRemoteAddr(),
                forwardedHeaders,
                request.getHeader("X-Real-IP"),
                properties.getTrustedProxyCidrs(),
                properties.getTrustedProxyCount());
    }

    private List<String> collectHeaders(String name) {
        List<String> values = new ArrayList<>();
        Enumeration<String> headerValues = request.getHeaders(name);
        if (headerValues != null) {
            while (headerValues.hasMoreElements()) {
                String value = headerValues.nextElement();
                if (value != null && !value.isBlank()) {
                    values.add(value);
                }
            }
        }
        if (values.isEmpty()) {
            String single = request.getHeader(name);
            if (single != null && !single.isBlank()) {
                values.add(single);
            }
        }
        return values;
    }
}
