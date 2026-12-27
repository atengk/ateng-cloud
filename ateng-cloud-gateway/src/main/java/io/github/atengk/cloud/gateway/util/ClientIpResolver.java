package io.github.atengk.cloud.gateway.util;

import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import org.springframework.http.HttpHeaders;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;

import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

/**
 * 真实公网客户端 IP 解析器（支持可信代理网段 CIDR 校验与跳数双模防欺诈）
 *
 * <p>核心防卫契约：
 * <ol>
 *     <li><b>可信代理网段模式（推荐，配置 {@code trustedProxyCidrs} 非空时激活）</b>：仅当物理 TCP 连接对端 IP 命中可信代理 CIDR 白名单时，
 *     才读取代理头，并自右向左剥离所有属于可信代理网段的跳，彻底根治直连或绕过 CDN 的 XFF 欺诈；</li>
 *     <li><b>跳数倒推兼容模式（未配置 {@code trustedProxyCidrs} 时）</b>：按 {@code trustedProxyCount} 自右向左倒推解析，
 *     同步支持 {@code X-Forwarded-For}、{@code X-Original-Forwarded-For} 与 {@code X-Real-IP}；</li>
 *     <li><b>纯数字 IP 字面量强校验</b>：所有从代理头提取的候选值必须通过 {@link IpMatcher#isValidIpLiteral(String)} 校验，
 *     自动丢弃 {@code unknown}、域名与伪造控制字符，绝不将非 IP 串透传下游。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
public final class ClientIpResolver {

    private static final String DEFAULT_FALLBACK_IP = "127.0.0.1";

    private ClientIpResolver() {
    }

    /**
     * 按跳数模式解析请求的权威真实公网客户端 IP（向后兼容重载）
     *
     * @param request           响应式服务端请求对象
     * @param trustedProxyCount 前置可信反向代理层数 (>= 0)
     * @return 权威真实客户端 IP 字符串
     */
    public static String resolveClientIp(ServerHttpRequest request, int trustedProxyCount) {
        return resolveClientIp(request, trustedProxyCount, null);
    }

    /**
     * 解析请求的权威真实公网客户端 IP（支持可选可信代理 CIDR 白名单防直连伪造）
     *
     * @param request           响应式服务端请求对象
     * @param trustedProxyCount 前置可信反向代理层数（未配置 {@code trustedProxyCidrs} 时生效）
     * @param trustedProxyCidrs 可信反向代理网段/IP 白名单（非空时优先按物理对端校验激活）
     * @return 权威真实客户端 IP 字符串
     */
    public static String resolveClientIp(ServerHttpRequest request,
                                         int trustedProxyCount,
                                         @Nullable Collection<String> trustedProxyCidrs) {
        if (request == null) {
            return DEFAULT_FALLBACK_IP;
        }

        // 1. 提取物理套接字连接的直接对端 IP (剥离端口与 IPv6 Scope ID)
        String directRemoteIp = extractDirectRemoteIp(request);
        String safeDirectIp = StringUtils.hasText(directRemoteIp) ? directRemoteIp : DEFAULT_FALLBACK_IP;

        boolean hasTrustedCidrs = hasValidEntries(trustedProxyCidrs);
        if (hasTrustedCidrs) {
            // 物理直连来源不在可信代理网段内：坚决忽略任何客户端伪造代理头，直接返回物理对端 IP
            if (!StringUtils.hasText(directRemoteIp) || !IpMatcher.matchesAny(directRemoteIp, trustedProxyCidrs)) {
                return safeDirectIp;
            }
            return resolveFromTrustedCidrChain(request.getHeaders(), safeDirectIp, trustedProxyCidrs);
        }

        // 2. 未配置可信代理 CIDR 时，回退可信代理跳数模式；trustedProxyCount <= 0 直接返回物理对端 IP
        if (trustedProxyCount <= 0) {
            return safeDirectIp;
        }

        HttpHeaders headers = request.getHeaders();
        List<String> xffHops = extractValidForwardedHops(headers);
        if (!xffHops.isEmpty()) {
            int totalHops = xffHops.size();
            int targetIndex = Math.max(0, totalHops - trustedProxyCount);
            return xffHops.get(targetIndex);
        }

        String realIp = extractValidSingleHeaderIp(headers, GatewayConstants.X_REAL_IP);
        if (realIp != null) {
            return realIp;
        }

        return safeDirectIp;
    }

    /**
     * 判断请求的物理连接对端是否属于可信代理（供 HTTPS 判定与反代同源 CORS 判定复用）
     */
    public static boolean isFromTrustedProxy(@Nullable ServerHttpRequest request,
                                             int trustedProxyCount,
                                             @Nullable Collection<String> trustedProxyCidrs) {
        if (request == null) {
            return false;
        }
        if (hasValidEntries(trustedProxyCidrs)) {
            String directRemoteIp = extractDirectRemoteIp(request);
            return StringUtils.hasText(directRemoteIp) && IpMatcher.matchesAny(directRemoteIp, trustedProxyCidrs);
        }
        return trustedProxyCount > 0;
    }

    private static String resolveFromTrustedCidrChain(HttpHeaders headers,
                                                      String safeDirectIp,
                                                      Collection<String> trustedProxyCidrs) {
        List<String> xffHops = extractValidForwardedHops(headers);
        if (!xffHops.isEmpty()) {
            // 从最右端向最左端遍历，逐一剥离属于可信反代网段的代理跳，首个非可信代理 IP 即为真实客户端 IP
            for (int i = xffHops.size() - 1; i >= 0; i--) {
                String candidate = xffHops.get(i);
                if (!IpMatcher.matchesAny(candidate, trustedProxyCidrs)) {
                    return candidate;
                }
            }
            // 若整条链路均为可信代理（如内网网关自调），返回最左侧可信跳
            return xffHops.get(0);
        }

        String realIp = extractValidSingleHeaderIp(headers, GatewayConstants.X_REAL_IP);
        if (realIp != null) {
            return realIp;
        }
        return safeDirectIp;
    }

    /**
     * 提取请求的直接对端 IP（剥离端口与 IPv6 Scope ID 如 %eth0）
     */
    @Nullable
    public static String extractDirectRemoteIp(@Nullable ServerHttpRequest request) {
        if (request == null) {
            return null;
        }
        InetSocketAddress remoteAddress = request.getRemoteAddress();
        if (remoteAddress != null && remoteAddress.getAddress() != null) {
            String hostAddr = remoteAddress.getAddress().getHostAddress();
            return cleanIpCandidate(hostAddr);
        }
        return null;
    }

    /**
     * 提取并过滤代理链中的有效数字 IP 跳（优先 X-Forwarded-For，为空时回退 X-Original-Forwarded-For）
     */
    private static List<String> extractValidForwardedHops(HttpHeaders headers) {
        List<String> hops = parseValidIpList(headers.get(GatewayConstants.X_FORWARDED_FOR));
        if (!hops.isEmpty()) {
            return hops;
        }
        return parseValidIpList(headers.get(GatewayConstants.X_ORIGINAL_FORWARDED_FOR));
    }

    private static List<String> parseValidIpList(@Nullable List<String> headerLines) {
        List<String> hops = new ArrayList<>();
        if (headerLines == null || headerLines.isEmpty()) {
            return hops;
        }
        for (String rawHeader : headerLines) {
            if (!StringUtils.hasText(rawHeader)) {
                continue;
            }
            String[] segments = rawHeader.split(",");
            for (String segment : segments) {
                String cleaned = cleanIpCandidate(segment);
                if (cleaned != null && IpMatcher.isValidIpLiteral(cleaned)) {
                    hops.add(cleaned);
                }
            }
        }
        return hops;
    }

    @Nullable
    private static String extractValidSingleHeaderIp(HttpHeaders headers, String headerName) {
        String raw = headers.getFirst(headerName);
        String cleaned = cleanIpCandidate(raw);
        if (cleaned != null && IpMatcher.isValidIpLiteral(cleaned)) {
            return cleaned;
        }
        return null;
    }

    @Nullable
    private static String cleanIpCandidate(@Nullable String raw) {
        if (!StringUtils.hasText(raw)) {
            return null;
        }
        String trimmed = raw.trim();
        if ("unknown".equalsIgnoreCase(trimmed)) {
            return null;
        }
        String stripped = stripPort(trimmed);
        if (!StringUtils.hasText(stripped)) {
            return null;
        }
        int scopeIdx = stripped.indexOf('%');
        if (scopeIdx >= 0) {
            stripped = stripped.substring(0, scopeIdx).trim();
        }
        return StringUtils.hasText(stripped) ? stripped : null;
    }

    private static boolean hasValidEntries(@Nullable Collection<String> items) {
        if (items == null || items.isEmpty()) {
            return false;
        }
        for (String item : items) {
            if (StringUtils.hasText(item)) {
                return true;
            }
        }
        return false;
    }

    /**
     * 去除 IP 字符串末尾携带的合法数字端口号（如 {@code 192.168.1.1:8080} 或 {@code [::1]:8080}）
     * <p>若冒号后并非合法数字端口（如 {@code 1.2.3.4:abc}），不执行错误截断，交由后续 IP 字面量校验拒收。</p>
     */
    public static String stripPort(String ip) {
        if (!StringUtils.hasText(ip)) {
            return ip;
        }
        String trimmed = ip.trim();
        // 1. IPv6 括号带端口或纯括号格式 [::1]:8080 或 [::1]
        if (trimmed.startsWith("[")) {
            int closeBracket = trimmed.indexOf(']');
            if (closeBracket > 1) {
                if (closeBracket == trimmed.length() - 1) {
                    return trimmed.substring(1, closeBracket);
                }
                if (trimmed.charAt(closeBracket + 1) == ':' && isNumericPort(trimmed.substring(closeBracket + 2))) {
                    return trimmed.substring(1, closeBracket);
                }
            }
            return trimmed;
        }
        // 2. IPv4 带端口格式 1.2.3.4:8080（恰好包含一个冒号、包含点号且后段为合法数字端口）
        int colonIndex = trimmed.indexOf(':');
        if (colonIndex > 0 && trimmed.indexOf(':', colonIndex + 1) < 0 && trimmed.contains(".")) {
            String portPart = trimmed.substring(colonIndex + 1);
            if (isNumericPort(portPart)) {
                return trimmed.substring(0, colonIndex);
            }
        }
        return trimmed;
    }

    private static boolean isNumericPort(String portPart) {
        if (portPart == null || portPart.isEmpty() || portPart.length() > 5) {
            return false;
        }
        int val = 0;
        for (int i = 0; i < portPart.length(); i++) {
            char c = portPart.charAt(i);
            if (c < '0' || c > '9') {
                return false;
            }
            val = val * 10 + (c - '0');
        }
        return val >= 1 && val <= 65535;
    }
}
