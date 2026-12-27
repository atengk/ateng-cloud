package io.github.atengk.cloud.sentinel.util;

import com.alibaba.csp.sentinel.adapter.spring.webmvc_v6x.callback.RequestOriginParser;
import com.alibaba.csp.sentinel.slots.block.AbstractRule;
import com.alibaba.csp.sentinel.slots.block.BlockException;
import com.alibaba.csp.sentinel.slots.block.authority.AuthorityException;
import com.alibaba.csp.sentinel.slots.block.degrade.DegradeException;
import com.alibaba.csp.sentinel.slots.block.flow.FlowException;
import com.alibaba.csp.sentinel.slots.block.flow.param.ParamFlowException;
import com.alibaba.csp.sentinel.slots.system.SystemBlockException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.boot.core.model.Result;
import io.github.atengk.boot.core.util.CidrMatcher;
import io.github.atengk.cloud.sentinel.code.SentinelResultCode;
import io.github.atengk.cloud.sentinel.properties.AtengSentinelProperties.BlockCodeMode;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.util.StringUtils;

import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.UndeclaredThrowableException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Enumeration;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;
import java.util.function.Predicate;

/**
 * Sentinel Servlet 运行时请求与阻断解析辅助工具类
 *
 * <p>内建对齐网关 {@code ClientIpResolver} 的防伪造客户端 IP 解析算法：支持可信代理 CIDR 网段白名单 Fail-Closed
 * 与自右向左跳数剥离双模解析，强制纯字节 IP 字面量校验并剥离端口与 IPv6 Scope ID。</p>
 *
 * @author Ateng
 * @since 2026-10-29
 */
public final class SentinelServletUtil {

    private static final Logger log = LoggerFactory.getLogger(SentinelServletUtil.class);

    public static final String HEADER_BLOCK_RULE = "X-Sentinel-Block-Rule";
    public static final String HEADER_RETRY_AFTER = "Retry-After";

    private static final String HEADER_X_FORWARDED_FOR = "X-Forwarded-For";
    private static final String HEADER_X_ORIGINAL_FORWARDED_FOR = "X-Original-Forwarded-For";
    private static final String HEADER_X_REAL_IP = "X-Real-IP";
    private static final int DEFAULT_TRUSTED_PROXY_COUNT = 1;

    private SentinelServletUtil() {
    }

    /**
     * 使用默认防伪造策略（{@code trustedProxyCount = 1}，自右向左剥离单层可信代理跳并做 IP 字面量强校验）解析客户端真实 IP
     *
     * @param request HTTP 请求对象
     * @return 规范化客户端真实 IP，无法解析时保底返回 {@code unknown}
     */
    public static String resolveClientIp(HttpServletRequest request) {
        return resolveClientIp(request, Collections.emptyList(), DEFAULT_TRUSTED_PROXY_COUNT);
    }

    /**
     * 结合可信代理 CIDR 白名单与可信代理跳数安全解析客户端真实 IP（对齐网关 {@code ClientIpResolver} 防欺诈契约）
     *
     * <ol>
     *     <li>当 {@code trustedProxyCidrs} 非空时进入<b>可信网段模式</b>：仅当物理对端 {@code remoteAddr} 命中 CIDR 白名单时才采信代理头，
     *     并自右向左剥离所有属于可信代理网段的跳；否则直接忽略伪造代理头返回物理对端 IP；</li>
     *     <li>当 {@code trustedProxyCidrs} 为空时进入<b>跳数回溯模式</b>：{@code trustedProxyCount <= 0} 时直接返回物理对端 IP，
     *     否则从有效代理链最右端倒推 {@code trustedProxyCount} 跳，封堵左侧 XFF 欺诈；</li>
     *     <li>所有候选 IP 均强制剥离合法数字端口与 IPv6 Scope ID 并经 {@link CidrMatcher} 纯字节校验，丢弃 {@code unknown}、域名与控制字符。</li>
     * </ol>
     *
     * @param request           HTTP 请求对象
     * @param trustedProxyCidrs 可信反向代理 IP/CIDR 白名单（可为空）
     * @param trustedProxyCount 前置可信反向代理层数（未配置白名单时生效）
     * @return 权威客户端真实 IP；无法解析时保底返回 {@code unknown}
     */
    public static String resolveClientIp(
            HttpServletRequest request,
            Collection<String> trustedProxyCidrs,
            int trustedProxyCount) {
        if (request == null) {
            return "unknown";
        }

        String directRemoteIp = extractValidIpCandidate(request.getRemoteAddr());
        String fallbackDirectIp = directRemoteIp != null ? directRemoteIp : "unknown";

        // 1. 可信代理 CIDR 白名单模式（Fail-Closed）
        if (hasValidEntries(trustedProxyCidrs)) {
            if (directRemoteIp == null || !CidrMatcher.matchesAny(directRemoteIp, trustedProxyCidrs)) {
                return fallbackDirectIp;
            }
            return resolveFromTrustedCidrChain(request, fallbackDirectIp, trustedProxyCidrs);
        }

        // 2. 可信代理跳数模式（<= 0 时不信任任何代理头）
        if (trustedProxyCount <= 0) {
            return fallbackDirectIp;
        }

        List<String> xffHops = extractValidForwardedHops(request);
        if (!xffHops.isEmpty()) {
            int targetIndex = Math.max(0, xffHops.size() - trustedProxyCount);
            return xffHops.get(targetIndex);
        }

        String realIp = extractValidIpCandidate(request.getHeader(HEADER_X_REAL_IP));
        if (realIp != null) {
            return realIp;
        }

        return fallbackDirectIp;
    }

    private static String resolveFromTrustedCidrChain(
            HttpServletRequest request,
            String fallbackDirectIp,
            Collection<String> trustedProxyCidrs) {
        List<String> xffHops = extractValidForwardedHops(request);
        if (!xffHops.isEmpty()) {
            for (int i = xffHops.size() - 1; i >= 0; i--) {
                String candidate = xffHops.get(i);
                if (!CidrMatcher.matchesAny(candidate, trustedProxyCidrs)) {
                    return candidate;
                }
            }
            return xffHops.get(0);
        }

        String realIp = extractValidIpCandidate(request.getHeader(HEADER_X_REAL_IP));
        if (realIp != null) {
            return realIp;
        }
        return fallbackDirectIp;
    }

    private static List<String> extractValidForwardedHops(HttpServletRequest request) {
        List<String> hops = parseValidIpHeaders(request, HEADER_X_FORWARDED_FOR);
        if (!hops.isEmpty()) {
            return hops;
        }
        return parseValidIpHeaders(request, HEADER_X_ORIGINAL_FORWARDED_FOR);
    }

    private static List<String> parseValidIpHeaders(HttpServletRequest request, String headerName) {
        List<String> hops = new ArrayList<>();
        Enumeration<String> headerValues = request.getHeaders(headerName);
        if (headerValues != null && headerValues.hasMoreElements()) {
            while (headerValues.hasMoreElements()) {
                appendValidIpSegments(headerValues.nextElement(), hops);
            }
        } else {
            appendValidIpSegments(request.getHeader(headerName), hops);
        }
        return hops;
    }

    private static void appendValidIpSegments(String rawHeader, List<String> target) {
        if (!StringUtils.hasText(rawHeader)) {
            return;
        }
        String[] segments = rawHeader.split(",");
        for (String segment : segments) {
            String valid = extractValidIpCandidate(segment);
            if (valid != null) {
                target.add(valid);
            }
        }
    }

    /**
     * 清洗并校验单个 IP 字面量（去除合法数字端口、IPv6 中括号与 Scope ID，纯字节校验零 DNS 阻塞）
     *
     * @param raw 原始 IP 字符串
     * @return 规范化有效 IP；非法字面量、{@code unknown} 或含控制字符时返回 {@code null}
     */
    public static String extractValidIpCandidate(String raw) {
        if (!StringUtils.hasText(raw)) {
            return null;
        }
        String trimmed = raw.trim();
        if ("unknown".equalsIgnoreCase(trimmed) || containsControlChar(trimmed)) {
            return null;
        }
        String stripped = stripPortStrictly(trimmed);
        if (!StringUtils.hasText(stripped)) {
            return null;
        }
        int scopeIdx = stripped.indexOf('%');
        if (scopeIdx >= 0) {
            stripped = stripped.substring(0, scopeIdx).trim();
        }
        if (!StringUtils.hasText(stripped) || stripped.indexOf('/') >= 0) {
            return null;
        }
        // 借助 CidrMatcher 纯字节自匹配校验字面量合法性（零 DNS 查询，自动兼容 IPv4 与 IPv6）
        return CidrMatcher.matches(stripped, stripped) ? stripped : null;
    }

    private static String stripPortStrictly(String ip) {
        if (ip.startsWith("[")) {
            int closeBracket = ip.indexOf(']');
            if (closeBracket > 1) {
                if (closeBracket == ip.length() - 1) {
                    return ip.substring(1, closeBracket);
                }
                if (ip.charAt(closeBracket + 1) == ':' && isNumericPort(ip.substring(closeBracket + 2))) {
                    return ip.substring(1, closeBracket);
                }
            }
            return ip;
        }
        int colonIndex = ip.indexOf(':');
        if (colonIndex > 0 && ip.indexOf(':', colonIndex + 1) < 0 && ip.contains(".")) {
            String portPart = ip.substring(colonIndex + 1);
            if (isNumericPort(portPart)) {
                return ip.substring(0, colonIndex);
            }
        }
        return ip;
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

    private static boolean containsControlChar(String text) {
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (c < 0x20 || c == 0x7F) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasValidEntries(Collection<String> items) {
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
     * 安全解析请求调用源，避免自定义 SPI 异常中断阻断响应写出
     */
    public static String resolveOriginSafely(RequestOriginParser originParser, HttpServletRequest request) {
        if (originParser == null || request == null) {
            return null;
        }
        try {
            String origin = originParser.parseOrigin(request);
            return StringUtils.hasText(origin) ? origin.trim() : null;
        } catch (Exception ex) {
            log.warn("Failed to resolve Sentinel request origin via RequestOriginParser: {}",
                    SentinelMaskingUtil.sanitizeForLog(ex.getMessage(), 256), ex);
            return null;
        }
    }

    /**
     * 从 MDC 提取当前链路追踪标识 (空白字符串归一为 {@code null})
     */
    public static String resolveTraceId() {
        String traceId = MDC.get("traceId");
        return StringUtils.hasText(traceId) ? traceId.trim() : null;
    }

    /**
     * 安全提取 {@link BlockException} 关联的规则资源名称（规避 Sentinel {@code getRule()} 在 rule 为 null 时抛出 NPE）
     *
     * @param ex              Sentinel 阻断异常
     * @param defaultResource 规则或资源名为空时的缺省资源名
     * @return 非空资源名称或缺省值
     */
    public static String resolveBlockResourceName(BlockException ex, String defaultResource) {
        if (ex != null) {
            try {
                AbstractRule rule = ex.getRule();
                if (rule != null && StringUtils.hasText(rule.getResource())) {
                    return rule.getResource().trim();
                }
            } catch (NullPointerException npe) {
                log.debug("BlockException rule is null when resolving resource name, fallback to '{}'",
                        SentinelMaskingUtil.sanitizeForLog(defaultResource, 128));
            }
        }
        return defaultResource;
    }

    /**
     * 根据阻断异常类型解析标准规则类型标识
     */
    public static String determineRuleType(BlockException e) {
        if (e instanceof FlowException) {
            return "FLOW";
        } else if (e instanceof DegradeException) {
            return "DEGRADE";
        } else if (e instanceof ParamFlowException) {
            return "PARAM_FLOW";
        } else if (e instanceof SystemBlockException) {
            return "SYSTEM";
        } else if (e instanceof AuthorityException) {
            return "AUTHORITY";
        }
        return "UNKNOWN";
    }

    /**
     * 根据阻断异常类型解析对应的强类型错误码
     */
    public static SentinelResultCode determineResultCode(BlockException e) {
        if (e instanceof FlowException) {
            return SentinelResultCode.FLOW_LIMIT;
        } else if (e instanceof DegradeException) {
            return SentinelResultCode.DEGRADE;
        } else if (e instanceof ParamFlowException) {
            return SentinelResultCode.PARAM_FLOW_LIMIT;
        } else if (e instanceof SystemBlockException) {
            return SentinelResultCode.SYSTEM_BLOCK;
        } else if (e instanceof AuthorityException) {
            return SentinelResultCode.AUTHORITY_BLOCK;
        }
        return SentinelResultCode.FLOW_LIMIT;
    }

    /**
     * 根据阻断异常类型解析对应的物理 HTTP 状态码
     */
    public static HttpStatus determineHttpStatus(BlockException e) {
        return determineHttpStatus(e, BlockCodeMode.SENTINEL_CODE);
    }

    /**
     * 根据阻断异常类型与口径模式解析对应的物理 HTTP 状态码
     *
     * @param e        阻断异常
     * @param codeMode 口径模式（{@code HTTP_STATUS} 模式下授权拦截对齐 HTTP 403）
     * @return 对应 HTTP 状态码
     */
    public static HttpStatus determineHttpStatus(BlockException e, BlockCodeMode codeMode) {
        return determineHttpStatus(determineResultCode(e), codeMode);
    }

    /**
     * 根据 Sentinel 强类型错误码解析标准规则类型标识
     */
    public static String determineRuleType(SentinelResultCode resultCode) {
        if (resultCode == null) {
            return "UNKNOWN";
        }
        return switch (resultCode) {
            case FLOW_LIMIT -> "FLOW";
            case DEGRADE -> "DEGRADE";
            case PARAM_FLOW_LIMIT -> "PARAM_FLOW";
            case SYSTEM_BLOCK -> "SYSTEM";
            case AUTHORITY_BLOCK -> "AUTHORITY";
        };
    }

    /**
     * 根据 Sentinel 强类型错误码解析对应的物理 HTTP 状态码
     */
    public static HttpStatus determineHttpStatus(SentinelResultCode resultCode) {
        return determineHttpStatus(resultCode, BlockCodeMode.SENTINEL_CODE);
    }

    /**
     * 根据 Sentinel 强类型错误码与口径模式解析对应的物理 HTTP 状态码
     */
    public static HttpStatus determineHttpStatus(SentinelResultCode resultCode, BlockCodeMode codeMode) {
        if (resultCode == SentinelResultCode.DEGRADE) {
            return HttpStatus.SERVICE_UNAVAILABLE;
        }
        if (resultCode == SentinelResultCode.AUTHORITY_BLOCK && codeMode == BlockCodeMode.HTTP_STATUS) {
            return HttpStatus.FORBIDDEN;
        }
        return HttpStatus.TOO_MANY_REQUESTS;
    }

    /**
     * 根据口径模式解析最终写入 JSON 响应体 {@code Result.code} 的数值编码
     */
    public static int resolveBodyResultCode(SentinelResultCode resultCode, HttpStatus targetStatus, BlockCodeMode codeMode) {
        if (codeMode == BlockCodeMode.HTTP_STATUS && targetStatus != null) {
            return targetStatus.value();
        }
        return resultCode != null ? resultCode.getCode() : HttpStatus.TOO_MANY_REQUESTS.value();
    }

    /**
     * 从 {@link BusinessException} 中解析关联的 {@link SentinelResultCode}
     *
     * @param ex 业务异常实例
     * @return 匹配的 {@link SentinelResultCode}，普通业务异常返回 {@code null}
     */
    public static SentinelResultCode resolveSentinelResultCode(BusinessException ex) {
        if (ex == null) {
            return null;
        }
        if (ex.getResultCode() instanceof SentinelResultCode sentinelCode) {
            return sentinelCode;
        }
        if (ex.getResultCode() == null && ex.getCode() != null) {
            for (SentinelResultCode candidate : SentinelResultCode.values()) {
                if (candidate.getCode().equals(ex.getCode())) {
                    return candidate;
                }
            }
        }
        return null;
    }

    /**
     * 递归从异常链与反射/动态代理包装异常中提取底层 {@link BlockException}（带环检测防死循环）
     */
    public static BlockException extractBlockException(Throwable throwable) {
        return (BlockException) findInCausalChain(throwable, BlockException.class::isInstance);
    }

    /**
     * 在异常因果链及反射/代理包装异常（{@link UndeclaredThrowableException}、{@link InvocationTargetException}）
     * 中按谓词查找首个匹配异常（带环检测防死循环）
     */
    public static Throwable findInCausalChain(Throwable throwable, Predicate<Throwable> predicate) {
        if (throwable == null || predicate == null) {
            return null;
        }
        Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
        Throwable current = throwable;
        while (current != null && visited.add(current)) {
            if (predicate.test(current)) {
                return current;
            }
            Throwable next = current.getCause();
            if (next == null && current instanceof UndeclaredThrowableException ute) {
                next = ute.getUndeclaredThrowable();
            } else if (next == null && current instanceof InvocationTargetException ite) {
                next = ite.getTargetException();
            }
            current = next;
        }
        return null;
    }

    /**
     * 构造标准阻断响应 HTTP 响应头（{@code X-Sentinel-Block-Rule} 与可选 {@code Retry-After}）
     *
     * @param ruleType   规则类型标识（如 FLOW、DEGRADE）
     * @param retryAfter 退避等待时长（小于等于 0 时不写入 {@code Retry-After}）
     * @return 标准 {@link HttpHeaders}
     */
    public static HttpHeaders createBlockHeaders(String ruleType, Duration retryAfter) {
        HttpHeaders headers = new HttpHeaders();
        headers.set(HEADER_BLOCK_RULE, StringUtils.hasText(ruleType) ? ruleType : "UNKNOWN");
        if (retryAfter != null && !retryAfter.isNegative() && !retryAfter.isZero()) {
            long retryAfterSeconds = retryAfter.toSeconds();
            if (retryAfterSeconds > 0) {
                headers.set(HEADER_RETRY_AFTER, String.valueOf(retryAfterSeconds));
            }
        }
        return headers;
    }

    /**
     * 将阻断或受管降级响应（HTTP 状态码、阻断响应头与 JSON {@link Result} 报文）安全写出至 {@link HttpServletResponse}
     *
     * @param response     Servlet 响应对象
     * @param objectMapper JSON 序列化器
     * @param statusCode   目标 HTTP 状态码
     * @param headers      预装配阻断响应头
     * @param body         统一响应体
     * @throws IOException 响应输出流写出失败时抛出
     */
    public static void writeBlockJsonResponse(
            HttpServletResponse response,
            ObjectMapper objectMapper,
            int statusCode,
            HttpHeaders headers,
            Result<Void> body) throws IOException {
        if (response == null || response.isCommitted()) {
            return;
        }
        response.setStatus(statusCode);
        if (headers != null) {
            headers.forEach((name, values) -> {
                if (values != null && !values.isEmpty()) {
                    response.setHeader(name, values.get(0));
                }
            });
        }
        response.setContentType(MediaType.APPLICATION_JSON_VALUE);
        response.setCharacterEncoding(StandardCharsets.UTF_8.name());
        ObjectMapper safeMapper = objectMapper != null ? objectMapper : new ObjectMapper();
        response.getWriter().write(safeMapper.writeValueAsString(body));
        response.getWriter().flush();
    }

    /**
     * 根据 {@link SentinelResultCode} 构造等价阻断异常供计数器按规则维度归类统计
     */
    public static BlockException createBlockExceptionForResultCode(
            SentinelResultCode resultCode,
            String resource,
            String message) {
        String safeResource = StringUtils.hasText(resource) ? resource : "unknown";
        String safeMessage = StringUtils.hasText(message) ? message : safeResource;
        if (resultCode == null) {
            return new DegradeException(safeResource, safeMessage);
        }
        return switch (resultCode) {
            case FLOW_LIMIT -> new FlowException(safeResource, safeMessage);
            case DEGRADE -> new DegradeException(safeResource, safeMessage);
            case PARAM_FLOW_LIMIT -> new ParamFlowException(safeResource, safeMessage);
            case SYSTEM_BLOCK -> new SystemBlockException(safeResource, safeMessage);
            case AUTHORITY_BLOCK -> new AuthorityException(safeResource, safeMessage);
        };
    }
}
