package io.github.atengk.cloud.feign.filter;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.atengk.boot.core.code.CommonResultCode;
import io.github.atengk.boot.core.context.TenantContextHolder;
import io.github.atengk.boot.core.context.UserContextHolder;
import io.github.atengk.boot.core.model.Result;
import io.github.atengk.cloud.feign.constant.FeignHeaderConstants;
import io.github.atengk.cloud.feign.metrics.FeignMetricsManager;
import io.github.atengk.cloud.feign.properties.AtengFeignContextProperties;
import io.github.atengk.cloud.feign.properties.AtengFeignProperties;
import io.github.atengk.cloud.feign.spi.SameTokenProvider;
import io.github.atengk.cloud.feign.support.FeignContextHeaderSupport;
import io.github.atengk.cloud.feign.support.FeignSeataPropagationSupport;
import io.github.atengk.cloud.feign.support.FeignTrafficPropagationSupport;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.context.i18n.LocaleContext;
import org.springframework.context.i18n.LocaleContextHolder;
import org.springframework.core.env.Environment;
import org.springframework.lang.Nullable;
import org.springframework.util.AntPathMatcher;
import org.springframework.util.StringUtils;
import org.springframework.web.filter.OncePerRequestFilter;
import org.springframework.web.util.UriUtils;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Enumeration;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * Feign Servlet 入站全链路上下文对称还原与零信任纵深防穿透过滤器
 * <p>
 * 1. 零信任防穿透：开启 {@code check-same-token=true} 时兼容校验三标头（{@code Same-Token} / {@code SA-SAME-TOKEN} / {@code SAME_TOKEN}），
 * 内置路径穿越白名单防卫与 Fail-Closed 401 拦截并上报指标；
 * 2. 入站安全校验：严格对齐 {@code TraceFilter} / {@code GatewayTraceFilter} 校验 {@code X-Trace-Id}（64 字符白名单与 W3C {@code traceparent} 回退，绝不覆写前置安全链路号）；
 * 对非法格式、控制字符或多值冲突的 {@code X-Tenant-Id} 执行 HTTP 400 Fail-Fast 阻断；对 {@code X-Ignore-Tenant=true} 执行三态 Fail-Closed 防卫；
 * 3. 对称无损还原：还原四维上下文（通过 {@code UserContextHolder.capturePrevious()} 保护外层 RunAs 栈）、对齐 {@code ateng-cloud-traffic} 动态标头的灰度三元组、
 * {@code Accept-Language} 语种上下文及 Seata 全局事务 XID，并在 {@code finally} 块 100% 确定性恢复前态快照；
 * 4. 动态配置热更感知：持有外层 {@link AtengFeignProperties} 动态读取上下文配置。
 * </p>
 *
 * @author Ateng
 * @since 2026-11-12
 */
public class FeignContextWebFilter extends OncePerRequestFilter {

    private static final Logger log = LoggerFactory.getLogger(FeignContextWebFilter.class);
    private static final AntPathMatcher PATH_MATCHER = new AntPathMatcher();
    private static final String TRAFFIC_FILTER_BEAN_ATTR = "trafficContextFilter" + OncePerRequestFilter.ALREADY_FILTERED_SUFFIX;
    private static final String TRAFFIC_FILTER_CLASS_ATTR =
            "io.github.atengk.cloud.traffic.filter.TrafficContextFilter" + OncePerRequestFilter.ALREADY_FILTERED_SUFFIX;

    @Nullable
    private final AtengFeignProperties rootProperties;
    private final AtengFeignContextProperties fallbackProperties;
    @Nullable
    private final SameTokenProvider sameTokenProvider;
    private final ObjectMapper objectMapper;
    @Nullable
    private final FeignMetricsManager metricsManager;
    @Nullable
    private final Environment environment;

    /**
     * 构造 Feign 入站上下文还原与 Same-Token 防穿透过滤器（向后兼容构造器）
     *
     * @param properties        上下文传播配置属性
     * @param sameTokenProvider 零信任内部凭据校验提供器（可为空；开启校验但为空时执行 Fail-Closed 拒绝）
     * @param objectMapper      JSON 序列化器，用于输出标准 {@link Result} 错误响应体
     */
    public FeignContextWebFilter(AtengFeignContextProperties properties,
                                 @Nullable SameTokenProvider sameTokenProvider,
                                 @Nullable ObjectMapper objectMapper) {
        this.rootProperties = null;
        this.fallbackProperties = properties != null ? properties : new AtengFeignContextProperties();
        this.sameTokenProvider = sameTokenProvider;
        this.objectMapper = objectMapper != null ? objectMapper : new ObjectMapper().findAndRegisterModules();
        this.metricsManager = null;
        this.environment = null;
    }

    /**
     * 构造支持热更感知、指标联动与跨模块流量配置对齐的 Feign 入站过滤器
     *
     * @param rootProperties    Feign 全局根配置属性
     * @param sameTokenProvider 零信任内部凭据校验提供器
     * @param objectMapper      JSON 序列化器
     * @param metricsManager    Feign 指标管理器（可选）
     * @param environment       Spring 环境对象（可选，用于对齐 {@code ateng.cloud.traffic.header-name}）
     */
    public FeignContextWebFilter(AtengFeignProperties rootProperties,
                                 @Nullable SameTokenProvider sameTokenProvider,
                                 @Nullable ObjectMapper objectMapper,
                                 @Nullable FeignMetricsManager metricsManager,
                                 @Nullable Environment environment) {
        this.rootProperties = rootProperties;
        this.fallbackProperties = new AtengFeignContextProperties();
        this.sameTokenProvider = sameTokenProvider;
        this.objectMapper = objectMapper != null ? objectMapper : new ObjectMapper().findAndRegisterModules();
        this.metricsManager = metricsManager;
        this.environment = environment;
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request,
                                    HttpServletResponse response,
                                    FilterChain filterChain) throws ServletException, IOException {
        AtengFeignContextProperties contextProps = resolveContextProperties();

        SameTokenCheckOutcome tokenOutcome = verifySameTokenIfRequired(request, response, contextProps);
        if (!tokenOutcome.allowed()) {
            return;
        }

        if (!contextProps.isInboundEnabled()) {
            filterChain.doFilter(request, response);
            return;
        }

        // 严格校验入站 X-Tenant-Id（拒绝控制字符、多值冲突与非法字符），阻断租户混淆与头注入
        TenantHeaderValidation tenantValidation = validateInboundTenantHeader(request);
        if (!tenantValidation.valid()) {
            log.warn("[FEIGN-SECURITY] 拒绝非法入站 X-Tenant-Id 标头 [{} {}]: {}",
                    request.getMethod(), request.getRequestURI(), tenantValidation.errorMessage());
            writeErrorResponse(response, HttpServletResponse.SC_BAD_REQUEST,
                    CommonResultCode.BAD_REQUEST, tenantValidation.errorMessage());
            return;
        }

        InboundSnapshot previousSnapshot = capturePreviousSnapshot(contextProps);
        FeignSeataPropagationSupport.BindSnapshot seataBindSnapshot = null;
        boolean localeOverridden = false;
        try {
            InboundApplyOutcome outcome = applyInboundContext(
                    request, previousSnapshot, contextProps, tokenOutcome.verified(), tenantValidation.tenantId());
            seataBindSnapshot = outcome.seataBindSnapshot();
            localeOverridden = outcome.localeOverridden();
            filterChain.doFilter(request, response);
        } finally {
            restorePreviousSnapshot(previousSnapshot, seataBindSnapshot, localeOverridden);
        }
    }

    private AtengFeignContextProperties resolveContextProperties() {
        if (rootProperties != null && rootProperties.getContext() != null) {
            return rootProperties.getContext();
        }
        return fallbackProperties;
    }

    private SameTokenCheckOutcome verifySameTokenIfRequired(HttpServletRequest request,
                                                            HttpServletResponse response,
                                                            AtengFeignContextProperties contextProps) throws IOException {
        if (!contextProps.isCheckSameToken() || isExcludedPath(request, contextProps)) {
            return SameTokenCheckOutcome.passUnverified();
        }

        String token = extractValidHeader(request, FeignHeaderConstants.SAME_TOKEN);
        if (token == null) {
            token = extractValidHeader(request, FeignHeaderConstants.SA_SAME_TOKEN);
        }
        if (token == null) {
            token = extractValidHeader(request, FeignHeaderConstants.SAME_TOKEN_UPPER);
        }

        if (token == null) {
            recordSameTokenRejected("missing");
            log.warn("[FEIGN-SECURITY] 零信任防穿透拦截: 请求 [{} {}] 未携带合法 Same-Token 受信凭据",
                    request.getMethod(), request.getRequestURI());
            writeErrorResponse(response, HttpServletResponse.SC_UNAUTHORIZED,
                    CommonResultCode.UNAUTHORIZED, "微服务内部调用未携带合法 Same-Token 受信凭据，拒绝非法访问");
            return SameTokenCheckOutcome.rejected();
        }

        if (sameTokenProvider == null) {
            recordSameTokenRejected("no_provider");
            log.warn("[FEIGN-SECURITY] 已开启入站 Same-Token 校验但未装配 SameTokenProvider，安全拒绝访问 [{} {}]",
                    request.getMethod(), request.getRequestURI());
            writeErrorResponse(response, HttpServletResponse.SC_UNAUTHORIZED,
                    CommonResultCode.UNAUTHORIZED, "未装配内部 Same-Token 校验提供器，拒绝非法访问");
            return SameTokenCheckOutcome.rejected();
        }

        boolean valid;
        try {
            valid = sameTokenProvider.isValidSameToken(token);
        } catch (Exception e) {
            recordSameTokenRejected("provider_error");
            log.warn("[FEIGN-SECURITY] 入站 Same-Token 校验执行异常: {}", e.getMessage());
            writeErrorResponse(response, HttpServletResponse.SC_UNAUTHORIZED,
                    CommonResultCode.UNAUTHORIZED, "微服务内部调用 Same-Token 凭据校验异常，拒绝非法访问");
            return SameTokenCheckOutcome.rejected();
        }

        if (!valid) {
            recordSameTokenRejected("invalid");
            log.warn("[FEIGN-SECURITY] 零信任防穿透拦截: 请求 [{} {}] 携带的 Same-Token 凭据校验无效",
                    request.getMethod(), request.getRequestURI());
            writeErrorResponse(response, HttpServletResponse.SC_UNAUTHORIZED,
                    CommonResultCode.UNAUTHORIZED, "微服务内部调用 Same-Token 凭据校验无效或已过期，拒绝非法访问");
            return SameTokenCheckOutcome.rejected();
        }
        return SameTokenCheckOutcome.passVerified();
    }

    private void recordSameTokenRejected(String reason) {
        if (metricsManager != null) {
            metricsManager.recordSameTokenRejected(reason);
        }
    }

    private TenantHeaderValidation validateInboundTenantHeader(HttpServletRequest request) {
        Enumeration<String> headers = request.getHeaders(FeignHeaderConstants.TENANT_ID);
        if (headers == null) {
            return TenantHeaderValidation.valid(null);
        }
        Set<String> distinctValues = new LinkedHashSet<>();
        while (headers.hasMoreElements()) {
            String raw = headers.nextElement();
            if (raw == null) {
                continue;
            }
            if (FeignContextHeaderSupport.containsControlChars(raw)) {
                return TenantHeaderValidation.invalid("请求头 X-Tenant-Id 包含非法控制字符");
            }
            String trimmed = raw.trim();
            if (trimmed.isEmpty() || "null".equalsIgnoreCase(trimmed)) {
                continue;
            }
            if (!FeignContextHeaderSupport.isValidTenantId(trimmed)) {
                return TenantHeaderValidation.invalid("请求头 X-Tenant-Id 格式非法");
            }
            distinctValues.add(trimmed);
            if (distinctValues.size() > 1) {
                return TenantHeaderValidation.invalid("请求头 X-Tenant-Id 存在多值冲突");
            }
        }
        return TenantHeaderValidation.valid(distinctValues.isEmpty() ? null : distinctValues.iterator().next());
    }

    private boolean isExcludedPath(HttpServletRequest request, AtengFeignContextProperties contextProps) {
        List<String> excludePaths = contextProps.getExcludePaths();
        if (excludePaths == null || excludePaths.isEmpty()) {
            return false;
        }
        if (hasUnsafePathInput(request)) {
            log.warn("[FEIGN-SECURITY] 检测到疑似路径穿越或畸形矩阵路径，拒绝匹配白名单豁免: URI=[{}]",
                    request.getRequestURI());
            return false;
        }
        String path = resolveNormalizedRequestPath(request);
        if (!StringUtils.hasText(path)) {
            return false;
        }
        for (String pattern : excludePaths) {
            if (StringUtils.hasText(pattern) && PATH_MATCHER.match(pattern.trim(), path)) {
                return true;
            }
        }
        return false;
    }

    private boolean hasUnsafePathInput(HttpServletRequest request) {
        return containsUnsafePathOrEncoding(request.getRequestURI())
                || containsUnsafePathOrEncoding(request.getServletPath())
                || containsUnsafePathOrEncoding(request.getPathInfo());
    }

    private boolean containsUnsafePathOrEncoding(String rawPath) {
        if (!StringUtils.hasText(rawPath)) {
            return false;
        }
        if (containsUnsafeTokens(rawPath)) {
            return true;
        }
        String current = rawPath;
        for (int i = 0; i < 2; i++) {
            String decoded;
            try {
                decoded = UriUtils.decode(current, StandardCharsets.UTF_8);
            } catch (IllegalArgumentException e) {
                return true;
            }
            if (containsUnsafeTokens(decoded)) {
                return true;
            }
            if (decoded.equals(current)) {
                break;
            }
            current = decoded;
        }
        return false;
    }

    private boolean containsUnsafeTokens(String path) {
        if (path == null) {
            return false;
        }
        String lower = path.toLowerCase(Locale.ROOT);
        return path.indexOf('\0') >= 0
                || lower.contains("%00")
                || path.indexOf('\\') >= 0
                || lower.contains("%5c")
                || path.indexOf(';') >= 0
                || lower.contains("%3b")
                || lower.contains("..")
                || lower.contains("%2e%2e")
                || lower.contains("%2e.")
                || lower.contains(".%2e");
    }

    private String resolveNormalizedRequestPath(HttpServletRequest request) {
        String servletPath = request.getServletPath();
        String pathInfo = request.getPathInfo();
        String candidate;
        if (StringUtils.hasText(servletPath)) {
            candidate = StringUtils.hasText(pathInfo) ? servletPath + pathInfo : servletPath;
        } else {
            String uri = request.getRequestURI();
            String contextPath = request.getContextPath();
            if (StringUtils.hasText(contextPath) && uri != null && uri.startsWith(contextPath)) {
                candidate = uri.substring(contextPath.length());
            } else {
                candidate = uri;
            }
            if (!StringUtils.hasText(candidate)) {
                candidate = "/";
            }
        }
        String collapsed = candidate.replaceAll("/{2,}", "/");
        return StringUtils.cleanPath(collapsed);
    }

    private void writeErrorResponse(HttpServletResponse response,
                                    int httpStatus,
                                    CommonResultCode resultCode,
                                    String message) throws IOException {
        if (!response.isCommitted()) {
            response.setStatus(httpStatus);
            response.setContentType("application/json;charset=UTF-8");
            response.setCharacterEncoding(StandardCharsets.UTF_8.name());
            Result<Void> errorResult = Result.failure(resultCode, message);
            response.getWriter().write(objectMapper.writeValueAsString(errorResult));
            response.getWriter().flush();
        }
    }

    private InboundSnapshot capturePreviousSnapshot(AtengFeignContextProperties contextProps) {
        LocaleContext previousLocale = contextProps.isPropagateLocale()
                ? LocaleContextHolder.getLocaleContext()
                : null;
        return new InboundSnapshot(
                MDC.get(FeignHeaderConstants.MDC_TRACE_ID),
                MDC.get(FeignHeaderConstants.TRACE_ID),
                UserContextHolder.capturePrevious(),
                TenantContextHolder.capturePrevious(),
                FeignTrafficPropagationSupport.getSnapshot(),
                FeignTrafficPropagationSupport.captureInboundSnapshot(),
                previousLocale
        );
    }

    private InboundApplyOutcome applyInboundContext(HttpServletRequest request,
                                                    InboundSnapshot previous,
                                                    AtengFeignContextProperties contextProps,
                                                    boolean sameTokenVerified,
                                                    @Nullable String validatedTenantId) {
        // 1. 还原分布式链路 Trace ID（严格校验 64 字符安全白名单，非法时绝不覆写前置 TraceFilter 生成的安全链路号）
        String resolvedTraceId = resolveSafeInboundTraceId(request, previous);
        if (resolvedTraceId != null) {
            MDC.put(FeignHeaderConstants.MDC_TRACE_ID, resolvedTraceId);
            MDC.put(FeignHeaderConstants.TRACE_ID, resolvedTraceId);
        }

        // 2. 还原当前登录用户 ID
        String userId = FeignContextHeaderSupport.normalizeBounded(
                request.getHeader(FeignHeaderConstants.USER_ID),
                FeignContextHeaderSupport.MAX_HEADER_VALUE_LENGTH);
        if (userId != null) {
            UserContextHolder.setUserId(userId);
        }

        // 3. 还原多租户 ID 与受三态 Fail-Closed 保护的忽略租户标记
        if (validatedTenantId != null) {
            TenantContextHolder.setTenantId(validatedTenantId);
        }
        String ignoreTenant = extractValidHeader(request, FeignHeaderConstants.IGNORE_TENANT);
        if ("true".equalsIgnoreCase(ignoreTenant)) {
            if (isInboundIgnoreTenantAllowed(contextProps, sameTokenVerified)) {
                TenantContextHolder.setIgnoreTenant(true);
            } else {
                log.warn("[FEIGN-SECURITY] 拒绝未受信任入站请求通过 X-Ignore-Tenant=true 跳过多租户隔离 [{} {}] "
                                + "（需开启 check-same-token=true 验真或显式配置 allow-inbound-ignore-tenant=true）",
                        request.getMethod(), request.getRequestURI());
            }
        }

        // 4. 还原灰度流量染色标签与泳道元数据（对齐 ateng-cloud-traffic 动态标头名与前置 TrafficContextFilter 安全裁决）
        applyTrafficInboundContext(request, previous.prevTrafficSnapshot());

        // 5. 还原国际化语种上下文（Accept-Language -> LocaleContextHolder）
        boolean localeOverridden = false;
        if (contextProps.isPropagateLocale()) {
            Locale resolvedLocale = FeignContextHeaderSupport.parseLocale(
                    request.getHeader(FeignHeaderConstants.ACCEPT_LANGUAGE));
            if (resolvedLocale != null) {
                LocaleContextHolder.setLocale(resolvedLocale);
                localeOverridden = true;
            }
        }

        // 6. 还原并绑定 Seata 全局事务 XID
        String inboundXid = FeignContextHeaderSupport.normalizeBounded(
                request.getHeader(FeignHeaderConstants.TX_XID),
                FeignContextHeaderSupport.MAX_HEADER_VALUE_LENGTH);
        FeignSeataPropagationSupport.BindSnapshot seataBindSnapshot = FeignSeataPropagationSupport.bind(inboundXid);

        return new InboundApplyOutcome(seataBindSnapshot, localeOverridden);
    }

    private String resolveSafeInboundTraceId(HttpServletRequest request, InboundSnapshot previous) {
        String rawTraceId = request.getHeader(FeignHeaderConstants.TRACE_ID);
        if (rawTraceId != null && !rawTraceId.isBlank()) {
            String trimmed = rawTraceId.trim();
            if (FeignContextHeaderSupport.isValidTraceId(trimmed)) {
                return trimmed;
            }
            if (!"null".equalsIgnoreCase(trimmed)) {
                log.warn("[FEIGN-SECURITY] 丢弃非法入站 X-Trace-Id 标头（长度超限或含非法字符），保留既有链路号");
            }
            return null;
        }
        // 回退解析严格 W3C traceparent（仅当本线程尚无前置 TraceFilter 建立的 MDC traceId 时补充，绝不覆写既有安全链路号）
        if (StringUtils.hasText(previous.prevMdcTraceId())) {
            return null;
        }
        String traceparent = request.getHeader(FeignHeaderConstants.W3C_TRACEPARENT);
        return FeignContextHeaderSupport.extractTraceIdFromTraceparent(traceparent);
    }

    private boolean isInboundIgnoreTenantAllowed(AtengFeignContextProperties contextProps, boolean sameTokenVerified) {
        Boolean explicit = contextProps.getAllowInboundIgnoreTenant();
        if (explicit != null) {
            return explicit;
        }
        return sameTokenVerified;
    }

    private void applyTrafficInboundContext(HttpServletRequest request,
                                            FeignTrafficPropagationSupport.TrafficSnapshot prevTrafficSnapshot) {
        String trafficHeaderName = FeignTrafficPropagationSupport.resolveTrafficHeaderName(environment);
        String trafficTag = FeignContextHeaderSupport.normalizeBounded(
                request.getHeader(trafficHeaderName), FeignContextHeaderSupport.MAX_HEADER_VALUE_LENGTH);
        if (trafficTag == null && !FeignHeaderConstants.TRAFFIC_TAG.equalsIgnoreCase(trafficHeaderName)) {
            trafficTag = FeignContextHeaderSupport.normalizeBounded(
                    request.getHeader(FeignHeaderConstants.TRAFFIC_TAG), FeignContextHeaderSupport.MAX_HEADER_VALUE_LENGTH);
        }
        String trafficLane = FeignContextHeaderSupport.normalizeBounded(
                request.getHeader(FeignHeaderConstants.TRAFFIC_LANE), FeignContextHeaderSupport.MAX_HEADER_VALUE_LENGTH);
        String trafficRule = FeignContextHeaderSupport.normalizeBounded(
                request.getHeader(FeignHeaderConstants.TRAFFIC_RULE), FeignContextHeaderSupport.MAX_HEADER_VALUE_LENGTH);

        boolean trafficFilterExecuted = isTrafficContextFilterExecuted(request);
        String prevTag = prevTrafficSnapshot != null ? prevTrafficSnapshot.tag() : null;
        String prevLane = prevTrafficSnapshot != null ? prevTrafficSnapshot.laneName() : null;
        String prevRule = prevTrafficSnapshot != null ? prevTrafficSnapshot.matchedRule() : null;

        if (trafficFilterExecuted) {
            // 若前置 TrafficContextFilter 已剥离非法标签或关闭流量治理（prevTag == null），严禁重新激活原始 Header
            if (prevTag != null) {
                String effectiveLane = trafficLane != null ? trafficLane : prevLane;
                String effectiveRule = trafficRule != null ? trafficRule : prevRule;
                FeignTrafficPropagationSupport.TrafficSnapshot effectiveSnapshot =
                        new FeignTrafficPropagationSupport.TrafficSnapshot(prevTag, effectiveLane, effectiveRule);
                if (trafficLane != null || trafficRule != null) {
                    FeignTrafficPropagationSupport.restore(effectiveSnapshot);
                } else {
                    FeignTrafficPropagationSupport.syncMdc(effectiveSnapshot);
                }
            }
        } else if (trafficTag != null) {
            // 入站请求显式携带新流量标签时完整以入站头为准，绝不混入入站前线程残留的旧泳道/规则
            FeignTrafficPropagationSupport.restore(
                    new FeignTrafficPropagationSupport.TrafficSnapshot(trafficTag, trafficLane, trafficRule));
        } else if (trafficLane != null || trafficRule != null) {
            String effectiveLane = trafficLane != null ? trafficLane : prevLane;
            String effectiveRule = trafficRule != null ? trafficRule : prevRule;
            FeignTrafficPropagationSupport.restore(
                    new FeignTrafficPropagationSupport.TrafficSnapshot(prevTag, effectiveLane, effectiveRule));
        }
    }

    private boolean isTrafficContextFilterExecuted(HttpServletRequest request) {
        return request.getAttribute(TRAFFIC_FILTER_BEAN_ATTR) != null
                || request.getAttribute(TRAFFIC_FILTER_CLASS_ATTR) != null;
    }

    private void restorePreviousSnapshot(InboundSnapshot snapshot,
                                         FeignSeataPropagationSupport.BindSnapshot seataBindSnapshot,
                                         boolean localeOverridden) {
        FeignSeataPropagationSupport.unbind(seataBindSnapshot);
        if (snapshot == null) {
            return;
        }
        if (localeOverridden) {
            if (snapshot.prevLocaleContext() != null) {
                LocaleContextHolder.setLocaleContext(snapshot.prevLocaleContext());
            } else {
                LocaleContextHolder.resetLocaleContext();
            }
        }
        FeignTrafficPropagationSupport.restoreInboundSnapshot(snapshot.prevTrafficInboundSnapshot());
        TenantContextHolder.restore(snapshot.prevTenantSnapshot());
        UserContextHolder.restore(snapshot.prevUserSnapshot());
        restoreMdcKey(FeignHeaderConstants.MDC_TRACE_ID, snapshot.prevMdcTraceId());
        restoreMdcKey(FeignHeaderConstants.TRACE_ID, snapshot.prevHeaderMdcTraceId());
    }

    private void restoreMdcKey(String key, String previousValue) {
        if (previousValue != null) {
            MDC.put(key, previousValue);
        } else {
            MDC.remove(key);
        }
    }

    private String extractValidHeader(HttpServletRequest request, String headerName) {
        return FeignContextHeaderSupport.normalize(request.getHeader(headerName));
    }

    private record SameTokenCheckOutcome(boolean allowed, boolean verified) {
        private static SameTokenCheckOutcome passVerified() {
            return new SameTokenCheckOutcome(true, true);
        }

        private static SameTokenCheckOutcome passUnverified() {
            return new SameTokenCheckOutcome(true, false);
        }

        private static SameTokenCheckOutcome rejected() {
            return new SameTokenCheckOutcome(false, false);
        }
    }

    private record TenantHeaderValidation(boolean valid, @Nullable String tenantId, @Nullable String errorMessage) {
        private static TenantHeaderValidation valid(@Nullable String tenantId) {
            return new TenantHeaderValidation(true, tenantId, null);
        }

        private static TenantHeaderValidation invalid(String errorMessage) {
            return new TenantHeaderValidation(false, null, errorMessage);
        }
    }

    private record InboundApplyOutcome(FeignSeataPropagationSupport.BindSnapshot seataBindSnapshot,
                                       boolean localeOverridden) {
    }

    private record InboundSnapshot(
            String prevMdcTraceId,
            String prevHeaderMdcTraceId,
            UserContextHolder.UserSnapshot prevUserSnapshot,
            TenantContextHolder.TenantSnapshot prevTenantSnapshot,
            FeignTrafficPropagationSupport.TrafficSnapshot prevTrafficSnapshot,
            FeignTrafficPropagationSupport.InboundTrafficSnapshot prevTrafficInboundSnapshot,
            @Nullable LocaleContext prevLocaleContext
    ) {
    }
}
