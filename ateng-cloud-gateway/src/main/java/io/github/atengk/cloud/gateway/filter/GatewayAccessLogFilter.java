package io.github.atengk.cloud.gateway.filter;

import cn.dev33.satoken.SaManager;
import cn.dev33.satoken.stp.StpLogic;
import cn.dev33.satoken.stp.StpUtil;
import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import io.github.atengk.cloud.gateway.metrics.GatewayMetricsManager;
import io.github.atengk.cloud.gateway.properties.AtengGatewayAccessLogProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewaySecurityProperties;
import io.github.atengk.cloud.gateway.support.GatewayWsTicketSupport;
import io.github.atengk.cloud.gateway.util.ClientIpResolver;
import io.github.atengk.cloud.gateway.util.GatewayPathNormalizer;
import io.github.atengk.cloud.gateway.util.GatewayQuerySanitizer;
import io.github.atengk.cloud.gateway.util.GatewayResponseUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.cloud.gateway.route.Route;
import org.springframework.cloud.gateway.support.ServerWebExchangeUtils;
import org.springframework.core.Ordered;
import org.springframework.core.env.Environment;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatusCode;
import org.springframework.lang.Nullable;
import org.springframework.util.AntPathMatcher;
import org.springframework.util.PathMatcher;
import org.springframework.util.StringUtils;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;
import reactor.core.publisher.SignalType;

import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 网关轻量响应式访问日志审计与慢请求度量告警边缘 WebFilter
 *
 * <p>升阶至 {@link WebFilter} 边缘外层（{@link GatewayConstants#ORDER_ACCESS_LOG}），彻底消除与
 * {@code NettyRoutingFilter}/{@code ForwardRoutingFilter} 的 Order 撞车及早退/404/WS 审计盲区：
 * <ol>
 *     <li>采用单调时钟 {@link System#nanoTime()} 并写入 {@link GatewayConstants#ATTR_START_TIME}，免疫 NTP 回拨；</li>
 *     <li>采用 {@code response.beforeCommit} + {@code doFinally(signalType)} 单次触发双钩子（{@link AtomicBoolean} 幂等守卫）：
 *     即使异常由外层 {@code GatewayGlobalExceptionHandler} 写出，也能 100% 精准捕获最终 HTTP 状态码，客户端断连 {@code CANCEL} 记为 499 而绝不伪造 200；</li>
 *     <li>所有输出字段均经 {@link GatewayPathNormalizer#sanitizeForLog} 清洗防 CRLF 日志注入，并联动 {@link GatewayMetricsManager} 低基数上报。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class GatewayAccessLogFilter implements WebFilter, Ordered {

    private static final Logger log = LoggerFactory.getLogger(GatewayAccessLogFilter.class);

    private static final int CLIENT_CLOSED_REQUEST_STATUS = 499;
    private static final long DEFAULT_SLOW_THRESHOLD_MS = 3000L;

    private final AtengGatewayAccessLogProperties properties;
    @Nullable
    private final AtengGatewaySecurityProperties securityProperties;
    @Nullable
    private final Environment environment;
    @Nullable
    private final GatewayMetricsManager metricsManager;
    private final PathMatcher pathMatcher = new AntPathMatcher();
    private final Set<String> staticBaseTokenNames;
    private volatile MaskKeysSnapshot cachedMaskSnapshot;

    public GatewayAccessLogFilter(AtengGatewayAccessLogProperties properties) {
        this(properties, null, null, null);
    }

    public GatewayAccessLogFilter(AtengGatewayAccessLogProperties properties,
                                  @Nullable AtengGatewaySecurityProperties securityProperties) {
        this(properties, securityProperties, null, null);
    }

    public GatewayAccessLogFilter(AtengGatewayAccessLogProperties properties,
                                  @Nullable AtengGatewaySecurityProperties securityProperties,
                                  @Nullable Environment environment) {
        this(properties, securityProperties, environment, null);
    }

    public GatewayAccessLogFilter(AtengGatewayAccessLogProperties properties,
                                  @Nullable AtengGatewaySecurityProperties securityProperties,
                                  @Nullable Environment environment,
                                  @Nullable GatewayMetricsManager metricsManager) {
        this.properties = properties;
        this.securityProperties = securityProperties;
        this.environment = environment;
        this.metricsManager = metricsManager;
        this.staticBaseTokenNames = collectStaticBaseTokenNames(environment);
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        if (properties == null || !properties.isEnabled()) {
            return chain.filter(exchange);
        }

        String rawPath = exchange.getRequest().getPath().value();
        String matchPath = GatewayPathNormalizer.resolveNormalizedPath(exchange);
        if (isExcluded(matchPath) || isExcluded(rawPath)) {
            return chain.filter(exchange);
        }

        long startNanos = System.nanoTime();
        exchange.getAttributes().put(GatewayConstants.ATTR_START_TIME, startNanos);
        AtomicBoolean logged = new AtomicBoolean(false);
        exchange.getAttributes().put(GatewayConstants.ATTR_ACCESS_LOGGED, logged);

        // 主钩子：在响应正式提交前触发（涵盖正常路由、过滤器短路以及外层 GatewayGlobalExceptionHandler 写出的全部 4xx/5xx）
        exchange.getResponse().beforeCommit(() -> {
            if (logged.compareAndSet(false, true)) {
                long durationMs = elapsedMillis(startNanos);
                logAccess(exchange, rawPath, durationMs, SignalType.ON_COMPLETE);
            }
            return Mono.empty();
        });

        // 兜底钩子：处理客户端断连 CANCEL、空完成或未触发 beforeCommit 的异常链路（若 ON_ERROR 且响应未提交，留待外层异常处理器 beforeCommit 精准采集；非错误终止则即时记录）
        return chain.filter(exchange).doFinally(signalType -> {
            if (signalType == SignalType.ON_ERROR && !exchange.getResponse().isCommitted()) {
                // 等待外层 GatewayGlobalExceptionHandler 写响应时触发 beforeCommit 精确采样真实状态码
                return;
            }
            if (logged.compareAndSet(false, true)) {
                long durationMs = elapsedMillis(startNanos);
                logAccess(exchange, rawPath, durationMs, signalType);
            }
        });
    }

    private static long elapsedMillis(long startNanos) {
        return Math.max(0L, TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos));
    }

    /**
     * 判断当前路径是否在排除日志审计列表中（防御 null/空白规则防 NPE 击穿业务链路）
     */
    private boolean isExcluded(@Nullable String path) {
        if (!StringUtils.hasText(path)) {
            return false;
        }
        List<String> excludePaths = properties.getExcludePaths();
        if (excludePaths == null || excludePaths.isEmpty()) {
            return false;
        }
        for (String pattern : excludePaths) {
            if (!StringUtils.hasText(pattern)) {
                continue;
            }
            try {
                if (pathMatcher.match(pattern.trim(), path)) {
                    return true;
                }
            } catch (Throwable ignored) {
                // 旁路隔离，绝不因异常规则阻断请求
            }
        }
        return false;
    }

    /**
     * 输出结构化脱敏防注入访问日志、慢请求告警并上报低基数指标
     */
    private void logAccess(ServerWebExchange exchange, String rawPath, long durationMs, SignalType signalType) {
        try {
            HttpMethod httpMethod = exchange.getRequest().getMethod();
            String method = httpMethod != null ? GatewayPathNormalizer.sanitizeForLog(httpMethod.name(), 16) : "UNKNOWN";
            String safePath = GatewayPathNormalizer.sanitizeForLog(rawPath, 256);

            HttpStatusCode statusCode = exchange.getResponse().getStatusCode();
            int status;
            if (statusCode != null) {
                status = statusCode.value();
            } else if (signalType == SignalType.CANCEL) {
                status = CLIENT_CLOSED_REQUEST_STATUS;
            } else if (signalType == SignalType.ON_ERROR) {
                status = 500;
            } else {
                status = 200;
            }

            String clientIp = (String) exchange.getAttributes().get(GatewayConstants.ATTR_CLIENT_IP);
            if (!StringUtils.hasText(clientIp)) {
                int proxyCount = securityProperties != null ? Math.max(0, securityProperties.getTrustedProxyCount()) : 1;
                List<String> proxyCidrs = securityProperties != null ? securityProperties.getTrustedProxyCidrs() : null;
                clientIp = ClientIpResolver.resolveClientIp(exchange.getRequest(), proxyCount, proxyCidrs);
            }
            String safeClientIp = GatewayPathNormalizer.sanitizeForLog(clientIp, 64);

            String userId = GatewayPathNormalizer.sanitizeForLog(
                    (String) exchange.getAttributes().get(GatewayConstants.ATTR_USER_ID), 64);
            String tenantId = GatewayPathNormalizer.sanitizeForLog(
                    (String) exchange.getAttributes().get(GatewayConstants.ATTR_TENANT_ID), 64);
            String trafficTag = GatewayPathNormalizer.sanitizeForLog(
                    (String) exchange.getAttributes().get(GatewayConstants.ATTR_TRAFFIC_TAG), 64);
            String signAppId = GatewayPathNormalizer.sanitizeForLog(
                    (String) exchange.getAttributes().get(GatewayConstants.ATTR_SIGN_APP_ID), 64);

            String routeId = "-";
            Object routeAttr = exchange.getAttributes().get(ServerWebExchangeUtils.GATEWAY_ROUTE_ATTR);
            if (routeAttr instanceof Route route && StringUtils.hasText(route.getId())) {
                routeId = GatewayPathNormalizer.sanitizeForLog(route.getId(), 64);
            }

            String resolvedTrace = GatewayResponseUtils.resolveSafeTraceId(exchange);
            String safeTraceId = StringUtils.hasText(resolvedTrace) ? resolvedTrace : "-";

            long slowThresholdMs = (properties.getSlowThreshold() != null && properties.getSlowThreshold().toMillis() > 0L)
                    ? properties.getSlowThreshold().toMillis()
                    : DEFAULT_SLOW_THRESHOLD_MS;
            boolean slow = durationMs >= slowThresholdMs;

            String querySuffix = properties.isIncludeQuery()
                    ? ", query=" + resolveSanitizedQuery(exchange)
                    : "";
            String uaSuffix = properties.isIncludeUserAgent()
                    ? ", ua=" + GatewayPathNormalizer.sanitizeForLog(
                            exchange.getRequest().getHeaders().getFirst(HttpHeaders.USER_AGENT), 128)
                    : "";

            if (slow) {
                log.warn("[ACCESS] SLOW REQUEST: method={}, path={}, routeId={}, status={}, signal={}, duration={}ms >= {}ms, ip={}, userId={}, tenantId={}, tag={}, signApp={}, traceId={}{}{}",
                        method, safePath, routeId, status, signalType, durationMs, slowThresholdMs,
                        safeClientIp, userId, tenantId, trafficTag, signAppId, safeTraceId, querySuffix, uaSuffix);
            } else if (status >= 500) {
                log.warn("[ACCESS] method={}, path={}, routeId={}, status={}, signal={}, duration={}ms, ip={}, userId={}, tenantId={}, tag={}, signApp={}, traceId={}{}{}",
                        method, safePath, routeId, status, signalType, durationMs,
                        safeClientIp, userId, tenantId, trafficTag, signAppId, safeTraceId, querySuffix, uaSuffix);
            } else {
                log.info("[ACCESS] method={}, path={}, routeId={}, status={}, signal={}, duration={}ms, ip={}, userId={}, tenantId={}, tag={}, signApp={}, traceId={}{}{}",
                        method, safePath, routeId, status, signalType, durationMs,
                        safeClientIp, userId, tenantId, trafficTag, signAppId, safeTraceId, querySuffix, uaSuffix);
            }

            GatewayMetricsManager manager = metricsManager != null ? metricsManager : GatewayMetricsManager.getActiveInstance();
            if (manager != null) {
                manager.recordRequest(method, status, durationMs, slow);
            }
        } catch (Throwable ignored) {
            // 绝对旁路隔离：访问日志永不向业务抛出异常
        }
    }

    /**
     * 响应式安全解析并脱敏当前请求的 Query 参数（绝对旁路隔离，防异常穿透）
     */
    private String resolveSanitizedQuery(ServerWebExchange exchange) {
        try {
            String rawQuery = exchange.getRequest().getURI().getRawQuery();
            return GatewayQuerySanitizer.sanitize(rawQuery, resolveEffectiveMaskKeys(), properties.getMaxQueryLength());
        } catch (Throwable t) {
            return GatewayQuerySanitizer.MALFORMED_QUERY;
        }
    }

    /**
     * 动态聚合自定义脱敏键、Sa-Token 全局令牌名、多账号体系衍生令牌名及 WS 短票据参数名（支持 Nacos 配置热更感知）
     */
    Collection<String> resolveEffectiveMaskKeys() {
        String runtimeGlobalToken = GatewayWsTicketSupport.resolveSaManagerTokenNameSafely();
        int stpLogicSignature = computeStpLogicSignature();
        int configSignature = computeDynamicConfigSignature();

        MaskKeysSnapshot snapshot = cachedMaskSnapshot;
        if (snapshot != null
                && Objects.equals(snapshot.globalTokenName(), runtimeGlobalToken)
                && snapshot.stpLogicSignature() == stpLogicSignature
                && snapshot.configSignature() == configSignature) {
            return snapshot.maskKeys();
        }

        Set<String> allBaseTokenNames = new LinkedHashSet<>(staticBaseTokenNames);
        if (StringUtils.hasText(runtimeGlobalToken)) {
            allBaseTokenNames.add(runtimeGlobalToken.trim());
        }

        Set<String> allLoginTypes = collectDynamicLoginTypes(securityProperties);
        Set<String> mergedKeys = new LinkedHashSet<>(allBaseTokenNames);
        if (properties != null && properties.getMaskKeys() != null) {
            for (String key : properties.getMaskKeys()) {
                if (StringUtils.hasText(key)) {
                    mergedKeys.add(key.trim());
                }
            }
        }
        if (securityProperties != null
                && securityProperties.getWsTicket() != null
                && securityProperties.getWsTicket().getParamNames() != null) {
            for (String paramName : securityProperties.getWsTicket().getParamNames()) {
                if (StringUtils.hasText(paramName)) {
                    mergedKeys.add(paramName.trim());
                }
            }
        }
        collectRegisteredStpLogicKeys(mergedKeys, allLoginTypes);

        for (String loginType : allLoginTypes) {
            if (!StringUtils.hasText(loginType) || StpUtil.TYPE.equals(loginType)) {
                continue;
            }
            for (String baseTokenName : allBaseTokenNames) {
                mergedKeys.add(baseTokenName + "-" + loginType);
            }
        }
        Set<String> immutable = Collections.unmodifiableSet(mergedKeys);
        cachedMaskSnapshot = new MaskKeysSnapshot(runtimeGlobalToken, stpLogicSignature, configSignature, immutable);
        return immutable;
    }

    private int computeDynamicConfigSignature() {
        int hash = 1;
        if (properties != null && properties.getMaskKeys() != null) {
            hash = 31 * hash + properties.getMaskKeys().hashCode();
        }
        if (securityProperties != null) {
            hash = 31 * hash + Objects.hashCode(securityProperties.getDefaultLoginType());
            if (securityProperties.getLoginTypeMappings() != null) {
                hash = 31 * hash + securityProperties.getLoginTypeMappings().keySet().hashCode();
            }
            if (securityProperties.getWsTicket() != null && securityProperties.getWsTicket().getParamNames() != null) {
                hash = 31 * hash + securityProperties.getWsTicket().getParamNames().hashCode();
            }
        }
        return hash;
    }

    private static Set<String> collectStaticBaseTokenNames(@Nullable Environment environment) {
        Set<String> baseTokenNames = new LinkedHashSet<>();
        String envTokenName = environment != null ? environment.getProperty("sa-token.token-name") : null;
        if (StringUtils.hasText(envTokenName)) {
            baseTokenNames.add(envTokenName.trim());
        }
        baseTokenNames.add(GatewayWsTicketSupport.DEFAULT_SATOKEN_NAME);
        return Collections.unmodifiableSet(baseTokenNames);
    }

    private static Set<String> collectDynamicLoginTypes(@Nullable AtengGatewaySecurityProperties securityProperties) {
        Set<String> loginTypes = new LinkedHashSet<>();
        if (securityProperties != null) {
            if (StringUtils.hasText(securityProperties.getDefaultLoginType())) {
                loginTypes.add(securityProperties.getDefaultLoginType().trim());
            }
            if (securityProperties.getLoginTypeMappings() != null) {
                for (String loginType : securityProperties.getLoginTypeMappings().keySet()) {
                    if (StringUtils.hasText(loginType)) {
                        loginTypes.add(loginType.trim());
                    }
                }
            }
        }
        return loginTypes;
    }

    private static int computeStpLogicSignature() {
        try {
            if (SaManager.stpLogicMap == null || SaManager.stpLogicMap.isEmpty()) {
                return 0;
            }
            int hash = 1;
            for (var entry : SaManager.stpLogicMap.entrySet()) {
                hash = 31 * hash + Objects.hashCode(entry.getKey());
                hash = 31 * hash + System.identityHashCode(entry.getValue());
            }
            return hash == 0 ? 1 : hash;
        } catch (Throwable ignored) {
            return 0;
        }
    }

    private static void collectRegisteredStpLogicKeys(Set<String> keys, Set<String> loginTypes) {
        try {
            if (SaManager.stpLogicMap == null || SaManager.stpLogicMap.isEmpty()) {
                return;
            }
            for (StpLogic logic : SaManager.stpLogicMap.values()) {
                if (logic == null) {
                    continue;
                }
                if (StringUtils.hasText(logic.getLoginType())) {
                    loginTypes.add(logic.getLoginType().trim());
                }
                try {
                    String logicTokenName = logic.getTokenName();
                    if (StringUtils.hasText(logicTokenName)) {
                        keys.add(logicTokenName.trim());
                    }
                } catch (Throwable ignored) {
                    // 忽略非完整初始化测试上下文中的令牌名读取异常
                }
            }
        } catch (Throwable ignored) {
            // 忽略 SaManager 未初始化场景
        }
    }

    private record MaskKeysSnapshot(String globalTokenName, int stpLogicSignature, int configSignature, Set<String> maskKeys) {
    }

    @Override
    public int getOrder() {
        return GatewayConstants.ORDER_ACCESS_LOG;
    }
}
