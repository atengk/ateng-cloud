package io.github.atengk.cloud.gateway.filter;

import cn.dev33.satoken.SaManager;
import cn.dev33.satoken.stp.StpLogic;
import cn.dev33.satoken.stp.StpUtil;
import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import io.github.atengk.cloud.gateway.properties.AtengGatewayAccessLogProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewaySecurityProperties;
import io.github.atengk.cloud.gateway.support.GatewayWsTicketSupport;
import io.github.atengk.cloud.gateway.util.ClientIpResolver;
import io.github.atengk.cloud.gateway.util.GatewayQuerySanitizer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.core.Ordered;
import org.springframework.core.env.Environment;
import org.springframework.http.HttpStatusCode;
import org.springframework.util.AntPathMatcher;
import org.springframework.util.PathMatcher;
import org.springframework.util.StringUtils;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * 网关轻量响应式访问日志审计与慢请求度量告警全局过滤器
 *
 * <p>核心治理语义：
 * 1. 采用 Reactor {@code doFinally} 零阻塞异步度量请求往返耗时；
 * 2. 结构化单行输出 {@code [ACCESS]} 核心指标（方法、URI、状态码、耗时、真实 IP、userId、traceId）；
 * 3. 针对超过慢请求阈值（默认 3s）的接口打印 WARN 级别慢请求告警。</p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class GatewayAccessLogFilter implements GlobalFilter, Ordered {

    private static final Logger log = LoggerFactory.getLogger(GatewayAccessLogFilter.class);

    private final AtengGatewayAccessLogProperties properties;
    private final AtengGatewaySecurityProperties securityProperties;
    private final Environment environment;
    private final PathMatcher pathMatcher = new AntPathMatcher();
    private final Set<String> staticBaseTokenNames;
    private final Set<String> staticLoginTypes;
    private final Set<String> staticMaskKeys;
    private volatile MaskKeysSnapshot cachedMaskSnapshot;

    public GatewayAccessLogFilter(AtengGatewayAccessLogProperties properties) {
        this(properties, null, null);
    }

    public GatewayAccessLogFilter(AtengGatewayAccessLogProperties properties,
                                  AtengGatewaySecurityProperties securityProperties) {
        this(properties, securityProperties, null);
    }

    public GatewayAccessLogFilter(AtengGatewayAccessLogProperties properties,
                                  AtengGatewaySecurityProperties securityProperties,
                                  Environment environment) {
        this.properties = properties;
        this.securityProperties = securityProperties;
        this.environment = environment;
        this.staticBaseTokenNames = collectStaticBaseTokenNames(environment);
        this.staticLoginTypes = collectStaticLoginTypes(securityProperties);
        this.staticMaskKeys = buildStaticMaskKeys(properties, securityProperties, staticBaseTokenNames, staticLoginTypes);
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, GatewayFilterChain chain) {
        if (properties == null || !properties.isEnabled()) {
            return chain.filter(exchange);
        }

        String path = exchange.getRequest().getPath().value();
        if (isExcluded(path)) {
            return chain.filter(exchange);
        }

        long startTime = System.currentTimeMillis();

        return chain.filter(exchange).doFinally(signalType -> {
            long duration = System.currentTimeMillis() - startTime;
            logAccess(exchange, path, duration);
        });
    }

    /**
     * 判断当前路径是否在排除日志审计列表中
     */
    private boolean isExcluded(String path) {
        List<String> excludePaths = properties.getExcludePaths();
        if (excludePaths == null || excludePaths.isEmpty()) {
            return false;
        }
        for (String pattern : excludePaths) {
            if (pathMatcher.match(pattern, path)) {
                return true;
            }
        }
        return false;
    }

    /**
     * 输出结构化访问日志与慢请求告警
     */
    private void logAccess(ServerWebExchange exchange, String path, long duration) {
        String method = exchange.getRequest().getMethod().name();
        HttpStatusCode statusCode = exchange.getResponse().getStatusCode();
        int status = statusCode != null ? statusCode.value() : 200;

        String clientIp = (String) exchange.getAttributes().get(GatewayConstants.ATTR_CLIENT_IP);
        if (!StringUtils.hasText(clientIp)) {
            clientIp = ClientIpResolver.resolveClientIp(exchange.getRequest(), 1);
        }

        String userId = (String) exchange.getAttributes().get(GatewayConstants.ATTR_USER_ID);
        if (!StringUtils.hasText(userId)) {
            userId = "-";
        }

        String traceId = (String) exchange.getAttributes().get(GatewayConstants.ATTR_TRACE_ID);
        if (!StringUtils.hasText(traceId)) {
            traceId = exchange.getRequest().getHeaders().getFirst(GatewayConstants.X_TRACE_ID);
        }

        long slowThresholdMs = properties.getSlowThreshold() != null
                ? properties.getSlowThreshold().toMillis()
                : 3000L;

        String querySuffix = properties.isIncludeQuery()
                ? ", query=" + resolveSanitizedQuery(exchange)
                : "";

        if (duration >= slowThresholdMs) {
            log.warn("[ACCESS] SLOW REQUEST: method={}, path={}, status={}, duration={}ms > {}ms, ip={}, userId={}, traceId={}{}",
                    method, path, status, duration, slowThresholdMs, clientIp, userId, traceId, querySuffix);
        } else {
            log.info("[ACCESS] method={}, path={}, status={}, duration={}ms, ip={}, userId={}, traceId={}{}",
                    method, path, status, duration, clientIp, userId, traceId, querySuffix);
        }
    }

    /**
     * 响应式安全解析并脱敏当前请求的 Query 参数 (绝对旁路隔离，防异常穿透)
     */
    private String resolveSanitizedQuery(ServerWebExchange exchange) {
        try {
            String rawQuery = exchange.getRequest().getURI().getRawQuery();
            return GatewayQuerySanitizer.sanitize(rawQuery, resolveEffectiveMaskKeys());
        } catch (Throwable t) {
            return GatewayQuerySanitizer.MALFORMED_QUERY;
        }
    }

    /**
     * 聚合自定义脱敏键、Sa-Token 全局令牌名、多账号体系衍生令牌名及 WS 短票据参数名（静态配置一次预构 + 运行态轻量缓存）
     */
    Collection<String> resolveEffectiveMaskKeys() {
        String runtimeGlobalToken = GatewayWsTicketSupport.resolveSaManagerTokenNameSafely();
        int stpLogicSignature = computeStpLogicSignature();
        if (runtimeGlobalToken == null && stpLogicSignature == 0) {
            return staticMaskKeys;
        }
        MaskKeysSnapshot snapshot = cachedMaskSnapshot;
        if (snapshot != null
                && Objects.equals(snapshot.globalTokenName(), runtimeGlobalToken)
                && snapshot.stpLogicSignature() == stpLogicSignature) {
            return snapshot.maskKeys();
        }

        Set<String> mergedKeys = new LinkedHashSet<>(staticMaskKeys);
        Set<String> allBaseTokenNames = new LinkedHashSet<>(staticBaseTokenNames);
        if (StringUtils.hasText(runtimeGlobalToken)) {
            allBaseTokenNames.add(runtimeGlobalToken);
            mergedKeys.add(runtimeGlobalToken);
        }

        Set<String> allLoginTypes = new LinkedHashSet<>(staticLoginTypes);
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
        cachedMaskSnapshot = new MaskKeysSnapshot(runtimeGlobalToken, stpLogicSignature, immutable);
        return immutable;
    }

    private static Set<String> collectStaticBaseTokenNames(Environment environment) {
        Set<String> baseTokenNames = new LinkedHashSet<>();
        String envTokenName = environment != null ? environment.getProperty("sa-token.token-name") : null;
        if (StringUtils.hasText(envTokenName)) {
            baseTokenNames.add(envTokenName.trim());
        }
        baseTokenNames.add(GatewayWsTicketSupport.DEFAULT_SATOKEN_NAME);
        return Collections.unmodifiableSet(baseTokenNames);
    }

    private static Set<String> collectStaticLoginTypes(AtengGatewaySecurityProperties securityProperties) {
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
        return Collections.unmodifiableSet(loginTypes);
    }

    private static Set<String> buildStaticMaskKeys(AtengGatewayAccessLogProperties properties,
                                                     AtengGatewaySecurityProperties securityProperties,
                                                     Set<String> baseTokenNames,
                                                     Set<String> loginTypes) {
        Set<String> keys = new LinkedHashSet<>();
        if (properties != null && properties.getMaskKeys() != null) {
            for (String key : properties.getMaskKeys()) {
                if (StringUtils.hasText(key)) {
                    keys.add(key.trim());
                }
            }
        }
        if (securityProperties != null
                && securityProperties.getWsTicket() != null
                && securityProperties.getWsTicket().getParamNames() != null) {
            for (String paramName : securityProperties.getWsTicket().getParamNames()) {
                if (StringUtils.hasText(paramName)) {
                    keys.add(paramName.trim());
                }
            }
        }
        keys.addAll(baseTokenNames);
        for (String loginType : loginTypes) {
            if (!StringUtils.hasText(loginType) || StpUtil.TYPE.equals(loginType)) {
                continue;
            }
            for (String baseTokenName : baseTokenNames) {
                keys.add(baseTokenName + "-" + loginType);
            }
        }
        return Collections.unmodifiableSet(keys);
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

    private record MaskKeysSnapshot(String globalTokenName, int stpLogicSignature, Set<String> maskKeys) {
    }

    @Override
    public int getOrder() {
        return GatewayConstants.ORDER_ACCESS_LOG;
    }
}
