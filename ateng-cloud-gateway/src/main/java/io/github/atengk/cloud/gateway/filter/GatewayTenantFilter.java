package io.github.atengk.cloud.gateway.filter;

import io.github.atengk.boot.core.code.CommonResultCode;
import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import io.github.atengk.cloud.gateway.metrics.GatewayMetricsManager;
import io.github.atengk.cloud.gateway.properties.AtengGatewayTenantProperties;
import io.github.atengk.cloud.gateway.spi.GatewayTenantSwitchValidator;
import io.github.atengk.cloud.gateway.util.GatewayPathNormalizer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.core.Ordered;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.lang.Nullable;
import org.springframework.util.AntPathMatcher;
import org.springframework.util.StringUtils;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.List;
import java.util.regex.Pattern;

/**
 * 多租户入站解析与防跨越隔离全局过滤器
 *
 * <p>置于网关集中鉴权之后的下游管道（{@link GatewayConstants#ORDER_TENANT}）：
 * <ul>
 *     <li><b>鉴权优先原则</b>：已登录认证会话强制使用登录态/Token 载荷绑定的真实 {@code tenantId}
 *     以单值覆盖出站标头，彻底杜绝恶意客户端伪造或串改租户标头引发的多租户数据泄露；</li>
 *     <li><b>平台超管受控切换（默认 Fail-Closed）</b>：仅当显式开启 {@code allow-super-admin-switch=true}、会话具备超管身份、
 *     未被租户锁死（如 WS 短票据/签名锁定/RunAs）且满足平台租户白名单或自定义 {@link GatewayTenantSwitchValidator}（带超时防挂起）
 *     校验时，才允许切换至不同于当前会话租户的目标租户；</li>
 *     <li><b>受控开放解析</b>：未登录的开放/白名单流量，当 {@code allow-header=true} 或规范路径命中
 *     {@code allow-header-paths} 时才允许读取入站标头，强制执行全控制字符检查（含 {@code \t}）、多值冲突拒绝、
 *     禁用 {@code "null"} 与格式校验后双写属性和单值出站头；未命中规则时坚决剥离置空，实现零信任防线。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class GatewayTenantFilter implements GlobalFilter, Ordered {

    private static final Logger log = LoggerFactory.getLogger(GatewayTenantFilter.class);

    private static final Pattern TENANT_ID_PATTERN = Pattern.compile("^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$");
    private static final AntPathMatcher ANT_PATH_MATCHER = new AntPathMatcher();
    private static final Duration DEFAULT_SWITCH_VALIDATE_TIMEOUT = Duration.ofSeconds(3);
    private static final int MAX_LOG_VALUE_LENGTH = 128;

    private final AtengGatewayTenantProperties tenantProperties;
    @Nullable
    private final GatewayTenantSwitchValidator switchValidator;
    @Nullable
    private final GatewayMetricsManager metricsManager;

    public GatewayTenantFilter(AtengGatewayTenantProperties tenantProperties) {
        this(tenantProperties, (GatewayTenantSwitchValidator) null, null);
    }

    public GatewayTenantFilter(AtengGatewayTenantProperties tenantProperties,
                               ObjectProvider<GatewayTenantSwitchValidator> switchValidatorProvider) {
        this(tenantProperties, switchValidatorProvider != null ? switchValidatorProvider.getIfAvailable() : null, null);
    }

    public GatewayTenantFilter(AtengGatewayTenantProperties tenantProperties,
                               @Nullable GatewayTenantSwitchValidator switchValidator) {
        this(tenantProperties, switchValidator, null);
    }

    public GatewayTenantFilter(AtengGatewayTenantProperties tenantProperties,
                               @Nullable GatewayTenantSwitchValidator switchValidator,
                               @Nullable GatewayMetricsManager metricsManager) {
        this.tenantProperties = tenantProperties;
        this.switchValidator = switchValidator;
        this.metricsManager = metricsManager;
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, GatewayFilterChain chain) {
        String headerName = (tenantProperties != null && StringUtils.hasText(tenantProperties.getHeaderName()))
                ? tenantProperties.getHeaderName().trim()
                : GatewayConstants.X_TENANT_ID;

        // 1. 提取由登录态或验签阶段解析出的受信任租户与认证状态（鉴权优先原则）
        String authenticatedTenantId = exchange.getAttribute(GatewayConstants.ATTR_TENANT_ID);
        boolean isAuthenticated = Boolean.TRUE.equals(exchange.getAttribute(GatewayConstants.ATTR_AUTHENTICATED))
                || StringUtils.hasText(exchange.getAttribute(GatewayConstants.ATTR_USER_ID))
                || StringUtils.hasText(authenticatedTenantId);

        if (isAuthenticated) {
            if (!Boolean.TRUE.equals(exchange.getAttribute(GatewayConstants.ATTR_TENANT_LOCKED))
                    && canSuperAdminSwitch(exchange, authenticatedTenantId)) {
                String requestedTenantId;
                try {
                    requestedTenantId = resolveRequestedTenantId(exchange, headerName);
                } catch (BusinessException ex) {
                    recordBlocked("tenant_invalid", 400);
                    return Mono.error(ex);
                }
                if (StringUtils.hasText(requestedTenantId)) {
                    String trimmedTarget = requestedTenantId.trim();
                    // 目标租户与当前会话租户一致时无需触发跨租户切换校验，避免 header-sanitize 关闭时产生无谓自切换
                    if (!StringUtils.hasText(authenticatedTenantId)
                            || !trimmedTarget.equals(authenticatedTenantId.trim())) {
                        return handleSuperAdminTenantSwitch(
                                exchange, chain, headerName, authenticatedTenantId, trimmedTarget);
                    }
                }
            }
            return applyAuthenticatedTenantHeader(exchange, chain, headerName, authenticatedTenantId);
        }

        // 2. 未登录/开放/白名单流量受控解析（allowHeader 与 allowHeaderPaths 取并集）
        boolean allowHeader = tenantProperties != null
                && (tenantProperties.isAllowHeader()
                || matchesAllowHeaderPath(exchange, tenantProperties.getAllowHeaderPaths()));
        if (allowHeader) {
            return handleAnonymousAllowedTenantHeader(exchange, chain, headerName);
        }
        // 未命中放行规则时，确保未登录请求绝对不得携带伪造的 X-Tenant-Id
        return stripTenantHeaderAndContinue(exchange, chain, headerName);
    }

    /**
     * 判断当前请求规范路径是否命中匿名租户头放行白名单
     *
     * @param exchange         当前响应式请求上下文
     * @param allowHeaderPaths Ant 路径模式白名单
     * @return 是否命中任一有效模式
     */
    public static boolean matchesAllowHeaderPath(ServerWebExchange exchange, List<String> allowHeaderPaths) {
        if (exchange == null || allowHeaderPaths == null || allowHeaderPaths.isEmpty()) {
            return false;
        }
        String path = GatewayPathNormalizer.resolveNormalizedPath(exchange);
        for (String pattern : allowHeaderPaths) {
            if (StringUtils.hasText(pattern) && ANT_PATH_MATCHER.match(pattern.trim(), path)) {
                return true;
            }
        }
        return false;
    }

    private Mono<Void> handleAnonymousAllowedTenantHeader(ServerWebExchange exchange,
                                                          GatewayFilterChain chain,
                                                          String headerName) {
        List<String> rawValues = exchange.getRequest().getHeaders().get(headerName);
        if (rawValues == null || rawValues.isEmpty()) {
            return chain.filter(exchange);
        }
        String cleanTenantId;
        try {
            cleanTenantId = extractConsistentTenantHeader(rawValues, headerName, exchange);
        } catch (BusinessException ex) {
            recordBlocked("tenant_invalid", 400);
            return Mono.error(ex);
        }
        if (cleanTenantId == null) {
            return stripTenantHeaderAndContinue(exchange, chain, headerName);
        }
        if (!isValidTenantIdFormat(cleanTenantId)) {
            log.warn("网关拦截非法格式的匿名租户请求头: tenantId=[{}], path=[{}]",
                    sanitizeForLog(cleanTenantId), sanitizeForLog(GatewayPathNormalizer.resolveNormalizedPath(exchange)));
            recordBlocked("tenant_invalid", 400);
            return Mono.error(badTenantFormatException());
        }
        final String normalizedTenantId = cleanTenantId;
        exchange.getAttributes().put(GatewayConstants.ATTR_TENANT_ID, normalizedTenantId);
        if (rawValues.size() == 1 && normalizedTenantId.equals(rawValues.get(0))) {
            return chain.filter(exchange);
        }
        // 使用 headers.set 强制覆盖为单值，顺带去除前后空白与同值重复头
        ServerHttpRequest mutatedRequest = exchange.getRequest().mutate()
                .headers(httpHeaders -> httpHeaders.set(headerName, normalizedTenantId))
                .build();
        return chain.filter(exchange.mutate().request(mutatedRequest).build());
    }

    @Nullable
    private String extractConsistentTenantHeader(List<String> rawValues,
                                                 String headerName,
                                                 ServerWebExchange exchange) {
        String cleanTenantId = null;
        for (String rawValue : rawValues) {
            if (rawValue == null) {
                continue;
            }
            if (GatewayPathNormalizer.containsControlChars(rawValue)) {
                log.warn("网关拦截含控制字符的租户请求头: tenantId=[{}], path=[{}]",
                        sanitizeForLog(rawValue), sanitizeForLog(GatewayPathNormalizer.resolveNormalizedPath(exchange)));
                throw badTenantFormatException();
            }
            String trimmed = rawValue.trim();
            if (trimmed.isEmpty()) {
                continue;
            }
            if (cleanTenantId == null) {
                cleanTenantId = trimmed;
            } else if (!cleanTenantId.equals(trimmed)) {
                log.warn("网关拦截多值冲突的租户请求头: header=[{}], path=[{}]",
                        sanitizeForLog(headerName), sanitizeForLog(GatewayPathNormalizer.resolveNormalizedPath(exchange)));
                throw badTenantFormatException();
            }
        }
        return cleanTenantId;
    }

    private Mono<Void> stripTenantHeaderAndContinue(ServerWebExchange exchange,
                                                    GatewayFilterChain chain,
                                                    String headerName) {
        if (exchange.getRequest().getHeaders().containsKey(headerName)) {
            ServerHttpRequest mutatedRequest = exchange.getRequest().mutate()
                    .headers(httpHeaders -> httpHeaders.remove(headerName))
                    .build();
            return chain.filter(exchange.mutate().request(mutatedRequest).build());
        }
        return chain.filter(exchange);
    }

    private Mono<Void> applyAuthenticatedTenantHeader(ServerWebExchange exchange,
                                                      GatewayFilterChain chain,
                                                      String headerName,
                                                      @Nullable String authenticatedTenantId) {
        if (StringUtils.hasText(authenticatedTenantId)) {
            String normalized = authenticatedTenantId.trim();
            ServerHttpRequest mutatedRequest = exchange.getRequest().mutate()
                    .headers(httpHeaders -> httpHeaders.set(headerName, normalized))
                    .build();
            return chain.filter(exchange.mutate().request(mutatedRequest).build());
        }
        return stripTenantHeaderAndContinue(exchange, chain, headerName);
    }

    private static BusinessException badTenantFormatException() {
        return new BusinessException(CommonResultCode.BAD_REQUEST, "非法租户标识格式");
    }

    private Mono<Void> handleSuperAdminTenantSwitch(ServerWebExchange exchange,
                                                    GatewayFilterChain chain,
                                                    String headerName,
                                                    @Nullable String sessionTenantId,
                                                    String targetTenantId) {
        String userId = exchange.getAttribute(GatewayConstants.ATTR_USER_ID);
        if (GatewayPathNormalizer.containsControlChars(targetTenantId) || !isValidTenantIdFormat(targetTenantId)) {
            log.warn("网关拦截非法格式的超管切换租户请求头: targetTenantId=[{}], userId=[{}]",
                    sanitizeForLog(targetTenantId), sanitizeForLog(userId));
            recordBlocked("tenant_invalid", 400);
            return Mono.error(badTenantFormatException());
        }
        if (switchValidator != null) {
            Duration timeout = resolveSwitchValidateTimeout();
            return Mono.defer(() -> {
                        Mono<Boolean> validation = switchValidator.validate(exchange, targetTenantId, sessionTenantId, userId);
                        return validation != null ? validation : Mono.just(Boolean.FALSE);
                    })
                    .timeout(timeout)
                    .defaultIfEmpty(Boolean.FALSE)
                    .onErrorResume(ex -> {
                        if (ex instanceof BusinessException || ex instanceof ResponseStatusException) {
                            return Mono.error(ex);
                        }
                        log.error("网关超管租户切换校验 SPI 异常或超时，触发 Fail-Closed: targetTenantId=[{}], sessionTenantId=[{}], userId=[{}], error=[{}]",
                                sanitizeForLog(targetTenantId), sanitizeForLog(sessionTenantId),
                                sanitizeForLog(userId), sanitizeForLog(ex.getMessage()));
                        recordBlocked("tenant_switch_error", 503);
                        return Mono.error(new BusinessException(
                                CommonResultCode.SERVICE_UNAVAILABLE, "租户切换校验服务暂时不可用", ex));
                    })
                    .flatMap(allowed -> {
                        if (!Boolean.TRUE.equals(allowed)) {
                            log.warn("网关超管租户切换未通过校验 SPI: targetTenantId=[{}], sessionTenantId=[{}], userId=[{}]",
                                    sanitizeForLog(targetTenantId), sanitizeForLog(sessionTenantId), sanitizeForLog(userId));
                            recordBlocked("tenant_switch_denied", 403);
                            return Mono.error(new BusinessException(CommonResultCode.FORBIDDEN, "无权切换或访问目标租户"));
                        }
                        return applySwitchedTenantHeader(exchange, chain, headerName, targetTenantId);
                    });
        }
        return applySwitchedTenantHeader(exchange, chain, headerName, targetTenantId);
    }

    private Mono<Void> applySwitchedTenantHeader(ServerWebExchange exchange,
                                                 GatewayFilterChain chain,
                                                 String headerName,
                                                 String targetTenantId) {
        exchange.getAttributes().put(GatewayConstants.ATTR_TENANT_ID, targetTenantId);
        ServerHttpRequest mutatedRequest = exchange.getRequest().mutate()
                .headers(httpHeaders -> httpHeaders.set(headerName, targetTenantId))
                .build();
        return chain.filter(exchange.mutate().request(mutatedRequest).build());
    }

    private boolean canSuperAdminSwitch(ServerWebExchange exchange, @Nullable String sessionTenantId) {
        if (tenantProperties == null || !tenantProperties.isAllowSuperAdminSwitch()) {
            return false;
        }
        if (!Boolean.TRUE.equals(exchange.getAttribute(GatewayConstants.ATTR_SUPER_ADMIN))) {
            return false;
        }
        return isPlatformTenantAllowed(
                tenantProperties.getPlatformTenantIds(),
                sessionTenantId,
                tenantProperties.isFailClosedWhenPlatformTenantsEmpty(),
                switchValidator != null);
    }

    private static boolean isPlatformTenantAllowed(@Nullable List<String> platformTenantIds,
                                                   @Nullable String sessionTenantId,
                                                   boolean failClosedWhenEmpty,
                                                   boolean hasSwitchValidator) {
        boolean hasConfiguredPlatformTenant = false;
        String normalizedSessionTenant = StringUtils.hasText(sessionTenantId) ? sessionTenantId.trim() : null;
        if (platformTenantIds != null && !platformTenantIds.isEmpty()) {
            for (String candidate : platformTenantIds) {
                if (!StringUtils.hasText(candidate)) {
                    continue;
                }
                hasConfiguredPlatformTenant = true;
                if (normalizedSessionTenant != null && candidate.trim().equals(normalizedSessionTenant)) {
                    return true;
                }
            }
        }
        if (hasConfiguredPlatformTenant) {
            return false;
        }
        // 未配置平台租户白名单时：已接入自定义 SPI 校验器或显式关闭 Fail-Closed 才放行进入切换校验，默认拒绝以防普通租户管理员越权
        return hasSwitchValidator || !failClosedWhenEmpty;
    }

    @Nullable
    private String resolveRequestedTenantId(ServerWebExchange exchange, String headerName) {
        String captured = exchange.getAttribute(GatewayConstants.ATTR_REQUESTED_TENANT_ID);
        if (captured != null) {
            if (GatewayPathNormalizer.containsControlChars(captured)) {
                throw badTenantFormatException();
            }
            return StringUtils.hasText(captured) ? captured.trim() : null;
        }
        List<String> rawValues = exchange.getRequest().getHeaders().get(headerName);
        if (rawValues == null || rawValues.isEmpty()) {
            return null;
        }
        return extractConsistentTenantHeader(rawValues, headerName, exchange);
    }

    private Duration resolveSwitchValidateTimeout() {
        Duration configured = tenantProperties != null ? tenantProperties.getSwitchValidateTimeout() : null;
        if (configured != null && !configured.isNegative() && !configured.isZero()) {
            return configured;
        }
        return DEFAULT_SWITCH_VALIDATE_TIMEOUT;
    }

    private void recordBlocked(String category, int statusCode) {
        GatewayMetricsManager manager = metricsManager != null
                ? metricsManager : GatewayMetricsManager.getActiveInstance();
        if (manager != null) {
            manager.recordSecurityBlocked(category, statusCode);
        }
    }

    private static String sanitizeForLog(@Nullable String value) {
        return GatewayPathNormalizer.sanitizeForLog(value, MAX_LOG_VALUE_LENGTH);
    }

    /**
     * 校验租户标识是否符合安全字符集并排除 {@code "null"}、{@code ".."} 与尾部点号
     */
    public static boolean isValidTenantIdFormat(@Nullable String tenantId) {
        if (!StringUtils.hasText(tenantId)) {
            return false;
        }
        if ("null".equalsIgnoreCase(tenantId) || tenantId.contains("..") || tenantId.endsWith(".")) {
            return false;
        }
        return TENANT_ID_PATTERN.matcher(tenantId).matches();
    }

    @Override
    public int getOrder() {
        return GatewayConstants.ORDER_TENANT;
    }
}
