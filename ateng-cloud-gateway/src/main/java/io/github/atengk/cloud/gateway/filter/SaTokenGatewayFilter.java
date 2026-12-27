package io.github.atengk.cloud.gateway.filter;

import cn.dev33.satoken.SaManager;
import cn.dev33.satoken.exception.NotLoginException;
import cn.dev33.satoken.exception.SaTokenException;
import cn.dev33.satoken.reactor.context.SaReactorSyncHolder;
import cn.dev33.satoken.same.SaSameUtil;
import cn.dev33.satoken.session.SaSession;
import cn.dev33.satoken.stp.StpLogic;
import cn.dev33.satoken.stp.StpUtil;
import com.fasterxml.jackson.core.type.TypeReference;
import io.github.atengk.boot.core.code.CommonResultCode;
import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.boot.core.util.JsonUtil;
import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import io.github.atengk.cloud.gateway.metrics.GatewayMetricsManager;
import io.github.atengk.cloud.gateway.model.GatewayWsTicketPrincipal;
import io.github.atengk.cloud.gateway.properties.AtengGatewaySecurityProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewayTenantProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewayWsTicketProperties;
import io.github.atengk.cloud.gateway.provider.SaTokenDaoReactiveGatewayWsTicketResolver;
import io.github.atengk.cloud.gateway.spi.ReactiveGatewayWsTicketResolver;
import io.github.atengk.cloud.gateway.support.GatewayWsTicketSupport;
import io.github.atengk.cloud.gateway.util.GatewayPathNormalizer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.core.Ordered;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.lang.Nullable;
import org.springframework.util.AntPathMatcher;
import org.springframework.util.ClassUtils;
import org.springframework.util.MultiValueMap;
import org.springframework.util.StringUtils;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.NonBlocking;
import reactor.core.scheduler.Schedulers;

import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Sa-Token 响应式微服务网关集中安全鉴权与零信任同源防御全局过滤器
 *
 * <p>置于网关鉴权关键防线（{@link GatewayConstants#ORDER_SA_TOKEN}），核心加固特性：
 * <ol>
 *     <li><b>规范路径统一匹配</b>：全量复用 {@link GatewayPathNormalizer#resolveNormalizedPath} 消除编码与多斜杠绕过，
 *     系统默认白名单收口至健康检查与文档资源并支持可定制开关；</li>
 *     <li><b>非阻塞卸载与 Same-Token 进程内缓存</b>：Netty/Lettuce EventLoop 线程上的同步 Sa-Token 与 Redis 查询
 *     自动卸载至 {@code Schedulers.boundedElastic()} 并施加有界超时；{@code Same-Token} 采用进程内短缓存与
 *     {@link ReentrantLock} Single-Flight 合并刷新，彻底杜绝 WS {@code .flatMap} 线程自锁与过期风暴，默认 Fail-Closed；</li>
 *     <li><b>会话提取严谨化</b>：消除重复 {@code isLogin()} 查询，{@code TokenSession} 优先于 {@code AccountSession}
 *     避免多端同账号串租户，RunAs 模拟态自动锁定租户并禁用超管切换，出站标头统一使用单值覆盖；</li>
 *     <li><b>WS 短票据纵深防御</b>：严格 RFC 6455 握手校验、{@code includePaths} 路径限定、核销前 CSWSH {@code Origin}
 *     白名单校验（不烧毁合法票据）、非默认账号体系拦截无类型票据、多变体子协议令牌安全剥离。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class SaTokenGatewayFilter implements GlobalFilter, Ordered {

    private static final Logger log = LoggerFactory.getLogger(SaTokenGatewayFilter.class);

    private static final String LOGIN_USER_KEY = "login_user";
    private static final String SWITCH_TARGET_USER_ID_KEY = "switch_target_user_id";
    private static final String DEFAULT_TENANT_DELIMITER = "_";
    private static final Duration DEFAULT_AUTH_TIMEOUT = Duration.ofSeconds(3);
    private static final int MAX_LOG_LENGTH = 256;

    /**
     * 知名标准 WebSocket 子协议集合（剥离 {@code bearer, <token>} 格式时绝不误删标准子协议）
     */
    private static final Set<String> WELL_KNOWN_SUBPROTOCOLS = Set.of(
            "graphql-ws",
            "graphql-transport-ws",
            "stomp",
            "v10.stomp",
            "v11.stomp",
            "v12.stomp",
            "mqtt",
            "mqttv3.1",
            "wamp",
            "soap",
            "ocpp1.6",
            "ocpp2.0.1"
    );

    private static final ReentrantLock STP_LOGIC_LOCK = new ReentrantLock();

    @Nullable
    private static final Class<?> NETTY_FAST_THREAD_LOCAL_CLASS = resolveNettyFastThreadLocalClass();

    private final AtengGatewaySecurityProperties securityProperties;
    @Nullable
    private final AtengGatewayTenantProperties tenantProperties;
    private final ReactiveGatewayWsTicketResolver wsTicketResolver;
    @Nullable
    private final GatewayMetricsManager metricsManager;
    private final AntPathMatcher antPathMatcher = new AntPathMatcher();

    private final ReentrantLock sameTokenLock = new ReentrantLock();
    private volatile SameTokenCacheEntry cachedSameToken;

    public SaTokenGatewayFilter(AtengGatewaySecurityProperties securityProperties) {
        this(securityProperties, null, (ReactiveGatewayWsTicketResolver) null, null);
    }

    public SaTokenGatewayFilter(AtengGatewaySecurityProperties securityProperties,
                                @Nullable AtengGatewayTenantProperties tenantProperties) {
        this(securityProperties, tenantProperties, (ReactiveGatewayWsTicketResolver) null, null);
    }

    public SaTokenGatewayFilter(AtengGatewaySecurityProperties securityProperties,
                                @Nullable AtengGatewayTenantProperties tenantProperties,
                                @Nullable ObjectProvider<ReactiveGatewayWsTicketResolver> wsTicketResolverProvider) {
        this(securityProperties, tenantProperties,
                wsTicketResolverProvider != null ? wsTicketResolverProvider.getIfAvailable() : null, null);
    }

    public SaTokenGatewayFilter(AtengGatewaySecurityProperties securityProperties,
                                @Nullable AtengGatewayTenantProperties tenantProperties,
                                @Nullable ReactiveGatewayWsTicketResolver wsTicketResolver) {
        this(securityProperties, tenantProperties, wsTicketResolver, null);
    }

    public SaTokenGatewayFilter(AtengGatewaySecurityProperties securityProperties,
                                @Nullable AtengGatewayTenantProperties tenantProperties,
                                @Nullable ReactiveGatewayWsTicketResolver wsTicketResolver,
                                @Nullable GatewayMetricsManager metricsManager) {
        this.securityProperties = securityProperties;
        this.tenantProperties = tenantProperties;
        this.wsTicketResolver = wsTicketResolver != null
                ? wsTicketResolver
                : new SaTokenDaoReactiveGatewayWsTicketResolver(securityProperties, null);
        this.metricsManager = metricsManager;
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, GatewayFilterChain chain) {
        String path = GatewayPathNormalizer.resolveNormalizedPath(exchange);
        boolean wsHandshake = GatewayWsTicketSupport.isWebSocketUpgradeRequest(exchange);
        boolean stripSubprotocol = wsHandshake && isStripSubprotocolBearerEnabled();

        // 1. 纯匿名通道：优先级高于 exclude-paths 与 loginType 映射，免登录且严禁提取主会话身份，仅按需剥离 WS 子协议 Bearer 并签发内部 Same-Token
        if (isAnonymousOnly(path)) {
            log.debug("网关纯匿名通道放行（跳过主会话身份提取）: URI=[{}]", sanitizeForLog(path));
            clearSessionAuthAttributes(exchange);
            boolean needSameToken = isSameTokenEnabled();
            if (!needSameToken && !stripSubprotocol) {
                return chain.filter(exchange);
            }
            Mono<String> sameTokenMono = needSameToken ? resolveSameTokenReactive() : Mono.just("");
            return sameTokenMono.flatMap(sameToken -> {
                ServerHttpRequest.Builder reqBuilder = exchange.getRequest().mutate();
                if (stripSubprotocol) {
                    stripSubprotocolBearerHeader(exchange.getRequest(), reqBuilder);
                }
                if (needSameToken && StringUtils.hasText(sameToken)) {
                    applySameTokenHeaders(reqBuilder, sameToken);
                }
                return chain.filter(exchange.mutate().request(reqBuilder.build()).build());
            });
        }

        String loginType = resolveLoginType(path);

        // 2. WebSocket 握手一次性短票据核销（Opt-in；若命中允许路径且显式携带票据参数则严格票据优先且 Fail-Closed）
        if (wsHandshake && isWsTicketEnabledForPath(path)) {
            String ticket = extractFirstTicketParam(exchange.getRequest());
            if (StringUtils.hasText(ticket)) {
                return authenticateWithWsTicket(exchange, chain, path, loginType, ticket.trim(), stripSubprotocol);
            }
        }

        StpAccessor stp = resolveStpAccessor(loginType);
        boolean whitelisted = isWhitelisted(path);

        // 3. 集中鉴权与会话身份提取（EventLoop 上自动卸载至 boundedElastic 并施加有界超时，避免阻塞 Netty/Lettuce）
        return evaluateSessionAuthReactive(exchange, stp, path, loginType, whitelisted)
                .flatMap(result -> {
                    ServerHttpRequest.Builder reqBuilder = exchange.getRequest().mutate();
                    applySessionAuthToExchangeAndBuilder(exchange, reqBuilder, result, loginType);
                    if (stripSubprotocol) {
                        stripSubprotocolBearerHeader(exchange.getRequest(), reqBuilder);
                    }
                    if (StringUtils.hasText(result.sameToken())) {
                        applySameTokenHeaders(reqBuilder, result.sameToken());
                    }
                    return chain.filter(exchange.mutate().request(reqBuilder.build()).build());
                });
    }

    /**
     * 响应式执行 Sa-Token 会话鉴权、身份提取与内部 Same-Token 获取
     */
    private Mono<AuthEvaluationResult> evaluateSessionAuthReactive(ServerWebExchange exchange,
                                                                   StpAccessor stp,
                                                                   String path,
                                                                   String loginType,
                                                                   boolean whitelisted) {
        return runBlockingWithTimeout(() -> evaluateSessionAuthSync(exchange, stp, path, loginType, whitelisted))
                .onErrorResume(ex -> {
                    if (ex instanceof ResponseStatusException || ex instanceof BusinessException) {
                        return Mono.error(ex);
                    }
                    if (ex instanceof NotLoginException notLoginEx) {
                        log.warn("网关集中鉴权：未登录异常: URI=[{}], loginType=[{}], type=[{}]",
                                sanitizeForLog(path), sanitizeForLog(loginType), notLoginEx.getType());
                        recordAuthRejected("not_login", 401);
                        return Mono.error(new ResponseStatusException(
                                HttpStatus.UNAUTHORIZED, "未登录或登录状态已过期，请重新登录"));
                    }
                    log.error("网关集中鉴权后端执行异常或超时，触发 Fail-Closed: URI=[{}], loginType=[{}], error=[{}]",
                            sanitizeForLog(path), sanitizeForLog(loginType), sanitizeForLog(ex.getMessage()));
                    recordAuthRejected("auth_backend_error", 503);
                    return Mono.error(new BusinessException(
                            CommonResultCode.SERVICE_UNAVAILABLE, "网关鉴权服务暂时不可用", ex));
                });
    }

    /**
     * 同步执行会话鉴权与载荷提取（单次 isLogin() 判定，彻底消除重复 Redis RTT）
     */
    private AuthEvaluationResult evaluateSessionAuthSync(ServerWebExchange exchange,
                                                         StpAccessor stp,
                                                         String path,
                                                         String loginType,
                                                         boolean whitelisted) {
        SaReactorSyncHolder.setContext(exchange);
        try {
            boolean loggedIn;
            if (whitelisted) {
                log.debug("网关白名单放行: URI=[{}], loginType=[{}]", sanitizeForLog(path), sanitizeForLog(loginType));
                try {
                    loggedIn = stp.isLogin();
                } catch (NotLoginException ex) {
                    loggedIn = false;
                } catch (Exception ex) {
                    log.warn("网关白名单路径可选会话探测异常，降级匿名放行: URI=[{}], error=[{}]",
                            sanitizeForLog(path), sanitizeForLog(ex.getMessage()));
                    loggedIn = false;
                }
            } else {
                loggedIn = stp.isLogin();
                if (!loggedIn) {
                    log.warn("网关集中鉴权：未携带合法 Token 或已过期，阻断访问: URI=[{}], loginType=[{}]",
                            sanitizeForLog(path), sanitizeForLog(loginType));
                    recordAuthRejected("not_login", 401);
                    throw new ResponseStatusException(HttpStatus.UNAUTHORIZED, "未登录或登录状态已过期，请重新登录");
                }
            }

            String userId = null;
            String tenantId = null;
            boolean runAs = false;
            Boolean superAdmin = null;

            if (loggedIn) {
                Object rawLoginId = stp.getLoginIdDefaultNull();
                String loginIdStr = rawLoginId != null ? String.valueOf(rawLoginId).trim() : null;
                SaSession tokenSession = getTokenSessionSafely(stp);
                SaSession accountSession = getAccountSessionSafely(stp);
                Map<String, Object> loginUserMap = extractLoginUserMap(tokenSession, accountSession);

                String runAsTarget = resolveRunAsTargetUserId(tokenSession, accountSession);
                runAs = StringUtils.hasText(runAsTarget);
                userId = runAs ? runAsTarget : resolveUserId(loginUserMap, loginIdStr);
                tenantId = resolveTenantId(stp, tokenSession, accountSession, loginUserMap, loginIdStr);

                if (tenantProperties != null && tenantProperties.isEnabled() && tenantProperties.isAllowSuperAdminSwitch()) {
                    // RunAs 模拟态下严禁同时授予超管跨租户切换权限
                    superAdmin = !runAs && resolveSuperAdmin(stp, loginUserMap);
                }
            }

            String sameToken = isSameTokenEnabled() ? fetchSameTokenSingleFlight() : null;
            return new AuthEvaluationResult(loggedIn, userId, tenantId, runAs, superAdmin, sameToken);
        } finally {
            SaReactorSyncHolder.clearContext();
        }
    }

    private void applySessionAuthToExchangeAndBuilder(ServerWebExchange exchange,
                                                      ServerHttpRequest.Builder reqBuilder,
                                                      AuthEvaluationResult result,
                                                      String loginType) {
        if (!result.loggedIn()) {
            return;
        }
        String tenantHeaderName = resolveTenantHeaderName();
        exchange.getAttributes().put(GatewayConstants.ATTR_AUTHENTICATED, Boolean.TRUE);
        exchange.getAttributes().put(GatewayConstants.ATTR_LOGIN_TYPE, loginType);

        if (result.runAs()) {
            exchange.getAttributes().put(GatewayConstants.ATTR_TENANT_LOCKED, Boolean.TRUE);
        }

        if (StringUtils.hasText(result.userId())) {
            exchange.getAttributes().put(GatewayConstants.ATTR_USER_ID, result.userId());
            reqBuilder.headers(headers -> headers.set(GatewayConstants.X_USER_ID, result.userId()));
        }

        if (StringUtils.hasText(result.tenantId())) {
            exchange.getAttributes().put(GatewayConstants.ATTR_TENANT_ID, result.tenantId());
            reqBuilder.headers(headers -> headers.set(tenantHeaderName, result.tenantId()));
        } else if (!Boolean.TRUE.equals(exchange.getAttribute(GatewayConstants.ATTR_TENANT_LOCKED))) {
            // 登录用户无绑定租户且未由上游验签锁定时，确保出站不残留任何伪造或历史租户头
            reqBuilder.headers(headers -> headers.remove(tenantHeaderName));
        }

        if (result.superAdmin() != null) {
            exchange.getAttributes().put(GatewayConstants.ATTR_SUPER_ADMIN, result.superAdmin());
        }
    }

    /**
     * 响应式获取内部同源 Same-Token（命中进程内短缓存零 I/O 直返，失效时自动卸载至 boundedElastic 单飞刷新）
     */
    private Mono<String> resolveSameTokenReactive() {
        String cached = getCachedSameTokenIfFresh();
        if (StringUtils.hasText(cached)) {
            return Mono.just(cached);
        }
        return runBlockingWithTimeout(() -> {
            String token = fetchSameTokenSingleFlight();
            return token != null ? token : "";
        }).onErrorResume(ex -> {
            if (ex instanceof BusinessException || ex instanceof ResponseStatusException) {
                return Mono.error(ex);
            }
            if (isSameTokenFailClosed()) {
                log.error("网关签发 Same-Token 异常或超时，触发 Fail-Closed 熔断: error=[{}]",
                        sanitizeForLog(ex.getMessage()));
                recordAuthRejected("same_token_error", 503);
                return Mono.error(new BusinessException(
                        CommonResultCode.SERVICE_UNAVAILABLE, "网关内部同源凭证签发失败，服务暂时不可用", ex));
            }
            log.warn("网关签发 Same-Token 失败（已按配置 Fail-Open 跳过）: error=[{}]",
                    sanitizeForLog(ex.getMessage()));
            return Mono.just("");
        });
    }

    @Nullable
    private String getCachedSameTokenIfFresh() {
        long ttlNanos = resolveSameTokenCacheTtlNanos();
        if (ttlNanos <= 0L) {
            return null;
        }
        SameTokenCacheEntry entry = this.cachedSameToken;
        if (entry != null && System.nanoTime() < entry.expireAtNanos()) {
            return entry.token();
        }
        return null;
    }

    @Nullable
    private String fetchSameTokenSingleFlight() {
        String cached = getCachedSameTokenIfFresh();
        if (StringUtils.hasText(cached)) {
            return cached;
        }
        long ttlNanos = resolveSameTokenCacheTtlNanos();
        sameTokenLock.lock();
        try {
            cached = getCachedSameTokenIfFresh();
            if (StringUtils.hasText(cached)) {
                return cached;
            }
            String token = SaSameUtil.getToken();
            if (!StringUtils.hasText(token)) {
                throw new IllegalStateException("SaSameUtil.getToken() 返回空凭证");
            }
            if (ttlNanos > 0L) {
                this.cachedSameToken = new SameTokenCacheEntry(token, System.nanoTime() + ttlNanos);
            }
            return token;
        } catch (Exception ex) {
            if (isSameTokenFailClosed()) {
                log.error("网关签发 Same-Token 失败，触发 Fail-Closed 熔断: error=[{}]",
                        sanitizeForLog(ex.getMessage()));
                recordAuthRejected("same_token_error", 503);
                throw new BusinessException(
                        CommonResultCode.SERVICE_UNAVAILABLE, "网关内部同源凭证签发失败，服务暂时不可用", ex);
            }
            log.warn("网关签发 Same-Token 失败（已按配置 Fail-Open 降级跳过）: error=[{}]",
                    sanitizeForLog(ex.getMessage()));
            return null;
        } finally {
            if (sameTokenLock.isHeldByCurrentThread()) {
                sameTokenLock.unlock();
            }
        }
    }

    private <T> Mono<T> runBlockingWithTimeout(Callable<T> task) {
        return Mono.defer(() -> {
            Mono<T> mono = Mono.fromCallable(task);
            if (isEventLoopOrNonBlockingThread()) {
                mono = mono.subscribeOn(Schedulers.boundedElastic());
            }
            Duration timeout = resolveSaTokenTimeout();
            if (timeout != null && !timeout.isNegative() && !timeout.isZero()) {
                mono = mono.timeout(timeout);
            }
            return mono;
        });
    }

    private static boolean isEventLoopOrNonBlockingThread() {
        Thread current = Thread.currentThread();
        if (current instanceof NonBlocking || Schedulers.isInNonBlockingThread()) {
            return true;
        }
        return NETTY_FAST_THREAD_LOCAL_CLASS != null && NETTY_FAST_THREAD_LOCAL_CLASS.isInstance(current);
    }

    @Nullable
    private static Class<?> resolveNettyFastThreadLocalClass() {
        try {
            return ClassUtils.forName("io.netty.util.concurrent.FastThreadLocalThread",
                    SaTokenGatewayFilter.class.getClassLoader());
        } catch (Throwable ignored) {
            return null;
        }
    }

    /**
     * 根据请求规范路径解析目标账号体系标识（最具体 AntPath 模式优先，未命中回退默认体系）
     */
    private String resolveLoginType(String path) {
        return resolveLoginTypeForPath(securityProperties, path);
    }

    /**
     * 根据配置属性与规范路径静态解析目标 Sa-Token 账号体系标识（供 {@link OpenApiGuardFilter} 等组件共享多账号映射规则）
     */
    public static String resolveLoginTypeForPath(@Nullable AtengGatewaySecurityProperties securityProperties,
                                                 @Nullable String path) {
        String defaultType = (securityProperties != null && StringUtils.hasText(securityProperties.getDefaultLoginType()))
                ? securityProperties.getDefaultLoginType().trim()
                : StpUtil.TYPE;
        Map<String, List<String>> mappings = securityProperties != null ? securityProperties.getLoginTypeMappings() : null;
        if (mappings == null || mappings.isEmpty() || !StringUtils.hasText(path)) {
            return defaultType;
        }

        AntPathMatcher matcher = new AntPathMatcher();
        List<Map.Entry<String, String>> matched = new ArrayList<>();
        for (Map.Entry<String, List<String>> entry : mappings.entrySet()) {
            String targetType = entry.getKey();
            List<String> patterns = entry.getValue();
            if (!StringUtils.hasText(targetType) || patterns == null || patterns.isEmpty()) {
                continue;
            }
            for (String pattern : patterns) {
                if (StringUtils.hasText(pattern) && matcher.match(pattern.trim(), path)) {
                    matched.add(Map.entry(pattern.trim(), targetType.trim()));
                }
            }
        }
        if (matched.isEmpty()) {
            return defaultType;
        }
        if (matched.size() == 1) {
            return matched.get(0).getValue();
        }

        Comparator<String> comparator = matcher.getPatternComparator(path);
        Map.Entry<String, String> best = matched.get(0);
        for (int i = 1; i < matched.size(); i++) {
            Map.Entry<String, String> candidate = matched.get(i);
            if (comparator.compare(candidate.getKey(), best.getKey()) < 0) {
                best = candidate;
            }
        }
        return best.getValue();
    }

    private String resolveDefaultLoginType() {
        return (securityProperties != null && StringUtils.hasText(securityProperties.getDefaultLoginType()))
                ? securityProperties.getDefaultLoginType().trim()
                : StpUtil.TYPE;
    }

    private static boolean isDefaultLoginType(String loginType) {
        return !StringUtils.hasText(loginType) || StpUtil.TYPE.equals(loginType.trim());
    }

    /**
     * 获取或懒加载注册指定账号体系对应的 {@link StpLogic}（与 {@code ateng-boot-satoken} 同构约定）
     *
     * <p>优先复用 {@link SaManager} 中已预注册的实例；若未注册，则在 {@link ReentrantLock} 守护下
     * 创建并注册以 {@code <tokenName>-<loginType>} 为令牌名的独立 {@link StpLogic}。</p>
     *
     * @param loginType 账号体系类型标识（如 {@code admin}、{@code member}；为空或 {@code login} 返回默认 {@link StpUtil#stpLogic}）
     * @return 对应的 {@link StpLogic} 实例
     */
    public static StpLogic getOrCreateStpLogic(String loginType) {
        if (isDefaultLoginType(loginType)) {
            return StpUtil.stpLogic;
        }
        String normalizedType = loginType.trim();
        StpLogic logic = findExistingStpLogic(normalizedType);
        if (logic != null) {
            return logic;
        }

        STP_LOGIC_LOCK.lock();
        try {
            logic = findExistingStpLogic(normalizedType);
            if (logic == null) {
                logic = new StpLogic(normalizedType) {
                    @Override
                    public String splicingKeyTokenName() {
                        return super.splicingKeyTokenName() + "-" + normalizedType;
                    }

                    @Override
                    public String splicingKeyJustCreatedSave() {
                        return super.splicingKeyJustCreatedSave() + normalizedType;
                    }
                };
                SaManager.putStpLogic(logic);
                log.info("网关动态懒加载注册 Sa-Token 多账号 StpLogic [loginType={}, tokenName={}]",
                        normalizedType, logic.getTokenName());
            }
            return logic;
        } finally {
            if (STP_LOGIC_LOCK.isHeldByCurrentThread()) {
                STP_LOGIC_LOCK.unlock();
            }
        }
    }

    private static StpLogic findExistingStpLogic(String loginType) {
        if (SaManager.stpLogicMap != null) {
            StpLogic existing = SaManager.stpLogicMap.get(loginType);
            if (existing != null) {
                return existing;
            }
        }
        try {
            return SaManager.getStpLogic(loginType, false);
        } catch (SaTokenException e) {
            log.debug("SaManager 尚未预注册 StpLogic [loginType={}]: {}", loginType, e.getMessage());
            return null;
        }
    }

    private StpAccessor resolveStpAccessor(String loginType) {
        if (isDefaultLoginType(loginType)) {
            return DEFAULT_STP_ACCESSOR;
        }
        StpLogic logic = getOrCreateStpLogic(loginType);
        return new StpAccessor() {
            @Override
            public boolean isLogin() {
                return logic.isLogin();
            }

            @Override
            public Object getLoginIdDefaultNull() {
                return logic.getLoginIdDefaultNull();
            }

            @Override
            public SaSession getAccountSession() {
                return logic.getSession(false);
            }

            @Override
            public SaSession getTokenSession() {
                return logic.getTokenSession(false);
            }

            @Override
            public Object getExtra(String key) {
                return logic.getExtra(key);
            }

            @Override
            public List<String> getRoleList() {
                return logic.getRoleList();
            }

            @Override
            public List<String> getPermissionList() {
                return logic.getPermissionList();
            }
        };
    }

    @Nullable
    private SaSession getAccountSessionSafely(StpAccessor stp) {
        try {
            return stp.getAccountSession();
        } catch (Exception e) {
            log.debug("读取 Account Session 跳过: [{}]", e.getMessage());
            return null;
        }
    }

    @Nullable
    private SaSession getTokenSessionSafely(StpAccessor stp) {
        try {
            return stp.getTokenSession();
        } catch (Exception e) {
            log.debug("读取 TokenSession 跳过: [{}]", e.getMessage());
            return null;
        }
    }

    @Nullable
    private Object getExtraSafely(StpAccessor stp, String key) {
        try {
            return stp.getExtra(key);
        } catch (Exception e) {
            log.debug("读取 JWT Extra 字段 [{}] 跳过: [{}]", key, e.getMessage());
            return null;
        }
    }

    private interface StpAccessor {
        boolean isLogin();

        Object getLoginIdDefaultNull();

        SaSession getAccountSession();

        SaSession getTokenSession();

        Object getExtra(String key);

        List<String> getRoleList();

        List<String> getPermissionList();
    }

    private static final StpAccessor DEFAULT_STP_ACCESSOR = new StpAccessor() {
        @Override
        public boolean isLogin() {
            return StpUtil.isLogin();
        }

        @Override
        public Object getLoginIdDefaultNull() {
            return StpUtil.getLoginIdDefaultNull();
        }

        @Override
        public SaSession getAccountSession() {
            return StpUtil.getSession(false);
        }

        @Override
        public SaSession getTokenSession() {
            try {
                if (StpUtil.stpLogic != null && StringUtils.hasText(StpUtil.stpLogic.getTokenValue())) {
                    return StpUtil.stpLogic.getTokenSession(false);
                }
            } catch (Exception ignored) {
                // 静态 Mock 场景未初始化 SaTokenContext 时回退至 StpUtil.getTokenSession()
            }
            return StpUtil.getTokenSession();
        }

        @Override
        public Object getExtra(String key) {
            return StpUtil.getExtra(key);
        }

        @Override
        public List<String> getRoleList() {
            return StpUtil.getRoleList();
        }

        @Override
        public List<String> getPermissionList() {
            return StpUtil.getPermissionList();
        }
    };

    /**
     * 判断当前路径是否命中纯匿名通道（强制隔离主会话身份与租户）
     */
    private boolean isAnonymousOnly(String path) {
        return securityProperties != null && matchesAnyPattern(securityProperties.getAnonymousOnlyPaths(), path);
    }

    /**
     * 判断当前路径是否命中可定制系统默认白名单或业务自定义白名单
     */
    private boolean isWhitelisted(String path) {
        if (securityProperties == null) {
            return matchesAnyPattern(AtengGatewaySecurityProperties.DEFAULT_SAFE_SYSTEM_WHITELIST, path);
        }
        if (securityProperties.isIncludeDefaultSystemWhitelist()
                && matchesAnyPattern(securityProperties.getDefaultSystemWhitelist(), path)) {
            return true;
        }
        return matchesAnyPattern(securityProperties.getExcludePaths(), path);
    }

    private boolean matchesAnyPattern(@Nullable Collection<String> patterns, String path) {
        if (patterns == null || patterns.isEmpty()) {
            return false;
        }
        for (String pattern : patterns) {
            if (StringUtils.hasText(pattern) && antPathMatcher.match(pattern.trim(), path)) {
                return true;
            }
        }
        return false;
    }

    /**
     * 清理可能引发会话身份识别或超管租户切换误判的属性（保留签名过滤器等非主会话属性如 ATTR_TENANT_ID）
     */
    private static void clearSessionAuthAttributes(ServerWebExchange exchange) {
        Map<String, Object> attrs = exchange.getAttributes();
        attrs.remove(GatewayConstants.ATTR_AUTHENTICATED);
        attrs.remove(GatewayConstants.ATTR_WS_TICKET_AUTHENTICATED);
        attrs.remove(GatewayConstants.ATTR_TENANT_LOCKED);
        attrs.remove(GatewayConstants.ATTR_LOGIN_TYPE);
        attrs.remove(GatewayConstants.ATTR_USER_ID);
        attrs.remove(GatewayConstants.ATTR_SUPER_ADMIN);
        attrs.remove(GatewayConstants.ATTR_REQUESTED_TENANT_ID);
    }

    private Mono<Void> authenticateWithWsTicket(ServerWebExchange exchange,
                                                GatewayFilterChain chain,
                                                String path,
                                                String loginType,
                                                String ticket,
                                                boolean stripSubprotocol) {
        AtengGatewayWsTicketProperties wsProps = securityProperties != null ? securityProperties.getWsTicket() : null;

        // 1. 核销前先执行防跨站 WebSocket 劫持（CSWSH）Origin 白名单校验，非法来源直接 403 且绝不烧毁合法一次性票据
        if (wsProps != null && wsProps.getAllowedOrigins() != null && !wsProps.getAllowedOrigins().isEmpty()) {
            String origin = exchange.getRequest().getHeaders().getFirst(HttpHeaders.ORIGIN);
            if (!isWsOriginAllowed(origin, wsProps.getAllowedOrigins())) {
                log.warn("网关拦截非法 Origin 的 WS 短票据握手（未消耗票据）: URI=[{}], origin=[{}]",
                        sanitizeForLog(path), sanitizeForLog(origin));
                recordAuthRejected("ws_origin_denied", 403);
                return Mono.error(new ResponseStatusException(HttpStatus.FORBIDDEN, "非法 WebSocket 握手来源 Origin"));
            }
        }

        // 2. 票据字符集快速防卫，阻断非法键字符注入与超大键攻击
        if (!GatewayWsTicketSupport.isValidTicketFormat(ticket)) {
            log.warn("网关拦截格式非法的 WS 握手短票据: URI=[{}], loginType=[{}]",
                    sanitizeForLog(path), sanitizeForLog(loginType));
            recordAuthRejected("ws_ticket_invalid_format", 401);
            return Mono.error(new ResponseStatusException(
                    HttpStatus.UNAUTHORIZED, "WebSocket 握手短票据格式非法"));
        }

        // 3. 原子消费短票据并校验主体、账号体系归属
        return wsTicketResolver.resolveAndConsume(exchange, ticket, loginType)
                .switchIfEmpty(Mono.defer(() -> {
                    log.warn("网关 WS 握手短票据无效、已过期或已被消费，阻断访问: URI=[{}], loginType=[{}]",
                            sanitizeForLog(path), sanitizeForLog(loginType));
                    recordAuthRejected("ws_ticket_invalid", 401);
                    return Mono.error(new ResponseStatusException(
                            HttpStatus.UNAUTHORIZED, "WebSocket 握手短票据无效、已过期或已被消费"));
                }))
                .flatMap(principal -> {
                    if (!StringUtils.hasText(principal.userId())) {
                        recordAuthRejected("ws_ticket_missing_user", 401);
                        return Mono.error(new ResponseStatusException(
                                HttpStatus.UNAUTHORIZED, "WebSocket 握手短票据缺少有效用户标识"));
                    }
                    if (StringUtils.hasText(principal.loginType())) {
                        if (!principal.loginType().trim().equals(loginType)) {
                            log.warn("网关 WS 握手短票据账号体系不匹配，阻断访问: URI=[{}], routeLoginType=[{}], ticketLoginType=[{}]",
                                    sanitizeForLog(path), sanitizeForLog(loginType), sanitizeForLog(principal.loginType()));
                            recordAuthRejected("ws_ticket_cross_type", 401);
                            return Mono.error(new ResponseStatusException(
                                    HttpStatus.UNAUTHORIZED, "WebSocket 握手短票据账号体系不匹配"));
                        }
                    } else if (!isDefaultLoginTypeRoute(loginType)
                            && (wsProps == null || !wsProps.isAllowUntypedTicketOnNonDefaultLoginType())) {
                        log.warn("网关拦截缺少 loginType 的 WS 短票据跨入非默认账号体系路径: URI=[{}], routeLoginType=[{}]",
                                sanitizeForLog(path), sanitizeForLog(loginType));
                        recordAuthRejected("ws_ticket_untyped_cross_type", 401);
                        return Mono.error(new ResponseStatusException(
                                HttpStatus.UNAUTHORIZED, "WebSocket 握手短票据缺少账号体系归属，禁止跨体系访问"));
                    }

                    Mono<String> sameTokenMono = isSameTokenEnabled() ? resolveSameTokenReactive() : Mono.just("");
                    return sameTokenMono.flatMap(sameToken -> {
                        ServerHttpRequest.Builder reqBuilder = exchange.getRequest().mutate();
                        populateWsTicketHeaders(exchange, reqBuilder, principal, loginType, sameToken);

                        if (wsProps != null && wsProps.isStripQueryParam()) {
                            URI originalUri = exchange.getRequest().getURI();
                            URI strippedUri = stripTicketQueryParams(originalUri, wsProps.getParamNames());
                            if (!strippedUri.equals(originalUri)) {
                                reqBuilder.uri(strippedUri);
                            }
                        }
                        if (stripSubprotocol) {
                            stripSubprotocolBearerHeader(exchange.getRequest(), reqBuilder);
                        }
                        return chain.filter(exchange.mutate().request(reqBuilder.build()).build());
                    });
                });
    }

    private boolean isDefaultLoginTypeRoute(String loginType) {
        return isDefaultLoginType(loginType) || resolveDefaultLoginType().equals(loginType);
    }

    static boolean isWsOriginAllowed(@Nullable String origin, List<String> allowedOrigins) {
        if (!StringUtils.hasText(origin)) {
            return false;
        }
        String normalizedOrigin = normalizeOrigin(origin);
        if ("null".equalsIgnoreCase(normalizedOrigin)) {
            return false;
        }
        for (String allowed : allowedOrigins) {
            if (!StringUtils.hasText(allowed)) {
                continue;
            }
            String pattern = normalizeOrigin(allowed);
            if ("*".equals(pattern)) {
                return true;
            }
            if (pattern.equalsIgnoreCase(normalizedOrigin)) {
                return true;
            }
            if (pattern.contains("*") && matchesOriginWildcard(pattern, normalizedOrigin)) {
                return true;
            }
        }
        return false;
    }

    private static String normalizeOrigin(String value) {
        String trimmed = value.trim();
        while (trimmed.endsWith("/") && trimmed.length() > 1) {
            trimmed = trimmed.substring(0, trimmed.length() - 1);
        }
        return trimmed;
    }

    private static boolean matchesOriginWildcard(String pattern, String origin) {
        String lowerPattern = pattern.toLowerCase(Locale.ROOT);
        String lowerOrigin = origin.toLowerCase(Locale.ROOT);
        int starIdx = lowerPattern.indexOf('*');
        if (starIdx < 0 || lowerPattern.indexOf('*', starIdx + 1) >= 0) {
            return false;
        }
        String prefix = lowerPattern.substring(0, starIdx);
        String suffix = lowerPattern.substring(starIdx + 1);
        if (!lowerOrigin.startsWith(prefix) || !lowerOrigin.endsWith(suffix)) {
            return false;
        }
        if (lowerOrigin.length() < prefix.length() + suffix.length()) {
            return false;
        }
        String middle = lowerOrigin.substring(prefix.length(), lowerOrigin.length() - suffix.length());
        return !middle.isEmpty() && middle.indexOf('/') < 0 && middle.indexOf('@') < 0;
    }

    private void populateWsTicketHeaders(ServerWebExchange exchange,
                                         ServerHttpRequest.Builder reqBuilder,
                                         GatewayWsTicketPrincipal principal,
                                         String loginType,
                                         @Nullable String sameToken) {
        String tenantHeaderName = resolveTenantHeaderName();
        exchange.getAttributes().put(GatewayConstants.ATTR_AUTHENTICATED, Boolean.TRUE);
        exchange.getAttributes().put(GatewayConstants.ATTR_WS_TICKET_AUTHENTICATED, Boolean.TRUE);
        exchange.getAttributes().put(GatewayConstants.ATTR_TENANT_LOCKED, Boolean.TRUE);
        exchange.getAttributes().put(GatewayConstants.ATTR_LOGIN_TYPE, loginType);
        exchange.getAttributes().put(GatewayConstants.ATTR_USER_ID, principal.userId());
        reqBuilder.headers(headers -> headers.set(GatewayConstants.X_USER_ID, principal.userId()));

        if (StringUtils.hasText(principal.tenantId())) {
            exchange.getAttributes().put(GatewayConstants.ATTR_TENANT_ID, principal.tenantId());
            reqBuilder.headers(headers -> headers.set(tenantHeaderName, principal.tenantId()));
        } else {
            exchange.getAttributes().remove(GatewayConstants.ATTR_TENANT_ID);
            reqBuilder.headers(headers -> headers.remove(tenantHeaderName));
        }

        if (StringUtils.hasText(sameToken)) {
            applySameTokenHeaders(reqBuilder, sameToken);
        }
    }

    private boolean isWsTicketEnabledForPath(String path) {
        if (securityProperties == null
                || securityProperties.getWsTicket() == null
                || !securityProperties.getWsTicket().isEnabled()) {
            return false;
        }
        List<String> includePaths = securityProperties.getWsTicket().getIncludePaths();
        return includePaths == null || includePaths.isEmpty() || matchesAnyPattern(includePaths, path);
    }

    private boolean isStripSubprotocolBearerEnabled() {
        return securityProperties != null && securityProperties.isStripSubprotocolBearer();
    }

    private boolean isSameTokenEnabled() {
        return securityProperties == null || securityProperties.isSameTokenEnabled();
    }

    private boolean isSameTokenFailClosed() {
        return securityProperties == null || securityProperties.isSameTokenFailClosed();
    }

    private long resolveSameTokenCacheTtlNanos() {
        Duration ttl = securityProperties != null ? securityProperties.getSameTokenCacheTtl() : Duration.ofSeconds(10);
        if (ttl == null || ttl.isNegative() || ttl.isZero()) {
            return 0L;
        }
        return ttl.toNanos();
    }

    private Duration resolveSaTokenTimeout() {
        Duration configured = securityProperties != null ? securityProperties.getSaTokenRedisTimeout() : null;
        if (configured != null && !configured.isNegative() && !configured.isZero()) {
            return configured;
        }
        return DEFAULT_AUTH_TIMEOUT;
    }

    private String resolveTenantHeaderName() {
        return (tenantProperties != null && StringUtils.hasText(tenantProperties.getHeaderName()))
                ? tenantProperties.getHeaderName().trim()
                : GatewayConstants.X_TENANT_ID;
    }

    private String resolveCompositeDelimiter() {
        if (securityProperties != null && StringUtils.hasText(securityProperties.getCompositeLoginIdDelimiter())) {
            return securityProperties.getCompositeLoginIdDelimiter();
        }
        return DEFAULT_TENANT_DELIMITER;
    }

    @Nullable
    private String extractFirstTicketParam(ServerHttpRequest request) {
        AtengGatewayWsTicketProperties wsProps = securityProperties != null ? securityProperties.getWsTicket() : null;
        if (wsProps == null || wsProps.getParamNames() == null || wsProps.getParamNames().isEmpty()) {
            return null;
        }
        MultiValueMap<String, String> queryParams = request.getQueryParams();
        if (queryParams.isEmpty()) {
            return null;
        }
        for (String paramName : wsProps.getParamNames()) {
            if (!StringUtils.hasText(paramName)) {
                continue;
            }
            String value = queryParams.getFirst(paramName.trim());
            if (StringUtils.hasText(value)) {
                return value.trim();
            }
        }
        return null;
    }

    static URI stripTicketQueryParams(URI originalUri, Collection<String> paramNames) {
        if (originalUri == null || paramNames == null || paramNames.isEmpty()) {
            return originalUri;
        }
        String rawQuery = originalUri.getRawQuery();
        if (!StringUtils.hasText(rawQuery)) {
            return originalUri;
        }
        Set<String> targetNames = new LinkedHashSet<>();
        for (String param : paramNames) {
            if (StringUtils.hasText(param)) {
                targetNames.add(param.trim());
            }
        }
        if (targetNames.isEmpty()) {
            return originalUri;
        }

        List<String> keptPairs = new ArrayList<>();
        boolean changed = false;
        String[] pairs = rawQuery.split("&", -1);
        for (String pair : pairs) {
            int eqIdx = pair.indexOf('=');
            String rawKey = eqIdx >= 0 ? pair.substring(0, eqIdx) : pair;
            String decodedKey = decodeQueryKeySafely(rawKey);
            if (targetNames.contains(rawKey) || targetNames.contains(decodedKey)) {
                changed = true;
            } else {
                keptPairs.add(pair);
            }
        }
        if (!changed) {
            return originalUri;
        }

        String rawUri = originalUri.toString();
        int hashIdx = rawUri.indexOf('#');
        int queryIdx = rawUri.indexOf('?');
        if (queryIdx < 0 || (hashIdx >= 0 && queryIdx > hashIdx)) {
            return originalUri;
        }
        String base = rawUri.substring(0, queryIdx);
        String fragment = hashIdx >= 0 ? rawUri.substring(hashIdx) : "";
        String rebuiltQuery = keptPairs.isEmpty() ? "" : "?" + String.join("&", keptPairs);
        return URI.create(base + rebuiltQuery + fragment);
    }

    private static String decodeQueryKeySafely(String rawKey) {
        if (!StringUtils.hasText(rawKey) || rawKey.indexOf('%') < 0) {
            return rawKey;
        }
        try {
            return URLDecoder.decode(rawKey, StandardCharsets.UTF_8);
        } catch (IllegalArgumentException ex) {
            return rawKey;
        }
    }

    static void stripSubprotocolBearerHeader(ServerHttpRequest request, ServerHttpRequest.Builder reqBuilder) {
        if (request == null || reqBuilder == null) {
            return;
        }
        List<String> rawValues = request.getHeaders().get(GatewayConstants.SEC_WEBSOCKET_PROTOCOL);
        if (rawValues == null || rawValues.isEmpty()) {
            return;
        }
        List<String> items = new ArrayList<>();
        for (String rawHeader : rawValues) {
            if (!StringUtils.hasText(rawHeader)) {
                continue;
            }
            for (String token : rawHeader.split(",")) {
                if (StringUtils.hasText(token)) {
                    items.add(token.trim());
                }
            }
        }
        if (items.isEmpty()) {
            return;
        }

        List<String> cleaned = new ArrayList<>(items.size());
        boolean changed = false;
        for (int i = 0; i < items.size(); i++) {
            String item = items.get(i);
            if ("bearer".equalsIgnoreCase(item)) {
                cleaned.add(item);
                // 仅当紧随其后的片段不属于标准知名子协议（如 graphql-ws/stomp/mqtt）时才视为令牌片段予以剥离
                if (i + 1 < items.size() && !isWellKnownSubprotocol(items.get(i + 1))) {
                    changed = true;
                    i++;
                }
                continue;
            }
            String lower = item.toLowerCase(Locale.ROOT);
            if (lower.startsWith("bearer ")
                    || lower.startsWith("bearer.")
                    || lower.startsWith("bearer-")
                    || lower.startsWith("bearer_")
                    || lower.startsWith("authorization.bearer.")
                    || lower.startsWith("satoken.")) {
                changed = true;
                continue;
            }
            cleaned.add(item);
        }

        if (!changed) {
            return;
        }
        reqBuilder.headers(headers -> {
            if (cleaned.isEmpty()) {
                headers.remove(GatewayConstants.SEC_WEBSOCKET_PROTOCOL);
            } else {
                headers.set(GatewayConstants.SEC_WEBSOCKET_PROTOCOL, String.join(", ", cleaned));
            }
        });
    }

    private static boolean isWellKnownSubprotocol(String candidate) {
        return StringUtils.hasText(candidate)
                && WELL_KNOWN_SUBPROTOCOLS.contains(candidate.trim().toLowerCase(Locale.ROOT));
    }

    @Nullable
    private String resolveRunAsTargetUserId(@Nullable SaSession tokenSession, @Nullable SaSession accountSession) {
        // TokenSession 优先于 AccountSession，防止同一账号多端并发登录引发模拟身份串联
        if (tokenSession != null) {
            String targetUserId = asNonBlankString(tokenSession.get(SWITCH_TARGET_USER_ID_KEY));
            if (targetUserId != null) {
                return targetUserId;
            }
        }
        if (accountSession != null) {
            String targetUserId = asNonBlankString(accountSession.get(SWITCH_TARGET_USER_ID_KEY));
            if (targetUserId != null) {
                return targetUserId;
            }
        }
        return null;
    }

    /**
     * 自适应提取当前登录会话中的用户 ID（兼容 login_user 载荷与可配置分隔符复合 loginId 解包）
     */
    @Nullable
    private String resolveUserId(@Nullable Map<String, Object> loginUserMap, @Nullable String loginIdStr) {
        if (loginUserMap != null) {
            String payloadUserId = asNonBlankString(loginUserMap.get("userId"));
            if (payloadUserId != null) {
                return payloadUserId;
            }
        }
        if (!StringUtils.hasText(loginIdStr)) {
            return null;
        }
        if (loginUserMap == null && isCompositeLoginIdEnabled()) {
            String delimiter = resolveCompositeDelimiter();
            int idx = loginIdStr.indexOf(delimiter);
            if (idx > 0 && idx + delimiter.length() < loginIdStr.length()) {
                return loginIdStr.substring(idx + delimiter.length()).trim();
            }
        }
        return loginIdStr;
    }

    /**
     * 自适应提取当前登录会话中的租户 ID（优先级：JWT extra > login_user > TokenSession > AccountSession > 复合 loginId）
     */
    @Nullable
    private String resolveTenantId(StpAccessor stp,
                                   @Nullable SaSession tokenSession,
                                   @Nullable SaSession accountSession,
                                   @Nullable Map<String, Object> loginUserMap,
                                   @Nullable String loginIdStr) {
        String extraTenant = asNonBlankString(getExtraSafely(stp, "tenantId"));
        if (extraTenant != null) {
            return extraTenant;
        }
        if (loginUserMap != null) {
            String payloadTenant = asNonBlankString(loginUserMap.get("tenantId"));
            if (payloadTenant != null) {
                return payloadTenant;
            }
        }
        if (tokenSession != null) {
            String tokenTenant = asNonBlankString(tokenSession.get("tenantId"));
            if (tokenTenant != null) {
                return tokenTenant;
            }
        }
        if (accountSession != null) {
            String sessionTenant = asNonBlankString(accountSession.get("tenantId"));
            if (sessionTenant != null) {
                return sessionTenant;
            }
        }
        if (loginUserMap == null && isCompositeLoginIdEnabled() && StringUtils.hasText(loginIdStr)) {
            String delimiter = resolveCompositeDelimiter();
            int idx = loginIdStr.indexOf(delimiter);
            if (idx > 0 && idx + delimiter.length() < loginIdStr.length()) {
                return loginIdStr.substring(0, idx).trim();
            }
        }
        return null;
    }

    @Nullable
    private Map<String, Object> extractLoginUserMap(@Nullable SaSession tokenSession,
                                                    @Nullable SaSession accountSession) {
        // TokenSession 优先于 AccountSession，确保单令牌会话载荷不被多终端共享账户会话覆盖
        Map<String, Object> parsed = parseLoginUserPayload(tokenSession != null ? tokenSession.get(LOGIN_USER_KEY) : null);
        if (parsed != null) {
            return parsed;
        }
        return parseLoginUserPayload(accountSession != null ? accountSession.get(LOGIN_USER_KEY) : null);
    }

    @Nullable
    private Map<String, Object> parseLoginUserPayload(@Nullable Object rawPayload) {
        if (rawPayload == null) {
            return null;
        }
        if (rawPayload instanceof Map<?, ?> rawMap) {
            Map<String, Object> result = new java.util.HashMap<>(rawMap.size());
            rawMap.forEach((k, v) -> {
                if (k != null) {
                    result.put(String.valueOf(k), v);
                }
            });
            return result;
        }
        if (rawPayload instanceof String jsonStr) {
            if (!StringUtils.hasText(jsonStr)) {
                return null;
            }
            try {
                return JsonUtil.parseMap(jsonStr);
            } catch (Exception e) {
                log.warn("网关解析会话 login_user JSON 失败，将安全降级至兼容提取链: [{}]", e.getMessage());
                return null;
            }
        }
        try {
            return JsonUtil.convertValue(rawPayload, new TypeReference<Map<String, Object>>() {});
        } catch (Exception e) {
            log.warn("网关转换会话 login_user 对象失败，将安全降级至兼容提取链: [{}]", e.getMessage());
            return null;
        }
    }

    private boolean isCompositeLoginIdEnabled() {
        return securityProperties == null || securityProperties.isCompositeLoginIdEnabled();
    }

    @Nullable
    private String asNonBlankString(@Nullable Object value) {
        if (value == null) {
            return null;
        }
        String str = String.valueOf(value).trim();
        return StringUtils.hasText(str) ? str : null;
    }

    private boolean resolveSuperAdmin(StpAccessor stp, @Nullable Map<String, Object> loginUserMap) {
        Set<String> configuredRoles = normalizeTargetSet(tenantProperties != null ? tenantProperties.getSuperAdminRoles() : null);
        Set<String> configuredPerms = normalizeTargetSet(tenantProperties != null ? tenantProperties.getSuperAdminPermissions() : null);
        if (configuredRoles.isEmpty() && configuredPerms.isEmpty()) {
            return false;
        }
        if (loginUserMap != null) {
            if (!configuredRoles.isEmpty() && containsAnyMatch(configuredRoles,
                    loginUserMap.get("roles"), loginUserMap.get("roleKeys"))) {
                return true;
            }
            if (!configuredPerms.isEmpty() && containsAnyMatch(configuredPerms,
                    loginUserMap.get("permissions"), loginUserMap.get("perms"))) {
                return true;
            }
        }
        if (!configuredRoles.isEmpty()) {
            List<String> stpRoles = getRoleListSafely(stp);
            for (String role : stpRoles) {
                if (StringUtils.hasText(role) && configuredRoles.contains(role.trim())) {
                    return true;
                }
            }
        }
        if (!configuredPerms.isEmpty()) {
            List<String> stpPerms = getPermissionListSafely(stp);
            for (String perm : stpPerms) {
                if (StringUtils.hasText(perm) && configuredPerms.contains(perm.trim())) {
                    return true;
                }
            }
        }
        return false;
    }

    private List<String> getRoleListSafely(StpAccessor stp) {
        try {
            List<String> roles = stp.getRoleList();
            return roles != null ? roles : Collections.emptyList();
        } catch (Exception e) {
            log.debug("读取 Sa-Token 角色列表跳过: [{}]", e.getMessage());
            return Collections.emptyList();
        }
    }

    private List<String> getPermissionListSafely(StpAccessor stp) {
        try {
            List<String> perms = stp.getPermissionList();
            return perms != null ? perms : Collections.emptyList();
        } catch (Exception e) {
            log.debug("读取 Sa-Token 权限列表跳过: [{}]", e.getMessage());
            return Collections.emptyList();
        }
    }

    private static Set<String> normalizeTargetSet(@Nullable Collection<String> raw) {
        if (raw == null || raw.isEmpty()) {
            return Collections.emptySet();
        }
        Set<String> normalized = new LinkedHashSet<>();
        for (String item : raw) {
            if (StringUtils.hasText(item)) {
                normalized.add(item.trim());
            }
        }
        return normalized;
    }

    private static boolean containsAnyMatch(Set<String> expected, Object... sources) {
        if (expected.isEmpty() || sources == null) {
            return false;
        }
        for (Object src : sources) {
            if (src instanceof Collection<?> col) {
                for (Object item : col) {
                    if (item != null && expected.contains(String.valueOf(item).trim())) {
                        return true;
                    }
                }
            } else if (src instanceof String str && StringUtils.hasText(str)) {
                for (String part : str.split(",")) {
                    if (StringUtils.hasText(part) && expected.contains(part.trim())) {
                        return true;
                    }
                }
            }
        }
        return false;
    }

    private static void applySameTokenHeaders(ServerHttpRequest.Builder builder, String sameToken) {
        builder.headers(headers -> {
            headers.set(GatewayConstants.SAME_TOKEN, sameToken);
            headers.set(GatewayConstants.SAME_TOKEN_UPPER, sameToken);
            headers.set(GatewayConstants.SA_SAME_TOKEN, sameToken);
        });
    }

    private void recordAuthRejected(String reason, int statusCode) {
        GatewayMetricsManager manager = metricsManager != null
                ? metricsManager : GatewayMetricsManager.getActiveInstance();
        if (manager != null) {
            manager.recordAuthRejected(reason, statusCode);
        }
    }

    private static String sanitizeForLog(@Nullable String value) {
        return GatewayPathNormalizer.sanitizeForLog(value, MAX_LOG_LENGTH);
    }

    @Override
    public int getOrder() {
        return GatewayConstants.ORDER_SA_TOKEN;
    }

    private record SameTokenCacheEntry(String token, long expireAtNanos) {
    }

    private record AuthEvaluationResult(
            boolean loggedIn,
            @Nullable String userId,
            @Nullable String tenantId,
            boolean runAs,
            @Nullable Boolean superAdmin,
            @Nullable String sameToken
    ) {
    }
}
