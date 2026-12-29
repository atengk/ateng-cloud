package io.github.atengk.cloud.gateway.properties;

import io.github.atengk.boot.core.util.CidrMatcher;
import io.github.atengk.cloud.gateway.model.GatewayCorsPolicy;
import io.github.atengk.cloud.gateway.util.GatewayPathNormalizer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.env.Environment;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;
import org.springframework.util.unit.DataSize;

import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * 网关全量配置属性启动期原生 Fail-Fast 强校验器（零 {@code hibernate-validator} 外部依赖）
 *
 * <p>在自动装配初始化阶段集中审计 15 组网关配置：
 * <ol>
 *     <li>阻断非法数值边界（负数/零超时、整型溢出、容量超限、非法头名/碰撞、非法 CIDR 规则、CORS 通配与凭证互斥）；</li>
 *     <li>阻断高危安全误配（如 {@code openapi.guard-mode=BASIC} 但凭据为空、{@code sign.trusted-app-id-header} 与入站凭据头同名）；</li>
 *     <li>对非阻断但高风险的生产隐患输出显式 {@code WARN} 提醒（如主端口暴露 Actuator、开启超管切换但未配平台租户白名单）。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public final class AtengGatewayPropertiesValidator {

    private static final Logger log = LoggerFactory.getLogger(AtengGatewayPropertiesValidator.class);

    private AtengGatewayPropertiesValidator() {
    }

    /**
     * 执行全量配置属性 Fail-Fast 校验
     *
     * @param properties  网关顶层配置属性
     * @param environment Spring 运行环境（可选，用于检测 Actuator 主端口暴露风险）
     */
    public static void validate(AtengGatewayProperties properties, @Nullable Environment environment) {
        if (properties == null || !properties.isEnabled()) {
            return;
        }

        // 1. 顶层内存、超时与连接池基线校验
        long maxInMemoryBytes = validatePositiveIntBytes(properties.getMaxInMemorySize(), "ateng.cloud.gateway.max-in-memory-size");
        validatePositiveIntMillis(properties.getConnectTimeout(), "ateng.cloud.gateway.connect-timeout");
        validateNonNegativeDuration(properties.getResponseTimeout(), "ateng.cloud.gateway.response-timeout");
        if (properties.isGracefulShutdownEnabled()) {
            validatePositiveDuration(properties.getShutdownTimeout(), "ateng.cloud.gateway.shutdown-timeout");
        }
        AtengGatewayHttpClientPoolProperties pool = properties.getHttpClientPool();
        if (pool != null) {
            validatePositiveDuration(pool.getMaxIdleTime(), "ateng.cloud.gateway.http-client-pool.max-idle-time");
            validatePositiveDuration(pool.getMaxLifeTime(), "ateng.cloud.gateway.http-client-pool.max-life-time");
            validatePositiveDuration(pool.getEvictionInterval(), "ateng.cloud.gateway.http-client-pool.eviction-interval");
            validatePositiveDuration(pool.getAcquireTimeout(), "ateng.cloud.gateway.http-client-pool.acquire-timeout");
        }

        // 2. WebSocket 帧护栏校验
        AtengGatewayWebSocketProperties ws = properties.getWebsocket();
        if (ws != null) {
            validatePositiveIntBytes(ws.getMaxFramePayloadLength(), "ateng.cloud.gateway.websocket.max-frame-payload-length");
        }

        // 3. 安全、IP、CIDR、Sa-Token 与 WS 短票据校验
        validateSecurity(properties.getSecurity());

        // 4. 多租户校验
        validateTenant(properties.getTenant());

        // 5. OpenAPI 守卫校验
        validateOpenApi(properties.getOpenapi());

        // 6. 安全响应头校验
        validateSecurityHeaders(properties.getSecurityHeaders());

        // 7. 动态 CORS 校验
        validateCors(properties.getCors());

        // 8. API 签名校验
        validateSign(properties.getSign(), maxInMemoryBytes);

        // 9. 边缘混合加解密校验
        validateCrypto(properties.getCrypto(), maxInMemoryBytes);

        // 10. 流量染色、动态路由、限流与访问日志校验
        validateTraffic(properties.getTraffic());
        validateDynamicRoute(properties.getDynamicRoute());
        validateRateLimiter(properties.getRateLimiter());
        validateAccessLog(properties.getAccessLog());

        // 11. 运维安全提醒：Actuator 暴露在业务主端口时提示隔离 management.server.port
        warnIfActuatorExposedOnMainPort(environment);
    }

    private static void validateSecurity(@Nullable AtengGatewaySecurityProperties sec) {
        if (sec == null) {
            return;
        }
        if (sec.getTrustedProxyCount() < 0) {
            throw new IllegalArgumentException("ateng.cloud.gateway.security.trusted-proxy-count 不能为负数: " + sec.getTrustedProxyCount());
        }
        validatePositiveDuration(sec.getSaTokenRedisTimeout(), "ateng.cloud.gateway.security.sa-token-redis-timeout");
        validatePositiveDuration(sec.getIpFilterTimeout(), "ateng.cloud.gateway.security.ip-filter-timeout");
        validateNonNegativeDuration(sec.getSameTokenCacheTtl(), "ateng.cloud.gateway.security.same-token-cache-ttl");
        if (!StringUtils.hasText(sec.getDefaultLoginType())) {
            throw new IllegalArgumentException("ateng.cloud.gateway.security.default-login-type 不能为空");
        }
        if (sec.isCompositeLoginIdEnabled() && !StringUtils.hasText(sec.getCompositeLoginIdDelimiter())) {
            throw new IllegalArgumentException("ateng.cloud.gateway.security.composite-login-id-delimiter 不能为空");
        }
        validateCidrList(sec.getIpBlacklist(), "ateng.cloud.gateway.security.ip-blacklist");
        validateCidrList(sec.getIpWhitelist(), "ateng.cloud.gateway.security.ip-whitelist");
        validateCidrList(sec.getTrustedProxyCidrs(), "ateng.cloud.gateway.security.trusted-proxy-cidrs");

        AtengGatewayWsTicketProperties wsTicket = sec.getWsTicket();
        if (wsTicket != null && wsTicket.isEnabled()) {
            if (wsTicket.getParamNames() == null || wsTicket.getParamNames().stream().noneMatch(StringUtils::hasText)) {
                throw new IllegalArgumentException("启用 ateng.cloud.gateway.security.ws-ticket 时，param-names 不能为空");
            }
        }
    }

    private static void validateTenant(@Nullable AtengGatewayTenantProperties tenant) {
        if (tenant == null) {
            return;
        }
        validateHeaderName(tenant.getHeaderName(), "ateng.cloud.gateway.tenant.header-name");
        validatePositiveDuration(tenant.getSwitchValidateTimeout(), "ateng.cloud.gateway.tenant.switch-validate-timeout");
        if (tenant.isAllowSuperAdminSwitch()
                && (tenant.getPlatformTenantIds() == null || tenant.getPlatformTenantIds().stream().noneMatch(StringUtils::hasText))) {
            if (tenant.isFailClosedWhenPlatformTenantsEmpty()) {
                log.warn("[Gateway] 已开启 allow-super-admin-switch=true 但 platform-tenant-ids 为空，当前默认 Fail-Closed：仅注册自定义 GatewayTenantSwitchValidator 时允许切换");
            } else {
                log.warn("[Gateway] 高危安全警告：已开启 allow-super-admin-switch=true 且关闭 fail-closed-when-platform-tenants-empty，同时未配置 platform-tenant-ids，请确保生产收紧超管角色范围");
            }
        }
    }

    private static void validateOpenApi(@Nullable AtengGatewayOpenApiProperties openapi) {
        if (openapi == null || !openapi.isEnabled()) {
            return;
        }
        validateRelativeLeadingSlashPath(openapi.getPath(), "ateng.cloud.gateway.openapi.path");
        validateRelativeLeadingSlashPath(openapi.getTargetPath(), "ateng.cloud.gateway.openapi.target-path");
        if (openapi.getGuardMode() == AtengGatewayOpenApiProperties.GuardMode.BASIC) {
            AtengGatewayOpenApiProperties.BasicAuthProperties basic = openapi.getBasicAuth();
            if (basic == null || !StringUtils.hasText(basic.getUsername()) || !StringUtils.hasText(basic.getPassword())) {
                throw new IllegalArgumentException(
                        "ateng.cloud.gateway.openapi.guard-mode=BASIC 时必须显式配置非空的 basic-auth.username 与 basic-auth.password");
            }
        }
    }

    private static void validateSecurityHeaders(@Nullable AtengGatewaySecurityHeadersProperties headers) {
        if (headers == null || !headers.isEnabled()) {
            return;
        }
        validateHeaderValueNoCtl(headers.getContentTypeOptions(), "ateng.cloud.gateway.security-headers.content-type-options");
        validateHeaderValueNoCtl(headers.getFrameOptions(), "ateng.cloud.gateway.security-headers.frame-options");
        validateHeaderValueNoCtl(headers.getXssProtection(), "ateng.cloud.gateway.security-headers.xss-protection");
        validateHeaderValueNoCtl(headers.getHsts(), "ateng.cloud.gateway.security-headers.hsts");
        validateHeaderValueNoCtl(headers.getReferrerPolicy(), "ateng.cloud.gateway.security-headers.referrer-policy");
        validateHeaderValueNoCtl(headers.getContentSecurityPolicy(), "ateng.cloud.gateway.security-headers.content-security-policy");
        validateHeaderValueNoCtl(headers.getPermissionsPolicy(), "ateng.cloud.gateway.security-headers.permissions-policy");
        validateHeaderValueNoCtl(headers.getCrossOriginOpenerPolicy(), "ateng.cloud.gateway.security-headers.cross-origin-opener-policy");
        validateHeaderValueNoCtl(headers.getCrossOriginResourcePolicy(), "ateng.cloud.gateway.security-headers.cross-origin-resource-policy");
        validateHeaderValueNoCtl(headers.getCrossOriginEmbedderPolicy(), "ateng.cloud.gateway.security-headers.cross-origin-embedder-policy");
    }

    private static void validateCors(@Nullable AtengGatewayCorsProperties cors) {
        if (cors == null || !cors.isEnabled()) {
            return;
        }
        validatePositiveDuration(cors.getResolveTimeout(), "ateng.cloud.gateway.cors.resolve-timeout");
        validateNonNegativeDuration(cors.getDefaultMaxAge(), "ateng.cloud.gateway.cors.default-max-age");

        List<String> allowedCustomSchemes = cors.getAllowedCustomSchemes();
        if (allowedCustomSchemes != null) {
            for (String rawScheme : allowedCustomSchemes) {
                if (rawScheme == null) {
                    continue;
                }
                if (GatewayPathNormalizer.containsControlChars(rawScheme)) {
                    throw new IllegalArgumentException(
                            "ateng.cloud.gateway.cors.allowed-custom-schemes 禁止包含 CR/LF 或 ASCII 控制字符");
                }
                if (!StringUtils.hasText(rawScheme)) {
                    continue;
                }
                String normalizedScheme = rawScheme.trim().toLowerCase(Locale.ROOT);
                if (!GatewayCorsPolicy.isValidSchemeSyntax(normalizedScheme)) {
                    throw new IllegalArgumentException(
                            "ateng.cloud.gateway.cors.allowed-custom-schemes 包含非法协议名（须符合 RFC 3986 语法且不含 ://）: " + rawScheme);
                }
                if (GatewayCorsPolicy.isForbiddenScheme(normalizedScheme)) {
                    throw new IllegalArgumentException(
                            "ateng.cloud.gateway.cors.allowed-custom-schemes 禁止配置永久危险协议: " + rawScheme);
                }
            }
        }

        if (cors.getRules() == null) {
            return;
        }
        for (int i = 0; i < cors.getRules().size(); i++) {
            AtengGatewayCorsProperties.CorsRuleProperties rule = cors.getRules().get(i);
            if (rule == null) {
                continue;
            }
            String prefix = "ateng.cloud.gateway.cors.rules[" + i + "]";
            if (rule.getMaxAge() != null && rule.getMaxAge().isNegative()) {
                throw new IllegalArgumentException(prefix + ".max-age 不能为负数: " + rule.getMaxAge());
            }
            if (rule.isPublicReadOnly() && rule.isAllowCredentials()) {
                throw new IllegalArgumentException(prefix + " 禁止同时开启 public-read-only=true 与 allow-credentials=true");
            }
            if (rule.getAllowedOrigins() != null) {
                for (String origin : rule.getAllowedOrigins()) {
                    if (!StringUtils.hasText(origin)) {
                        continue;
                    }
                    String trimmed = origin.trim();
                    if ("*".equals(trimmed)) {
                        if (rule.isAllowCredentials()) {
                            throw new IllegalArgumentException(prefix + " 严禁同时配置 allowed-origins=* 与 allow-credentials=true");
                        }
                        continue;
                    }
                    if (!rule.isPublicReadOnly()
                            && GatewayCorsPolicy.normalizeConfiguredOrigin(origin, allowedCustomSchemes) == null) {
                        throw new IllegalArgumentException(
                                prefix + ".allowed-origins 包含非法或未在 allowed-custom-schemes 中放行的 Origin: " + origin);
                    }
                }
            }
        }
    }

    private static void validateSign(@Nullable AtengGatewaySignProperties sign, long maxInMemoryBytes) {
        if (sign == null) {
            return;
        }
        long signMaxBytes = validatePositiveIntBytes(sign.getMaxBodySize(), "ateng.cloud.gateway.sign.max-body-size");
        if (signMaxBytes > maxInMemoryBytes) {
            throw new IllegalArgumentException("ateng.cloud.gateway.sign.max-body-size (" + signMaxBytes
                    + ") 不得超过网关全局 max-in-memory-size (" + maxInMemoryBytes + ")");
        }
        validatePositiveDuration(sign.getTimestampThreshold(), "ateng.cloud.gateway.sign.timestamp-threshold");
        validateNonNegativeDuration(sign.getFutureTimestampSkew(), "ateng.cloud.gateway.sign.future-timestamp-skew");
        validatePositiveDuration(sign.getNonceRedisTimeout(), "ateng.cloud.gateway.sign.nonce-redis-timeout");
        if (sign.getNonceMaxCapacity() <= 0) {
            throw new IllegalArgumentException("ateng.cloud.gateway.sign.nonce-max-capacity 必须大于 0: " + sign.getNonceMaxCapacity());
        }
        validateDistinctHeaderNames(
                Map.of(
                        "ateng.cloud.gateway.sign.header-app-id", sign.getHeaderAppId(),
                        "ateng.cloud.gateway.sign.header-timestamp", sign.getHeaderTimestamp(),
                        "ateng.cloud.gateway.sign.header-nonce", sign.getHeaderNonce(),
                        "ateng.cloud.gateway.sign.header-signature", sign.getHeaderSignature()
                ));
        if (StringUtils.hasText(sign.getTrustedAppIdHeader())) {
            validateHeaderName(sign.getTrustedAppIdHeader(), "ateng.cloud.gateway.sign.trusted-app-id-header");
            if (sign.getTrustedAppIdHeader().trim().equalsIgnoreCase(sign.getHeaderAppId().trim())) {
                throw new IllegalArgumentException(
                        "ateng.cloud.gateway.sign.trusted-app-id-header 禁止与入站 header-app-id 同名（防止绕过边缘头清洗）");
            }
        }
        if (sign.getApps() != null) {
            for (Map.Entry<String, AtengGatewaySignProperties.SignAppProperties> entry : sign.getApps().entrySet()) {
                AtengGatewaySignProperties.SignAppProperties app = entry.getValue();
                if (app != null) {
                    validateCidrList(app.getIpWhitelist(), "ateng.cloud.gateway.sign.apps." + entry.getKey() + ".ip-whitelist");
                }
            }
        }
    }

    private static void validateCrypto(@Nullable AtengGatewayCryptoProperties crypto, long maxInMemoryBytes) {
        if (crypto == null) {
            return;
        }
        long cryptoMaxBytes = validatePositiveIntBytes(crypto.getMaxBodySize(), "ateng.cloud.gateway.crypto.max-body-size");
        if (cryptoMaxBytes > maxInMemoryBytes) {
            throw new IllegalArgumentException("ateng.cloud.gateway.crypto.max-body-size (" + cryptoMaxBytes
                    + ") 不得超过网关全局 max-in-memory-size (" + maxInMemoryBytes + ")");
        }
        validateDistinctHeaderNames(
                Map.of(
                        "ateng.cloud.gateway.crypto.header-app-id", crypto.getHeaderAppId(),
                        "ateng.cloud.gateway.crypto.header-encrypt-key", crypto.getHeaderEncryptKey(),
                        "ateng.cloud.gateway.crypto.header-encrypt-iv", crypto.getHeaderEncryptIv(),
                        "ateng.cloud.gateway.crypto.header-key-id", crypto.getHeaderKeyId(),
                        "ateng.cloud.gateway.crypto.header-encrypt-alg", crypto.getHeaderEncryptAlg()
                ));
        if (crypto.isEnabled() && !crypto.isDecryptEnabled() && !crypto.isEncryptEnabled()) {
            log.warn("[Gateway] ateng.cloud.gateway.crypto.enabled=true 但 decrypt-enabled 与 encrypt-enabled 均为 false，加解密过滤器将空转");
        }
    }

    private static void validateTraffic(@Nullable AtengGatewayTrafficProperties traffic) {
        if (traffic == null) {
            return;
        }
        validatePositiveDuration(traffic.getCacheTtl(), "ateng.cloud.gateway.traffic.cache-ttl");
    }

    private static void validateDynamicRoute(@Nullable AtengGatewayDynamicRouteProperties route) {
        if (route == null || !route.isEnabled()) {
            return;
        }
        if (!StringUtils.hasText(route.getDataId())) {
            throw new IllegalArgumentException("ateng.cloud.gateway.dynamic-route.data-id 不能为空");
        }
        if (!StringUtils.hasText(route.getGroup())) {
            throw new IllegalArgumentException("ateng.cloud.gateway.dynamic-route.group 不能为空");
        }
        validatePositiveDuration(route.getTimeout(), "ateng.cloud.gateway.dynamic-route.timeout");
        validatePositiveIntBytes(route.getMaxContentSize(), "ateng.cloud.gateway.dynamic-route.max-content-size");
        if (route.getMaxRouteCount() <= 0) {
            throw new IllegalArgumentException("ateng.cloud.gateway.dynamic-route.max-route-count 必须大于 0: " + route.getMaxRouteCount());
        }
    }

    private static void validateRateLimiter(@Nullable AtengGatewayRateLimiterProperties rateLimiter) {
        if (rateLimiter == null) {
            return;
        }
        validateHeaderName(rateLimiter.getHeaderName(), "ateng.cloud.gateway.rate-limiter.header-name");
        if (rateLimiter.getRetryAfter() == null || rateLimiter.getRetryAfter().toSeconds() <= 0L) {
            throw new IllegalArgumentException("ateng.cloud.gateway.rate-limiter.retry-after 必须不少于 1 秒: " + rateLimiter.getRetryAfter());
        }
        if (rateLimiter.getMaxKeyLength() < 16) {
            throw new IllegalArgumentException("ateng.cloud.gateway.rate-limiter.max-key-length 不得小于 16");
        }
    }

    private static void validateAccessLog(@Nullable AtengGatewayAccessLogProperties accessLog) {
        if (accessLog == null) {
            return;
        }
        validatePositiveDuration(accessLog.getSlowThreshold(), "ateng.cloud.gateway.access-log.slow-threshold");
        if (accessLog.getMaxQueryLength() <= 0) {
            throw new IllegalArgumentException("ateng.cloud.gateway.access-log.max-query-length 必须大于 0");
        }
    }

    private static void warnIfActuatorExposedOnMainPort(@Nullable Environment environment) {
        if (environment == null) {
            return;
        }
        String include = environment.getProperty("management.endpoints.web.exposure.include");
        String mgmtPort = environment.getProperty("management.server.port");
        String serverPort = environment.getProperty("server.port");
        if (StringUtils.hasText(include)
                && ("*".equals(include.trim()) || include.contains("env") || include.contains("heapdump"))
                && (!StringUtils.hasText(mgmtPort) || mgmtPort.equals(serverPort))) {
            log.warn("[Gateway] 安全运维提醒：检测到高敏 Actuator 端点暴露在业务主端口（management.endpoints.web.exposure.include={}），"
                    + "生产环境强烈建议通过 management.server.port 隔离运维端口或收口暴露清单", include);
        }
    }

    private static long validatePositiveIntBytes(@Nullable DataSize size, String name) {
        long bytes = size != null ? size.toBytes() : -1L;
        if (bytes <= 0L || bytes > Integer.MAX_VALUE) {
            throw new IllegalArgumentException(name + " 必须为正数且不超过 Integer.MAX_VALUE 字节: " + size);
        }
        return bytes;
    }

    private static void validatePositiveIntMillis(@Nullable Duration duration, String name) {
        long millis = duration != null ? duration.toMillis() : -1L;
        if (millis <= 0L || millis > Integer.MAX_VALUE) {
            throw new IllegalArgumentException(name + " 必须为正数且不超过 Integer.MAX_VALUE 毫秒: " + duration);
        }
    }

    private static void validatePositiveDuration(@Nullable Duration duration, String name) {
        if (duration == null || duration.isZero() || duration.isNegative()) {
            throw new IllegalArgumentException(name + " 必须为正数时长: " + duration);
        }
    }

    private static void validateNonNegativeDuration(@Nullable Duration duration, String name) {
        if (duration == null || duration.isNegative()) {
            throw new IllegalArgumentException(name + " 不能为 null 或负数时长: " + duration);
        }
    }

    private static void validateHeaderName(@Nullable String headerName, String propertyName) {
        if (!StringUtils.hasText(headerName)) {
            throw new IllegalArgumentException(propertyName + " 不能为空");
        }
        String trimmed = headerName.trim();
        for (int i = 0; i < trimmed.length(); i++) {
            char c = trimmed.charAt(i);
            if (!isValidHeaderTokenChar(c)) {
                throw new IllegalArgumentException(propertyName + " 包含非法 HTTP 标头字符: " + trimmed);
            }
        }
    }

    private static void validateDistinctHeaderNames(Map<String, String> namedHeaders) {
        Set<String> seen = new HashSet<>();
        for (Map.Entry<String, String> entry : namedHeaders.entrySet()) {
            validateHeaderName(entry.getValue(), entry.getKey());
            String lower = entry.getValue().trim().toLowerCase(Locale.ROOT);
            if (!seen.add(lower)) {
                throw new IllegalArgumentException("检测到冲突的重复 HTTP 标头名配置: " + entry.getKey() + "=" + entry.getValue());
            }
        }
    }

    private static void validateHeaderValueNoCtl(@Nullable String value, String propertyName) {
        if (value != null && GatewayPathNormalizer.containsControlChars(value)) {
            throw new IllegalArgumentException(propertyName + " 禁止包含 CR/LF 或 ASCII 控制字符");
        }
    }

    private static void validateRelativeLeadingSlashPath(@Nullable String path, String propertyName) {
        if (!StringUtils.hasText(path)) {
            throw new IllegalArgumentException(propertyName + " 不能为空");
        }
        String trimmed = path.trim();
        if (!trimmed.startsWith("/") || trimmed.startsWith("//") || GatewayPathNormalizer.containsControlChars(trimmed)) {
            throw new IllegalArgumentException(propertyName + " 必须是以单斜杠 '/' 开头的安全相对路径: " + trimmed);
        }
    }

    private static void validateCidrList(@Nullable List<String> rules, String propertyName) {
        if (rules == null || rules.isEmpty()) {
            return;
        }
        for (String rule : rules) {
            if (!StringUtils.hasText(rule)) {
                continue;
            }
            if (!isValidIpOrCidr(rule.trim())) {
                throw new IllegalArgumentException(propertyName + " 包含非法 IP 或 CIDR 规则: " + rule);
            }
        }
    }

    private static boolean isValidIpOrCidr(String rule) {
        int slash = rule.indexOf('/');
        String baseIp = slash >= 0 ? rule.substring(0, slash).trim() : rule;
        if (!StringUtils.hasText(baseIp)) {
            return false;
        }
        // 使用纯字节零 DNS 校验：baseIp 必须与自身匹配（若是 CIDR 则还须校验前缀位合法）
        if (slash < 0) {
            return CidrMatcher.matches(baseIp, baseIp);
        }
        String prefixStr = rule.substring(slash + 1).trim();
        try {
            int prefix = Integer.parseInt(prefixStr);
            if (prefix < 0) {
                return false;
            }
            return CidrMatcher.matches(baseIp, rule);
        } catch (NumberFormatException ex) {
            return false;
        }
    }

    private static boolean isValidHeaderTokenChar(char c) {
        return (c >= 'a' && c <= 'z')
                || (c >= 'A' && c <= 'Z')
                || (c >= '0' && c <= '9')
                || c == '-' || c == '_' || c == '.' || c == '!' || c == '#'
                || c == '$' || c == '%' || c == '&' || c == '\'' || c == '*'
                || c == '+' || c == '^' || c == '`' || c == '|' || c == '~';
    }
}
