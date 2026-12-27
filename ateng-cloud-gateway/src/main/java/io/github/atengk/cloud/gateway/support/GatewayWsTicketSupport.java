package io.github.atengk.cloud.gateway.support;

import cn.dev33.satoken.SaManager;
import cn.dev33.satoken.config.SaTokenConfig;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.atengk.boot.core.util.JsonUtil;
import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import io.github.atengk.cloud.gateway.model.GatewayWsTicketPrincipal;
import io.github.atengk.cloud.gateway.properties.AtengGatewaySecurityProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewayWsTicketProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;
import org.springframework.web.server.ServerWebExchange;

import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * WebSocket 握手短票据存储键构造、RFC 6455 握手严审与多格式载荷解析助手
 *
 * <p>核心防卫契约：
 * <ul>
 *     <li>严格按 RFC 6455 §4.2.1 校验 WebSocket 握手四要素（{@code GET} + {@code Upgrade: websocket} +
 *     {@code Connection: Upgrade} + 合法 {@code Sec-WebSocket-Key} + {@code Sec-WebSocket-Version: 13}），
 *     彻底阻断普通 REST GET 伪造单行 {@code Upgrade} 头滥用短票据；</li>
 *     <li>校验票据格式仅含安全字符集 {@code [A-Za-z0-9._-]{4,256}}，防 Redis 键注入与超大键放大；</li>
 *     <li>提供 {@link #maskStoreKey(String)} 脱敏日志键名，严禁在 Redis 故障日志中泄露未核销明文票据。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-12-10
 */
public final class GatewayWsTicketSupport {

    private static final Logger log = LoggerFactory.getLogger(GatewayWsTicketSupport.class);

    public static final String DEFAULT_SATOKEN_NAME = "satoken";
    public static final String TEMP_TOKEN_NAMESPACE = "temp-token";
    public static final Duration DEFAULT_OPERATION_TIMEOUT = Duration.ofSeconds(3);

    private static final Pattern SAFE_TICKET_PATTERN = Pattern.compile("^[A-Za-z0-9._-]{4,256}$");

    /**
     * Redis 单键原子读取并删除 Lua 脚本（GET + DEL，杜绝并发 TOCTOU 重放双花）
     */
    public static final String CONSUME_LUA_SCRIPT =
            "local val = redis.call('GET', KEYS[1])\n"
                    + "if val then\n"
                    + "    redis.call('DEL', KEYS[1])\n"
                    + "    return val\n"
                    + "end\n"
                    + "return nil";

    private GatewayWsTicketSupport() {
    }

    /**
     * 严格按 RFC 6455 判断当前入站请求是否为合法 WebSocket 握手升级请求
     * （强制校验 {@code GET} + {@code Upgrade: websocket} + {@code Connection} 含 {@code Upgrade} +
     * {@code Sec-WebSocket-Key} 非空 + {@code Sec-WebSocket-Version: 13}，阻断普通 REST GET 伪造滥用）
     */
    public static boolean isWebSocketUpgradeRequest(@Nullable ServerWebExchange exchange) {
        if (exchange == null || exchange.getRequest() == null) {
            return false;
        }
        if (!HttpMethod.GET.equals(exchange.getRequest().getMethod())) {
            return false;
        }
        HttpHeaders headers = exchange.getRequest().getHeaders();
        if (headers == null) {
            return false;
        }
        String upgrade = headers.getUpgrade();
        if (!StringUtils.hasText(upgrade)
                || !GatewayConstants.UPGRADE_WEBSOCKET.equalsIgnoreCase(upgrade.trim())) {
            return false;
        }
        if (!hasUpgradeConnectionToken(headers.getConnection())) {
            return false;
        }
        String wsKey = headers.getFirst(GatewayConstants.SEC_WEBSOCKET_KEY);
        if (!StringUtils.hasText(wsKey) || wsKey.trim().length() < 8 || wsKey.trim().length() > 128) {
            return false;
        }
        String wsVersion = headers.getFirst(GatewayConstants.SEC_WEBSOCKET_VERSION);
        return "13".equals(wsVersion != null ? wsVersion.trim() : null);
    }

    private static boolean hasUpgradeConnectionToken(@Nullable List<String> connectionValues) {
        if (connectionValues == null || connectionValues.isEmpty()) {
            return false;
        }
        for (String token : connectionValues) {
            if (!StringUtils.hasText(token)) {
                continue;
            }
            for (String part : token.split(",")) {
                if ("upgrade".equalsIgnoreCase(part.trim())) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * 校验短票据格式是否安全（仅允许 {@code [A-Za-z0-9._-]{4,256}}，防 Redis Key 注入与超大键攻击）
     */
    public static boolean isValidTicketFormat(@Nullable String ticket) {
        return StringUtils.hasText(ticket) && SAFE_TICKET_PATTERN.matcher(ticket.trim()).matches();
    }

    /**
     * 对日志中输出的票据存储键进行安全脱敏，防止 Redis 故障时泄露未消费明文票据
     */
    public static String maskStoreKey(@Nullable String storeKey) {
        if (!StringUtils.hasText(storeKey)) {
            return "-";
        }
        int lastColon = storeKey.lastIndexOf(':');
        if (lastColon >= 0 && lastColon + 1 < storeKey.length()) {
            String prefix = storeKey.substring(0, lastColon + 1);
            String ticketPart = storeKey.substring(lastColon + 1);
            if (ticketPart.length() <= 6) {
                return prefix + "***";
            }
            return prefix + ticketPart.substring(0, 3) + "***" + ticketPart.substring(ticketPart.length() - 2);
        }
        return "***";
    }

    /**
     * 安全提取 Sa-Token 全局配置令牌名（未初始化时返回 {@code null}）
     */
    @Nullable
    public static String resolveSaManagerTokenNameSafely() {
        try {
            SaTokenConfig config = SaManager.getConfig();
            if (config != null && StringUtils.hasText(config.getTokenName())) {
                return config.getTokenName().trim();
            }
        } catch (Throwable ex) {
            log.debug("[GatewayWsTicket] SaManager 全局配置尚未就绪: {}", ex.getMessage());
        }
        return null;
    }

    /**
     * 解析有界票据核销操作超时时间（默认 3s，避免网络悬挂阻塞）
     */
    public static Duration resolveOperationTimeout(@Nullable AtengGatewaySecurityProperties securityProperties) {
        Duration configured = securityProperties != null ? securityProperties.getSaTokenRedisTimeout() : null;
        if (configured != null && !configured.isNegative() && !configured.isZero()) {
            return configured;
        }
        return DEFAULT_OPERATION_TIMEOUT;
    }

    /**
     * 解析当前网关配置的全局 Sa-Token 基础令牌名称（默认 {@code satoken}）
     */
    public static String resolveGlobalSaTokenName() {
        String tokenName = resolveSaManagerTokenNameSafely();
        return tokenName != null ? tokenName : DEFAULT_SATOKEN_NAME;
    }

    /**
     * 构建短票据在 Redis / SaTokenDao 中的完整存储键名（非法格式票据直接返回 {@code null}）
     */
    @Nullable
    public static String buildStoreKey(@Nullable String ticket, @Nullable AtengGatewaySecurityProperties securityProperties) {
        if (!isValidTicketFormat(ticket)) {
            return null;
        }
        String normalizedTicket = ticket.trim();
        AtengGatewayWsTicketProperties wsProps = securityProperties != null ? securityProperties.getWsTicket() : null;
        if (wsProps != null && StringUtils.hasText(wsProps.getRedisKeyPrefix())) {
            return wsProps.getRedisKeyPrefix().trim() + normalizedTicket;
        }
        return resolveGlobalSaTokenName() + ":" + TEMP_TOKEN_NAMESPACE + ":" + normalizedTicket;
    }

    /**
     * 将存储层读取到的原始字符串载荷解析为受信主体身份模型（默认使用 {@code "_"} 复合分隔符）
     */
    @Nullable
    public static GatewayWsTicketPrincipal parseRawPayload(@Nullable String rawStored,
                                                           @Nullable ObjectMapper objectMapper,
                                                           boolean compositeLoginIdEnabled) {
        return parseRawPayload(rawStored, objectMapper, compositeLoginIdEnabled, "_");
    }

    /**
     * 将存储层读取到的原始字符串载荷解析为受信主体身份模型（支持自定义复合主键分隔符）
     */
    @Nullable
    public static GatewayWsTicketPrincipal parseRawPayload(@Nullable String rawStored,
                                                           @Nullable ObjectMapper objectMapper,
                                                           boolean compositeLoginIdEnabled,
                                                           @Nullable String compositeDelimiter) {
        if (!StringUtils.hasText(rawStored)) {
            return null;
        }
        String trimmed = rawStored.trim();
        ObjectMapper mapper = objectMapper != null ? objectMapper : JsonUtil.getObjectMapper();
        String delimiter = StringUtils.hasText(compositeDelimiter) ? compositeDelimiter : "_";

        try {
            JsonNode node = mapper.readTree(trimmed);
            if (node == null || node.isNull()) {
                return null;
            }
            // 兼容 TempTokenHelper 经 SaJsonTemplateForJackson 序列化后的外层字符串字面量包装 ("\"...\"")
            if (node.isTextual()) {
                String unwrapped = node.asText();
                if (!StringUtils.hasText(unwrapped)) {
                    return null;
                }
                String inner = unwrapped.trim();
                if (inner.startsWith("{")) {
                    JsonNode innerNode = mapper.readTree(inner);
                    if (innerNode != null && innerNode.isObject()) {
                        return fromJsonObject(innerNode, mapper);
                    }
                    return null;
                }
                if (inner.startsWith("[") || "null".equalsIgnoreCase(inner)) {
                    return null;
                }
                return fromPlainString(inner, compositeLoginIdEnabled, delimiter);
            }
            if (node.isObject()) {
                return fromJsonObject(node, mapper);
            }
            if (node.isNumber()) {
                return fromPlainString(node.asText(), compositeLoginIdEnabled, delimiter);
            }
            return null;
        } catch (Exception ex) {
            if (trimmed.startsWith("{") || trimmed.startsWith("[")) {
                log.warn("[GatewayWsTicket] 票据 JSON 载荷解析失败，拒绝该票据: {}", ex.getMessage());
                return null;
            }
            return fromPlainString(trimmed, compositeLoginIdEnabled, delimiter);
        }
    }

    /**
     * 将非 Redis 内存 SaTokenDao 中的任意对象载荷解析为受信主体身份模型
     */
    @Nullable
    public static GatewayWsTicketPrincipal parseObjectPayload(@Nullable Object rawObject,
                                                              @Nullable ObjectMapper objectMapper,
                                                              boolean compositeLoginIdEnabled) {
        return parseObjectPayload(rawObject, objectMapper, compositeLoginIdEnabled, "_");
    }

    @Nullable
    public static GatewayWsTicketPrincipal parseObjectPayload(@Nullable Object rawObject,
                                                              @Nullable ObjectMapper objectMapper,
                                                              boolean compositeLoginIdEnabled,
                                                              @Nullable String compositeDelimiter) {
        if (rawObject == null) {
            return null;
        }
        if (rawObject instanceof GatewayWsTicketPrincipal principal) {
            return StringUtils.hasText(principal.userId()) ? principal : null;
        }
        if (rawObject instanceof CharSequence cs) {
            return parseRawPayload(cs.toString(), objectMapper, compositeLoginIdEnabled, compositeDelimiter);
        }
        ObjectMapper mapper = objectMapper != null ? objectMapper : JsonUtil.getObjectMapper();
        try {
            JsonNode node = mapper.valueToTree(rawObject);
            if (node != null && node.isObject()) {
                return fromJsonObject(node, mapper);
            }
        } catch (Exception ex) {
            log.warn("[GatewayWsTicket] 内存票据对象转换失败: {}", ex.getMessage());
            return null;
        }
        return null;
    }

    @Nullable
    private static GatewayWsTicketPrincipal fromJsonObject(JsonNode node, ObjectMapper mapper) {
        String userId = asNonBlankText(node.get("userId"));
        if (userId == null) {
            return null;
        }
        String tenantId = asNonBlankText(node.get("tenantId"));
        String loginType = asNonBlankText(node.get("loginType"));
        boolean superAdmin = node.hasNonNull("superAdmin") && node.get("superAdmin").asBoolean(false);
        Set<String> roles = extractStringSet(node.get("roles"));
        if (roles.isEmpty()) {
            roles = extractStringSet(node.get("roleKeys"));
        }
        Set<String> permissions = extractStringSet(node.get("permissions"));
        if (permissions.isEmpty()) {
            permissions = extractStringSet(node.get("perms"));
        }
        Map<String, Object> extraAttributes = extractExtraAttributes(node.get("extraAttributes"), mapper);

        return new GatewayWsTicketPrincipal(
                userId,
                tenantId,
                loginType,
                roles,
                permissions,
                superAdmin,
                extraAttributes
        );
    }

    @Nullable
    private static GatewayWsTicketPrincipal fromPlainString(String raw, boolean compositeLoginIdEnabled, String delimiter) {
        if (!StringUtils.hasText(raw)) {
            return null;
        }
        String trimmed = raw.trim();
        if (compositeLoginIdEnabled && StringUtils.hasText(delimiter)) {
            int idx = trimmed.indexOf(delimiter);
            if (idx > 0 && idx + delimiter.length() < trimmed.length()) {
                String tenantId = trimmed.substring(0, idx).trim();
                String userId = trimmed.substring(idx + delimiter.length()).trim();
                if (StringUtils.hasText(userId)) {
                    return new GatewayWsTicketPrincipal(userId, StringUtils.hasText(tenantId) ? tenantId : null);
                }
            }
        }
        return new GatewayWsTicketPrincipal(trimmed, null);
    }

    @Nullable
    private static String asNonBlankText(@Nullable JsonNode node) {
        if (node == null || node.isNull() || node.isMissingNode()) {
            return null;
        }
        if (node.isValueNode()) {
            String text = node.asText();
            return StringUtils.hasText(text) ? text.trim() : null;
        }
        return null;
    }

    private static Set<String> extractStringSet(@Nullable JsonNode node) {
        if (node == null || node.isNull() || node.isMissingNode()) {
            return Collections.emptySet();
        }
        Set<String> result = new LinkedHashSet<>();
        if (node.isArray()) {
            for (JsonNode element : node) {
                String text = asNonBlankText(element);
                if (text != null) {
                    result.add(text);
                }
            }
        } else if (node.isTextual()) {
            for (String part : node.asText().split(",")) {
                if (StringUtils.hasText(part)) {
                    result.add(part.trim());
                }
            }
        }
        return result.isEmpty() ? Collections.emptySet() : Collections.unmodifiableSet(result);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> extractExtraAttributes(@Nullable JsonNode node, ObjectMapper mapper) {
        if (node == null || !node.isObject() || node.isEmpty()) {
            return Collections.emptyMap();
        }
        try {
            Map<String, Object> converted = mapper.convertValue(node, LinkedHashMap.class);
            return converted != null && !converted.isEmpty()
                    ? Collections.unmodifiableMap(converted)
                    : Collections.emptyMap();
        } catch (Exception ex) {
            return Collections.emptyMap();
        }
    }
}
