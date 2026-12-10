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
import org.springframework.util.StringUtils;
import org.springframework.web.server.ServerWebExchange;

import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;

/**
 * WebSocket 握手短票据存储键构造与多格式载荷解析助手
 *
 * <p>兼容以下线上与测试协议：
 * <ul>
 *     <li>{@code ateng-boot-satoken} {@code TempTokenHelper} / {@code SaTempUtil} 协议（键名默认
 *     {@code <saTokenName>:temp-token:<ticket>}，外层可能经 {@code SaSerializerTemplateForJson} 包装为 JSON 字符串字面量）；</li>
 *     <li>外部自定义前缀协议（如配置 {@code redis-key-prefix: "ateng:realtime:ticket:"}，直接读取裸 JSON 对象）；</li>
 *     <li>纯字符串 {@code userId} 或受控 {@code {tenantId}_{userId}} 复合标识载荷。</li>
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
     * 判断当前入站请求是否为合法的 {@code GET + Upgrade: websocket} 握手升级请求（严格拦截非 GET 伪造升级）
     */
    public static boolean isWebSocketUpgradeRequest(ServerWebExchange exchange) {
        if (exchange == null || exchange.getRequest() == null) {
            return false;
        }
        if (!HttpMethod.GET.equals(exchange.getRequest().getMethod())) {
            return false;
        }
        HttpHeaders headers = exchange.getRequest().getHeaders();
        String upgrade = headers != null ? headers.getUpgrade() : null;
        return StringUtils.hasText(upgrade)
                && GatewayConstants.UPGRADE_WEBSOCKET.equalsIgnoreCase(upgrade.trim());
    }

    /**
     * 安全提取 Sa-Token 全局配置令牌名（未初始化时返回 {@code null}）
     */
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
    public static Duration resolveOperationTimeout(AtengGatewaySecurityProperties securityProperties) {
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
     * 构建短票据在 Redis / SaTokenDao 中的完整存储键名
     */
    public static String buildStoreKey(String ticket, AtengGatewaySecurityProperties securityProperties) {
        if (!StringUtils.hasText(ticket)) {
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
     * 将存储层读取到的原始字符串载荷解析为受信主体身份模型
     */
    public static GatewayWsTicketPrincipal parseRawPayload(String rawStored,
                                                           ObjectMapper objectMapper,
                                                           boolean compositeLoginIdEnabled) {
        if (!StringUtils.hasText(rawStored)) {
            return null;
        }
        String trimmed = rawStored.trim();
        ObjectMapper mapper = objectMapper != null ? objectMapper : JsonUtil.getObjectMapper();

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
                return fromPlainString(inner, compositeLoginIdEnabled);
            }
            if (node.isObject()) {
                return fromJsonObject(node, mapper);
            }
            if (node.isNumber()) {
                return fromPlainString(node.asText(), compositeLoginIdEnabled);
            }
            return null;
        } catch (Exception ex) {
            // 非 JSON 纯字符串（如裸 userId 或 tenantId_userId）直接按字符串规则解包
            if (trimmed.startsWith("{") || trimmed.startsWith("[")) {
                log.warn("[GatewayWsTicket] 票据 JSON 载荷解析失败，拒绝该票据: {}", ex.getMessage());
                return null;
            }
            return fromPlainString(trimmed, compositeLoginIdEnabled);
        }
    }

    /**
     * 将非 Redis 内存 SaTokenDao 中的任意对象载荷解析为受信主体身份模型
     */
    public static GatewayWsTicketPrincipal parseObjectPayload(Object rawObject,
                                                              ObjectMapper objectMapper,
                                                              boolean compositeLoginIdEnabled) {
        if (rawObject == null) {
            return null;
        }
        if (rawObject instanceof GatewayWsTicketPrincipal principal) {
            return StringUtils.hasText(principal.userId()) ? principal : null;
        }
        if (rawObject instanceof CharSequence cs) {
            return parseRawPayload(cs.toString(), objectMapper, compositeLoginIdEnabled);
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

    private static GatewayWsTicketPrincipal fromPlainString(String raw, boolean compositeLoginIdEnabled) {
        if (!StringUtils.hasText(raw)) {
            return null;
        }
        String trimmed = raw.trim();
        if (compositeLoginIdEnabled) {
            int idx = trimmed.indexOf('_');
            if (idx > 0 && idx + 1 < trimmed.length()) {
                String tenantId = trimmed.substring(0, idx).trim();
                String userId = trimmed.substring(idx + 1).trim();
                if (StringUtils.hasText(userId)) {
                    return new GatewayWsTicketPrincipal(userId, StringUtils.hasText(tenantId) ? tenantId : null);
                }
            }
        }
        return new GatewayWsTicketPrincipal(trimmed, null);
    }

    private static String asNonBlankText(JsonNode node) {
        if (node == null || node.isNull() || node.isMissingNode()) {
            return null;
        }
        if (node.isValueNode()) {
            String text = node.asText();
            return StringUtils.hasText(text) ? text.trim() : null;
        }
        return null;
    }

    private static Set<String> extractStringSet(JsonNode node) {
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
    private static Map<String, Object> extractExtraAttributes(JsonNode node, ObjectMapper mapper) {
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
