package io.github.atengk.cloud.gateway.ratelimit;

import io.github.atengk.boot.core.util.DigestUtil;
import io.github.atengk.cloud.gateway.properties.AtengGatewayRateLimiterProperties;
import io.github.atengk.cloud.gateway.util.GatewayPathNormalizer;
import org.springframework.cloud.gateway.filter.ratelimit.KeyResolver;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.util.regex.Pattern;

/**
 * 基于接口路径与客户端 IP 双维度的分布式限流键解析器
 *
 * <p>核心加固特性：
 * <ol>
 *     <li><b>RESTful 动态路径归一化</b>：自动将纯数字 ID、UUID 及长十六进制段归一化为 {@code :id}
 *     （如 {@code /api/orders/12345} ➔ {@code /api/orders/:id}），杜绝攻击者遍历动态路径导致 Redis 键爆炸与限流绕过；</li>
 *     <li><b>Redis 键清洗与长度折叠</b>：剥离 {@code {}}（防 Cluster HashTag 槽倾斜）、空白与控制字符，
 *     超长键（默认 128 字符）自动按安全前缀 + SHA-256 摘要折叠，保护 Redis 内存；</li>
 *     <li><b>无锁纯反应式</b>：零阻塞 Netty EventLoop，路径复用 {@link GatewayPathNormalizer} 规范结果。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class ApiKeyResolver implements KeyResolver {

    public static final int DEFAULT_MAX_KEY_LENGTH = 128;

    private static final Pattern PURE_DIGITS = Pattern.compile("^\\d+$");
    private static final Pattern UUID_PATTERN = Pattern.compile(
            "^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$");
    private static final Pattern LONG_HEX = Pattern.compile("^[0-9a-fA-F]{16,}$");

    private final boolean normalizeApiPath;
    private final int maxKeyLength;

    public ApiKeyResolver() {
        this(true, DEFAULT_MAX_KEY_LENGTH);
    }

    public ApiKeyResolver(@Nullable AtengGatewayRateLimiterProperties properties) {
        this(
                properties == null || properties.isNormalizeApiPath(),
                (properties != null && properties.getMaxKeyLength() > 0)
                        ? properties.getMaxKeyLength()
                        : DEFAULT_MAX_KEY_LENGTH
        );
    }

    public ApiKeyResolver(boolean normalizeApiPath, int maxKeyLength) {
        this.normalizeApiPath = normalizeApiPath;
        this.maxKeyLength = maxKeyLength >= 16 ? maxKeyLength : DEFAULT_MAX_KEY_LENGTH;
    }

    @Override
    public Mono<String> resolve(ServerWebExchange exchange) {
        String path = GatewayPathNormalizer.resolveNormalizedPath(exchange);
        if (normalizeApiPath) {
            path = normalizePathForRateLimit(path);
        }
        String ip = IpKeyResolver.resolveClientIp(exchange);
        return Mono.just(sanitizeRateLimitKey(path + "_" + ip, maxKeyLength));
    }

    /**
     * 将 RESTful 动态 ID 路径段（纯数字、UUID、>=16 位 Hex）折叠为 {@code _id_}（避免引入大括号干扰 Redis Cluster HashTag）
     * 提示：采用 {@code :id} 语义占位符既清晰可读又不触发 Redis Cluster {@code {...}} 槽位路由倾斜。
     */
    public static String normalizePathForRateLimit(@Nullable String rawPath) {
        if (!StringUtils.hasText(rawPath)) {
            return "/";
        }
        String[] segments = rawPath.split("/", -1);
        StringBuilder sb = new StringBuilder(rawPath.length());
        for (int i = 0; i < segments.length; i++) {
            if (i > 0) {
                sb.append('/');
            }
            String seg = segments[i];
            if (seg.isEmpty()) {
                continue;
            }
            if (isDynamicIdSegment(seg)) {
                sb.append(":id");
            } else {
                sb.append(seg);
            }
        }
        return sb.length() == 0 ? "/" : sb.toString();
    }

    private static boolean isDynamicIdSegment(String segment) {
        if (PURE_DIGITS.matcher(segment).matches()) {
            return true;
        }
        if (segment.length() == 36 && UUID_PATTERN.matcher(segment).matches()) {
            return true;
        }
        return segment.length() >= 16 && LONG_HEX.matcher(segment).matches();
    }

    /**
     * 清洗限流 Key 中的大括号（防 Redis Cluster HashTag 槽倾斜）、空白与控制字符，并对超长键执行安全哈希折叠
     */
    public static String sanitizeRateLimitKey(@Nullable String rawKey, int maxLen) {
        if (!StringUtils.hasText(rawKey)) {
            return "unknown";
        }
        int limit = maxLen >= 16 ? maxLen : DEFAULT_MAX_KEY_LENGTH;
        StringBuilder sb = new StringBuilder(rawKey.length());
        for (int i = 0; i < rawKey.length(); i++) {
            char c = rawKey.charAt(i);
            if (c <= 0x20 || c >= 0x7F || c == '{' || c == '}') {
                sb.append('_');
            } else {
                sb.append(c);
            }
        }
        String sanitized = sb.toString();
        if (sanitized.length() <= limit) {
            return sanitized;
        }
        int prefixLen = Math.max(16, limit - 17);
        String hash = DigestUtil.sha256Hex(rawKey).substring(0, 16);
        return sanitized.substring(0, prefixLen) + "#" + hash;
    }
}
