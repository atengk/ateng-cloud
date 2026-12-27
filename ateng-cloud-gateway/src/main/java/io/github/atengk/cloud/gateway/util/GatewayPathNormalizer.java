package io.github.atengk.cloud.gateway.util;

import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import org.springframework.http.HttpStatus;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.util.StringUtils;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.util.UriUtils;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Locale;

/**
 * 响应式网关统一路径安全规范化与日志防注入清洗工具类
 *
 * <p>核心防卫契约：
 * <ol>
 *     <li>严禁使用表单解码器 {@code URLDecoder}（防止篡改路径中的合法 {@code +} 号），统一使用 RFC 3986 {@link UriUtils#decode}；</li>
 *     <li>直接熔断 {@code ..}、{@code /./}、反斜杠 {@code \} / {@code %5c}、编码斜杠 {@code %2f}、矩阵参数 {@code ;} / {@code %3b}、
 *     空字节 {@code \0} / {@code %00}、ASCII 控制字符及多层重复编码（{@code %25xx}），杜绝编码绕过鉴权/OpenAPI/CORS/签名防线；</li>
 *     <li>允许合法单层 UTF-8 / ASCII 百分号编码（如中文路径），统一输出解码并折叠连续斜杠后的规范路径供全链路安全匹配共享。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public final class GatewayPathNormalizer {

    /**
     * 路径安全校验失败统一错误文案
     */
    public static final String INVALID_PATH_MSG = "非法请求路径：检测到目录穿越、矩阵参数或畸形编码字符";

    private GatewayPathNormalizer() {
    }

    /**
     * 对原始 URI 路径执行安全校验并产出单层解码、折叠连续斜杠后的规范路径
     *
     * @param rawPath 原始未解码路径（来自 {@link URI#getRawPath()}）
     * @return 规范化后的安全路径（空路径兜底返回 {@code "/"}）
     * @throws ResponseStatusException 命中目录穿越、非法编码、矩阵参数或控制字符时抛出 HTTP 400
     */
    public static String normalizeOrThrow(String rawPath) {
        if (!StringUtils.hasText(rawPath)) {
            return "/";
        }

        // 1. 原始路径前置拦截危险字符、矩阵参数、反斜杠、编码点号/斜杠及多层编码
        if (containsRawDangerToken(rawPath)) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, INVALID_PATH_MSG);
        }

        // 2. 执行单层 RFC 3986 路径解码（保留合法 + 号，拒绝非法 % 序列）
        String decoded;
        try {
            decoded = UriUtils.decode(rawPath, StandardCharsets.UTF_8);
        } catch (IllegalArgumentException ex) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "非法请求路径：URL 编码格式无效", ex);
        }

        // 3. 检测解码后仍残留的穿越段、矩阵参数、反斜杠、控制字符或潜在二次编码
        if (containsDecodedDangerToken(decoded)) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, INVALID_PATH_MSG);
        }

        // 4. 折叠连续多斜杠（/// -> /）
        return collapseSlashes(decoded);
    }

    /**
     * 解析当前请求已校验的规范路径（优先复用 {@link GatewayConstants#ATTR_NORMALIZED_PATH}，
     * 在单测或跳过路径校验过滤器时按需实时规范化，畸形路径安全降级回原始路径以免破坏旁路）
     *
     * @param exchange 响应式交换机
     * @return 规范化路径（永远非空，至少返回 {@code "/"}）
     */
    public static String resolveNormalizedPath(ServerWebExchange exchange) {
        if (exchange == null) {
            return "/";
        }
        Object cached = exchange.getAttributes().get(GatewayConstants.ATTR_NORMALIZED_PATH);
        if (cached instanceof String cachedPath && StringUtils.hasText(cachedPath)) {
            return cachedPath;
        }
        ServerHttpRequest request = exchange.getRequest();
        if (request == null) {
            return "/";
        }
        URI uri = request.getURI();
        String rawPath = uri != null ? uri.getRawPath() : null;
        if (!StringUtils.hasText(rawPath)) {
            String pathVal = request.getPath().value();
            return StringUtils.hasText(pathVal) ? collapseSlashes(pathVal) : "/";
        }
        try {
            String normalized = normalizeOrThrow(rawPath);
            exchange.getAttributes().put(GatewayConstants.ATTR_NORMALIZED_PATH, normalized);
            return normalized;
        } catch (ResponseStatusException ignored) {
            // 仅在路径校验过滤器被显式关闭时降级解码，尽量保证安全匹配不因编码漂移失效
            try {
                return collapseSlashes(UriUtils.decode(rawPath, StandardCharsets.UTF_8));
            } catch (IllegalArgumentException ex) {
                return collapseSlashes(rawPath);
            }
        }
    }

    /**
     * 折叠路径中的连续斜杠，空串归一为 {@code "/"}
     *
     * @param path 路径字符串
     * @return 折叠后的路径
     */
    public static String collapseSlashes(String path) {
        if (!StringUtils.hasText(path)) {
            return "/";
        }
        StringBuilder sb = new StringBuilder(path.length());
        boolean prevSlash = false;
        for (int i = 0; i < path.length(); i++) {
            char c = path.charAt(i);
            if (c == '/') {
                if (!prevSlash) {
                    sb.append(c);
                    prevSlash = true;
                }
            } else {
                sb.append(c);
                prevSlash = false;
            }
        }
        return sb.length() == 0 ? "/" : sb.toString();
    }

    /**
     * 清洗用于日志输出的不可信字符串，消除 CRLF 日志注入与超长放大风险
     *
     * @param value  原始文本
     * @param maxLen 最大允许保留字符数
     * @return 清洗后的单行安全文本
     */
    public static String sanitizeForLog(String value, int maxLen) {
        if (value == null || value.isEmpty()) {
            return "-";
        }
        int limit = maxLen > 0 ? maxLen : 256;
        int end = Math.min(value.length(), limit);
        StringBuilder sb = new StringBuilder(end + 16);
        for (int i = 0; i < end; i++) {
            char c = value.charAt(i);
            if (c < 0x20 || c == 0x7F) {
                sb.append('_');
            } else {
                sb.append(c);
            }
        }
        if (value.length() > limit) {
            sb.append("...(truncated)");
        }
        return sb.toString();
    }

    /**
     * 原始未解码路径危险特征扫描
     */
    public static boolean containsRawDangerToken(String rawPath) {
        if (rawPath == null || rawPath.isEmpty()) {
            return false;
        }
        if (containsControlChars(rawPath)) {
            return true;
        }
        String lower = rawPath.toLowerCase(Locale.ROOT);
        // 拦截原始反斜杠、矩阵参数分号、双点号穿越、空字节及编码后的危险分隔符/点号
        if (lower.indexOf('\\') >= 0
                || lower.indexOf(';') >= 0
                || lower.contains("..")
                || lower.contains("%00")
                || lower.contains("%2e")
                || lower.contains("%2f")
                || lower.contains("%5c")
                || lower.contains("%3b")) {
            return true;
        }
        // 拦截任意多层重复编码（%25 后跟两位十六进制字符，如 %252e、%252f、%2561）
        int idx = lower.indexOf("%25");
        while (idx >= 0) {
            if (idx + 4 < lower.length()
                    && isHexDigit(lower.charAt(idx + 3))
                    && isHexDigit(lower.charAt(idx + 4))) {
                return true;
            }
            idx = lower.indexOf("%25", idx + 3);
        }
        return hasSingleDotSegment(lower);
    }

    /**
     * 解码后路径危险特征扫描
     */
    public static boolean containsDecodedDangerToken(String decodedPath) {
        if (decodedPath == null || decodedPath.isEmpty()) {
            return false;
        }
        if (containsControlChars(decodedPath)) {
            return true;
        }
        if (decodedPath.indexOf('\\') >= 0
                || decodedPath.indexOf(';') >= 0
                || decodedPath.contains("..")) {
            return true;
        }
        return hasSingleDotSegment(decodedPath);
    }

    /**
     * 检查是否包含 ASCII 控制字符（0x00~0x1F 与 0x7F）
     */
    public static boolean containsControlChars(String value) {
        if (value == null || value.isEmpty()) {
            return false;
        }
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c < 0x20 || c == 0x7F) {
                return true;
            }
        }
        return false;
    }

    /**
     * 检测单点路径段（如 {@code /./api}、{@code /api/.} 或孤立 {@code .}）
     */
    private static boolean hasSingleDotSegment(String path) {
        int len = path.length();
        int start = 0;
        while (start <= len) {
            int slash = path.indexOf('/', start);
            int end = (slash < 0) ? len : slash;
            if (end - start == 1 && path.charAt(start) == '.') {
                return true;
            }
            if (slash < 0) {
                break;
            }
            start = slash + 1;
        }
        return false;
    }

    private static boolean isHexDigit(char c) {
        return (c >= '0' && c <= '9')
                || (c >= 'a' && c <= 'f')
                || (c >= 'A' && c <= 'F');
    }
}
