package io.github.atengk.cloud.gateway.util;

import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.util.StringUtils;

import java.util.Locale;
import java.util.Set;

/**
 * 响应式网关二进制与流式媒体类型识别工具类
 *
 * <p>统一判定入站请求与出站响应是否属于二进制流、流式事件、非脚本栅格图像、办公文档或归档压缩载荷，
 * 在严格阻断通配符（含 {@code multipart/*}、{@code image/*}）与伪造子串绕过的前提下，
 * 防止边缘加解密与签名过滤链对大体积流式媒体执行整包缓冲或报文改写。</p>
 *
 * @author Ateng
 * @since 2026-12-14
 */
public final class GatewayMediaTypeUtils {

    /**
     * OOXML 办公文档子类型前缀（涵盖 Excel/Word/PowerPoint 等文档格式）
     */
    private static final String OOXML_SUBTYPE_PREFIX = "vnd.openxmlformats-officedocument.";

    /**
     * 允许直通放行的 {@code application/*} 精确二进制/流式/文档/归档子类型白名单
     */
    private static final Set<String> APPLICATION_BINARY_SUBTYPES = Set.of(
            "octet-stream",
            "x-ndjson",
            "ndjson",
            "grpc",
            "grpc+proto",
            "protobuf",
            "x-protobuf",
            "vnd.ms-excel",
            "vnd.ms-powerpoint",
            "msword",
            "pdf",
            "zip",
            "x-zip-compressed",
            "gzip",
            "x-gzip",
            "x-tar",
            "x-7z-compressed",
            "x-rar-compressed",
            "wasm"
    );

    /**
     * 允许直通放行的非脚本栅格图像子类型白名单（严禁放行 {@code image/*} 与可能含 XSS 脚本的 {@code image/svg+xml}）
     */
    private static final Set<String> SAFE_IMAGE_SUBTYPES = Set.of(
            "png", "jpeg", "jpg", "gif", "webp", "bmp", "avif", "x-icon", "vnd.microsoft.icon"
    );

    /**
     * 允许直通放行的常见音视频流媒体子类型白名单
     */
    private static final Set<String> SAFE_AUDIO_VIDEO_SUBTYPES = Set.of(
            "mpeg", "mp4", "webm", "ogg", "wav", "aac", "flac", "x-matroska", "quicktime", "mp2t"
    );

    /**
     * 允许直通放行的 Web 字体子类型白名单
     */
    private static final Set<String> SAFE_FONT_SUBTYPES = Set.of(
            "woff", "woff2", "ttf", "otf"
    );

    private GatewayMediaTypeUtils() {
    }

    /**
     * 判断给定媒体类型是否为二进制、流式传输、常见办公文档或压缩归档格式（大小写不敏感）
     *
     * <p>严格前置拒绝任何主类型或子类型通配符（含 {@code *&#47;*}、{@code multipart/*}、{@code application/*}），
     * 并采用精确匹配取代易被绕过的子串模糊匹配。</p>
     *
     * @param contentType HTTP Content-Type 媒体类型对象
     * @return 属于二进制、流式事件、办公文档或归档媒体类型时返回 {@code true}，否则返回 {@code false}
     */
    public static boolean isBinaryOrStreamingContentType(MediaType contentType) {
        if (contentType == null) {
            return false;
        }
        String rawType = contentType.getType();
        String rawSubtype = contentType.getSubtype();
        if (!StringUtils.hasText(rawType) || !StringUtils.hasText(rawSubtype)) {
            return false;
        }

        String type = rawType.trim().toLowerCase(Locale.ROOT);
        String subtype = rawSubtype.trim().toLowerCase(Locale.ROOT);

        // 1. 最优先拦截全部主/子类型通配符，彻底封堵 */*、multipart/*、application/* 绕过
        if ("*".equals(type) || "*".equals(subtype)) {
            return false;
        }

        // 2. multipart 明确子类型（form-data / mixed / byte-ranges 等）
        if ("multipart".equals(type)) {
            return true;
        }

        // 3. SSE / 流式文本精确匹配（拒绝 application/evil-event-stream 等伪造子串绕过）
        if ("text".equals(type)) {
            return "event-stream".equals(subtype);
        }

        // 4. application 精确白名单与 OOXML 前缀匹配
        if ("application".equals(type)) {
            if (APPLICATION_BINARY_SUBTYPES.contains(subtype)) {
                return true;
            }
            return subtype.startsWith(OOXML_SUBTYPE_PREFIX) && subtype.length() > OOXML_SUBTYPE_PREFIX.length();
        }

        // 5. 非脚本栅格图像白名单
        if ("image".equals(type)) {
            return SAFE_IMAGE_SUBTYPES.contains(subtype);
        }

        // 6. 音视频与字体流白名单
        if ("audio".equals(type) || "video".equals(type)) {
            return SAFE_AUDIO_VIDEO_SUBTYPES.contains(subtype);
        }
        if ("font".equals(type)) {
            return SAFE_FONT_SUBTYPES.contains(subtype);
        }
        return false;
    }

    /**
     * 判断 HTTP 标头是否声明了附件下载处置语义（严格匹配首段 disposition-type 为 {@code attachment}，
     * 杜绝 {@code inline; filename="attachment.json"} 被误判为附件）
     *
     * @param headers HTTP 标头集合
     * @return 明确为 {@code attachment} 处置类型时返回 {@code true}，否则返回 {@code false}
     */
    public static boolean isAttachmentDisposition(HttpHeaders headers) {
        if (headers == null) {
            return false;
        }
        String disposition = headers.getFirst(HttpHeaders.CONTENT_DISPOSITION);
        if (!StringUtils.hasText(disposition)) {
            return false;
        }
        int semicolonIdx = disposition.indexOf(';');
        String dispositionType = (semicolonIdx >= 0 ? disposition.substring(0, semicolonIdx) : disposition)
                .trim()
                .toLowerCase(Locale.ROOT);
        return "attachment".equals(dispositionType);
    }
}
