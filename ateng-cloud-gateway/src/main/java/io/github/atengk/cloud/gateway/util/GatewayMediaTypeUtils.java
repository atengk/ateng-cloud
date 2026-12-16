package io.github.atengk.cloud.gateway.util;

import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.util.StringUtils;

import java.util.Locale;

/**
 * 响应式网关二进制与流式媒体类型识别工具类
 *
 * <p>统一判定入站请求与出站响应是否属于二进制流、流式事件、非脚本栅格图像、办公文档或归档压缩载荷，
 * 在不放行通配符绕过的前提下，防止边缘加解密与签名过滤链对大体积流式媒体执行整包缓冲或报文改写。</p>
 *
 * @author Ateng
 * @since 2026-12-14
 */
public final class GatewayMediaTypeUtils {

    /**
     * OOXML 办公文档子类型前缀（涵盖 Excel/Word/PowerPoint 等文档格式）
     */
    private static final String OOXML_SUBTYPE_PREFIX = "vnd.openxmlformats-officedocument.";

    private GatewayMediaTypeUtils() {
    }

    /**
     * 判断给定媒体类型是否为二进制、流式传输、常见办公文档或压缩归档格式（大小写不敏感）
     *
     * <p>明确拒绝主/子类型通配符匹配，避免 {@code application} 通配或全通配误跳过安全校验。</p>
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

        // 严格防通配符绕过，禁止全通配媒体类型触发流式豁免
        if ("*".equals(type)) {
            return false;
        }
        if ("multipart".equals(type)) {
            return true;
        }
        if ("*".equals(subtype)) {
            return false;
        }
        if (subtype.contains("octet-stream") || subtype.contains("event-stream")) {
            return true;
        }
        if ("application".equals(type)) {
            if (subtype.startsWith(OOXML_SUBTYPE_PREFIX) && subtype.length() > OOXML_SUBTYPE_PREFIX.length()) {
                return true;
            }
            return "vnd.ms-excel".equals(subtype)
                    || "msword".equals(subtype)
                    || "zip".equals(subtype)
                    || "x-zip-compressed".equals(subtype)
                    || "pdf".equals(subtype);
        }
        // 严格白名单放行常见非脚本栅格图像，严禁使用 image/* 或放行可能含 XSS 脚本的 image/svg+xml
        if ("image".equals(type)) {
            return "png".equals(subtype)
                    || "jpeg".equals(subtype)
                    || "gif".equals(subtype)
                    || "webp".equals(subtype)
                    || "bmp".equals(subtype);
        }
        return false;
    }

    /**
     * 判断 HTTP 标头是否声明了附件下载处置语义（{@code Content-Disposition: attachment}）
     *
     * @param headers HTTP 标头集合
     * @return 包含 {@code attachment} 声明时返回 {@code true}，否则返回 {@code false}
     */
    public static boolean isAttachmentDisposition(HttpHeaders headers) {
        if (headers == null) {
            return false;
        }
        String disposition = headers.getFirst(HttpHeaders.CONTENT_DISPOSITION);
        return StringUtils.hasText(disposition)
                && disposition.toLowerCase(Locale.ROOT).contains("attachment");
    }
}
