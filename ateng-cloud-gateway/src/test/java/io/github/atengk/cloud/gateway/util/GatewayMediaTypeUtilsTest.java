package io.github.atengk.cloud.gateway.util;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link GatewayMediaTypeUtils} 二进制、办公文档与归档流式媒体类型识别单元测试
 *
 * @author Ateng
 * @since 2026-12-14
 */
class GatewayMediaTypeUtilsTest {

    @Test
    @DisplayName("识别常见办公文档与归档流式 MIME（含大小写混合与媒体参数）")
    void shouldRecognizeOfficeDocumentAndArchiveStreamingTypes() {
        assertTrue(GatewayMediaTypeUtils.isBinaryOrStreamingContentType(
                MediaType.parseMediaType("application/vnd.openxmlformats-officedocument.spreadsheetml.sheet")));
        assertTrue(GatewayMediaTypeUtils.isBinaryOrStreamingContentType(
                MediaType.parseMediaType("application/vnd.openxmlformats-officedocument.wordprocessingml.document")));
        assertTrue(GatewayMediaTypeUtils.isBinaryOrStreamingContentType(
                MediaType.parseMediaType("application/vnd.openxmlformats-officedocument.presentationml.presentation")));
        assertTrue(GatewayMediaTypeUtils.isBinaryOrStreamingContentType(
                MediaType.parseMediaType("application/vnd.ms-excel")));
        assertTrue(GatewayMediaTypeUtils.isBinaryOrStreamingContentType(
                MediaType.parseMediaType("application/msword")));
        assertTrue(GatewayMediaTypeUtils.isBinaryOrStreamingContentType(
                MediaType.parseMediaType("application/zip")));
        assertTrue(GatewayMediaTypeUtils.isBinaryOrStreamingContentType(
                MediaType.parseMediaType("application/x-zip-compressed")));
        assertTrue(GatewayMediaTypeUtils.isBinaryOrStreamingContentType(
                MediaType.APPLICATION_PDF));

        // 常见非脚本栅格图像严格白名单
        assertTrue(GatewayMediaTypeUtils.isBinaryOrStreamingContentType(MediaType.IMAGE_PNG));
        assertTrue(GatewayMediaTypeUtils.isBinaryOrStreamingContentType(MediaType.IMAGE_JPEG));
        assertTrue(GatewayMediaTypeUtils.isBinaryOrStreamingContentType(MediaType.IMAGE_GIF));
        assertTrue(GatewayMediaTypeUtils.isBinaryOrStreamingContentType(MediaType.parseMediaType("image/webp")));
        assertTrue(GatewayMediaTypeUtils.isBinaryOrStreamingContentType(MediaType.parseMediaType("image/bmp")));

        assertTrue(GatewayMediaTypeUtils.isBinaryOrStreamingContentType(
                MediaType.parseMediaType("APPLICATION/VND.OPENXMLFORMATS-OFFICEDOCUMENT.SPREADSHEETML.SHEET; charset=UTF-8")));
        assertTrue(GatewayMediaTypeUtils.isBinaryOrStreamingContentType(
                MediaType.parseMediaType("Application/Vnd.Ms-Excel")));
        assertTrue(GatewayMediaTypeUtils.isBinaryOrStreamingContentType(
                MediaType.parseMediaType("Application/Msword")));
        assertTrue(GatewayMediaTypeUtils.isBinaryOrStreamingContentType(
                MediaType.parseMediaType("IMAGE/PNG")));
        assertTrue(GatewayMediaTypeUtils.isBinaryOrStreamingContentType(
                MediaType.parseMediaType("Image/Webp; charset=binary")));
        assertTrue(GatewayMediaTypeUtils.isBinaryOrStreamingContentType(
                MediaType.parseMediaType("APPLICATION/ZIP")));
        assertTrue(GatewayMediaTypeUtils.isBinaryOrStreamingContentType(
                MediaType.parseMediaType("Application/X-Zip-Compressed")));
        assertTrue(GatewayMediaTypeUtils.isBinaryOrStreamingContentType(
                MediaType.parseMediaType("APPLICATION/PDF; charset=utf-8")));
    }

    @Test
    @DisplayName("保持既有 multipart、octet-stream 与 event-stream 识别行为不变")
    void shouldPreserveExistingBinaryAndStreamingTypes() {
        assertTrue(GatewayMediaTypeUtils.isBinaryOrStreamingContentType(MediaType.MULTIPART_FORM_DATA));
        assertTrue(GatewayMediaTypeUtils.isBinaryOrStreamingContentType(MediaType.MULTIPART_MIXED));
        assertTrue(GatewayMediaTypeUtils.isBinaryOrStreamingContentType(
                MediaType.parseMediaType("multipart/related; boundary=boundary-1")));
        assertTrue(GatewayMediaTypeUtils.isBinaryOrStreamingContentType(MediaType.APPLICATION_OCTET_STREAM));
        assertTrue(GatewayMediaTypeUtils.isBinaryOrStreamingContentType(
                MediaType.parseMediaType("APPLICATION/OCTET-STREAM")));
        assertTrue(GatewayMediaTypeUtils.isBinaryOrStreamingContentType(MediaType.TEXT_EVENT_STREAM));
        assertTrue(GatewayMediaTypeUtils.isBinaryOrStreamingContentType(
                MediaType.parseMediaType("text/event-stream;charset=UTF-8")));
    }

    @Test
    @DisplayName("拒绝空值、通配符绕过、常规 JSON 及非 application 前缀的伪造子类型")
    void shouldRejectWildcardsJsonAndUnmatchedTypes() {
        assertFalse(GatewayMediaTypeUtils.isBinaryOrStreamingContentType(null));
        assertFalse(GatewayMediaTypeUtils.isBinaryOrStreamingContentType(MediaType.ALL));
        assertFalse(GatewayMediaTypeUtils.isBinaryOrStreamingContentType(MediaType.parseMediaType("application/*")));
        assertFalse(GatewayMediaTypeUtils.isBinaryOrStreamingContentType(MediaType.parseMediaType("text/*")));
        assertFalse(GatewayMediaTypeUtils.isBinaryOrStreamingContentType(MediaType.parseMediaType("image/*")));
        assertFalse(GatewayMediaTypeUtils.isBinaryOrStreamingContentType(MediaType.parseMediaType("image/svg+xml")));
        assertFalse(GatewayMediaTypeUtils.isBinaryOrStreamingContentType(
                MediaType.parseMediaType("IMAGE/SVG+XML; charset=utf-8")));

        assertFalse(GatewayMediaTypeUtils.isBinaryOrStreamingContentType(MediaType.APPLICATION_JSON));
        assertFalse(GatewayMediaTypeUtils.isBinaryOrStreamingContentType(
                MediaType.parseMediaType("application/json;charset=UTF-8")));
        assertFalse(GatewayMediaTypeUtils.isBinaryOrStreamingContentType(MediaType.APPLICATION_PROBLEM_JSON));
        assertFalse(GatewayMediaTypeUtils.isBinaryOrStreamingContentType(MediaType.TEXT_PLAIN));
        assertFalse(GatewayMediaTypeUtils.isBinaryOrStreamingContentType(MediaType.APPLICATION_XML));
        assertFalse(GatewayMediaTypeUtils.isBinaryOrStreamingContentType(MediaType.APPLICATION_FORM_URLENCODED));

        assertFalse(GatewayMediaTypeUtils.isBinaryOrStreamingContentType(
                new MediaType("application", "vnd.openxmlformats-officedocument.")));
        assertFalse(GatewayMediaTypeUtils.isBinaryOrStreamingContentType(MediaType.parseMediaType("text/pdf")));
        assertFalse(GatewayMediaTypeUtils.isBinaryOrStreamingContentType(MediaType.parseMediaType("text/zip")));
    }

    @Test
    @DisplayName("识别 Content-Disposition attachment 附件下载声明（大小写不敏感）")
    void shouldDetectAttachmentDispositionCaseInsensitively() {
        assertFalse(GatewayMediaTypeUtils.isAttachmentDisposition(null));

        HttpHeaders emptyHeaders = new HttpHeaders();
        assertFalse(GatewayMediaTypeUtils.isAttachmentDisposition(emptyHeaders));

        HttpHeaders inlineHeaders = new HttpHeaders();
        inlineHeaders.set(HttpHeaders.CONTENT_DISPOSITION, "inline; filename=preview.pdf");
        assertFalse(GatewayMediaTypeUtils.isAttachmentDisposition(inlineHeaders));

        HttpHeaders attachmentHeaders = new HttpHeaders();
        attachmentHeaders.set(HttpHeaders.CONTENT_DISPOSITION, "ATTACHMENT; filename=\"archive.zip\"");
        assertTrue(GatewayMediaTypeUtils.isAttachmentDisposition(attachmentHeaders));
    }
}
