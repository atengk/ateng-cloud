package io.github.atengk.cloud.feign.support;

import feign.Response;
import io.github.atengk.boot.core.code.CommonResultCode;
import io.github.atengk.boot.core.exception.BusinessException;
import org.springframework.http.HttpHeaders;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.PushbackInputStream;
import java.util.Collection;
import java.util.Locale;
import java.util.Map;
import java.util.zip.GZIPInputStream;
import java.util.zip.Inflater;
import java.util.zip.InflaterInputStream;

/**
 * Feign 响应流有界读取与 GZIP/Deflate 透明解压共享支撑工具
 * <p>
 * 消除正常解码器（{@code AtengFeignDecoder}）与错误解码器（{@code AtengFeignErrorDecoder}）间的重复流防爆与解压逻辑：
 * 1. 识别 GZIP 魔数（{@code 0x1F 0x8B}）与 {@code Content-Encoding: gzip / x-gzip / deflate}（兼容 zlib 封装与 raw deflate）；
 * 2. 提供严格有界读取（超限立即熔断抛 {@code 413 PAYLOAD_TOO_LARGE}）与有界截断读取（供 HTTP 4xx/5xx 错误体防 OOM 且不掩盖原始状态码）。
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public final class FeignStreamCompressionSupport {

    private static final int GZIP_MAGIC_BYTE_1 = 0x1F;
    private static final int GZIP_MAGIC_BYTE_2 = 0x8B;
    private static final String GZIP_ENCODING = "gzip";
    private static final String X_GZIP_ENCODING = "x-gzip";
    private static final String DEFLATE_ENCODING = "deflate";
    private static final String IDENTITY_ENCODING = "identity";

    private FeignStreamCompressionSupport() {
    }

    /**
     * 按响应头 {@code Content-Encoding} 与字节流首部魔数自动打开解压流（支持 {@code gzip} 与 {@code deflate}）
     *
     * @param response  Feign 原始响应对象
     * @param rawStream 底层响应字节流
     * @return 解压包装结果（含实际流对象与是否发生了解压）
     * @throws IOException 读取或解压初始化异常
     */
    public static DecompressedStream openDecompressingStream(Response response, InputStream rawStream) throws IOException {
        EncodingKind encoding = resolveEncodingKind(response);
        if (encoding == EncodingKind.UNSUPPORTED) {
            return new DecompressedStream(rawStream, false);
        }

        byte[] header = new byte[2];
        int read = rawStream.readNBytes(header, 0, 2);
        PushbackInputStream pushbackStream = new PushbackInputStream(rawStream, 2);
        if (read > 0) {
            pushbackStream.unread(header, 0, read);
        }

        // 1. 优先通过 GZIP 魔数 0x1F 0x8B 嗅探（兼容 HC5 已解压保留头或漏标 Content-Encoding 的双向情景）
        if (read == 2
                && (header[0] & 0xFF) == GZIP_MAGIC_BYTE_1
                && (header[1] & 0xFF) == GZIP_MAGIC_BYTE_2) {
            return new DecompressedStream(new GZIPInputStream(pushbackStream), true);
        }

        // 2. 当显式声明 Content-Encoding: deflate 且非明文 JSON/文本时，自动包装自有生命周期 deflate 解压流（确保 close 时确定性调用 Inflater#end 释放堆外内存）
        if (encoding == EncodingKind.DEFLATE && read == 2) {
            boolean isZlibHeader = isValidZlibHeader(header[0] & 0xFF, header[1] & 0xFF);
            // 若已是明文 JSON/空白（如底层 HC5 已提前解压但保留头），避免误用 raw Inflater 抛 DataFormatException
            if (isZlibHeader) {
                return new DecompressedStream(openOwnedInflaterStream(pushbackStream, false), true);
            }
            if (!looksLikePlainTextStart(header[0] & 0xFF)) {
                return new DecompressedStream(openOwnedInflaterStream(pushbackStream, true), true);
            }
        }

        return new DecompressedStream(pushbackStream, false);
    }

    /**
     * 严格有界读取字节流：一旦真实字节数（含解压后）超过 {@code maxBytes} 立即抛出 {@link CommonResultCode#PAYLOAD_TOO_LARGE} 熔断
     *
     * @param inputStream 待读取输入流
     * @param maxBytes    最大允许读取字节数
     * @return 完整响应字节数组
     * @throws IOException 底层 I/O 异常
     */
    public static byte[] readBoundedStrict(InputStream inputStream, long maxBytes) throws IOException {
        try (ByteArrayOutputStream baos = new ByteArrayOutputStream()) {
            byte[] buffer = new byte[8192];
            long total = 0;
            while (true) {
                long remaining = maxBytes - total;
                int toRead = remaining < buffer.length ? (int) (remaining + 1) : buffer.length;
                int len = inputStream.read(buffer, 0, toRead);
                if (len == -1) {
                    break;
                }
                total += len;
                if (total > maxBytes) {
                    throw new BusinessException(CommonResultCode.PAYLOAD_TOO_LARGE,
                            String.format("Feign 响应体大小超出硬防爆限制 [%d 字节]，已熔断防御客户端内存溢出", maxBytes));
                }
                baos.write(buffer, 0, len);
            }
            return baos.toByteArray();
        }
    }

    /**
     * 有界截断读取字节流（专供 HTTP 4xx/5xx 错误体防 OOM）：最多读取 {@code maxBytes} 字节，超出时标记截断并立即停止读取，绝不抛出 413 掩盖原始 HTTP 错误码
     *
     * @param inputStream 待读取输入流
     * @param maxBytes    允许读取的最大字节数
     * @return 截断读取结果（含已读字节与是否发生截断标记）
     * @throws IOException 底层 I/O 异常
     */
    public static BoundedReadResult readBoundedTruncated(InputStream inputStream, long maxBytes) throws IOException {
        try (ByteArrayOutputStream baos = new ByteArrayOutputStream()) {
            byte[] buffer = new byte[8192];
            long total = 0;
            boolean truncated = false;
            while (true) {
                long remaining = maxBytes - total;
                if (remaining <= 0) {
                    // 探测是否还有未读剩余字节，用于准确标记 truncated
                    if (inputStream.read() != -1) {
                        truncated = true;
                    }
                    break;
                }
                int toRead = (int) Math.min(remaining, buffer.length);
                int len = inputStream.read(buffer, 0, toRead);
                if (len == -1) {
                    break;
                }
                baos.write(buffer, 0, len);
                total += len;
            }
            return new BoundedReadResult(baos.toByteArray(), truncated);
        }
    }

    /**
     * 判断响应标头中的 {@code Content-Encoding} 编码类别
     */
    static EncodingKind resolveEncodingKind(Response response) {
        if (response == null || response.headers() == null || response.headers().isEmpty()) {
            return EncodingKind.NONE_OR_IDENTITY;
        }
        EncodingKind detected = EncodingKind.NONE_OR_IDENTITY;
        for (Map.Entry<String, Collection<String>> entry : response.headers().entrySet()) {
            if (!HttpHeaders.CONTENT_ENCODING.equalsIgnoreCase(entry.getKey()) || entry.getValue() == null) {
                continue;
            }
            for (String rawValue : entry.getValue()) {
                if (rawValue == null || rawValue.isBlank()) {
                    continue;
                }
                for (String token : rawValue.split(",")) {
                    String normalized = token.trim().toLowerCase(Locale.ROOT);
                    if (normalized.isEmpty() || IDENTITY_ENCODING.equals(normalized)) {
                        continue;
                    }
                    if (GZIP_ENCODING.equals(normalized) || X_GZIP_ENCODING.equals(normalized)) {
                        detected = EncodingKind.GZIP;
                    } else if (DEFLATE_ENCODING.equals(normalized)) {
                        detected = EncodingKind.DEFLATE;
                    } else {
                        return EncodingKind.UNSUPPORTED;
                    }
                }
            }
        }
        return detected;
    }

    /**
     * RFC 1950 zlib 头部双字节校验：CM=8 (deflate)、CINFO<=7 且 (CMF*256 + FLG) % 31 == 0
     */
    private static boolean isValidZlibHeader(int b0, int b1) {
        int cm = b0 & 0x0F;
        int cinfo = (b0 >> 4) & 0x0F;
        return cm == 8 && cinfo <= 7 && ((b0 << 8) + b1) % 31 == 0;
    }

    private static boolean looksLikePlainTextStart(int firstByte) {
        return firstByte == '{' || firstByte == '[' || firstByte == '"'
                || firstByte == '<' || firstByte == ' ' || firstByte == '\t'
                || firstByte == '\r' || firstByte == '\n';
    }

    private static InputStream openOwnedInflaterStream(InputStream source, boolean nowrap) {
        Inflater inflater = new Inflater(nowrap);
        try {
            return new OwnedInflaterInputStream(source, inflater);
        } catch (RuntimeException ex) {
            inflater.end();
            throw ex;
        }
    }

    /**
     * 自有 {@link Inflater} 生命周期管理的解压流：弥补 JDK {@link InflaterInputStream} 传入外部 {@code Inflater} 时
     * {@code close()} 不调用 {@link Inflater#end()} 的缺陷，100% 确定性释放 zlib 堆外 native 内存。
     */
    private static final class OwnedInflaterInputStream extends InflaterInputStream {

        private final java.util.concurrent.atomic.AtomicBoolean ended = new java.util.concurrent.atomic.AtomicBoolean(false);

        private OwnedInflaterInputStream(InputStream in, Inflater inf) {
            super(in, inf);
        }

        @Override
        public void close() throws IOException {
            try {
                super.close();
            } finally {
                if (ended.compareAndSet(false, true)) {
                    inf.end();
                }
            }
        }
    }

    enum EncodingKind {
        NONE_OR_IDENTITY,
        GZIP,
        DEFLATE,
        UNSUPPORTED
    }

    /**
     * 解压流包装结果
     *
     * @param stream       实际可供读取的流
     * @param decompressed 是否执行了解压包装
     */
    public record DecompressedStream(InputStream stream, boolean decompressed) {
    }

    /**
     * 有界截断读取结果
     *
     * @param bytes     已读取字节数组
     * @param truncated 是否因超出上限触发截断
     */
    public record BoundedReadResult(byte[] bytes, boolean truncated) {
    }
}
