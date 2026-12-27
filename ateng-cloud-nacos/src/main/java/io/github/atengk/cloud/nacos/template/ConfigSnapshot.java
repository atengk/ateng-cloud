package io.github.atengk.cloud.nacos.template;

import org.springframework.lang.Nullable;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;

/**
 * Nacos 配置内容与 MD5 摘要原子快照值对象
 *
 * <p>配合 {@link NacosTemplate#getConfigSnapshot(String, String)} 与 CAS 乐观锁发布接口
 * （{@code publishConfigCas}）构成“读取快照 -> 基于原 MD5 原子 CAS 更新”的并发安全闭环。</p>
 *
 * @param dataId  配置集唯一标识
 * @param group   配置分组名
 * @param content 原始配置文本内容（不存在或离线时为 null）
 * @param md5     UTF-8 编码下的 32 位小写十六进制 MD5 摘要（内容为 null 时为空字符串 {@code ""}）
 * @author Ateng
 * @since 2026-12-27
 */
public record ConfigSnapshot(String dataId, String group, @Nullable String content, String md5) {

    private static final char[] HEX_DIGITS = "0123456789abcdef".toCharArray();

    /**
     * 判断当前快照是否包含有效配置内容（非 null）
     */
    public boolean isPresent() {
        return content != null;
    }

    /**
     * 计算与 Nacos 服务端同口径的 UTF-8 小写 32 位十六进制 MD5 摘要
     *
     * @param content 配置文本内容（为 null 时返回空字符串 {@code ""}）
     * @return 32 位小写 MD5 十六进制串
     */
    public static String computeMd5(@Nullable String content) {
        if (content == null) {
            return "";
        }
        try {
            MessageDigest md = MessageDigest.getInstance("MD5");
            byte[] digest = md.digest(content.getBytes(StandardCharsets.UTF_8));
            char[] hex = new char[digest.length * 2];
            for (int i = 0; i < digest.length; i++) {
                int v = digest[i] & 0xFF;
                hex[i * 2] = HEX_DIGITS[v >>> 4];
                hex[i * 2 + 1] = HEX_DIGITS[v & 0x0F];
            }
            return new String(hex);
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("MD5 MessageDigest algorithm unavailable", ex);
        }
    }
}
