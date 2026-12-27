package io.github.atengk.cloud.gateway.sign.signer;

import io.github.atengk.boot.core.util.HmacUtil;
import io.github.atengk.cloud.gateway.sign.enums.GatewaySignAlgorithm;
import io.github.atengk.cloud.gateway.spi.GatewayApiSigner;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.HexFormat;

/**
 * 基于纯 JDK 原生 HMAC-SHA256 的网关对称签名器
 *
 * <p>委托 {@link HmacUtil} 计算 32 字节摘要，并将候选 Base64 或十六进制（大小写不敏感）签名统一归一化解码为
 * 原始 32 字节后通过 {@link MessageDigest#isEqual(byte[], byte[])} 执行定长常量时间比对，彻底消除跨编码路径时序侧信道。</p>
 *
 * @author Ateng
 * @since 2026-11-27
 */
public class HmacSha256GatewaySigner implements GatewayApiSigner {

    private static final int HMAC_SHA256_BYTES = 32;

    @Override
    public boolean supports(GatewaySignAlgorithm algorithm) {
        return algorithm == GatewaySignAlgorithm.HMAC_SHA256;
    }

    @Override
    public String sign(String data, String signKey) {
        if (!StringUtils.hasText(data) || !StringUtils.hasText(signKey)) {
            throw new IllegalArgumentException("待签名数据与对称密钥不能为空");
        }
        return HmacUtil.hmacSha256Base64(data, signKey);
    }

    @Override
    public boolean verify(String data, String signature, String verifyKey) {
        if (!StringUtils.hasText(data) || !StringUtils.hasText(signature) || !StringUtils.hasText(verifyKey)) {
            return false;
        }
        try {
            byte[] expectedBytes = HmacUtil.hmacSha256(
                    data.getBytes(StandardCharsets.UTF_8),
                    verifyKey.getBytes(StandardCharsets.UTF_8)
            );
            byte[] actualBytes = decodeSignatureBytes(signature.trim());
            if (actualBytes == null || actualBytes.length != HMAC_SHA256_BYTES) {
                return false;
            }
            return MessageDigest.isEqual(expectedBytes, actualBytes);
        } catch (Exception e) {
            return false;
        }
    }

    @Nullable
    private static byte[] decodeSignatureBytes(String cleanSignature) {
        int len = cleanSignature.length();
        // 64 位十六进制（兼容大小写）
        if (len == 64 && isHexString(cleanSignature)) {
            try {
                return HexFormat.of().parseHex(cleanSignature);
            } catch (IllegalArgumentException ignored) {
                return null;
            }
        }
        // 标准或 URL-Safe Base64（32 字节对应 43~44 字符）
        if (len >= 43 && len <= 44) {
            try {
                return Base64.getDecoder().decode(cleanSignature);
            } catch (IllegalArgumentException ignored) {
                try {
                    return Base64.getUrlDecoder().decode(cleanSignature);
                } catch (IllegalArgumentException ex) {
                    return null;
                }
            }
        }
        return null;
    }

    private static boolean isHexString(String value) {
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            boolean hex = (c >= '0' && c <= '9')
                    || (c >= 'a' && c <= 'f')
                    || (c >= 'A' && c <= 'F');
            if (!hex) {
                return false;
            }
        }
        return true;
    }
}
