package io.github.atengk.cloud.gateway.sign.signer;

import io.github.atengk.boot.core.concurrent.ConcurrentLruCache;
import io.github.atengk.boot.core.util.DigestUtil;
import io.github.atengk.boot.core.util.RsaUtil;
import io.github.atengk.cloud.gateway.sign.enums.GatewaySignAlgorithm;
import io.github.atengk.cloud.gateway.spi.GatewayApiSigner;
import org.springframework.util.StringUtils;

import java.nio.charset.StandardCharsets;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.util.Base64;

/**
 * 基于纯 JDK 17 原生 RSA ({@code SHA256withRSA}) 的网关非对称签名器
 *
 * <p>底层密码学原语直接复用 {@link RsaUtil}，并内置基于 {@link ConcurrentLruCache} 的有界解析密钥对象缓存
 * （上限 256 条），消除高并发场景反复解析 PEM / ASN.1 DER 密钥带来的 CPU 与 GC 开销。</p>
 *
 * @author Ateng
 * @since 2026-11-27
 */
public class RsaGatewaySigner implements GatewayApiSigner {

    private static final int KEY_CACHE_CAPACITY = 256;

    private final ConcurrentLruCache<String, PublicKey> publicKeyCache = new ConcurrentLruCache<>(KEY_CACHE_CAPACITY);
    private final ConcurrentLruCache<String, PrivateKey> privateKeyCache = new ConcurrentLruCache<>(KEY_CACHE_CAPACITY);

    @Override
    public boolean supports(GatewaySignAlgorithm algorithm) {
        return algorithm == GatewaySignAlgorithm.RSA;
    }

    @Override
    public String sign(String data, String signKey) {
        if (!StringUtils.hasText(data) || !StringUtils.hasText(signKey)) {
            throw new IllegalArgumentException("待签名数据与 RSA 私钥不能为空");
        }
        try {
            String trimmedKey = signKey.trim();
            PrivateKey privateKey = privateKeyCache.computeIfAbsent(
                    DigestUtil.sha256Hex(trimmedKey), k -> RsaUtil.parsePrivateKey(trimmedKey));
            byte[] signatureBytes = RsaUtil.signSha256(data.getBytes(StandardCharsets.UTF_8), privateKey);
            return Base64.getEncoder().encodeToString(signatureBytes);
        } catch (IllegalArgumentException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalStateException("RSA 数据加签失败", e);
        }
    }

    @Override
    public boolean verify(String data, String signature, String verifyKey) {
        if (!StringUtils.hasText(data) || !StringUtils.hasText(signature) || !StringUtils.hasText(verifyKey)) {
            return false;
        }
        try {
            String trimmedKey = verifyKey.trim();
            PublicKey publicKey = publicKeyCache.computeIfAbsent(
                    DigestUtil.sha256Hex(trimmedKey), k -> RsaUtil.parsePublicKey(trimmedKey));
            byte[] signatureBytes = Base64.getDecoder().decode(signature.trim());
            return RsaUtil.verifySha256(data.getBytes(StandardCharsets.UTF_8), signatureBytes, publicKey);
        } catch (Exception e) {
            return false;
        }
    }
}
