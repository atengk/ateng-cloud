package io.github.atengk.cloud.gateway.sign.signer;

import io.github.atengk.boot.core.concurrent.ConcurrentLruCache;
import io.github.atengk.boot.core.util.DigestUtil;
import io.github.atengk.boot.core.util.Sm2Util;
import io.github.atengk.cloud.gateway.sign.enums.GatewaySignAlgorithm;
import io.github.atengk.cloud.gateway.spi.GatewayApiSigner;
import org.springframework.util.StringUtils;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

/**
 * 基于纯 JDK 17 原生国密 SM2 (GB/T 32918.2-2016) / SM3 的网关非对称签名器
 *
 * <p>底层椭圆曲线运算、密钥解析与签验直接复用 {@link Sm2Util}，内置基于 {@link ConcurrentLruCache} 的
 * 有界解析公钥点/私钥标量缓存，兼容 ASN.1 DER 与 Raw 64B 签名格式，零 Bouncy Castle 依赖。</p>
 *
 * @author Ateng
 * @since 2026-11-27
 */
public class Sm2GatewaySigner implements GatewayApiSigner {

    private static final int KEY_CACHE_CAPACITY = 256;

    private final byte[] userId;
    private final ConcurrentLruCache<String, Sm2Util.Sm2Point> publicKeyCache = new ConcurrentLruCache<>(KEY_CACHE_CAPACITY);
    private final ConcurrentLruCache<String, BigInteger> privateKeyCache = new ConcurrentLruCache<>(KEY_CACHE_CAPACITY);

    /**
     * 使用国标默认用户标识 {@code 1234567812345678} 构造签名器
     */
    public Sm2GatewaySigner() {
        this(Sm2Util.defaultUserId());
    }

    /**
     * 使用自定义用户标识字节数组构造签名器
     *
     * @param userId 签名者用户标识字节数组（为空时回退国标默认值）
     */
    public Sm2GatewaySigner(byte[] userId) {
        this.userId = (userId != null && userId.length > 0) ? userId.clone() : Sm2Util.defaultUserId();
    }

    /**
     * 使用自定义用户标识字符串构造签名器
     *
     * @param userId 签名者用户标识字符串（为空时回退国标默认值）
     */
    public Sm2GatewaySigner(String userId) {
        this(StringUtils.hasText(userId) ? userId.getBytes(StandardCharsets.UTF_8) : Sm2Util.defaultUserId());
    }

    @Override
    public boolean supports(GatewaySignAlgorithm algorithm) {
        return algorithm == GatewaySignAlgorithm.SM2;
    }

    @Override
    public String sign(String data, String signKey) {
        if (!StringUtils.hasText(data) || !StringUtils.hasText(signKey)) {
            throw new IllegalArgumentException("待签名数据与 SM2 私钥不能为空");
        }
        try {
            String trimmedKey = signKey.trim();
            BigInteger privateKey = privateKeyCache.computeIfAbsent(
                    DigestUtil.sha256Hex(trimmedKey), k -> Sm2Util.parsePrivateKey(trimmedKey));
            byte[] signatureBytes = Sm2Util.sign(data.getBytes(StandardCharsets.UTF_8), privateKey, this.userId);
            return Base64.getEncoder().encodeToString(signatureBytes);
        } catch (IllegalArgumentException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalStateException("SM2 数据加签失败", e);
        }
    }

    @Override
    public boolean verify(String data, String signature, String verifyKey) {
        if (!StringUtils.hasText(data) || !StringUtils.hasText(signature) || !StringUtils.hasText(verifyKey)) {
            return false;
        }
        try {
            String trimmedKey = verifyKey.trim();
            Sm2Util.Sm2Point publicKey = publicKeyCache.computeIfAbsent(
                    DigestUtil.sha256Hex(trimmedKey), k -> Sm2Util.parsePublicKey(trimmedKey));
            byte[] signatureBytes = Base64.getDecoder().decode(signature.trim());
            return Sm2Util.verify(data.getBytes(StandardCharsets.UTF_8), signatureBytes, publicKey, this.userId);
        } catch (Exception e) {
            return false;
        }
    }
}
