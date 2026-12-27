package io.github.atengk.cloud.gateway.crypto.cipher;

import io.github.atengk.boot.core.code.CommonResultCode;
import io.github.atengk.boot.core.concurrent.ConcurrentLruCache;
import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.boot.core.util.CryptoUtil;
import io.github.atengk.boot.core.util.DigestUtil;
import io.github.atengk.boot.core.util.RsaUtil;
import io.github.atengk.cloud.gateway.crypto.enums.GatewayCryptoAlgorithm;
import io.github.atengk.cloud.gateway.crypto.model.GatewayCipherInput;
import io.github.atengk.cloud.gateway.crypto.model.GatewayCipherResult;
import io.github.atengk.cloud.gateway.spi.GatewayApiCipher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.security.PrivateKey;
import java.security.PublicKey;
import java.util.Base64;

/**
 * RSA-OAEP-SHA256 + AES-256-GCM 国际混合加解密执行引擎
 *
 * <p>基于 JDK 17 原生 JCA 密码服务（零额外三方密码库依赖），内置 {@link ConcurrentLruCache} 解析公私钥缓存，
 * 并在所有 400 客户端解密失败路径折叠错误文案消除解密预言机侧信道、对 500 服务端异常脱敏隐藏底层堆栈文案。</p>
 *
 * @author Ateng
 * @since 2026-11-27
 */
public class RsaAesGcmGatewayCipher implements GatewayApiCipher {

    private static final Logger log = LoggerFactory.getLogger(RsaAesGcmGatewayCipher.class);
    private static final int AES_KEY_BITS = 256;

    private final ConcurrentLruCache<String, PublicKey> publicKeyCache =
            new ConcurrentLruCache<>(GatewayCipherSupport.KEY_CACHE_CAPACITY);
    private final ConcurrentLruCache<String, PrivateKey> privateKeyCache =
            new ConcurrentLruCache<>(GatewayCipherSupport.KEY_CACHE_CAPACITY);

    @Override
    public boolean supports(GatewayCryptoAlgorithm algorithm) {
        return algorithm == GatewayCryptoAlgorithm.RSA_AES_GCM;
    }

    @Override
    public GatewayCipherResult encrypt(byte[] plainBytes, String clientPublicKey, byte[] aad) {
        String resolvedPub = GatewayCipherSupport.requireClientPublicKey(clientPublicKey);
        byte[] sessionKey = CryptoUtil.generateKey(AES_KEY_BITS);
        try {
            PublicKey publicKey = publicKeyCache.computeIfAbsent(
                    DigestUtil.sha256Hex(resolvedPub), k -> RsaUtil.parsePublicKey(resolvedPub));
            byte[] iv = CryptoUtil.generateGcmIv();
            byte[] data = plainBytes != null ? plainBytes : new byte[0];
            byte[] cipherBytes = aad != null
                    ? CryptoUtil.encryptGcm(data, sessionKey, iv, aad)
                    : CryptoUtil.encryptGcm(data, sessionKey, iv);
            byte[] encryptedSessionKey = RsaUtil.encryptOaep(sessionKey, publicKey);
            return new GatewayCipherResult(
                    cipherBytes,
                    Base64.getEncoder().encodeToString(encryptedSessionKey),
                    Base64.getEncoder().encodeToString(iv)
            );
        } catch (BusinessException ex) {
            throw ex;
        } catch (Exception ex) {
            throw new BusinessException(
                    CommonResultCode.INTERNAL_SERVER_ERROR,
                    "RSA-AES-GCM 出站响应混合加密失败",
                    ex);
        } finally {
            GatewayCipherSupport.wipe(sessionKey);
        }
    }

    @Override
    public byte[] decrypt(GatewayCipherInput input, String serverPrivateKey) {
        GatewayCipherInput validInput = GatewayCipherSupport.requireCipherInput(input);
        byte[] sessionKey = unwrapSessionKey(validInput.encryptedKey(), serverPrivateKey);
        try {
            return decryptWithSessionKey(validInput.cipherBytes(), sessionKey, validInput.iv(), validInput.aad());
        } finally {
            GatewayCipherSupport.wipe(sessionKey);
        }
    }

    @Override
    public byte[] unwrapSessionKey(String encryptedKey, String serverPrivateKey) {
        String resolvedPriv = GatewayCipherSupport.requireServerPrivateKey(serverPrivateKey);
        PrivateKey privateKey;
        try {
            privateKey = privateKeyCache.computeIfAbsent(
                    DigestUtil.sha256Hex(resolvedPriv), k -> RsaUtil.parsePrivateKey(resolvedPriv));
        } catch (Exception ex) {
            throw new BusinessException(
                    CommonResultCode.INTERNAL_SERVER_ERROR,
                    "RSA 服务端解密私钥解析失败",
                    ex);
        }

        byte[] wrappedKey = GatewayCipherSupport.decodeBase64Strict(encryptedKey, "X-Encrypt-Key");
        byte[] sessionKey = null;
        try {
            sessionKey = RsaUtil.decryptOaep(wrappedKey, privateKey);
            if (!isValidAesKeyLength(sessionKey)) {
                log.debug("[GatewayCrypto] 解封后的 AES 会话密钥长度非法: len={}",
                        sessionKey != null ? sessionKey.length : 0);
                GatewayCipherSupport.wipe(sessionKey);
                throw new BusinessException(
                        CommonResultCode.BAD_REQUEST,
                        GatewayCipherSupport.UNIFORM_DECRYPT_FAILURE_MSG);
            }
            return sessionKey;
        } catch (BusinessException ex) {
            throw ex;
        } catch (Exception ex) {
            log.debug("[GatewayCrypto] RSA-OAEP 会话密钥解封失败: {}", ex.getMessage());
            GatewayCipherSupport.wipe(sessionKey);
            throw new BusinessException(
                    CommonResultCode.BAD_REQUEST,
                    GatewayCipherSupport.UNIFORM_DECRYPT_FAILURE_MSG,
                    ex);
        }
    }

    @Override
    public byte[] decryptWithSessionKey(byte[] cipherBytes, byte[] sessionKey, String iv, byte[] aad) {
        if (cipherBytes == null || cipherBytes.length == 0 || !isValidAesKeyLength(sessionKey)) {
            throw new BusinessException(CommonResultCode.BAD_REQUEST, GatewayCipherSupport.UNIFORM_DECRYPT_FAILURE_MSG);
        }
        byte[] ivBytes = GatewayCipherSupport.decodeGcmIvStrict(iv);
        try {
            return aad != null
                    ? CryptoUtil.decryptGcm(cipherBytes, sessionKey, ivBytes, aad)
                    : CryptoUtil.decryptGcm(cipherBytes, sessionKey, ivBytes);
        } catch (BusinessException ex) {
            throw ex;
        } catch (Exception ex) {
            log.debug("[GatewayCrypto] AES-GCM 密文解密或认证标签校验失败: {}", ex.getMessage());
            throw new BusinessException(
                    CommonResultCode.BAD_REQUEST,
                    GatewayCipherSupport.UNIFORM_DECRYPT_FAILURE_MSG,
                    ex);
        }
    }

    @Override
    public GatewayCipherResult encryptWithSessionKey(byte[] plainBytes, byte[] sessionKey, byte[] aad) {
        if (!isValidAesKeyLength(sessionKey)) {
            throw new BusinessException(CommonResultCode.INTERNAL_SERVER_ERROR, "无效的 AES 响应会话密钥");
        }
        try {
            byte[] iv = CryptoUtil.generateGcmIv();
            byte[] data = plainBytes != null ? plainBytes : new byte[0];
            byte[] cipherBytes = aad != null
                    ? CryptoUtil.encryptGcm(data, sessionKey, iv, aad)
                    : CryptoUtil.encryptGcm(data, sessionKey, iv);
            return new GatewayCipherResult(
                    cipherBytes,
                    null,
                    Base64.getEncoder().encodeToString(iv)
            );
        } catch (BusinessException ex) {
            throw ex;
        } catch (Exception ex) {
            throw new BusinessException(
                    CommonResultCode.INTERNAL_SERVER_ERROR,
                    "AES-GCM 复用会话密钥响应加密失败",
                    ex);
        }
    }

    private static boolean isValidAesKeyLength(byte[] key) {
        return key != null && (key.length == 16 || key.length == 24 || key.length == 32);
    }
}
