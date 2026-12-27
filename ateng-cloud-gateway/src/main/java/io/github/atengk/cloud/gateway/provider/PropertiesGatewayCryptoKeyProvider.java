package io.github.atengk.cloud.gateway.provider;

import io.github.atengk.boot.core.code.CommonResultCode;
import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.cloud.gateway.crypto.enums.GatewayCryptoAlgorithm;
import io.github.atengk.cloud.gateway.properties.AtengGatewayCryptoProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewayCryptoProperties.CryptoAppProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewayCryptoProperties.CryptoKeyVersionProperties;
import io.github.atengk.cloud.gateway.spi.GatewayCryptoKeyProvider;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;
import reactor.core.publisher.Mono;

import java.util.Map;

/**
 * 基于 {@link AtengGatewayCryptoProperties} 配置字典的多应用与多版本密钥提供者默认实现
 *
 * <p>严格校验应用隔离与密钥版本号存在性/启用状态：
 * <ul>
 *     <li><b>多应用隔离优先</b>：当 {@code apps} 中配置了当前 {@code appId} 时，严格在该应用域内检索密钥
 *     （禁用返回 403，未配置不跨应用泄露密钥）；未命中 {@code apps} 时平滑回退至顶层全局密钥配置；</li>
 *     <li><b>客户端 vs 服务端错码精准区分</b>：客户端显式传入未知/禁用 {@code keyId} 返回 HTTP 400；
 *     客户端未传 {@code keyId} 但服务端自身 {@code activeKeyId} 配置失当时准确返回 HTTP 500；</li>
 *     <li>按当前算法专属字段优先、通用字段兜底提取密钥；若服务端未配置对应密钥则返回 HTTP 500。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-11-27
 */
public class PropertiesGatewayCryptoKeyProvider implements GatewayCryptoKeyProvider {

    private final AtengGatewayCryptoProperties properties;

    public PropertiesGatewayCryptoKeyProvider(AtengGatewayCryptoProperties properties) {
        this.properties = properties;
    }

    @Override
    public Mono<String> getDecryptPrivateKey(String appId, String keyId, GatewayCryptoAlgorithm algorithm) {
        return resolveKey(appId, keyId, algorithm, true);
    }

    @Override
    public Mono<String> getEncryptPublicKey(String appId, String keyId, GatewayCryptoAlgorithm algorithm) {
        return resolveKey(appId, keyId, algorithm, false);
    }

    private Mono<String> resolveKey(@Nullable String appId,
                                    @Nullable String keyId,
                                    @Nullable GatewayCryptoAlgorithm algorithm,
                                    boolean privateKey) {
        if (properties == null) {
            return Mono.error(new BusinessException(
                    CommonResultCode.INTERNAL_SERVER_ERROR,
                    "网关未装配 API 加解密配置属性"));
        }
        GatewayCryptoAlgorithm targetAlg = algorithm != null
                ? algorithm
                : (properties.getAlgorithm() != null ? properties.getAlgorithm() : GatewayCryptoAlgorithm.RSA_AES_GCM);

        String normalizedAppId = StringUtils.hasText(appId) ? appId.trim() : null;
        CryptoAppProperties appProps = (normalizedAppId != null && properties.getApps() != null)
                ? properties.getApps().get(normalizedAppId)
                : null;

        if (appProps != null) {
            if (!appProps.isEnabled()) {
                return Mono.error(new BusinessException(
                        CommonResultCode.FORBIDDEN,
                        "当前应用加解密配置已禁用"));
            }
            String appActiveKeyId = StringUtils.hasText(appProps.getActiveKeyId())
                    ? appProps.getActiveKeyId().trim()
                    : (StringUtils.hasText(properties.getActiveKeyId()) ? properties.getActiveKeyId().trim() : "v1");
            return resolveInScope(
                    appProps.getKeys(),
                    appActiveKeyId,
                    keyId,
                    targetAlg,
                    privateKey,
                    () -> resolveFromApp(appProps, targetAlg, privateKey));
        }

        String activeKeyId = StringUtils.hasText(properties.getActiveKeyId())
                ? properties.getActiveKeyId().trim()
                : "v1";
        return resolveInScope(
                properties.getKeys(),
                activeKeyId,
                keyId,
                targetAlg,
                privateKey,
                () -> resolveFromProperties(targetAlg, privateKey));
    }

    private Mono<String> resolveInScope(@Nullable Map<String, CryptoKeyVersionProperties> versions,
                                        String activeKeyId,
                                        @Nullable String keyId,
                                        GatewayCryptoAlgorithm targetAlg,
                                        boolean privateKey,
                                        java.util.function.Supplier<String> directKeySupplier) {
        boolean hasExplicitKeyId = StringUtils.hasText(keyId);
        String effectiveKeyId = hasExplicitKeyId ? keyId.trim() : activeKeyId;

        if (versions != null && !versions.isEmpty()) {
            CryptoKeyVersionProperties version = versions.get(effectiveKeyId);
            if (version == null) {
                return Mono.error(new BusinessException(
                        hasExplicitKeyId ? CommonResultCode.BAD_REQUEST : CommonResultCode.INTERNAL_SERVER_ERROR,
                        (hasExplicitKeyId ? "未知的加密密钥版本: " : "服务端默认激活密钥版本未在字典配置: ") + effectiveKeyId));
            }
            if (!version.isEnabled()) {
                return Mono.error(new BusinessException(
                        hasExplicitKeyId ? CommonResultCode.BAD_REQUEST : CommonResultCode.INTERNAL_SERVER_ERROR,
                        (hasExplicitKeyId ? "加密密钥版本已禁用: " : "服务端默认激活密钥版本处于禁用状态: ") + effectiveKeyId));
            }
            String resolved = resolveFromVersion(version, targetAlg, privateKey);
            if (!StringUtils.hasText(resolved)) {
                return Mono.error(missingKeyException(targetAlg, effectiveKeyId, privateKey));
            }
            return Mono.just(resolved.trim());
        }

        if (hasExplicitKeyId && !activeKeyId.equals(effectiveKeyId)) {
            return Mono.error(new BusinessException(
                    CommonResultCode.BAD_REQUEST,
                    "未知的加密密钥版本: " + effectiveKeyId));
        }

        String resolved = directKeySupplier.get();
        if (!StringUtils.hasText(resolved)) {
            return Mono.error(missingKeyException(targetAlg, effectiveKeyId, privateKey));
        }
        return Mono.just(resolved.trim());
    }

    @Nullable
    private String resolveFromVersion(CryptoKeyVersionProperties version,
                                      GatewayCryptoAlgorithm algorithm,
                                      boolean privateKey) {
        if (privateKey) {
            return selectByAlgorithm(
                    algorithm,
                    version.getRsaServerPrivateKey(),
                    version.getSm2ServerPrivateKey(),
                    version.getServerPrivateKey());
        }
        return selectByAlgorithm(
                algorithm,
                version.getRsaClientPublicKey(),
                version.getSm2ClientPublicKey(),
                version.getClientPublicKey());
    }

    @Nullable
    private String resolveFromApp(CryptoAppProperties appProps,
                                  GatewayCryptoAlgorithm algorithm,
                                  boolean privateKey) {
        if (privateKey) {
            return selectByAlgorithm(
                    algorithm,
                    appProps.getRsaServerPrivateKey(),
                    appProps.getSm2ServerPrivateKey(),
                    appProps.getServerPrivateKey());
        }
        return selectByAlgorithm(
                algorithm,
                appProps.getRsaClientPublicKey(),
                appProps.getSm2ClientPublicKey(),
                appProps.getClientPublicKey());
    }

    @Nullable
    private String resolveFromProperties(GatewayCryptoAlgorithm algorithm, boolean privateKey) {
        if (privateKey) {
            return selectByAlgorithm(
                    algorithm,
                    properties.getRsaServerPrivateKey(),
                    properties.getSm2ServerPrivateKey(),
                    properties.getServerPrivateKey());
        }
        return selectByAlgorithm(
                algorithm,
                properties.getRsaClientPublicKey(),
                properties.getSm2ClientPublicKey(),
                properties.getClientPublicKey());
    }

    @Nullable
    private static String selectByAlgorithm(GatewayCryptoAlgorithm algorithm,
                                            @Nullable String rsaSpecific,
                                            @Nullable String sm2Specific,
                                            @Nullable String fallbackGeneral) {
        if (algorithm == GatewayCryptoAlgorithm.SM2_SM4_GCM) {
            return StringUtils.hasText(sm2Specific) ? sm2Specific : fallbackGeneral;
        }
        return StringUtils.hasText(rsaSpecific) ? rsaSpecific : fallbackGeneral;
    }

    private static BusinessException missingKeyException(GatewayCryptoAlgorithm algorithm,
                                                         String keyId,
                                                         boolean privateKey) {
        String keyRole = privateKey ? "服务端解密私钥" : "客户端加密公钥";
        return new BusinessException(
                CommonResultCode.INTERNAL_SERVER_ERROR,
                "未配置算法 " + algorithm + " 版本 [" + keyId + "] 对应的" + keyRole);
    }
}
