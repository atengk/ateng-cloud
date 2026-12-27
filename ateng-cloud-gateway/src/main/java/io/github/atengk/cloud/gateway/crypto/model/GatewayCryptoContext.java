package io.github.atengk.cloud.gateway.crypto.model;

import io.github.atengk.boot.core.util.HkdfUtil;
import io.github.atengk.cloud.gateway.crypto.enums.GatewayCryptoAadMode;
import io.github.atengk.cloud.gateway.crypto.enums.GatewayCryptoAlgorithm;
import io.github.atengk.cloud.gateway.crypto.enums.GatewayCryptoResponseKeyMode;
import org.springframework.lang.Nullable;

import java.nio.charset.StandardCharsets;
import java.util.Locale;

/**
 * 单次网关请求加解密治理不可变上下文快照
 *
 * <p>严格对齐 {@code ateng-boot-web} {@code ApiCryptoContext}：
 * <ul>
 *     <li>{@link GatewayCryptoAadMode#NONE}：不绑定 AAD；</li>
 *     <li>{@link GatewayCryptoAadMode#STANDARD}：绑定 {@code appId|keyId|algorithm}；</li>
 *     <li>{@link GatewayCryptoAadMode#STRICT}：采用 {@code v2:<len>:<val>;} 定长前缀编码绑定
 *     {@code direction(REQ/RESP)、method、uri、appId、keyId、algorithm}，彻底阻断跨端点/跨方向密文替换与分隔符注入；</li>
 *     <li>支持 {@code REQUEST_SESSION_KEY} 模式下的 HKDF 方向子密钥派生（RSA_AES_GCM 走 HKDF-SHA256，SM2_SM4_GCM 走 HKDF-SM3）。</li>
 * </ul>
 * </p>
 *
 * @param appId                   解析后的应用标识
 * @param keyId                   解析后的有效密钥版本号
 * @param algorithm               本次协商采用的混合加解密算法套件
 * @param responseKeyMode         出站响应密钥模式
 * @param aadMode                 AEAD 附加认证数据绑定模式
 * @param method                  HTTP 请求方法（STRICT AAD 模式使用）
 * @param uri                     规范化请求路径（STRICT AAD 模式使用）
 * @param hkdfDirectionKeyEnabled 是否启用 HKDF 请求/响应方向子密钥派生
 * @author Ateng
 * @since 2026-11-27
 */
public record GatewayCryptoContext(
        String appId,
        String keyId,
        GatewayCryptoAlgorithm algorithm,
        GatewayCryptoResponseKeyMode responseKeyMode,
        GatewayCryptoAadMode aadMode,
        @Nullable String method,
        @Nullable String uri,
        boolean hkdfDirectionKeyEnabled
) {

    public static final String AAD_DIRECTION_REQUEST = "REQ";
    public static final String AAD_DIRECTION_RESPONSE = "RESP";
    public static final String HKDF_INFO_REQUEST = "ateng-web-crypto-req";
    public static final String HKDF_INFO_RESPONSE = "ateng-web-crypto-resp";

    /**
     * 兼容历史 5 参构造（{@code bindAad=true} 映射至 {@link GatewayCryptoAadMode#STANDARD}）
     */
    public GatewayCryptoContext(String appId,
                                String keyId,
                                GatewayCryptoAlgorithm algorithm,
                                GatewayCryptoResponseKeyMode responseKeyMode,
                                boolean bindAad) {
        this(appId, keyId, algorithm, responseKeyMode,
                bindAad ? GatewayCryptoAadMode.STANDARD : GatewayCryptoAadMode.NONE,
                null, null, false);
    }

    /**
     * 是否开启任意级别 AAD 绑定
     */
    public boolean bindAad() {
        return aadMode != null && aadMode != GatewayCryptoAadMode.NONE;
    }

    /**
     * 构建请求方向 AEAD 关联认证数据（AAD）字节数组（向后兼容旧方法名）
     */
    @Nullable
    public byte[] buildAadBytes() {
        return buildRequestAadBytes();
    }

    /**
     * 构建入站请求方向 AEAD 关联认证数据（AAD）字节数组
     */
    @Nullable
    public byte[] buildRequestAadBytes() {
        return buildAadBytesForDirection(AAD_DIRECTION_REQUEST);
    }

    /**
     * 构建出站响应方向 AEAD 关联认证数据（AAD）字节数组
     */
    @Nullable
    public byte[] buildResponseAadBytes() {
        return buildAadBytesForDirection(AAD_DIRECTION_RESPONSE);
    }

    @Nullable
    public byte[] buildAadBytesForDirection(String direction) {
        GatewayCryptoAadMode mode = aadMode != null ? aadMode : GatewayCryptoAadMode.NONE;
        if (mode == GatewayCryptoAadMode.NONE) {
            return null;
        }
        if (mode == GatewayCryptoAadMode.STRICT) {
            return buildStrictAad(direction, method, uri, appId, keyId, algorithm);
        }
        String resolvedAppId = appId != null ? appId : "";
        String resolvedKeyId = keyId != null ? keyId : "";
        String resolvedAlgorithm = algorithm != null ? algorithm.name() : "";
        return (resolvedAppId + "|" + resolvedKeyId + "|" + resolvedAlgorithm)
                .getBytes(StandardCharsets.UTF_8);
    }

    /**
     * 按 {@code ateng-boot-web} {@code ApiCryptoContext.buildStrictAad} 字节级对齐的 V2 定长前缀 STRICT AAD 构造
     */
    public static byte[] buildStrictAad(@Nullable String direction,
                                        @Nullable String method,
                                        @Nullable String uri,
                                        @Nullable String appId,
                                        @Nullable String keyId,
                                        @Nullable GatewayCryptoAlgorithm algorithm) {
        String cleanDir = direction != null ? direction.toUpperCase(Locale.ROOT) : "";
        String cleanMethod = method != null ? method.toUpperCase(Locale.ROOT) : "";
        String cleanUri = uri != null ? uri : "";
        String cleanAppId = appId != null ? appId : "";
        String cleanKeyId = keyId != null ? keyId : "";
        String cleanAlg = algorithm != null ? algorithm.name() : "";

        StringBuilder sb = new StringBuilder(128);
        sb.append("v2:");
        appendLengthPrefixed(sb, cleanDir);
        appendLengthPrefixed(sb, cleanMethod);
        appendLengthPrefixed(sb, cleanUri);
        appendLengthPrefixed(sb, cleanAppId);
        appendLengthPrefixed(sb, cleanKeyId);
        appendLengthPrefixed(sb, cleanAlg);
        return sb.toString().getBytes(StandardCharsets.UTF_8);
    }

    /**
     * 使用 HKDF 派生请求/响应独立方向对称子密钥（与 {@code ateng-boot-web} 字节级对齐）
     *
     * @param masterSessionKey 原始会话密钥字节数组
     * @param responseDirection {@code false} 派生请求子密钥，{@code true} 派生响应子密钥
     * @return 派生后的等长方向子密钥（调用方须在 finally 中擦除）
     */
    public byte[] deriveDirectionalKey(byte[] masterSessionKey, boolean responseDirection) {
        String info = responseDirection ? HKDF_INFO_RESPONSE : HKDF_INFO_REQUEST;
        if (algorithm == GatewayCryptoAlgorithm.SM2_SM4_GCM) {
            return HkdfUtil.deriveKeySm3(masterSessionKey, null, info, masterSessionKey.length);
        }
        return HkdfUtil.deriveKey(masterSessionKey, null, info, masterSessionKey.length);
    }

    private static void appendLengthPrefixed(StringBuilder sb, String value) {
        int byteLen = value.getBytes(StandardCharsets.UTF_8).length;
        sb.append(byteLen).append(':').append(value).append(';');
    }
}
