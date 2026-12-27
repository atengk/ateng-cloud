package io.github.atengk.cloud.gateway.crypto.enums;

/**
 * 网关边缘混合加密 AEAD 附加认证数据（AAD）绑定模式枚举（对齐 {@code ateng-boot-web} 协议）
 *
 * @author Ateng
 * @since 2026-12-27
 */
public enum GatewayCryptoAadMode {

    /**
     * 不绑定 AAD（默认兼容最低接入门槛）
     */
    NONE,

    /**
     * 标准 AAD 模式（等价于历史 {@code bind-aad=true}）：绑定 {@code appId|keyId|algorithm}
     */
    STANDARD,

    /**
     * 严格 AAD 模式：采用定长前缀编码绑定 {@code direction|method|uri|appId|keyId|algorithm}，
     * 彻底消除分隔符注入碰撞并防御跨接口密文移植与 {@code REQUEST_SESSION_KEY} 跨方向反射攻击
     */
    STRICT
}
