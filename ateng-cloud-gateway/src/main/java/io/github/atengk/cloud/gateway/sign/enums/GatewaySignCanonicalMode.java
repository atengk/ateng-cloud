package io.github.atengk.cloud.gateway.sign.enums;

/**
 * 网关开放接口 API 签名待签串规范模式枚举
 *
 * @author Ateng
 * @since 2026-11-27
 */
public enum GatewaySignCanonicalMode {

    /**
     * 兼容旧版拼串协议（默认，保持既有接入方 100% 向后兼容）：
     * {@code appId=...[&bodyHash=...]&nonce=...&timestamp=...[&query]}
     */
    LEGACY,

    /**
     * 统一规范待签串协议 V1（100% 对齐 {@code ateng-boot-web} {@code SignCanonicalUtil} V1）：
     * {@code Method\nURI\nTimestamp\nNonce\nSortedQueryString\nBodySha256}
     */
    STANDARD,

    /**
     * 统一规范待签串协议 V2（100% 对齐 {@code ateng-boot-web} {@code SignCanonicalVersion.V2}）：
     * {@code V2\nAppId\nMethod\nURI\nTimestamp\nNonce\nRfc3986SortedQueryString\nBodySha256}，
     * 绑定 {@code appId} 并对 Query 键值执行 RFC 3986 编码，彻底杜绝跨应用重放与 Query 边界/换行碰撞
     */
    STANDARD_V2
}
