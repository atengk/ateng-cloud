package io.github.atengk.cloud.gateway.traffic.enums;

/**
 * 网关边缘入站非法流量染色标签处置策略枚举
 *
 * @author Ateng
 * @since 2026-12-27
 */
public enum GatewayTrafficInvalidTagPolicy {

    /**
     * 剥离非法入站染色标签并平滑降级至基线实例（默认，高可用优先）
     */
    STRIP,

    /**
     * 严格 Fail-Closed 拦截非法或不在白名单内的入站染色标签并返回 HTTP 400
     */
    REJECT
}
