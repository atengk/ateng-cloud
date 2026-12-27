package io.github.atengk.cloud.traffic.rule.model;

/**
 * 流量规则多维谓词匹配操作符枚举
 *
 * @author Ateng
 * @since 2026-10-29
 */
public enum TrafficMatchOperator {

    /**
     * 精确匹配 (等于指定值)
     */
    EXACT,

    /**
     * 反向精确匹配 (不等于指定值；当实际值为 null 且期望值非 null 时判定为 true)
     */
    NOT_EXACT,

    /**
     * 集合包含匹配 (实际值在指定集合或逗号分隔列表中)
     */
    IN,

    /**
     * 反向集合排除匹配 (实际值不在指定集合或逗号分隔列表中；当实际值为 null 时判定为 true)
     */
    NOT_IN,

    /**
     * 前缀匹配 (实际值以指定字符串开头)
     */
    PREFIX,

    /**
     * 反向前缀匹配 (实际值不以指定字符串开头；当实际值为 null 时判定为 true)
     */
    NOT_PREFIX,

    /**
     * 后缀匹配 (实际值以指定字符串结尾)
     */
    SUFFIX,

    /**
     * 反向后缀匹配 (实际值不以指定字符串结尾；当实际值为 null 时判定为 true)
     */
    NOT_SUFFIX,

    /**
     * 包含匹配 (实际值包含指定子串)
     */
    CONTAINS,

    /**
     * 反向包含匹配 (实际值不包含指定子串；当实际值为 null 时判定为 true)
     */
    NOT_CONTAINS,

    /**
     * 正则表达式匹配 (实际值匹配指定正则规则，内建长度与 ReDoS 安全防卫)
     */
    REGEX,

    /**
     * IP/CIDR 网段包含匹配 (支持单个或多个逗号分隔/列表网段，纯字节零 DNS，兼容 IPv4 与 IPv6)
     */
    CIDR,

    /**
     * 反向 IP/CIDR 网段排除匹配 (实际 IP 不属于指定网段；当实际值为 null 或非法 IP 时判定为 true)
     */
    NOT_CIDR,

    /**
     * Ant 风格路径通配匹配 (如 {@code /api/v1/orders/**}、{@code /api/v?/items/*})
     */
    ANT_PATH,

    /**
     * 存在性匹配 (实际字段非 null 且非空白字符)
     */
    EXISTS,

    /**
     * 不存在性匹配 (实际字段为 null 或纯空白字符)
     */
    NOT_EXISTS
}
