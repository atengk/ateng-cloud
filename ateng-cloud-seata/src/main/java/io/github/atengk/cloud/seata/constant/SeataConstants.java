package io.github.atengk.cloud.seata.constant;

/**
 * 分布式事务全域常量类
 *
 * @author Ateng
 * @since 2026-10-29
 */
public final class SeataConstants {

    private SeataConstants() {
    }

    /**
     * Seata 分布式事务属性配置统一前缀
     */
    public static final String PROPERTIES_PREFIX = "ateng.cloud.seata";

    /**
     * 全局事务 XID 标准请求头与 RPC Attachment 键名
     */
    public static final String TX_XID = "TX_XID";

    /**
     * 全局事务 XID 连字符兼容请求头键名（与网关标头清洗规范对齐）
     */
    public static final String TX_XID_HYPHEN = "TX-XID";

    /**
     * 全局事务 XID 小写兼容键名
     */
    public static final String TX_XID_LOWERCASE = "tx_xid";

    /**
     * HTTP 请求头中透传的 Seata 全局事务 ID (XID) 键名
     */
    public static final String TX_XID_HEADER = TX_XID;

    /**
     * 全局事务分支类型（AT/TCC/XA/SAGA）透传请求头与 RPC Attachment 键名
     */
    public static final String TX_BRANCH_TYPE = "TX_BRANCH_TYPE";

    /**
     * 全局事务分支类型小写兼容键名
     */
    public static final String TX_BRANCH_TYPE_LOWERCASE = "tx_branch_type";

    /**
     * SLF4J MDC 全局事务唯一标识符键名
     */
    public static final String MDC_KEY_XID = "xid";

    /**
     * Seata Web 拦截器默认执行顺序
     */
    public static final int WEB_INTERCEPTOR_ORDER = -100;

    /**
     * 全局事务 XID 默认最大合法字符长度（防畸形超长标头注入）
     */
    public static final int DEFAULT_MAX_XID_LENGTH = 128;

    /**
     * TCC 业务防卫日志默认表名
     */
    public static final String DEFAULT_TCC_FENCE_TABLE_NAME = "tcc_fence_log";

    /**
     * Seata AT 模式 undo_log 默认表名
     */
    public static final String DEFAULT_UNDO_LOG_TABLE_NAME = "undo_log";

    /**
     * Seata 原生独立 TCC Fence 数据源 Bean 名称约定
     */
    public static final String SPRING_FENCE_DATA_SOURCE_BEAN_NAME = "seataSpringFenceDataSource";

    /**
     * Seata 原生独立 TCC Fence 事务管理器 Bean 名称约定
     */
    public static final String SPRING_FENCE_TRANSACTION_MANAGER_BEAN_NAME = "seataSpringFenceTransactionManager";

    /**
     * Micrometer 指标统一前缀
     */
    public static final String METRICS_PREFIX = "ateng.cloud.seata";

    /**
     * Actuator 全景只读诊断端点 ID
     */
    public static final String ENDPOINT_ID = "atengSeata";

    /**
     * Actuator 全景只读诊断端点可选连字符路径
     */
    public static final String ENDPOINT_HYPHENATED_PATH = "ateng-seata";
}
