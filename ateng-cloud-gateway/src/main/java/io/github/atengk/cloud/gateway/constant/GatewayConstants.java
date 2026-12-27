package io.github.atengk.cloud.gateway.constant;

import io.github.atengk.boot.core.constant.MessageHeaderConstants;
import org.springframework.core.Ordered;

/**
 * 网关全局核心常量定义
 *
 * @author Ateng
 * @since 2026-10-28
 */
public final class GatewayConstants {

    private GatewayConstants() {
    }

    /**
     * 链路追踪标识标头
     */
    public static final String X_TRACE_ID = MessageHeaderConstants.TRACE_ID;

    /**
     * 当前登录用户 ID 标头
     */
    public static final String X_USER_ID = MessageHeaderConstants.USER_ID;

    /**
     * 行级多租户隔离标识标头
     */
    public static final String X_TENANT_ID = MessageHeaderConstants.TENANT_ID;

    /**
     * 多租户逻辑短路标记标头
     */
    public static final String X_IGNORE_TENANT = MessageHeaderConstants.IGNORE_TENANT;

    /**
     * 全链路灰度染色与泳道标记标头
     */
    public static final String X_TRAFFIC_TAG = "X-Traffic-Tag";

    /**
     * 流量染色 URL 查询参数名
     */
    public static final String QUERY_TRAFFIC_TAG = "traffic_tag";

    /**
     * Sa-Token 内部同源数字签名受信凭证标头
     */
    public static final String SAME_TOKEN = "Same-Token";

    /**
     * Sa-Token 内部同源凭证备选大写标头
     */
    public static final String SAME_TOKEN_UPPER = "SAME_TOKEN";

    /**
     * Sa-Token 内部同源凭证连字符大写标头
     */
    public static final String SA_SAME_TOKEN = "SA-SAME-TOKEN";

    /**
     * Sa-Token 内部同源凭证下划线大写变体标头
     */
    public static final String SA_SAME_TOKEN_UNDERSCORE = "SA_SAME_TOKEN";

    /**
     * Seata 分布式事务全局 XID 透传标头
     */
    public static final String TX_XID = "TX_XID";

    /**
     * Seata 分布式事务全局 XID 连字符变体标头
     */
    public static final String TX_XID_HYPHEN = "TX-XID";

    /**
     * Seata 分布式事务分支类型透传标头
     */
    public static final String TX_BRANCH_TYPE = "TX_BRANCH_TYPE";

    /**
     * 微服务间调用源标识标头（与 Feign / Dubbo / Sentinel AtengRequestOriginParser 对齐）
     */
    public static final String X_ORIGIN_SERVICE = "X-Origin-Service";

    /**
     * 网关权威调用方身份标识标头（供下游 Sentinel AtengRequestOriginParser 授权溯源消费）
     */
    public static final String X_GATEWAY_CALLER = "X-Gateway-Caller";

    /**
     * 国际化语种透传标头
     */
    public static final String ACCEPT_LANGUAGE = MessageHeaderConstants.ACCEPT_LANGUAGE;

    /**
     * W3C Trace Context 标准追踪标头
     */
    public static final String W3C_TRACEPARENT = "traceparent";

    /**
     * W3C Trace Context 扩展状态标头
     */
    public static final String W3C_TRACESTATE = "tracestate";

    /**
     * MDC 链路追踪标识标准键名
     */
    public static final String MDC_TRACE_ID = "traceId";

    /**
     * 灰度全链路泳道染色标签标头
     */
    public static final String X_TRAFFIC_LANE = "X-Traffic-Lane";

    /**
     * 灰度全链路路由规则标头
     */
    public static final String X_TRAFFIC_RULE = "X-Traffic-Rule";

    /**
     * 标准 X-Forwarded-For 代理链标头
     */
    public static final String X_FORWARDED_FOR = "X-Forwarded-For";

    /**
     * 阿里云/特定 SLB 原始客户端标头
     */
    public static final String X_ORIGINAL_FORWARDED_FOR = "X-Original-Forwarded-For";

    /**
     * 标准客户端真实 IP 标头
     */
    public static final String X_REAL_IP = "X-Real-IP";

    /**
     * API 签名防篡改时间戳标头
     */
    public static final String X_TIMESTAMP = "X-Timestamp";

    /**
     * API 签名防重放 Nonce 随机数字符串标头
     */
    public static final String X_NONCE = "X-Nonce";

    /**
     * API 签名摘要结果标头
     */
    public static final String X_SIGNATURE = "X-Signature";

    /**
     * API 签名 AppKey 标识标头
     */
    public static final String X_APP_ID = "X-App-Id";

    /**
     * 开放平台应用 Key 通用请求头（常用于请求头维度限流）
     */
    public static final String X_APP_KEY = "X-App-Key";

    /**
     * 签名验签通过后向下游透传的受信应用标识默认请求头
     */
    public static final String X_SIGN_APP_ID = "X-Sign-App-Id";

    /**
     * API 混合加密对称会话密钥信封标头（Base64 密文）
     */
    public static final String X_ENCRYPT_KEY = "X-Encrypt-Key";

    /**
     * API 混合加密 GCM 初始化向量标头（12 字节 Base64）
     */
    public static final String X_ENCRYPT_IV = "X-Encrypt-Iv";

    /**
     * API 混合加密非对称密钥版本号标头
     */
    public static final String X_KEY_ID = "X-Key-Id";

    /**
     * API 混合加密算法套件标识标头（RSA_AES_GCM / SM2_SM4_GCM）
     */
    public static final String X_ENCRYPT_ALG = "X-Encrypt-Alg";

    /**
     * WebSocket 握手协议升级标识值
     */
    public static final String UPGRADE_WEBSOCKET = "websocket";

    /**
     * WebSocket 子协议协商请求/响应头名称
     */
    public static final String SEC_WEBSOCKET_PROTOCOL = "Sec-WebSocket-Protocol";

    /**
     * WebSocket RFC 6455 握手密钥请求头名称
     */
    public static final String SEC_WEBSOCKET_KEY = "Sec-WebSocket-Key";

    /**
     * WebSocket RFC 6455 协议版本请求头名称
     */
    public static final String SEC_WEBSOCKET_VERSION = "Sec-WebSocket-Version";

    // --- Exchange Attributes 键名 ---

    /**
     * 挂载在 ServerWebExchange Attributes 中的 traceId 键
     */
    public static final String ATTR_TRACE_ID = "ateng.gateway.traceId";

    /**
     * 挂载在 ServerWebExchange Attributes 中的真实客户端 IP 键
     */
    public static final String ATTR_CLIENT_IP = "ateng.gateway.clientIp";

    /**
     * 挂载在 ServerWebExchange Attributes 中的请求已通过鉴权登录校验标记键
     */
    public static final String ATTR_AUTHENTICATED = "ateng.gateway.authenticated";

    /**
     * 挂载在 ServerWebExchange Attributes 中的当前登录用户 ID 键
     */
    public static final String ATTR_USER_ID = "ateng.gateway.userId";

    /**
     * 挂载在 ServerWebExchange Attributes 中的租户 ID 键
     */
    public static final String ATTR_TENANT_ID = "ateng.gateway.tenantId";

    /**
     * 挂载在 ServerWebExchange Attributes 中的入站请求原始目标租户 ID 键 (供超管受控切换租户校验使用)
     */
    public static final String ATTR_REQUESTED_TENANT_ID = "ateng.gateway.requestedTenantId";

    /**
     * 挂载在 ServerWebExchange Attributes 中的当前会话超级管理员标识键
     */
    public static final String ATTR_SUPER_ADMIN = "ateng.gateway.superAdmin";

    /**
     * 挂载在 ServerWebExchange Attributes 中的当前命中 Sa-Token 账号体系标识键
     */
    public static final String ATTR_LOGIN_TYPE = "ateng.gateway.loginType";

    /**
     * 挂载在 ServerWebExchange Attributes 中的流量染色标签键
     */
    public static final String ATTR_TRAFFIC_TAG = "ateng.gateway.trafficTag";

    /**
     * 挂载在 ServerWebExchange Attributes 中的签名验签通过应用标识键
     */
    public static final String ATTR_SIGN_APP_ID = "ateng.gateway.signAppId";

    /**
     * 挂载在 ServerWebExchange Attributes 中的请求入站单调时钟起点（纳秒，System.nanoTime）
     */
    public static final String ATTR_START_TIME = "ateng.gateway.startTime";

    /**
     * 挂载在 ServerWebExchange Attributes 中的安全解码并折叠斜杠后的规范路径键
     */
    public static final String ATTR_NORMALIZED_PATH = "ateng.gateway.normalizedPath";

    /**
     * 挂载在 ServerWebExchange Attributes 中的访问日志单次记录防重标记键
     */
    public static final String ATTR_ACCESS_LOGGED = "ateng.gateway.accessLogged";

    /**
     * 挂载在 ServerWebExchange Attributes 中的出站响应已激活边缘混合加密标记键（供外层回签识别 Base64 膨胀系数）
     */
    public static final String ATTR_CRYPTO_RESPONSE_ACTIVE = "ateng.gateway.cryptoResponseActive";

    /**
     * 挂载在 ServerWebExchange Attributes 中的建连重试已失败服务实例集合键（供 LoadBalancer 跨实例重试避让死节点）
     */
    public static final String ATTR_RETRY_EXCLUDED_INSTANCES = "ateng.gateway.retryExcludedInstances";

    /**
     * 挂载在 ServerWebExchange Attributes 中的 WebSocket 短票据认证完成标记键
     */
    public static final String ATTR_WS_TICKET_AUTHENTICATED = "ateng.gateway.wsTicketAuthenticated";

    /**
     * 挂载在 ServerWebExchange Attributes 中的租户锁定标记键（禁止握手阶段通过请求头二次覆写工作租户）
     */
    public static final String ATTR_TENANT_LOCKED = "ateng.gateway.tenantLocked";

    // --- 动态路由配置属性前缀常量 ---

    /**
     * Spring Cloud Gateway 路由列表配置属性前缀
     */
    public static final String PREFIX_GATEWAY_ROUTES = "spring.cloud.gateway.routes";

    /**
     * Spring Cloud Gateway 全局默认过滤器配置属性前缀 (中划线命名)
     */
    public static final String PREFIX_GATEWAY_DEFAULT_FILTERS = "spring.cloud.gateway.default-filters";

    /**
     * Spring Cloud Gateway 全局默认过滤器配置属性前缀 (连写命名兼容)
     */
    public static final String PREFIX_GATEWAY_DEFAULT_FILTERS_COMPACT = "spring.cloud.gateway.defaultfilters";

    // --- 阶段一：WebFilter 边缘统一准入管道执行顺序基线（全部先于 RoutePredicateHandlerMapping 与 GlobalFilter 执行） ---

    /**
     * OWASP 与等保三级出站安全响应头强化 WebFilter 执行顺序（最高优先级注册 beforeCommit 钩子）
     */
    public static final int ORDER_SECURITY_HEADERS = Ordered.HIGHEST_PRECEDENCE;

    /**
     * 响应式无锁链路追踪 Trace WebFilter 执行顺序（确保 OpenAPI / CORS / 404 / 4xx 均携带规范 X-Trace-Id）
     */
    public static final int ORDER_TRACE = Ordered.HIGHEST_PRECEDENCE + 1;

    /**
     * 响应式访问日志审计与慢请求度量 WebFilter 执行顺序（覆盖全部早退拦截、404、WebSocket 与正常路由）
     */
    public static final int ORDER_ACCESS_LOG = Ordered.HIGHEST_PRECEDENCE + 2;

    /**
     * URI 规范化与目录穿越防卫 WebFilter 执行顺序（产出规范路径供后续安全防线共享）
     */
    public static final int ORDER_PATH_VALIDATION = Ordered.HIGHEST_PRECEDENCE + 3;

    /**
     * 真实公网客户端 IP 解析 WebFilter 执行顺序
     */
    public static final int ORDER_CLIENT_IP = Ordered.HIGHEST_PRECEDENCE + 4;

    /**
     * IP 黑白名单防卫 WebFilter 执行顺序（在动态 CORS SPI、OpenAPI、Actuator 与路由前拦截恶意 IP）
     */
    public static final int ORDER_IP_FILTER = Ordered.HIGHEST_PRECEDENCE + 5;

    /**
     * 外部入站敏感标头物理剥离清洗 WebFilter 执行顺序（在动态扩展、路由与鉴权前抹平伪造内部头）
     */
    public static final int ORDER_HEADER_SANITIZE = Ordered.HIGHEST_PRECEDENCE + 6;

    /**
     * 响应式动态路径级 CORS 来源校验 WebFilter 执行顺序（先于 OpenAPI 守卫以确保文档 401/404 亦带 CORS 头）
     */
    public static final int ORDER_DYNAMIC_CORS = Ordered.HIGHEST_PRECEDENCE + 7;

    /**
     * 开放平台 OpenAPI / Swagger 聚合接口文档安全守卫 WebFilter 执行顺序
     */
    public static final int ORDER_OPENAPI_GUARD = Ordered.HIGHEST_PRECEDENCE + 8;

    // --- 阶段二：GlobalFilter 路由级微服务治理管道执行顺序基线 ---

    /**
     * 请求签名校验与防重放防卫 GlobalFilter 执行顺序（置于集中鉴权之前，与内层加密构成 Encrypt-then-Sign）
     */
    public static final int ORDER_SIGN_GUARD = -101;

    /**
     * Sa-Token 反应式集中鉴权 GlobalFilter 执行顺序
     */
    public static final int ORDER_SA_TOKEN = -100;

    /**
     * 边缘 API 报文混合加解密防窃听 GlobalFilter 执行顺序（位于 Sa-Token 鉴权之后、多租户之前）
     */
    public static final int ORDER_CRYPTO = -95;

    /**
     * 多租户入站解析与防跨越 GlobalFilter 执行顺序（紧随鉴权与加解密之后）
     */
    public static final int ORDER_TENANT = -90;

    /**
     * 全链路灰度染色标签解析 GlobalFilter 执行顺序（置于集中鉴权与多租户解析之后，确保决议器可基于受信身份与租户染色）
     */
    public static final int ORDER_TRAFFIC_TAG = ORDER_TENANT + 10;

    /**
     * 网关限流异常标准 JSON 响应收敛 GlobalFilter 执行顺序
     */
    public static final int ORDER_RATE_LIMIT_RESPONSE = -20;
}
