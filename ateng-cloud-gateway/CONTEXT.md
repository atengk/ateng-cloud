# Gateway Context

基于 Spring WebFlux 与 Netty 事件循环的响应式微服务 API 网关上下文，负责微服务全域流量准入、集中安全鉴权、零信任内部同源凭证签发、Nacos 动态路由原子热更、Netty 载荷硬防爆及多服务契约文档聚合治理。

## Language

**Header Sanitization**:
网关在执行鉴权与路由转发前，强制对外部请求传入的所有内部受信标头（`X-User-Id`、`X-Tenant-Id`、`X-Ignore-Tenant`、`Same-Token`、`SA-SAME-TOKEN`、`TX_XID`、`X-Traffic-Lane`、`X-Traffic-Rule` 等）进行物理剥离与清空，仅在鉴权可信上下文或受控的全局/路径级匿名租户头白名单下重新生成或经校验放行的边界防御机制。
_Avoid_: 请求头清理, 标头过滤, 参数重置

**Zero-Trust Same-Token**:
网关集中鉴权通过后向下游受信服务转发时动态签发的内部同源数字签名凭证，用于阻断绕过网关直连内部微服务暴露端口的非法流量。
_Avoid_: 内部Token, 服务间鉴权头, 同源凭证

**Dynamic Route Hot-Reload**:
基于 Nacos 配置中心监听器实现的路由定义原子热替换机制，在感知到路由变更时发布事件刷新内存路由表，全过程无需重启网关且请求零丢包。
_Avoid_: 动态路由刷新, Nacos路由更新, 路由热加载

**Payload Bomb Defense**:
基于 Netty 堆外直接内存保护（默认 2MB）的入站报文硬防爆机制，对超过阈值的超大请求体在 Netty 接收层直接截断熔断并输出 HTTP 413，大文件坚决走对象存储预签名旁路直传。
_Avoid_: 报文限制, 内存防爆, 请求体大小拦截

**Reactive Trace Propagation**:
基于 Project Reactor 的 `ContextView` 绑定链路唯一标识并在请求转发与响应头间透传，网关作为边缘权威源在出站响应提交前对链路追踪响应头执行单值归一（防止与下游追踪组件双写叠加），且严禁在 Netty EventLoop 线程常驻未清理的静态 ThreadLocal 导致线程污染的响应式链路追踪范式。
_Avoid_: 响应式MDC, WebFlux追踪, 线程变量传递

**Multi-Mode OpenAPI Guard**:
网关聚合下游微服务接口文档时的多模安全防护机制，默认处于 `DISABLED`（生产零暴露一键 404 切断）安全态，按需可切换 `BASIC`（HTTP Basic 常量时间认证挑战）、`SA_TOKEN`（登录态与角色权限守卫）或 `PUBLIC`（开发期免密直访）。
_Avoid_: Swagger守卫, 文档保护, 接口文档拦截

**Last-Known Good Snapshot**:
当配置中心推送的动态路由规则存在语法破损或非法断言过滤器时，网关前置校验拦截并坚决保留上一份有效内存路由的容错兜底机制。
_Avoid_: 路由快照兜底, 错误配置回滚, 上一次配置

**Traffic Tag Ingress**:
网关按“HTTP 标头优先、URL 参数兜底”识别外部流量染色标记，并在入站清洗后规范化注入下游请求头的全链路灰度入口解析机制。
_Avoid_: 灰度标提取, 染色入站解析, 泳道标签读取

**CORS Header Deduplication**:
网关出站管道默认装配的响应头去重过滤器，自动剔除下游微服务重复写入的跨域标头并保留网关权威单点标头，彻底杜绝浏览器端跨域多重标头报错。
_Avoid_: 跨域去重, 响应头过滤, CORS覆盖

**Trusted Proxy Hop**:
优先依据可信代理 CIDR 网段白名单（`trusted-proxy-cidrs`）校验物理对端代理身份并自右向左剥离代理跳、未配 CIDR 时回退可信跳数（`trusted-proxy-count`，默认 `1`）安全倒推客户端真实公网 IP，并默认同步单值覆写 `X-Real-IP` 与 `X-Forwarded-For`（`sanitize-forwarded-for=true`）的防御性解析机制。
_Avoid_: 真实IP解析, XFF解析, IP获取

**Multi-Dimensional Rate Limiting**:
网关基于 Redis 令牌桶算法，在入站流量处按真实 IP（`IpKeyResolver`）、多账号用户标识（`UserKeyResolver`）、RESTful 动态段归一化与大括号防 HashTag 槽倾斜的 API 路径（`ApiKeyResolver`，如 `/api/orders/:id`）或可配置 HTTP 请求头（`HeaderKeyResolver`，优先复用已验签受信 `ATTR_SIGN_APP_ID`）等多维 Key 实施的分布式流量限流防刷机制，触发时精准转译网关自身 429 与空键 403 为标准 `Result` JSON。
_Avoid_: 接口限流, 访问频率限制, 网关防刷

**Streaming Passthrough**:
对 SSE（`text/event-stream`，含 `POST` 流式与代理防缓冲响应头自动补全）、分块传输编码及 WebSocket 长连接执行零中间缓冲、随到随推的原生流式直通转发机制。
_Avoid_: 流式缓冲, 长连接转发, SSE代理

**IP Guard SPI**:
支持基于本地配置与非阻塞 `ReactiveIpFilterProvider`（有界超时与 Fail-Closed 503）及旧版同步 `IpFilterProvider`（卸载至 `boundedElastic`）扩展的 IP/CIDR 黑白名单边缘防卫 SPI，运行于路由前 `WebFilter` 阶段，命中黑名单时直接 403 熔断。
_Avoid_: 黑白名单拦截, IP封禁, 访问控制过滤

**Reactive Access Audit**:
位于 `WebFilter` 前沿的响应式无阻塞访问审计机制，依托 `doFinally` 捕获包括 400/401/403/404/429/cancel 在内的全量请求结果与耗时，结合单调时钟与 `GatewayMetricsManager` 联动慢请求告警与全维度指标统计。
_Avoid_: 访问日志, 请求耗时统计, 网关日志记录

**Path Traversal Defense**:
基于 `GatewayPathNormalizer` 在 `WebFilter` 阶段执行的 RFC 3986 单层路径规范化与恶意字符拦截机制，折叠多重斜杠并熔断 `..`、单点段 `/./`、反斜杠、`%2f`/`%5c`/`%3b`、矩阵参数 `;`、多层编码 `%25xx`、空字节与控制字符（HTTP 400），产出全局共享 `ATTR_NORMALIZED_PATH`。
_Avoid_: 路径穿越拦截, 路径清洗, URI规范化

**Retry Storm Defense**:
针对非幂等写请求（POST/PUT/PATCH/DELETE 等）无论任何异常坚决实行零重试，严格尊重显式 `retries=0` 与原有 `routeId`/`backoff`，仅对纯读请求（GET/HEAD）在 TCP 建连异常（`ConnectException` / `ConnectTimeoutException` / `NoRouteToHostException`）时受控重试 1 次并联动 `RoutableHealthServiceInstanceListSupplier` 避让已失败死节点的防雪崩纪律。
_Avoid_: 容错重试, 弹性重试机制, 失败轮询

**Security Headers Hardening**:
网关出站管道默认注入现代 OWASP 安全响应头（`X-Content-Type-Options: nosniff`、`X-Frame-Options: SAMEORIGIN`、`X-XSS-Protection: 0`、仅 HTTPS 安全连接下发的 `Strict-Transport-Security`、`Referrer-Policy` 及可选 `CSP`/`Permissions-Policy`/`COOP`/`CORP`/`COEP`），主动擦除 `Server`/`X-Powered-By` 指纹头，并执行 CORS 去重与 `text/event-stream` 防缓冲补全的边界加固机制。
_Avoid_: 安全响应头, 响应头加固, 等保响应头

**API Sign & Replay Defense**:
基于严格纯数字时间戳与分离式过去/未来时钟窗口、先验签后消费 Nonce、支持 `LEGACY`/`STANDARD`/`STANDARD_V2`（8 行含 `appId` + RFC 3986 排序 Query 与 `ateng-boot-web` 字节级对齐）、`DELETE` 带体摘要、`HMAC_SHA256`/`RSA`/`SM2` 多算法（含主备双密钥平滑轮转与 `expireAt` 过期拒止）、有界 `DataBufferUtils.join` 防 Chunked OOM、单调时钟最小堆 $O(1)$ 满载 Fail-Closed 或分布式 Redis 原子防重放，以及可选出站响应回签（自动协商 `Accept-Encoding: identity`）的开放接口双向防篡改防重放防线。
_Avoid_: 签名校验, 接口验签, 防重放拦截

**Canary Gray LoadBalancing**:
网关基于请求上下文中的 `X-Traffic-Tag` 过滤 Nacos 实例元数据（`metadata.tag`）并执行精准分流，且在灰度节点全下线时自动弹性降级回退至基线默认实例的反应式负载均衡机制。
_Avoid_: 灰度负载均衡, 金丝雀路由, 标签路由

**Composite LoadBalancing Chain**:
网关构建的将非 HTTP Dubbo 协议剥离防线、可路由健康与重试死节点避让前置级（`RoutableHealthServiceInstanceListSupplier`）、金丝雀灰度隔离、可用区就近亲和与启动预热加权选择器按“协议剥离 → 可路由健康 → 业务灰度 → 拓扑亲和”次序动态嵌套的复合责任链调度机制。
_Avoid_: 组合负载均衡, 责任链负载, 混合路由

**Dynamic Traffic Tag Resolver**:
网关基于 `TrafficTagResolver` SPI 提供的支持从请求头、Query 参数及自定义业务维度（如租户 ID、用户白名单等）动态解析与计算流量染色标签的可插拔决策机制。
_Avoid_: 动态打标器, 灰度解析器, 染色策略

**Dual-Track Dynamic Route**:
网关同时支持从独立 Nacos 动态路由数据源（默认 `gateway-routes.json`）与微服务主配置文件（`spring.cloud.gateway.routes`）双轨并存监听与无感原子热更的路由治理机制，结合快照守卫容错与多源协同合并，彻底消除修改主配置路由后必须重启网关的心智负担。
_Avoid_: 双轨路由, 动态路由双源, 路由双监听

**Body Digest Sign Guard**:
网关在 2MB 硬防爆边界内，利用响应式缓存机制对 POST/PUT/PATCH 请求体计算 SHA-256 摘要并混入规范签名串的防篡改防御机制。
_Avoid_: 请求体加签, Body验签, 报文哈希

**Sentinel Reactive Adapter**:
网关以非阻塞自适应探测方式，对 Sentinel 响应式流控、降级与系统保护阻断异常执行的统一强类型 Result 契约转译机制。
_Avoid_: 阿里限流适配, 哨兵熔断处理, Sentinel拦截

**Gateway Panorama Diagnostics**:
网关基于非阻塞 Actuator 端点暴露的动态路由、双轨快照、灰度负载及边缘安全装配的多维健康度诊断机制。
_Avoid_: 网关状态端点, 路由监控接口, Actuator路由检查

**Sanitized Query Audit**:
网关访问日志在记录请求 Query 参数时，自动对密码、令牌、密钥、实时握手票据以及安全配置衍生的多账号体系动态令牌参数实施基于掩码的脱敏与防爆截断审计机制。
_Avoid_: 参数日志打印, Query脱敏, 请求参数审计

**Premature Close Adaptation**:
网关对下游微服务在滚动发布或偶发网络抖动时触发的 TCP 连接过早关闭（`PrematureCloseException` / `ClosedChannelException`）实施的统一精准 HTTP 502 Bad Gateway 响应式转译机制。
_Avoid_: 502转译, 连接中断处理, 对端断开拦截

**Deterministic Buffer Release**:
网关在对请求体执行验签或缓存过程中，针对验签失败提前熔断阻断场景构筑的 Netty 堆外直接内存确定性回收与引用安全释放机制。
_Avoid_: 内存释放, 缓存回收, DataBuffer清理

**Dual-Track Route Precedence**:
网关在微服务主配置与独立 Nacos 动态路由发生同名 `routeId` 碰撞时，确立的“独立动态路由权威覆盖、主配置基线兜底”的仲裁优先级机制。
_Avoid_: 路由冲突覆盖, 路由优先级, 动态路由仲裁

**Non-Blocking Telemetry Isolation**:
网关全景诊断端点与访问日志审计坚守的只读无锁、零网络阻塞、异常安全降级的绝对旁路观测隔离机制。
_Avoid_: 旁路容错, 审计隔离, 端点无锁

**In-Memory Forwarding**:
在样例工程与离线测试中，利用 Spring Cloud Gateway 原生 `forward:/` 协议断言将路由分发至本地 WebFlux 响应式控制器的离线自洽架构机制，在完整覆盖网关过滤器链与谓词断言的同时消除外部进程开销与网络端口冲突。
_Avoid_: 内部重定向, Controller直调, 本地Mock转发

**Bounded Nonce Replay Guard**:
网关在内存滑动窗口中校验开放接口请求 Nonce 唯一性时，通过硬容量上限（默认 `100,000`）与过期优先驱逐相结合，并在满载时执行 Fail-Closed 拒绝新请求的防内存打爆机制。
_Avoid_: Nonce缓存, 内存防重放, 随机数集合

**Pinning-Free Route Synchronization**:
网关在执行双轨动态路由热绑与快照刷新时，采用 `ReentrantLock` 替代 `synchronized` 守护临界区，并将反向持久化操作卸载至有界弹性调度器，杜绝 JDK 21+ 虚拟线程 Carrier Pinning 与 Netty EventLoop 阻塞的并发控制机制。
_Avoid_: 路由同步锁, synchronized刷新, 阻塞持久化

**Multi-Account LoginType Routing**:
网关根据入站请求路径匹配多账号体系标识（`loginType`），动态路由至对应的隔离鉴权逻辑（`StpLogic`）与独立令牌名称（如 `<tokenName>-<loginType>`），并在未命中映射规则时回退默认账号体系的集中鉴权路由机制。
_Avoid_: 多端Token硬编码, 全局StpUtil写死, 单一账号校验

**LoginUser Session Extraction**:
网关在响应式鉴权上下文中全兼容探测 Account Session 与 TokenSession 内的 `login_user` 业务主体载荷、会话级身份模拟标识（`switch_target_user_id`）、直接租户键与 JWT 扩展字段，按权威优先级提取操作人与租户身份的协议适配机制。
_Avoid_: 单一Session读取, 裸loginId透传, 仅查tenantId键

**Composite LoginId Unpacking**:
在缺少完整 `LoginUser` 会话载荷时，网关受控按多租户分隔符（`_`）对 `{tenantId}_{userId}` 复合登录主键进行拆解，分别还原纯净用户标识与租户标识以防止复合串透传至下游微服务的标识解包机制。
_Avoid_: 复合主键原样转发, 无条件截断loginId, 凭据字符串混用

**Super-Admin Tenant Switch**:
当显式开启受控跨租户开关时，网关对入站 `X-Tenant-Id` 先行暂存并物理剥离，在集中鉴权确认平台超级管理员角色/权限与归属平台租户白名单、并校验目标租户格式与响应式 `GatewayTenantSwitchValidator` SPI 通过后，才允许临时切换目标租户上下文并锁死普通用户与匿名流量的零信任隔离机制。
_Avoid_: 全局放开租户头, 无条件信任X-Tenant-Id, 超管硬编码租户

**Path-Scoped Anonymous Tenant Header**:
面向多租户消费端匿名流量的按路径受控放行机制：在默认关闭全局匿名租户头的前提下，仅对显式配置的 Ant 路径白名单免剥离并经格式与单值规范化校验后接受入站 `X-Tenant-Id`，已登录会话及未命中路径始终维持零信任隔离。
_Avoid_: 全局放开租户头, 匿名免校验租户

**SA-SAME-TOKEN Dual-Header**:
网关签发内部同源数字签名凭据时同时注入 `Same-Token`、`SAME_TOKEN` 与 `SA-SAME-TOKEN` 请求头，同时兼容旧版网关契约与 `ateng-boot-satoken` 原生 `@CheckSameToken` 校验规范的出站同源签发机制。
_Avoid_: 单一Same-Token头, 遗漏SA-SAME-TOKEN, 局部头写死

**Edge API Hybrid Encryption**:
网关在边缘边界采用“非对称密钥信封（RSA-OAEP / SM2）+ 对称认证加密载荷（AES-256-GCM / SM4-128-GCM）”组合密码套件，对指定路由的 JSON 业务载荷实施入站解密与出站加密、并物理剥离请求加密信封标头（保留 `X-App-Id`）同时直通放行流式与二进制流量的防窃听防篡改机制。
_Avoid_: 全文非对称加密, 仅对称密钥硬编码, 无认证CBC加密

**Request Session Key Handshake**:
面向无静态客户端私钥能力（如浏览器 SPA 单页应用）的无状态响应加密密钥协商模式：客户端通过请求或无体查询标头传入经网关公钥封装的一次性对称会话密钥，网关解封后复用同一对称会话密钥并生成全新随机初始化向量加密响应体，同时严格不在响应头回传会话密钥信封。
_Avoid_: 服务端下发私钥, 固定响应IV复用, 浏览器本地持久化静态私钥

**Encrypt-then-Sign Chain**:
网关外层签名防重放防卫与内层混合加解密过滤器之间确立的固定执行秩序：入站请求先由外层对加密后的报文与标头校验签名并拦截篡改，再交付内层解密；出站响应先由内层完成载荷加密，再由外层对最终密文计算并回写数字签名，从而彻底杜绝未经认证的密文进入解密引擎。
_Avoid_: Sign-then-Encrypt, 解密后验签, 共享CachedRequestBody缓存

**Key Version Rotation**:
网关通过密钥版本标识（`X-Key-Id`）维护多套并存的激活与过渡密钥对，支持在线平滑接入新版本密钥与快速禁用下线异常/受损旧版本密钥的平滑密钥生命周期演进机制。
_Avoid_: 单一全局静态密钥, 无版本覆盖更新, 停机全网换钥

**Crypto Additional Authenticated Data (AAD)**:
支持 `NONE`、`STANDARD`（`appId|keyId|algorithm`）与 `STRICT`（`v2:<len>:<val>;` 定长前缀绑定 `direction|method|uri|appId|keyId|algorithm`，与 `ateng-boot-web` 字节级对齐）三级 AEAD 附加认证数据绑定，并可协同 `REQUEST_SESSION_KEY` 模式下的 HKDF 双向子密钥派生（HKDF-SHA256 / HKDF-SM3）与响应随机 IV 防撞，彻底杜绝跨应用/跨端点/跨方向密文重放。
_Avoid_: 上下文脱离密文, 仅靠业务字段判重, 手工拼接明文校验码

**WebSocket Handshake Ticket**:
浏览器原生 WebSocket 握手期间通过 URL Query 传递、由网关在边缘原子核销并剥离的一次性短效认证凭证，用于在握手阶段安全还原操作用户、锁定工作租户与签发内部同源凭证而不暴露长效令牌。
_Avoid_: 长效 WS Token, Query 会话令牌, 重复消费票据

**Subprotocol Token Stripping**:
网关在代理转发 WebSocket 握手请求前，从子协议协商首部中精确剔除 Bearer 凭据片段并保留合法业务子协议名的边缘防泄漏机制。
_Avoid_: 清空子协议头, 子协议透传令牌

**WebSocket Frame Guardrail**:
网关针对 WebSocket 长连接代理暴露并对齐的单帧最大载荷上限与代理心跳透传边界治理机制，在防范大屏快照初始帧截断断连的同时守住直接内存安全基线。
_Avoid_: 放开 HTTP 2MB 限制, 无界 WS 帧缓存

**Anonymous-Only Channel**:
面向开放平台 API（配合独立签名验签）或受控只读投屏等入口的网关纯匿名直通通道（`ateng.cloud.gateway.security.anonymous-only-paths`）：优先级高于普通白名单 `exclude-paths`，命中后强制跳过主会话登录态与租户身份提取以隔离顺带携带的客户端 Cookie/Token，仅保留上游签名伙伴上下文并按开关签发内部零信任 `Same-Token`。
_Avoid_: 全局匿名放行, 覆盖exclude-paths, 跳过全部安全头清洗

**Dynamic Path-Scoped CORS**:
面向多第三方前端与现代桌面/混合壳接入的网关边缘响应式动态跨域治理机制：按请求路径与运行时注册的允许来源白名单异步校验跨站 `Origin` 并锁定权威 CORS 响应头（严禁通配来源与凭证并存），兼容非凭证 `*, Authorization` 预检、无 `Origin` 补写 `Vary: Origin` 防 CDN 投毒、可信反代同源判定、Opt-in 自定义安全 Origin 协议放行及 Nacos 规则热更，未命中策略或未注册扩展时平滑退让至网关静态全局 CORS 配置。
_Avoid_: 全局放开CORS, 同步CorsSource, 通配Origin凭证

**Custom Origin Scheme Opt-in**:
通过网关顶层白名单显式放行 `http`/`https` 之外的合法层级桌面或混合壳 Origin 协议（如 `tauri`、`capacitor`、`app`）、并受不可绕过的永久危险协议黑名单约束的边界机制。
_Avoid_: 放开任意协议, 自定义协议通配, 禁用Origin校验

**Two-Stage Filter Pipeline**:
网关严格划分的“阶段 1：9 个边缘 `WebFilter`（安全响应头 → 链路追踪 → 全量访问审计 → 路径规范化 → 真实 IP → IP 拦截 → 敏感头清洗 → 动态 CORS → OpenAPI 守卫）+ 阶段 2：6 个路由后 `GlobalFilter`（API 签名 → Sa-Token 鉴权 → 边缘混合加解密 → 多租户隔离 → 流量染色 → 限流 429/403 转译）”两阶段单调无碰撞管道拓扑，确保访问审计零盲区与边缘安全先于任何控制面组件。
_Avoid_: 混排过滤器, GlobalFilter审计, 跨阶段倒置

**Routable Health Pre-Filter**:
由 `RoutableHealthServiceInstanceListSupplier` 承担的可路由实例前置筛选机制，在灰度路由之前剔除 `nacos.healthy=false` / `nacos.weight<=0` 的僵尸节点并优先避让 `AtengRetry` 记录的建连失败死节点，彻底杜绝僵尸灰度节点阻断基线降级。
_Avoid_: 灰度后健康过滤, 死节点重复命中

**Shadow-Aware Route Locator**:
由 `ShadowAwarePropertiesRouteDefinitionLocator` 实现的主配置静态路由遮蔽定位器，在 Nacos 动态路由快照包含同名 `routeId` 时确定性屏蔽主 YAML 同名路由，杜绝同名路由并存歧义，并在 Nacos 删除该路由后无缝恢复主配置兜底。
_Avoid_: 双份同名路由并存, @Primary冲突覆盖

**Gateway Observability & Health**:
由类隔离无强依赖的 `GatewayMetricsManager`（低基数 Micrometer 指标与无锁 `LongAdder` 计数）、纯内存无锁 `GatewayHealthIndicator`（`/actuator/health` 联动 `atengGateway` 组件，路由降级默认 `UP + degraded=true` 防 K8s 误摘除）与六维 `/actuator/atengGateway` 全景诊断端点共同构成的统一可观测防线。
_Avoid_: 阻塞健康探针, 动态路径指标标签

**Startup Fail-Fast Validator**:
由 `AtengGatewayPropertiesValidator` 在启动初始化阶段零外部校验框架依赖执行的全量 15 组网关配置边界强校验机制，第一时间阻断非法容量、超时、CIDR、标头碰撞、CORS 通配凭证互斥与 `BASIC` 空凭据等高危误配。
_Avoid_: 运行期NPE, 静默容忍非法配置
