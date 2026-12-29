# Gateway WebFlux 响应式底座、零信任安全与动态治理架构设计

## Context

作为微服务分布式集群唯一的南北向公网流量入口，API 网关承担着全域流量接入、集中鉴权、动态路由调度、契约文档聚合及边界安全防护的核心职责。在生产落地与演进过程中，传统网关设计面临以下深层次架构隐患：

1. **阻塞技术栈与运行时污染 (Servlet vs Reactive)**：若网关不慎混入 Servlet 阻塞栈（如引入 `ateng-boot-web`），或在 Netty 事件循环中执行阻塞 IO，将迅速打满 EventLoop 线程池导致整网假死崩溃；
2. **零信任边界穿透与假冒伪造风险 (Header Forgery & Inner Penetration)**：若网关未实施入站敏感标头清洗，公网恶意客户端可伪造内部受信标头（如 `X-User-Id: 1` 或伪造 `Same-Token`）进行越权渗透；微服务若缺乏内部签名拦截，攻击者直连服务内网物理端口将引发系统沦陷；
3. **静态路由僵化与配置热更丢包 (Route Reload Flapping)**：将路由静态写死在本地配置文件需重启生效；若动态更新时缺乏有效性校验与多源合并兜底，配置语法错误会导致全网路由瞬间断裂；
4. **超大报文导致 Netty 堆外直接内存爆炸 (Payload Bomb)**：大文件、大报文若流经网关内存，会急剧消耗 Netty DirectMemory 引发 OOM，破坏网关高并发吞吐基石；
5. **反应式非阻塞模型下的链路追踪丢失 (Reactive MDC Loss)**：在 Reactor 响应式非阻塞执行链中，跨线程分片执行会导致传统 ThreadLocal 式 MDC 严重丢失与跨请求脏读；
6. **生产契约暴露与多重跨域冲突 (OpenAPI Leak & CORS Duplication)**：微服务文档缺乏生产隔离会导致核心 API 泄露；网关与微服务双重写入 CORS 会导致浏览器端跨域拦截失败。

## Decision

确立 `ateng-cloud-gateway` 核心架构机制与生产防线：

1. **WebFlux 纯响应式原生底座与物理隔离铁律 (Reactive vs Servlet Invariant)**：
   - 坚决杜绝引入 `ateng-boot-web`，仅强依赖 `ateng-boot-core` 与 `spring-cloud-starter-gateway`，100% 基于 Spring WebFlux 与 Netty 事件循环无锁实现；
   - 基础构件解耦：`ateng-cloud-nacos` 作为编译期可选依赖（`optional: true`），通过 `@ConditionalOnClass(NacosConfigManager.class)` 平滑探测；当类路径存在 Nacos 时自动激活动态路由与服务发现，未引入时安全降级为本地静态路由，消除强绑定锁死。
   - 严禁在网关主链路上执行阻塞操作，所有上下文与拦截机制全面契合 Project Reactor 响应式流规范。

2. **外部标头强制清洗与零信任同源防御 (Header Sanitization & Same-Token Guard)**：
   - 装配高优先级 `GatewayHeaderSanitizeFilter`：请求入站时无条件物理剥离外部传入的所有内部受信与分布式上下文标头（默认覆盖 `X-User-Id`、`X-Tenant-Id`、`X-Ignore-Tenant`、`Same-Token`、`SA-SAME-TOKEN`、`TX_XID`、`X-Traffic-Lane`、`X-Traffic-Rule`）；
   - 集中挂载 Sa-Token 反应式鉴权过滤器（`SaTokenGatewayFilter`），内置系统白名单并支持 `ateng.cloud.gateway.security.exclude-paths` 属性扩展，同时提供优先匹配的纯匿名通道 `ateng.cloud.gateway.security.anonymous-only-paths`（默认空列表，命中时免登录并强制跳过主会话与租户提取，阻断开放 API 或只读投屏端点混入浏览器附带的 Cookie/Token 身份，同时保留上游签名过滤器产出的伙伴租户并正常签发 `Same-Token`），网关聚焦全局身份认证与租户信息提取，业务接口细粒度权限校验下放至下游微服务；
   - **多账号体系路由与 `LoginUser` 协议兼容**：支持通过 `ateng.cloud.gateway.security.default-login-type` 与 `login-type-mappings`（`loginType -> List<AntPath>`，采用 `AntPathMatcher.getPatternComparator` 最具体模式优先仲裁）路由至对应 `StpLogic`（优先复用 `SaManager` 已注册实例，未注册时按 `ReentrantLock` 无 Pinning 懒加载注册 `<tokenName>-<loginType>`），跨账号凭据严格 401 零回退；身份提取全兼容 Account Session / TokenSession 中的 `login_user` JSON 载荷（经 `JsonUtil` 解析）、`switch_target_user_id` 会话级模拟态、JWT `extra`、`tenantId` 键，并在缺少 `login_user` 时按 `composite-login-id-enabled`（默认开启）受控解包 `{tenantId}_{userId}` 复合主键；命中白名单路径亦先解析目标 `loginType` 并按需同步已登录上下文；
   - 校验合法后由网关从受信登录态动态重注纯净 `X-User-Id` 与 `X-Tenant-Id`，并在 `ateng.cloud.gateway.security.same-token-enabled=true`（默认开启）时使用 `SaSameUtil.getToken()` 同步签发内部同源数字凭证 `Same-Token`、`SAME_TOKEN` 与 `SA-SAME-TOKEN`（兼容 `ateng-boot-satoken` 原生 `@CheckSameToken`）；未携带合法签名的直连内网流量被微服务直接 401 熔断。

3. **Nacos 动态路由双轨持久化、快照容错与防 Pinning 并发控制 (Dynamic Route Hot-Reload & Pinning-Free Lock)**：
   - 实现 `RouteDefinitionRepository` SPI，默认持久化载体为 Nacos `gateway-routes.json`（支持属性自定义扩展，初始拉取超时默认 `5s`）；
   - **双轨配置无感热更**：既支持独立的 `gateway-routes.json` 专用路由管理，又支持微服务主配置文件中 `spring.cloud.gateway.routes` 发生变更时通过 `GatewayRouteRefreshListener` 自动广播 `RefreshRoutesEvent` 热更，双轨皆可零停机生效；
   - **虚拟线程防 Pinning 与非阻塞持久化**：双轨路由刷新临界区统一采用 `ReentrantLock` 替代 `synchronized`（在 `finally` 块中校验 `isHeldByCurrentThread()` 后释放），并将 `save`/`delete` 触发的 Nacos 反向持久化调度至 `Schedulers.boundedElastic()`，杜绝 JDK 21+ 虚拟线程 Carrier Pinning 与 Netty EventLoop 线程阻塞；
   - 内存前置语法语义校验与快照守卫（Keep Last-Known Good Snapshot）：收到 Nacos 推送后若配置格式破损或存在非法断言/过滤器，记录 ERROR 报警日志并坚决保留上一份有效内存路由快照，杜绝误操作导致全网 404；
   - 校验通过后在内存中完成无感原子替换并发布 `RefreshRoutesEvent`，更新全过程零丢包、无需重启网关；
   - 采用多源合并策略：系统启动时加载本地 YAML 静态路由作为兜底（如监控端点），Nacos 动态配置加载后按 `routeId` 合并覆盖。

4. **双重语义对齐的响应式统一全局异常处理 (Status-Aligned Global Exception)**：
   - 实现 `ErrorWebExceptionHandler`（`GatewayGlobalExceptionHandler`），将 404（路由/实例未找到）、401（未登录）、403（无权限）、413（报文超限）、503/504（下游连接失败/超时）统一转译为 `Result<Void>` JSON 响应，并与 `CommonResultCode` 精确对齐；
   - 若过滤器抛出受管 `BusinessException`，100% 保真透传其业务错误码与描述；
   - 遵循 HTTP 物理状态码与 Result 语义双重对齐契约（HTTP 状态码与 Result.code 严格保持一致），让浏览器、CDN 与前端 Axios 拦截器获得确定性协议响应；
   - 生产环境对 500 未知系统崩溃强制脱敏，屏蔽底层错误堆栈并输出统一友好文案，同时在响应头与响应体中绑定 `X-Trace-Id`。

5. **Netty 2MB 载荷硬防爆与 S3 预签名旁路直传 (Payload Bomb Defense & S3 Bypass)**：
   - 全局强制将 Netty `spring.codec.max-in-memory-size` 收敛为 `2MB`，绝不提供任何放宽例外后门，坚守 Netty 堆外直接内存安全红线；
   - 超过 2MB 的报文在 Netty 接收层直接截断并格式化返回 HTTP 413；大文件、视频与大报表上传 100% 依托 `ateng-boot-storage` S3 预签名旁路直传。

6. **基于 Reactor ContextView 的响应式无锁链路追踪与流量染色 (Reactive Trace & Traffic Tag)**：
   - 实现高优先级 `GatewayTraceFilter`：提取或生成分布式追踪唯一标识 `X-Trace-Id`，写入出站下游请求头；
   - 流量染色入口（Traffic Tag Ingress）：按“HTTP 标头 `X-Traffic-Tag` 优先，URL 参数 `traffic_tag` 兜底”提取灰度标识，规范重注入下游请求头；
   - 绑定 Reactor `ContextView` 与 `ServerWebExchange` 属性，通过响应式钩子提供日志追踪支持，严禁常驻底层静态 ThreadLocal 以杜绝 EventLoop 线程污染；出站 `X-Trace-Id` 响应头禁止在转发前预写，统一在 `beforeCommit` 阶段以网关权威值无条件 `set` 归一为单值，防止 Spring Cloud Gateway `NettyRoutingFilter` 以 `addAll` 合并下游 `TraceFilter` 响应头时产生多值重复叠加。

7. **SpringDoc 动态微服务契约聚合与四模生产守卫 (Multi-Mode OpenAPI Guard)**：
   - 集成 `springdoc-openapi-starter-webflux-ui`，统一文档入口为 `/docs`（兼容 `/swagger-ui.html`），自动通过 Nacos 注册表发现各微服务 `/v3/api-docs` 并生成一站式聚合下拉菜单；
   - 安全链物理解耦：在 Sa-Token 白名单中放行 `/docs/**` 与 API 文档资源，由边缘 `WebFilter` 层的 `OpenApiGuardFilter` 实施安全管控；
   - **安全默认态（Secure-by-Default）**：`ateng.cloud.gateway.openapi.guard-mode` 默认为 **`DISABLED`**（生产零暴露一键 404 切断，含精确 `/docs` 与 `/docs/**` 防误伤 `/docs-service`），可按需显式切换为 `BASIC`（UTF-8 解码 + `MessageDigest.isEqual` 常量时间认证挑战，且启动期强校验非空用户名密码）、`SA_TOKEN`（登录态与角色/权限守卫）或 `PUBLIC`（仅开发期免密直访）。

8. **单点收口 CORS 与响应头出站自动去重 (CORS Header Deduplication)**：
   - 跨域策略集中收敛于网关单点治理，由 `GatewaySecurityHeadersFilter` 在 `beforeCommit` 阶段对重复的 `Access-Control-Allow-Origin`（含逗号拼接多值）与 `Access-Control-Allow-Credentials` 执行权威去重（保留首项），并阻断非法 `ACAO: *` 与 `ACAC: true` 并存，彻底杜绝下游重复写入导致的浏览器端跨域报错。

9. **真实客户端 IP 安全解析与反向代理防欺诈 (Trusted Proxy Hop & Real IP)**：
   - 实现 `ClientIpResolver`，支持基于配置的可信反向代理跳数（`ateng.cloud.gateway.security.trusted-proxy-count: 1`）从右往左安全倒推解析真实客户端 IP；
   - 杜绝直接轻信伪造的 `X-Forwarded-For` 导致的 IP 欺诈，并将解析出的权威 IP 注入 `ServerWebExchange.getAttributes()` 供限流与审计消费。

10. **分布式多维令牌桶限流与标准 429 契约转译 (Multi-Dimensional Rate Limiting)**：
    - 内置基于 Redis 的四大标准 KeyResolver（`IpKeyResolver` 防爬虫、`UserKeyResolver` 防单用户打爆、`ApiKeyResolver` 护热点接口、`HeaderKeyResolver` 按可配置 HTTP 请求头如 `X-App-Key` 或 `Header + ":" + Path` 限流并支持缺省头安全回退 IP）；
    - 拦截限流触发的 HTTP 429，统一输出规范 JSON：HTTP 429 + `Result.fail(429, "当前访问过于频繁，请稍后重试")`，杜绝返回裸纯文本。

11. **路由级弹性超时防级联死锁与流式协议无感穿透 (Timeouts & Streaming Passthrough)**：
    - 设定生产超时双阶基线（默认 `connect-timeout: 3s`, `response-timeout: 10s`），支持在路由元数据中按服务独立放宽；
    - 对 SSE（`text/event-stream`）与分块传输严格执行流式零缓冲转发（Streaming Passthrough），配合 `GatewaySecurityHeadersFilter` 为 `text/event-stream` 自动补全 `X-Accel-Buffering: no` 与 `Cache-Control: no-cache, no-transform` 反向代理防缓冲头（不覆盖下游显式设置），原生支持 `ws://` 与 `wss://` 长连接握手与双向心跳透传。

12. **动态 IP 黑白名单多级防御 SPI (IP Guard SPI)**：
    - 提供 `GatewayIpFilter`，支持配置 IP/CIDR 黑名单（直接 403 熔断）与白名单；
    - 提供 `IpFilterProvider` SPI，支持开发者扩展基于 Redis/Nacos 的动态黑名单下发，命中黑名单时在网关层立即阻断，节省下游微服务算力。

13. **响应式无阻塞访问日志审计与慢请求度量 (Reactive Access Audit)**：
    - 提供可配置的 `GatewayAccessLogFilter`，过滤健康检查端点；
    - 依托 Reactor `doFinally` 异步度量耗时，结构化单行输出 `[ACCESS]` 核心指标（方法、URI、状态码、耗时、真实 IP、userId、traceId），内置超过 3000ms 慢请求 WARN 告警。

14. **多租户安全入站解析与防跨越不变量 (Multi-Tenancy Ingress Resolution & Super-Admin Controlled Switch)**：
    - 鉴权优先：已登录请求（标记 `ATTR_AUTHENTICATED` 或 `ATTR_USER_ID`）默认强制使用 Token/Session 内部绑定的真实 `tenantId` 覆盖任何入站头；即便已登录会话自身未绑定 `tenantId`，也绝不采信入站 `X-Tenant-Id`，彻底杜绝越权串租户；
    - 平台超管受控切换：当显式开启 `ateng.cloud.gateway.tenant.allow-super-admin-switch=true`（默认 `false`）时，`GatewayHeaderSanitizeFilter` 在物理剥离 `X-Tenant-Id` 前将其暂存至 Exchange 属性；经 `SaTokenGatewayFilter` 确认超管角色/权限与 `platform-tenant-ids`（为空时不限制）后，由 `GatewayTenantFilter` 执行格式正则防卫与可选响应式 `GatewayTenantSwitchValidator` SPI 校验通过后放行目标租户，同时保持普通登录用户与匿名流量绝对隔离；
    - 开放/白名单匿名流量受控解析：默认关闭 `ateng.cloud.gateway.tenant.allow-header=false` 且 `allow-header-paths=[]`；二者取并集（OR），`GatewayHeaderSanitizeFilter` 与 `GatewayTenantFilter` 共享基于 `rawPath`（空串兜底 `/`）与默认区分大小写 `AntPathMatcher` 的路径判定（`allow-header-paths` 联动放行须满足 `tenant.enabled=true`，防止关闭租户过滤器后未校验标头裸透下游）；未命中放行规则时继续物理剥离 `X-Tenant-Id`；命中放行且为未登录流量时，空白值剥离移除（不报 `400`），多值不同冲突或格式非法（含 `..`、结尾 `.`、非法/控制字符或超 64 位）均 Fail-Fast 返回 `400 BusinessException`（告警日志转义控制字符防注入），同值重复与合法值归一化为单值后同步回写 `ATTR_TENANT_ID` 与出站请求头。

15. **URI 规范化与目录穿越攻击快速熔断 (Path Traversal & Normalization Defense)**：
    - 实现 `GatewayPathValidationFilter`：自动规范化多重斜杠（`///` $\to$ `/`）；
    - 凡解码后包含 `..`、`%2e%2e` 或包含空字节（`\0`）的非法越权请求，直接以 HTTP 400 Bad Request 熔断阻断，记录攻击警告日志，严禁向内部微服务转发。

16. **网关层写请求绝对禁止重试与建连失败弹性重试 (Gateway Downstream Retry Storm Defense)**：
    - 遵循“写请求绝对禁止重试不变量”：对 POST、PUT、PATCH、DELETE 等非幂等写请求，无论发生读取超时还是任何异常，坚决零重试（Retry = 0）；
    - 仅对纯读请求（GET、HEAD）且发生 `ConnectException` / `ConnectTimeoutException`（TCP 握手尚未建立）时，允许在不同服务实例间受控重试 1 次；严禁配置 `SERVER_ERROR` 状态码触发重试，防止下游已接收处理中的慢查询或业务异常引发重试风暴与级联雪崩。

17. **现代 OWASP 安全响应头强化与指纹擦除 (Security Headers Hardening)**：
    - 出站管道最前沿默认装配 `GatewaySecurityHeadersFilter`（`WebFilter`，支持一键开闭与定制，配置收敛于顶层 `ateng.cloud.gateway.security-headers.*`）；
    - 自动注入 `X-Content-Type-Options: nosniff`、`X-Frame-Options: SAMEORIGIN`、`X-XSS-Protection: 0`（现代 OWASP 基线，消除旧浏览器 XSS Auditor 侧信道风险）、按 RFC 6797 §7.2 仅在 HTTPS 安全连接（含可信反代 `X-Forwarded-Proto: https`）下发的 `Strict-Transport-Security`、`Referrer-Policy` 及可选 `CSP`/`Permissions-Policy`/`COOP`/`CORP`/`COEP`，默认擦除 `Server` 与 `X-Powered-By` 技术栈指纹头，并对 `text/event-stream` 响应按 `sse-anti-buffering-enabled=true` 自动补全 `X-Accel-Buffering: no` 与 `Cache-Control: no-cache, no-transform`。

18. **开放接口防篡改签名与有界 Nonce 防重放防线 SPI (API Sign & Bounded Nonce Replay Defense SPI)**：
    - 提供可选的 `GatewaySignGuardFilter`，针对开放路由实施时间戳（Timestamp）时钟偏差校验、Nonce 唯一性防重放及 HMAC-SHA256 签名防篡改校验；
    - 默认内存实现 `InMemoryGatewayNonceValidator` 内置有界容量护栏（`ateng.cloud.gateway.sign.nonce-max-capacity=100000`），当清理过期条目后仍达硬上限时执行 **Fail-Closed** 拒绝新 Nonce，彻底杜绝恶意高频随机 Nonce 攻击引发堆内存 OOM；
    - 提供 `SignSecretProvider` SPI 支持按 `appId` 动态获取签名私钥。

19. **网关复合负载均衡责任链与金丝雀灰度无损降级 (Gateway Composite LoadBalancing Chain)**：
    - 定制扩展反应式负载均衡提供器 `GrayServiceInstanceListSupplier`：提取请求中的 `X-Traffic-Tag`，精准过滤匹配 Nacos 实例元数据（`metadata.tag`）；
    - 弹性兜底策略：当灰度节点全部下线时，若 `fallback-to-default=true`（默认），平滑降级调度至基线默认实例，杜绝全网 503 故障；未染色普通流量优先锁定基线实例；
    - **责任链嵌套与拓扑时序不变量（Protocol Guard -> Gray First）**：遵循“协议剥离先于业务隔离、业务隔离级别高于物理机房亲和”铁律，装配链严格按 `DiscoveryClient` $\to$ `Caching(3s)` $\to$ `NonHttpDubboServiceInstanceListSupplier`（条件存在 `ateng-cloud-nacos` 时激活） $\to$ `GrayServiceInstanceListSupplier`（版本池隔离） $\to$ `ZonePreferenceServiceInstanceListSupplier`（可用区就近） $\to$ `NacosWarmupLoadBalancer` 嵌套；
   - **前置纯 Dubbo 协议剥离与可选依赖隔离**：通过 `context.getClassLoader()` 动态探测与内部静态 `Helper` 隔离 `ateng-cloud-nacos` 可选依赖，在 `GrayServiceInstanceListSupplier` 之前前置剔除同名 Nacos 服务下的非 HTTP Dubbo 应用级实例，彻底防止全灰度 HTTP 实例与未染色 Dubbo 实例共存时误将 Dubbo 选作基线节点；缺失 `ateng-cloud-nacos` 时零异常直通降级；
    - **无损下线缓存时效收敛**：默认将网关 `spring.cloud.loadbalancer.cache.ttl` 压缩至 `3s`，确保实例注销后秒级感知，杜绝 35 秒本地缓存滞后导致调用已下线节点；
    - **流量染色决议扩展点 (TrafficTagResolver SPI)**：标配 `@ConditionalOnMissingBean` 暴露 `TrafficTagResolver`，支持基于登录态、租户 ID 或动态业务规则定制入站打标；
    - **Nacos 智能加权与预热调度无缝协同**：底层实例选择器无缝接入 `NacosWarmupLoadBalancer`，全面支持 Nacos 控制台静态权重（`nacos.weight`）、运维 `0` 权重摘流隔离、基于 Nginx SWRR 算法的 JVM 冷启动平滑预热升权调度，以及通过 `InstanceWeightCalculator` 实现的自适应资源降权。

20. **100% 离线自洽 1:1 场景工程与内部转发机制 (Hermetic Sample Sandbox & In-Memory Forwarding)**：
    - 在 `ateng-cloud-samples/sample-cloud-gateway` 配套专属响应式沙箱，统一基于 Spring Cloud Gateway 原生 `forward:/` 协议断言将微服务路由分发至本地 WebFlux 响应式控制器，替代启动额外外部进程或物理端口，在脱网（`nacos.enabled=false`）环境下毫秒级跑通全过滤器链与断言回归。

21. **Sentinel 响应式流控降级异常自适应转译协同 (Sentinel Reactive Adapter)**：
    - 坚持网关底座零臃肿（Zero-Bloat Invariant），不强制引入 Sentinel 依赖，采用 `ClassUtils.isPresent` 平滑自适应探测；
    - 在 `GatewayGlobalExceptionHandler` 中对齐转译：`FlowException`、`ParamFlowException` 与 `SystemBlockException` 转译为 HTTP 429（`Retry-After: 1`，Result 429）；`DegradeException` 转译为 HTTP 503（Result 503）；`AuthorityException` 转译为 HTTP 403（Result 403），实现物理状态码与 Result 语义 100% 对齐。

22. **受限载荷防爆的 Request Body SHA-256 摘要加签防线 (Body Digest Sign Guard)**：
    - 在 2MB Netty 载荷硬限制内，提供受控的 Request Body 签名验签防线（`ateng.cloud.gateway.sign.body-enabled=false`，按需开启）；
    - 针对 POST/PUT/PATCH 请求，依托响应式缓存获取请求体字节并计算 SHA-256 十六进制摘要（`bodyHash`），以 `&bodyHash={bodyHash}` 混入规范签名串，无 Body 或 GET 请求安全忽略以向后完全兼容；
    - 杜绝大报文字符串在内存中多次分配，兼顾极高抗篡改性与 Netty 事件循环内存安全。

23. **网关六维全景运维诊断端点与健康检查指示器 (Gateway Panorama Diagnostics & HealthIndicator)**：
    - 通过 `AtengGatewayActuatorAutoConfiguration`（显式 `@AutoConfiguration(beforeName = "WebEndpointAutoConfiguration")`）暴露非阻塞响应式 Actuator 端点 `@Endpoint(id = "atengGateway")`（默认 `/actuator/atengGateway`；仅显式开启 `endpoint.hyphenated-path=true` 时经原生 `PathMapper` 映射 `/actuator/ateng-gateway`）及响应式健康指示器 `GatewayHealthIndicator`（`/actuator/health` 暴露 `atengGateway` 组件，动态路由降级保活默认上报 `UP + degraded=true`，支持 `health.down-on-route-degraded=true` 切换强报警 `DOWN`）；
    - 全景端点输出六大核心维度的只读聚合报告（`dynamicRoute`、`grayLoadBalancer`、`edgeSecurity`、`signGuard`、`cryptoGuard`、`observability`），整合 `GatewayMetricsManager` 低基数 Micrometer 指标与无锁治理计数；
    - 恪守生产零泄密红线，IP 黑白名单、AppKey 与加密密钥版本仅暴露规则/版本数量与运行态健康状态，错误信息经 CRLF 清洗与 256 字符截断，绝不暴露内部明细拓扑或任何密钥内容。

24. **响应式访问审计安全脱敏与超长防撑爆保护 (Sanitized Query Audit)**：
    - `GatewayAccessLogFilter` 提供可选的 Query 参数审计（`ateng.cloud.gateway.access-log.include-query=false`）；
    - 内置高频敏感词匹配（`password`、`token`、`secret`、`mobile` 等）并支持 `mask-keys` 自定义扩展，将敏感 Value 统一打码为 `"***"`；
    - 设置 256 字符硬截断保护（超长追加 `...(truncated)`），杜绝恶意入参撑爆日志磁盘。

25. **下游连接过早中断与信道关闭的 HTTP 502 精确转译 (Premature Close Adaptation)**：
    - `GatewayGlobalExceptionHandler` 精准捕获 `PrematureCloseException` 与 `ClosedChannelException`；
    - 转译为统一的 HTTP 502 Bad Gateway（Result 502），明确区分网关自身内部故障（500）与下游微服务滚动重启瞬断（502），赋能前端 Axios 与上游 ALB 弹性重试。

26. **验签中断与 429 响应改写场景下 Netty 堆外直接内存确定性安全释放 (Deterministic Buffer Release)**：
    - 在 Body 验签过滤器提前熔断返回 401 时，通过 `ServerWebExchangeUtils.clearCachedRequestBody` 确保 DataBuffer 引用计数确定性释放；
    - 在 `GatewayRateLimitResponseFilter` 拦截 HTTP 429 并覆写标准 `Result` JSON 响应体前，先对上游传入的 `Publisher<? extends DataBuffer>` 执行 `DataBufferUtils::release` 排空释放，彻底根除高并发恶意攻击下的 Netty DirectMemory 堆外泄漏隐患。

27. **双轨动态路由碰撞冲突仲裁优先级 (Dual-Track Route Precedence)**：
    - 确立“独立动态配置（Nacos `gateway-routes.json`）权威覆盖主配置基线”的规则；
    - 当同名 `routeId` 发生碰撞时，独立动态路由优先接管流量，删除时平滑回退至主配置快照兜底（Last-Known Good Snapshot）。

28. **非阻塞遥测旁路绝缘原则 (Non-Blocking Telemetry Isolation)**：
    - 访问日志脱敏在面对非法转义或畸形 Query 字符时，采用前置防御兜底（`query="[malformed-query]"`），坚决不抛出异常阻断业务调用链；
    - 全景诊断端点只读暴露内存无锁快照，微秒级响应，零外部网络 IO 阻塞。

29. **开放接口统一规范签协议、多算法、分级拒止与动态上下文透传 (Standardized Multi-Algorithm Sign, 401/403 Hardening & Context Propagation)**：
    - `GatewaySignGuardFilter`（`ORDER_SIGN_GUARD = -101`）引入 `canonical-mode` 双模规范切换：默认 `LEGACY` 保持既有接入 100% 向后兼容，生产推荐使用 `STANDARD` 对齐 `ateng-boot-web` 的 6 行请求规范串（Method + URI + Timestamp + Nonce + 排序 Query + Body SHA-256）与 3 行出站响应规范串，并在 `STANDARD` 模式下默认对非二进制/流式写请求自动计算请求体摘要；
    - 支持 `allow-default-app-id-fallback`（默认 `true` 兼容旧版，严格模式可置 `false` 禁止缺头回退静态配置）、自定义签名四头名称、基于 `GatewaySignApp` 的应用级 `enabled`/`ip-whitelist`/`allowed-paths`/`tenant-id` 管控（规范区分返回 JSON `401` 缺凭证/验签失败与 JSON `403` 应用禁用/未授权/IP 不在白名单），以及可选 `GatewaySignContextPropagator` 钩子配合 `GatewayHeaderSanitizeFilter` 先洗后注向后续链路透传受信应用标识与租户标头；
    - 通过 `GatewayApiSigner` SPI 支持 `HMAC_SHA256`、`RSA`（`SHA256withRSA`）与国密 `SM2`（复用 `ateng-boot-core` 原语，零 BouncyCastle 新增依赖），支持可选 `sign-response` / `sign-error-response` 出站加签（与 `GatewayCryptoFilter` 对称跳过 `HEAD`、`1xx`、`204 NO_CONTENT`、`304 NOT_MODIFIED` 与流式/二进制响应）与多应用密钥映射（`apps.<appId>.*`）；
    - 提供纯响应式 Nonce 防重放 SPI（`ReactiveGatewayNonceValidator`）与四级 Bean 装配优先级（自定义响应式实现 > 旧版同步 `GatewayNonceValidator` 经 `boundedElastic` 适配器 > `ReactiveStringRedisTemplate` 分布式原子 `SET NX EX` > 有界内存滑动窗口），默认开启 `nonce-fail-open=false` 严格 `Fail-Closed` 返回 HTTP 503，彻底消除多实例网关集群防重放盲区与 Netty EventLoop 阻塞风险；
    - 全景诊断报告 `SignGuardReport` 新增展示规范模式、算法套件、出站加签状态与实际生效 Nonce 防重放模式。

30. **边缘响应式 API 混合加解密、SPA 会话密钥握手与物理 Encrypt-then-Sign 协同 (Edge Hybrid Crypto & Encrypt-then-Sign Synergy)**：
    - 在鉴权之后、多租户与灰度之前固定装配 `GatewayCryptoFilter`（`ORDER_CRYPTO = -95`，默认 `enabled=false` 零侵入），严格形成外层 `GatewaySignGuardFilter (-101)` $\to$ `SaTokenGatewayFilter (-100)` $\to$ `GatewayCryptoFilter (-95)` 的物理 **Encrypt-then-Sign** 序列：入站先校验外层密文签名再执行内层解密，出站先封装内层加密信封再回签外层摘要，从架构层彻底封堵未认证密文解密与篡改攻击，且独立于 `ServerWebExchangeUtils.CACHED_REQUEST_BODY_ATTR` 防御堆外缓冲互踩；
    - 基于纯 JDK 17 底座原语提供 `RSA_AES_GCM`（RSA-OAEP-SHA256 + AES-256-GCM）与国密 `SM2_SM4_GCM`（SM2 + SM4-128-GCM）双混合加密引擎、统一 `{"cipherText":"..."}` 信封载荷、`bind-aad` 防跨应用/版本标头替换绑定、`keys.<keyId>` 无缝多版本轮转与禁用版本 `400` Fail-Closed 阻断，以及流式（SSE）/非脚本栅格图像（`png`/`jpeg`/`gif`/`webp`/`bmp`）/办公文档（含 `application/msword`）等二进制流量直通放行（严格拒绝 `image/*` 与 `image/svg+xml`）；
    - 同时支持 `CLIENT_PUBLIC_KEY` 与 `REQUEST_SESSION_KEY` 双响应密钥协商模式：`REQUEST_SESSION_KEY` 支持浏览器 SPA 仅携带请求头 `X-Encrypt-Key` 发起无体 `GET` 握手并复用单次解封会话密钥与全新随机 12B IV 加密响应（响应头物理剔除 `X-Encrypt-Key`），且临时会话密钥字节数组在请求链结束 `doFinally` 中执行确定性清零；
    - `GatewaySecurityHeadersFilter` 在跨域响应激活时自动将已写出的签名与加解密响应头增量合并至 `Access-Control-Expose-Headers`；全景诊断报告扩展无密钥泄密的 `CryptoGuardReport`。

31. **WebSocket 网关链路加固、握手短票据换票与大帧载荷治理 (WebSocket Gateway Hardening & Short-Ticket Zero-Trust)**：
    - **Query 敏感词扩充与安全配置自动联动脱敏**：`GatewayQuerySanitizer.DEFAULT_MASK_KEYS` 扩充 `satoken`、`ticket`、`ws_ticket`、`wsticket` 至 16 类内置敏感键；`GatewayAccessLogFilter` 自动聚合 Sa-Token 全局 `tokenName`、基于 `security.login-type-mappings` / `default-login-type` 与已注册 `StpLogic` 衍生的多账号 `<tokenName>-<loginType>`、配置的 WS 短票据 Query 参数名及 `access-log.mask-keys` 实施统一 `***` 脱敏；
    - **WS 握手一次性短票据原子核销与防双吃防越权（Opt-in）**：新增 `ateng.cloud.gateway.security.ws-ticket.*`（默认 `enabled=false`、`param-names=["ticket","ws_ticket","wsTicket"]`、`strip-query-param=true`、`redis-key-prefix` 为空时默认 `<saTokenName>:temp-token:`）与响应式 `ReactiveGatewayWsTicketResolver` SPI（装配优先级：自定义 Bean > `ReactiveStringRedisTemplate` 非阻塞 Lua `GET + DEL` > `StringRedisTemplate` `boundedElastic` 调度 Lua > 无 Redis 时受 64 分段 `ReentrantLock` 保护的 `SaTokenDao` 兜底）；默认互通 `ateng-boot-satoken` `TempTokenHelper` 并可通过 `redis-key-prefix` 适配 `ateng:realtime:ticket:` 等自定义存储，兼容解包 Sa-Token 序列化包装、裸 JSON 与纯字符串/复合主键；命中 `anonymous-only-paths` 时仍坚持纯匿名跳过短票据与主会话提取（仅按需剥离 `Sec-WebSocket-Protocol` Bearer 凭据）；其余路径当 `Upgrade: websocket` 请求携带票据参数时严格遵循“票据优先 + 失效/重放/跨 `loginType` 混用 Fail-Closed 401 + Redis 运行异常 Fail-Closed 503”，核销成功后默认剥离转发 URI 中的票据参数防下游（如 `ateng-boot-realtime`）二次消费冲突，注入 `X-User-Id`、工作 `X-Tenant-Id` 与 `Same-Token` 三件套并在 `GatewayTenantFilter` 锁定票据工作租户禁止握手标头二次切租户；未携带票据时回落原有 Sa-Token 与白名单流程；
    - **`Sec-WebSocket-Protocol` Bearer 凭据受控剥离（Opt-in）**：新增独立开关 `ateng.cloud.gateway.security.strip-subprotocol-bearer`（默认 `false`），开启后在 `SaTokenGatewayFilter` 精准剔除 `Bearer <token>`、`Bearer.<token>` 及 `"bearer"` 标记后紧邻的 Token 凭据项，保留 `"bearer"` 与合法业务子协议以维持浏览器 RFC 6455 子协议协商兼容性，无剩余项时整头移除；
    - **`GatewayCryptoFilter` 严格 WS 握手绕行**：在 `GatewayCryptoFilter` 入口校验及 `isExplicitStreamingAccept` 中同时限定 `HttpMethod.GET` 且 `Upgrade: websocket`（忽略大小写）直接 `chain.filter(exchange)` 原样透传握手升级，消除全局加密或 `REQUEST_SESSION_KEY` + `required=true` 下的 `400` 误拦截与响应装饰冲突，同时防止非 `GET` 请求伪造 `Upgrade` 标头绕过报文加解密；
    - **WebSocket 大帧载荷与心跳属性治理及全景诊断**：在 `AtengGatewayProperties` 新增 `websocket` 配置组（`AtengGatewayWebSocketProperties`，强类型 `DataSize max-frame-payload-length` 默认 `512KB` 且校验正数及 `<= Integer.MAX_VALUE` 字节，`boolean proxy-ping` 默认 `true`），经 `AtengGatewayEnvironmentPostProcessor` 按最低优先级与 `AtengGatewayAutoConfiguration` 兜底对齐 `spring.cloud.gateway.httpclient.websocket.*`；`GatewayPanoramaReport.EdgeSecurityReport` 增量暴露 `wsTicketEnabled`、`stripSubprotocolBearer` 与 `wsMaxFramePayloadBytes`（保留原有构造器向后兼容）。

32. **响应式动态路径级 CORS 来源校验 SPI 与开放协议边界诊断 (Dynamic Path-Scoped CORS & Protocol Boundary Diagnostics)**：
    - **纯响应式策略解析 SPI 与零退化向后兼容**：定义无阻塞 SPI 接口 `ReactiveCorsOriginProvider`（`Mono<GatewayCorsPolicy> resolve(ServerWebExchange)`），支持容器中多个自定义 Provider Bean 按 `@Order` 顺序优先求值、首个非空策略生效，全部返回 `Mono.empty()` 时平滑退让给现网 `spring.cloud.gateway.globalcors`；既未注册自定义 Bean 又未配置声明式规则时不激活，100% 保持既有网关行为不变；
    - **三态不可变策略模型与合规双护栏**：`GatewayCorsPolicy` 提供 `allowOrigin`、`allowOrigins`、`publicReadOnly` 与 `deny` 语义化静态工厂，明确区分“不接管（`Mono.empty()` 退让）”与“已接管但拒绝（`deny()` 或空白名单立即 Fail-Closed 返回 `HTTP 403`，绝不回落 `globalcors`）”；在模型构造与过滤器执行层双层硬禁止 `allowAnyOrigin / "*"` 与 `allowCredentials=true` 并存，且声明 `allowCredentials=false` 时在 `beforeCommit` 主动剥离下游可能私自追加的 `Access-Control-Allow-Credentials`（确保 `/.well-known/*` 公开只读响应绝对不含凭证头）；
    - **高优先级 `WebFilter` 层位、RFC 6454 规范化、Opt-in 自定义协议白名单与预检/响应协同**：动态 CORS 承载于高优先级 `WebFilter`（紧随 `GatewaySecurityHeadersFilter` 之后、`RoutePredicateHandlerMapping` 与全部 `GlobalFilter` 之前），既使合法 `OPTIONS` 预检短路返回 `HTTP 200 OK`（`Content-Length: 0`）零侵入鉴权/验签/加解密链路，又通过前置写入权威 CORS 头避免与 `globalcors` 冲突并在 `beforeCommit` 锁定最终标头（同时保持与 `GatewaySecurityHeadersFilter` 增量追加 `Access-Control-Expose-Headers` 无缝协同）；依托 `CorsUtils.isCorsRequest` 豁免同源及无 `Origin` 非浏览器请求（反代 `X-Forwarded-Proto` 同源判定强制锁死仅支持 `http`/`https`，杜绝反代头伪造自定义协议绕过跨域校验）；默认拒收 `Origin: null`、非 `http`/`https` 协议源与含 CRLF/空白的非法源，支持通过顶层 `ateng.cloud.gateway.cors.allowed-custom-schemes`（默认空集合，网关级全局安全上限，与 `ateng-boot-web` 保持零绕过双重 Fail-Closed 对称）与 `GatewayCorsPolicy` 显式 Opt-in 放行 `tauri`、`capacitor`、`app` 等合法层级自定义 Origin 协议（严格校验 RFC 3986 语法 `^[a-z][a-z0-9+.-]*$` 与有效主机名，拒收退化单点主机，且自定义协议不折叠 `:80`/`:443` 端口），同时内置不可绕过的 23 项永久危险协议黑名单（`javascript`、`data`、`file`、`blob`、`vbscript`、`about`、`mailto`、`filesystem`、`view-source`、`jar`、`ftp`、`ftps`、`ws`、`wss`、`tel`、`sms`、`urn`、`jndi`、`ldap`、`ldaps`、`rmi`、`gopher`、`dict`），在启动期通过 `AtengGatewayPropertiesValidator` 执行 Fail-Fast 强校验（并联动校验 `rules[i].allowed-origins`）而在运行期/热更态静默过滤兜底；按 RFC 6454 规范化精确比对，对 `Vary` 执行大小写不敏感增量去重合并（含预检请求头）；`allowedHeaders` 含 `"*"` 且带凭证时按 Fetch 规范清洗回显入站 `Access-Control-Request-Headers`，普通非预检 `OPTIONS` 原样放行；
    - **轻量配置属性与有界 Fail-Closed 503**：新增 `ateng.cloud.gateway.cors.*`（`AtengGatewayCorsProperties`），包含 `enabled`、`fail-closed-on-error`（默认 `true`，SPI 异常或超时及热更规则编译异常均返回标准 JSON `HTTP 503` 与签名 Nonce/WS 票据容错口径对齐；`false` 时记录 WARN 并退让后续链路，绝不降级放通 `*`）、`resolve-timeout`（默认 `3s`）、`default-max-age`（`1h`）、`allowed-custom-schemes`（默认空集合，仅顶层收口，纳入 Nacos 规则热更指纹）以及作为低优先级兜底装配（`Ordered.LOWEST_PRECEDENCE`）的声明式规则列表 `rules`（支持 `public-read-only: true` 一行适配 `/.well-known/**`，多规则碰撞按 `AntPathMatcher.getPatternComparator` 最具体模式优先仲裁）；
    - **零泄密开放协议全景诊断增强**：`GatewayPanoramaReport.EdgeSecurityReport` 保留原有构造器兼容并增量暴露 `excludePathsCount`、`anonymousOnlyPathsCount`、`overlappingExcludeAndAnonymousCount`、`dynamicCorsEnabled`、`dynamicCorsProviderCount` 与非敏感结构化 `protocolBoundaryWarnings`（覆盖 `exclude-paths`/`anonymous-only-paths` 重叠、全局 `crypto`/`sign` 缺少排除配置及空 CORS 规则提醒，严格遵守零路径明文泄密红线），并配套端到端验证开放协议路径下 `application/x-www-form-urlencoded` 参数、`Authorization: Basic` 与下游 RFC 6749 错误体零污染透传。

33. **全维度生产安全加固、两阶段管道重构与跨栈契约字节级对齐（2026-12 深度演进）**：
    - **两阶段单调无碰撞管道（9 `WebFilter` + 6 `GlobalFilter`）**：将 `Trace(+1)`、`AccessLog(+2)`、`PathValidation(+3)`、`ClientIp(+4)`、`IpFilter(+5)`、`HeaderSanitize(+6)` 统一升阶为路由前 `WebFilter`，严格位于 `DynamicCors(+7)`、`OpenApiGuard(+8)` 与路由匹配之前，彻底消除跨阶段顺序倒置与 `AccessLog` 对 400/401/403/404/429/cancel/WS 握手的审计盲区；
    - **零外部依赖启动期强校验与连接池/优雅停机基线**：通过 `AtengGatewayPropertiesValidator` 校验全量 15 组网关属性；在 `AtengGatewayEnvironmentPostProcessor`（双注册于 `META-INF/spring.factories` 与 `AutoConfiguration` 配套机制）注入 Reactor Netty 连接池空闲/存活驱逐参数（`max-idle-time: 20s`、`max-life-time: 60s`、`eviction-interval: 10s`、`acquire-timeout: 5s`）与优雅停机基线（`server.shutdown=graceful`、`timeout-per-shutdown-phase=30s`）；
    - **边缘入口与鉴权纵深加固**：统一使用 `GatewayPathNormalizer` 抵御单/双层百分号编码、矩阵参数、单点段与反斜杠绕过；`ClientIpResolver` 支持 `trusted-proxy-cidrs` 物理代理身份鉴权与 `sanitize-forwarded-for=true` 清洗伪造 XFF；`GatewayIpFilter` 支持非阻塞 `ReactiveIpFilterProvider` SPI（有界超时 + Fail-Closed 503）；`SaTokenGatewayFilter` 将 WS 升级判定收紧为严格 RFC 6455 四要素、增加 `Same-Token` 短时本地缓存并卸载阻塞 Sa-Token/Redis 路径至 `boundedElastic`；`GatewayTenantFilter` 超管切换在 `platform-tenant-ids` 为空时默认 Fail-Closed 并为 `GatewayTenantSwitchValidator` 绑定有界超时；`GatewaySaTokenRedisDao` 采用 `SET XX KEEPTTL` + 毫秒级 `PTTL/PSETEX` 与 Cluster 分片安全 `SCAN`；
    - **API 签名与边缘混合加解密跨栈字节级对齐**：签名链路改用有界 `DataBufferUtils.join` 消除 Chunked OOM，确立“先验签后消费 Nonce”、分离过去/未来时间窗口防 `Long.MIN_VALUE` 溢出、`STANDARD_V2`（8 行含 `appId` + RFC 3986 Query）与 `DELETE` 带体摘要、主备双密钥轮转与 `expireAt` 过期拒止、单调时钟最小堆 $O(1)$ 抗洪泛 Nonce 及异步 CPU 卸载与 `ConcurrentLruCache` 密钥缓存；加解密链路支持 `GatewayCryptoAadMode`（`NONE`/`STANDARD`/`STRICT` `v2:<len>:<val>;` 定长前缀）、`REQUEST_SESSION_KEY` 下 HKDF 方向子密钥派生与响应随机 IV 防撞、默认 `allow-client-algorithm-override=false`、400 解密预言机文案折叠、响应侧真实 `Content-Type` Fail-Closed 根治伪造 `Accept: text/event-stream` 泄露 JSON 明文、入站协商 `Accept-Encoding: identity` 防止下游 Gzip 破坏加解密/回签、剥离上游 `ETag`、`apps.<appId>` 按应用隔离密钥与 Encrypt-then-Sign 4/3 Base64 膨胀缓冲适配；
    - **动态路由、复合 LB、限流、重试与异常闭环**：`NacosRouteDefinitionRepository` 增设 `allow-empty-routes=false`、`max-content-size`、`max-route-count`、`FAIL_ON_TRAILING_TOKENS`、先注册监听器再拉初值、`NacosConnectionEvent` 断线重连自愈与 `save`/`delete` 持久化失败原子回滚；新增 `ShadowAwarePropertiesRouteDefinitionLocator` 确保 Nacos 同 `routeId` 确定性遮蔽主 YAML 同名路由；复合 LB 链升级为 `Discovery → [Caching(尊重 cache.enabled，父容器 BPP 对齐 3s)] → NonHttpDubbo → RoutableHealth(剔除不健康/零权重僵尸节点 + 重试死节点避让) → Gray → ZonePreference → NacosWarmup`，并与 `ateng-cloud-traffic`/`ateng-cloud-nacos` 共存零冲突；`ApiKeyResolver` 实施 RESTful `:id` 归一化与 `{}` 清洗；`AtengRetryGatewayFilterFactory` 尊重 `retries=0` 与 `routeId`/`backoff` 并纳入 `NoRouteToHostException`；`GatewayGlobalExceptionHandler` 将 `NotFoundException`/429/504 置于通用 `ResponseStatusException` 之前以屏蔽内部微服务名泄露、支持 64 层+环检测异常链、覆盖 Sa-Token 扩展异常/Resilience4j/DNS 与原生 `globalcors` 错误响应兜底。

## Consequences

1. **运行时纯洁与高性能**：网关完全基于响应式事件循环驱动，零阻塞线程，内存开销低且吞吐量达到极致。
2. **零信任内网防穿透与防伪造**：入站清洗抹平外部伪造头，下游同源签名拦截旁路直连，构筑坚不可摧的纵深安全防线。
3. **运维与治理弹性闭环**：动态路由免重启热更、Netty 载荷零放宽硬防爆、多微服务 OpenAPI 统一聚合与多模生产守卫，提供开箱即用的工业级网关体验。
