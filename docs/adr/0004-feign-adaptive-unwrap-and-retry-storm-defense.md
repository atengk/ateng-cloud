# Feign 声明式 HTTP 通信、自适应解包与防雪崩重试架构设计

## Context

在分布式微服务高并发生产环境中，基于 Spring Cloud OpenFeign 的服务间通信面临以下典型挑战与架构痛点：

1. **统一契约与业务代码冗余矛盾**：框架推行显式统一返回契约 `Result<T>`，微服务间通信在物理层面上始终返回包装对象。若由业务开发人员在每个 Feign 调用处手动判空与剥壳，会导致代码充斥样板代码；若无脑使用全局切面，又会破坏对第三方非标接口的兼容性。
2. **读超时重试引发全链路雪崩**：对于非幂等写接口（POST/PUT，如下单、扣减库存、账户转账），发生网络读超时（`SocketTimeoutException`）往往意味着对端服务端正处于高负载并在执行数据库写操作。此时客户端若无脑发起重试，不仅会造成下游重复落库，更会瞬间引发数据库锁冲突与全网雪崩。
3. **四维上下文与内网零信任防穿透断链**：微服务跨进程调用时，若未能透明透传 MDC traceId、租户 ID、用户 ID 及 Sa-Token 内部受信凭据（Same-Token），会导致多租户隔离失效、链路追踪断裂及内网未授权穿透攻击。
4. **冷启动首调超时与生产深水区缺陷**：Feign 默认懒加载机制导致滚动发布瞬间首调延迟飙升；对于二进制流、文件导出、复杂 GET POJO 传参以及大报文与解压炸弹载荷防护（Payload Guard）缺乏工业级防御支撑。

## Decision

确立 `ateng-cloud-feign` 核心通信与治理架构契约：

1. **双模自适应契约解包引擎 (Adaptive Unwrap Engine)**：
   - 当调用端 Feign 接口声明返回具体业务对象 `T`、`Optional<T>`、`ResponseEntity<T>` 或 `HttpEntity<T>`（内层非 `Result<T>`）时，定制解码器依据严格信封识别策略（`strict-envelope-match=true`，要求数字 `code` + 至少一个伴随信封字段 + 顶层键全部落入允许集合，支持 `extra-envelope-fields` 扩展）校验物理契约 `Result<T>` 的 `code == 200` 并剥壳返回业务对象（保留 `ResponseEntity`/`HttpEntity` 原始 HTTP 状态码与响应头）；第三方含数字 `code` 的裸 DTO（如 `{"code":110101,"name":"东城区"}`）直接原样反序列化，绝不误杀；
   - 当方法声明返回原生 `Result<T>` 或 `ResponseEntity<Result<T>>` 时，解码器原样透传；声明返回 `void` / `Void` 时启用 `decodeVoid()` 校验 `code == 200`；声明 `@FeignClient(dismiss404 = true)` 遇 HTTP 404 时前置关闭流并按返回类型安全返回 `Optional.empty()` / `null` / 404 `ResponseEntity`；
   - **原生基本类型 null 防卫铁律**：当接口方法声明返回 Java 原生基本数据类型（如 `long`、`int`、`boolean`，非包装类）时，无论 `null` 源于 `Result.data == null`、HTTP 204、404 还是 0 字节空响应体，统一严格 Fail-Fast 抛出受管 `BusinessException(CommonResultCode.INTERNAL_SERVER_ERROR, ...)`，杜绝 JVM 拆箱裸 NPE；
   - **精细化规避与第三方豁免**：提供 `@AdaptiveUnwrap(false)` 注解（方法 > 类）、单 Client 配置 `clients.<name>.adaptive-unwrap` 与全局豁免列表 `exclude-clients` 五级降序优先级控制。

2. **因果异常解码、有界错误截断与 Sentinel/Fallback 协同 (Causal Error Decoding & Sentinel Compatibility)**：
   - 定制 `AtengFeignErrorDecoder` 与 `AtengFeignDecoder`，错误体按 `min(max-error-body-size, max-response-size)` 执行有界截断读取（兼容 GZIP / Deflate 错误体透明解压），既防超大 HTTP 500 堆栈 OOM 又绝不抛 413 掩盖真实下游状态码；
   - 确立“业务状态优先于传输层状态”原则：优先提取远端 `Result` 业务码与 `traceId`（缺失回退响应头 `X-Trace-Id`）转译为携带 `traceId` 的 `BusinessException`；非标准错误由 `FeignErrorSupport` 完整映射 HTTP 状态码（`400`/`401`/`403`/`404`/`405`/`406`/`408`/`409`/`412`/`413`/`415`/`422`/`423`/`429`/`501`/`502`/`503`/`504 -> GATEWAY_TIMEOUT`，3xx 附带重定向禁用提示），并 100% 保留底层 `FeignException` 因果链；
   - **前置响应拦截与代理协同**：新增 `AtengFeignResponseInterceptor` 在进入 `SentinelInvocationHandler` 或任意自定义 `FallbackFactory` 前即完成 `DecodeException(BusinessException)` 剥壳；外层 `SentinelProxyBeanPostProcessor` 兼容 Spring AOP `Advised` 代理包装；非 Sentinel `AtengFeignInvocationHandlerFactory` 显式守护 `Object#equals` 自反性契约；网络层 `RetryableException` 默认保留原生异常供熔断器统计，支持 `translate-network-exceptions=true` 按需因果转译。

3. **传输与调用双层防雪崩重试纪律 (Retry Storm Defense)**：
   - **HC5 传输层显式禁用隐式重试**：通过 `builder.disableAutomaticRetries()`（`httpclient.disable-automatic-retries=true`）彻底关闭 Apache HttpClient 5 默认激活的 `DefaultHttpRequestRetryStrategy`，根除 HTTP 429/503 或连接抖动对非幂等写请求静默二次提交的高危隐患；
   - **应用层 `AtengFeignRetryer` 防雪崩纪律**：非幂等写接口（`POST`/`PUT`/`PATCH`/`DELETE`）及任何读超时（`SocketTimeoutException`）严格零重试；仅对 `GET`/`HEAD` 在建连失败（`ConnectTimeoutException` / `ConnectException` / `NoRouteToHostException`）时受控重试 1 次；退避休眠采用带保底时间窗的 Full Jitter 随机抖动算法，内置非正数退避参数防呆并上报 Micrometer 重试指标；
   - **LoadBalancer 双层重试风险诊断**：启动期检测到 `spring-retry` 与 `RetryableFeignBlockingLoadBalancerClient` 共存且开启 LB 重试时主动输出 `WARN` 提醒，建议关闭 `spring.cloud.loadbalancer.retry.enabled=false`。

4. **全链路双向上下文、零信任边界隔离与纵深安全防卫 (Symmetric Context, Zero-Trust & Inbound Hygiene)**：
   - **出站注入与外部客户端防泄密（Consumer）**：`FeignContextPropagationInterceptor` 以 `Ordered.HIGHEST_PRECEDENCE` 仅清洗受管上下文标头的脏值（绝不误删非受管业务头）；支持 `context.exclude-clients` 与单 Client `propagate-context` / `propagate-same-token` 隔离，彻底阻断向外部第三方 API 泄露内网 `Same-Token` 与内部上下文；对称透传四维上下文、对齐 `ateng-cloud-traffic` 动态配置（`header-name`/`enabled`/`lane-continuity`）的灰度三元组、Seata `TX_XID`、`LocaleContextHolder`/`Accept-Language`、`X-Origin-Service`（联动 Sentinel `AtengRequestOriginParser`）以及白名单 `passthrough-headers`（内置 Hop-by-Hop 传输头硬黑名单）；
   - **入站纵深校验与对称还原（Provider）**：Servlet `FeignContextWebFilter` 持有根 `AtengFeignProperties` 感知热更；开启 `check-same-token=true` 时兼容三标头（`Same-Token` / `SA-SAME-TOKEN` / `SAME_TOKEN`）、路径穿越防卫与 Fail-Closed 401 阻断并计入拒绝指标；严格校验入站 `X-Trace-Id`（64 字符白名单 `[a-zA-Z0-9\-_.:]` 与 W3C `traceparent` 回退，绝不覆写前置 `TraceFilter` 安全链路号）；对非法格式、路径穿越或多值冲突 `X-Tenant-Id` 返回 HTTP 400；对 `X-Ignore-Tenant=true` 施行三态 `allow-inbound-ignore-tenant` Fail-Closed 防卫；使用 `UserContextHolder.capturePrevious()` / `restore(UserSnapshot)` 完整保护外层 RunAs 栈，并对称还原 `Accept-Language` 至 `LocaleContextHolder` 在 `finally` 无损恢复。

5. **HC5 5.3 现代无锁连接池与装配去重 (Connection Pool Warm Transport & Clean Wiring)**：
   - `FeignHttpClient5Configuration` 显式受 `ateng.cloud.feign.httpclient.enabled` 守护（关闭时 100% 让位给原生装配）；采用 HC5 5.3 非弃用 `ConnectionConfig` 与 `SocketConfig`，默认启用 `PoolConcurrencyPolicy.LAX`（消除全局锁竞争）与 `PoolReusePolicy.LIFO`（热连接复用），默认关闭 3xx 重定向（`follow-redirects=false` 且同步至 `FeignClientProperties` 防 `ApacheHttp5Client` 覆写），配置兜底 Keep-Alive（`60s`）与后台定时驱逐空闲/过期连接，并前置 Fail-Fast 校验非法池参数；
   - **消除 `Capability` 双重注册与尊重单 Client 定制**：`atengFeignBuilderCustomizer` 不再重复注册根容器 `Capability` / `Retryer` / `QueryMapEncoder`，交由 `FeignClientFactoryBean` 唯一装配，彻底消除 `MicrometerObservationCapability` 双重包装并完整保留 `@FeignClient(configuration = ...)` 局部定制；所有兜底 `ObjectMapper` 统一调用 `findAndRegisterModules()`。

6. **全场景二进制流、统一编解码与全双工压缩防爆 (Stream, Codec & Duplex Compression)**：
   - 对 `Response`/`byte[]`/`Resource`/`InputStream`/`File`（含 `ResponseEntity`/`HttpEntity` 嵌套）在解码器与日志器双层无条件流式豁免；整合 `feign-form` 原生支持 Multipart 上传；
   - 装配 `AtengFeignQueryMapEncoder`（存在 Spring Data `Pageable` 时自动委托 `PageableSpringQueryMapEncoder` 保留分页能力）与 `AtengFeignFormatterRegistrar`，统一格式化 `LocalDateTime`/`LocalDate`/`LocalTime` 与 `IBaseEnum`；
   - 请求压缩拦截器实现 `Ordered.LOWEST_PRECEDENCE`、动态热更、单 Client `request-compression` 覆盖与精确 MIME 匹配；响应协商收敛发送 `Accept-Encoding: gzip` 且解码层统一支持 GZIP 与 Deflate（标准 zlib 与 raw RFC 1951）有界防炸弹解压。

7. **运行期占位符解析与单 Client 隔离 (Placeholder Registry & Per-Client Isolation)**：
   - `FeignTargetSupport` 在 `FeignClientFactoryBean` 初始化阶段向运行期注册表登记 Spring 已解析完成的 `contextId`/`name`/`url`，彻底解决 `@FeignClient(contextId = "${...}")` 在解码、重试、日志、上下文隔离与诊断端点中的失配问题；
   - 全面支持 `clients.<name>.*` 覆盖超时、重试、日志级别、重定向、上下文/Same-Token 传播、请求压缩、解包、防爆上限与慢调用阈值。

8. **安全防爆日志、独立慢调用、HC5 池水位指标与诊断端点 (Observability & Diagnostics)**：
   - **`AtengFeignLogger` 防击穿与深度脱敏**：在 `DEBUG + FULL` 下前置跳过流式/二进制、压缩与超限响应（对超限 chunked 流触发 413 熔断），彻底消除绕过 `Payload Guard` 与 `StreamPassthrough` 的 OOM 路径；支持 `max-body-length`（默认 `4KB`）截断、扩展 `sensitive-headers`、URL 敏感查询参数脱敏与 JSON 敏感字段脱敏；
   - **独立慢调用探测（`AtengFeignMetricsCapability`）**：在传输层独立计量单次 RPC 耗时，即便 `logger-level=NONE` 或发生读超时 `IOException` 仍稳定告警并计入指标，且通过无状态标记与 `AtengFeignLogger` 协同防重；
   - **全维度 Micrometer 指标与 `/actuator/feignClients`**：`FeignMetricsManager` 导出 HC5 连接池四项实时水位 Gauge 与五项低基数治理计数器；可选装配的只读端点 `/actuator/feignClients` 汇总全量客户端有效配置、连接池总/分路由水位、预热明细与治理计数（全脱敏零凭据）；`AtengFeignPreheatListener` 同步触达显式预热代理 Bean 并记录每客户端预热耗时。

9. **双模自适应 1:1 场景工程**：
   - `ateng-cloud-samples/sample-cloud-feign` 引入 `ateng-cloud-nacos` 与 `spring-cloud-starter-loadbalancer`，同时覆盖直连对端与无硬编码 URL 的服务发现态 `DiscoveryProductFeignClient`：默认 CI 依托 `@Profile("!local")` 内存发现桩 100% 离线自洽；激活 `-Dspring.profiles.active=local` 后直连真实 Nacos 注册中心完成服务发现、负载均衡与全特性闭环验证。

## Consequences

1. **极简且安全的研发体验**：业务开发人员无需编写冗余的判空与解包逻辑，直接接收强类型实体，同时对非标接口保持零侵入兼容。
2. **彻底消灭非幂等资损与雪崩**：严密的防重试雪崩算法从底层截断了网络抖动时对非幂等接口的重复提交，保障资金与核心订单安全。
3. **零信任内网防穿透闭环**：协同 Sa-Token Same-Token 与四维上下文传播（4D Context Propagation），确保未经网关鉴权的外部恶意探测直接 Fail-Fast 阻断。
4. **全场景工业级覆盖**：系统性攻克了文件流式传输、GET 复杂参数绑定、客户端配置隔离、冷启动首调超时及超大报文 OOM 等生产深水区难题。
5. **CI 门禁毫秒级全绿**：100% 离线自洽测试架构保障在任何脱网环境下持续交付与构建全绿。
