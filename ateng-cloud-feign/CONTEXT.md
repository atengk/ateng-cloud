# Feign Context

声明式 HTTP/RPC 客户端通信与治理上下文，负责跨微服务声明式接口调用、全链路四维上下文透传、双模自适应契约解包、防雪崩弹性重试与全场景企业级生产通信治理。

## Language

**Adaptive Unwrap**:
当调用端 Feign 接口方法显式声明返回具体业务对象 `T`、`Optional<T>`、`ResponseEntity<T>` 或 `HttpEntity<T>` 时，解码引擎基于严格信封匹配策略（`strict-envelope-match`，默认要求数字 `code` + 伴随信封字段 + 受控顶层键集合，保护第三方含数字 `code` 裸 DTO 不被误杀）自动校验底层物理契约 `Result<T>` 的业务成功状态（`code == 200`）并剥离壳对象返回纯业务数据；若方法声明返回 `Result<T>` 或 `ResponseEntity<Result<T>>` 则原样透传；配合 `@FeignClient(dismiss404 = true)` 在 HTTP 404 时按目标类型安全返回空值/空 `Optional` 并关闭响应流。若方法声明返回原生基本类型（如 `long`、`boolean`）但无论源自 `Result.data == null`、HTTP 204、404 还是 0 字节空响应体导致数据为 `null`，严格前置 Fail-Fast 抛出受管 `BusinessException` 杜绝裸 NPE。
_Avoid_: 自动脱壳, 智能拆包, 响应拦截剥离

**Retry Storm Defense**:
双层彻底杜绝非幂等写接口重试风暴：传输层显式关闭 Apache HttpClient 5 内置 `DefaultHttpRequestRetryStrategy`（`disable-automatic-retries=true`），防止 HTTP 429/503 或连接抖动对 `POST`/`PUT`/`PATCH`/`DELETE` 发起隐式静默重试；应用层 `AtengFeignRetryer` 对所有写请求与读超时（`SocketTimeoutException`）严格零重试，仅对幂等只读接口（`GET`/`HEAD`）在建连异常（`ConnectTimeoutException` / `ConnectException` / `NoRouteToHostException`）时受控重试 1 次，并采用带保底时间窗的 Full Jitter 随机抖动算法打散重试脉冲，同时在启动期对 LoadBalancer 与 `spring-retry` 共存双层放大风险输出诊断告警。
_Avoid_: 容错重试, 弹性重试机制, 失败轮询

**4D Context Propagation**:
在微服务跨进程 HTTP 通信时，出站请求（`FeignContextPropagationInterceptor`）以最高优先级仅清洗受管上下文标头的脏值（绝不误删非受管自定义业务头），自动抽取当前线程的 MDC `traceId`、`userId`、`tenantId`、`ignoreTenant` 快照及可选的 Seata 全局事务 XID（`TX_XID`）挂载至 HTTP 标头，并支持按 `context.exclude-clients` 及单 Client `propagate-context` / `propagate-same-token` 隔离外部第三方客户端；入站请求（`FeignContextWebFilter`）对称提取 HTTP 标头还原至对应上下文容器（基于 `UserContextHolder.capturePrevious()` 保护外层 RunAs 栈），并在出口 `finally` 块中 100% 确定性恢复入站前快照的全链路双向治理机制。
_Avoid_: 标头透传, 请求头复制, 线程变量传递

**Canary Traffic Tag Propagation**:
在微服务全链路跨进程通信中，出站与入站通过零强依赖反射桥梁（`FeignTrafficPropagationSupport`）对齐 `ateng-cloud-traffic` 动态配置（`ateng.cloud.traffic.header-name`、`enabled`、`lane-continuity`），双向同步 `TrafficContextHolder` 中的流量染色标签（默认 `X-Traffic-Tag`）、所属泳道（`X-Traffic-Lane`）与命中规则（`X-Traffic-Rule`），并在未引入流量模块时平滑回退 MDC 的金丝雀灰度发布路由机制。
_Avoid_: 灰度标头透传, 标签传递, 染色转发

**Same-Token Fail-Fast Guard**:
依托 `SameTokenProvider` SPI 向内网出站 Feign 请求对称注入内部同源受信凭据标头（`Same-Token` 与 `SA-SAME-TOKEN`），支持按 `context.exclude-clients` 与单 Client `propagate-same-token=false` 彻底堵死向外部第三方 API 泄露集群内部凭据，并默认禁止 HTTP 3xx 自动重定向（`follow-redirects=false`）防跳转泄密；日志门面强制对敏感头、URL 查询参数与 JSON 敏感字段脱敏；服务端入站过滤器兼容三标头（`Same-Token` / `SA-SAME-TOKEN` / `SAME_TOKEN`）强校验、路径穿越防卫与拒绝指标上报，对绕过网关的未授权直连流量实施 Fail-Closed 401 阻断的内网零信任防穿透机制。
_Avoid_: 内网Token拦截, 鉴权请求头, 安全签名透传

**Inbound Context Hygiene**:
服务端 `FeignContextWebFilter` 对外部/上游入站上下文标头执行的纵深安全校验防线：`X-Trace-Id` 严格对齐 `TraceFilter` 64 字符白名单 `[a-zA-Z0-9\-_.:]` 并支持 W3C `traceparent` 回退（非法值直接丢弃绝不覆盖前置安全链路号）；`X-Tenant-Id` 执行严格格式校验、路径遍历阻断与多值冲突检测（违规直接返回 HTTP 400）；`X-Ignore-Tenant: true` 采用三态 `allow-inbound-ignore-tenant` Fail-Closed 策略（默认仅 `check-same-token=true` 验真通过才放行，否则静默忽略并记录 WARN）。
_Avoid_: 请求头过滤, 参数校验, 入站清洗

**Locale & Origin Propagation**:
除核心四维上下文外，出站与入站链路对称透传的国际化和调用溯源元数据：出站自动将 Spring `LocaleContextHolder` 编码为 `Accept-Language`、将当前 `spring.application.name` 注入 `X-Origin-Service`（无缝联动 Sentinel `AtengRequestOriginParser` 授权/限流）并按白名单透传受控业务标头（内置 Hop-by-Hop 传输头硬黑名单）；入站解析 `Accept-Language`（兼容 RFC 4647 权重列表）还原至 `LocaleContextHolder` 并在 `finally` 无损恢复。
_Avoid_: 国际化头传递, 来源服务头, 自定义头转发

**Causal Error Decoding**:
当远端服务返回业务错误码、HTTP 4xx/5xx 错误或 3xx 禁用重定向响应时，`AtengFeignErrorDecoder` 按 `min(max-error-body-size, max-response-size)` 执行有界截断读取（兼容 GZIP / Deflate 错误体透明解压），既守住 JVM 堆内存又保留真实下游 HTTP 状态码（含 `406`/`408`/`409`/`412`/`415`/`422`/`423`/`501`/`502`/`504 -> GATEWAY_TIMEOUT`）；优先提取 `Result` 业务码与远端 `traceId`（回退 `X-Trace-Id`）转译为受管 `BusinessException` 并 100% 保留底层 `FeignException` 因果链；同步通过 `AtengFeignResponseInterceptor` 在进入 Sentinel 熔断/自定义 `FallbackFactory` 前即完成 `DecodeException(BusinessException)` 前置剥壳，并修复非 Sentinel 代理 `Object#equals` 自反性与 Spring AOP `Advised` 代理兼容。
_Avoid_: 统一异常拦截, 错误包装器, Feign异常处理

**Connection Pool Warm Transport**:
摒弃原生单连接阻塞模式，基于 Apache HttpClient 5.3 现代 API（`ConnectionConfig` + `SocketConfig`）构建高并发线程池通信底座，默认采用 `PoolConcurrencyPolicy.LAX`（消除全局锁竞争）与 `PoolReusePolicy.LIFO`（热连接集中复用），关闭隐式自动重试与 3xx 重定向，配置兜底 Keep-Alive 与后台定时驱逐过期/空闲连接，且在 `httpclient.enabled=false` 时 100% 让位给原生装配。
_Avoid_: HTTP客户端, 底层驱动, 网络通信组件

**Stream Passthrough**:
对声明返回 `byte[]`、`Resource`、`InputStream`、`File` 或原生 `Response`（含嵌套于 `ResponseEntity`/`HttpEntity`）的二进制与文件流接口执行无条件豁免，`AtengFeignLogger`（`DEBUG + FULL`）与 `AtengFeignDecoder` 均前置识别并绝不缓冲或解析 JSON，实现纯净流式透传的传输机制。
_Avoid_: 二进制解包, 文件流拦截, 数据流解码

**QueryMap Auto-Binding**:
通过 `AtengFeignQueryMapEncoder`（存在 Spring Data `Pageable` 时自动兼容保留 `PageableSpringQueryMapEncoder`）与 `AtengFeignFormatterRegistrar`，自动将 GET `@SpringQueryMap` POJO 及 `@RequestParam`/`@PathVariable` 中的 `LocalDateTime`/`LocalDate`/`LocalTime` 与 `IBaseEnum` 按统一契约格式化为标准 URL Query 参数。
_Avoid_: 参数展平器, GET对象映射, 查询参数转换

**Per-Client Isolation**:
支持“全局默认基线 + 单 Client 精确覆盖（运行期占位符解析 `contextId` 优先、注解 `name` 回退）”的三级配置优先级模型，依托 `FeignTargetSupport` 运行期注册表修复 `${...}` 占位符 `contextId` 失配，实现不同下游服务在超时、重试、日志级别、重定向、上下文/Same-Token 传播、请求压缩、自适应解包、载荷防爆与慢调用阈值上的物理隔离配置机制。
_Avoid_: 客户端独立配置, 差异化设置, 局部属性覆盖

**Eager Preheating**:
在容器启动完毕后通过 `AtengFeignPreheatListener` 对关键 Feign 客户端子容器、代理 Bean 及其 HC5 连接池执行静默饥饿预热，并留存每客户端预热状态与耗时明细供诊断端点自省，彻底消灭滚动发布期间首次请求冷启动高耗时与读取超时故障。
_Avoid_: 客户端提前加载, 预热初始化, 首次请求加速

**Observation Metrics**:
无缝接入 Micrometer Observation 标准门面（消除 `Capability` 重复注册确保单层包裹），自动采集微服务 RPC 调用的耗时直方图、吞吐量、状态码分布及分布式 Span 编织的统一可观测度量体系。
_Avoid_: 客户端埋点, Feign监控, 调用链采集

**Slow Call Detection**:
依托 `AtengFeignMetricsCapability` 在传输层独立计量 RPC 耗时，彻底脱离 `logger-level` 限制：即便配置 `logger-level=NONE` 或触发读超时 `IOException`，仍稳定按强类型 `Duration` 阈值（支持全局与单 Client 覆盖）输出结构化 `WARN` 慢调用告警并累加 Micrometer 计数，同时与 `AtengFeignLogger` 协同防重确保每次调用严格只告警与计数 1 次。
_Avoid_: 慢请求日志, 耗时打印, 慢接口监控

**Payload Guard**:
配合按 `Ordered.LOWEST_PRECEDENCE` 末位执行且支持动态热更与单 Client 覆盖的请求体 GZIP 压缩，以及响应 GZIP / Deflate（标准 zlib 与 raw RFC 1951）透明有界解压流，在 `AtengFeignLogger`（`DEBUG + FULL`）与 `AtengFeignDecoder` 双层联合守卫 `max-response-size` 熔断上限，配合 `AtengFeignErrorDecoder` 的 `max-error-body-size` 有界截断，彻底守住 JVM 堆内存并防范压缩炸弹。
_Avoid_: 报文大小限制, 内存防爆, 响应拦截器

**Feign Diagnostics & Pool Telemetry**:
由 `FeignMetricsManager` 与可选装配的只读端点 `/actuator/feignClients`（`FeignClientsEndpoint`）构成的运维可观测体系：向 Micrometer 导出 HC5 连接池四项实时水位 Gauge（`leased`/`available`/`pending`/`max`）与五项低基数治理计数器（`slow.calls`/`retries`/`unwrap.errors`/`payload.guard.rejected`/`same_token.rejected`），并通过诊断端点一键只读自省全量已注册客户端有效合并配置、连接池总/分路由水位、预热明细与治理计数（全脱敏零凭据暴露）。
_Avoid_: 监控接口, 状态查询, 调试端点
