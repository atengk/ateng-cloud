# ateng-cloud-feign Spring Cloud OpenFeign 声明式微服务 HTTP 通信治理 Starter

> 面向企业级高可用分布式生产环境的 Spring Cloud OpenFeign 声明式 HTTP 通信治理 Starter，基于 Spring Boot 3 与 Apache HttpClient 5.3 现代无锁高并发连接池底座，提供垂直正交、开箱即用、无侵入的微服务跨进程调用治理能力。
> 内置 HC5 禁用隐式自动重试与 3xx 重定向防泄密、严格信封双模自适应解包（完整支持 `Optional<T>` / `ResponseEntity<T>` / `HttpEntity<T>` / `dismiss404`）、有界错误体截断与 `ResponseInterceptor` 前置剥壳、全链路双向四维/语种/调用源/灰度/事务上下文与零信任防外泄隔离、安全防爆日志、独立于 `logger-level` 的慢调用度量、HC5 连接池水位 Micrometer 指标及 `/actuator/feignClients` 全景只读诊断端点。

---

## 0. 特性与公共 API 全景速查矩阵 (100% 覆盖)

### 0.1 核心类、过滤器、桥梁、指标与扩展点全景

| 类 / 接口 | 类型 | 核心职责 | 默认行为 / 装配条件 |
| :--- | :--- | :--- | :--- |
| `AtengFeignAutoConfiguration` | 自动装配入口 | 统一装配 HC5 5.3 现代连接池、编解码与格式化器、响应前置拦截、防雪崩重试、代理异常治理、独立慢调用能力、Micrometer 指标、预热、Actuator 诊断端点与 Servlet 入站过滤器 | 注册于 `AutoConfiguration.imports`，`ateng.cloud.feign.enabled=true` 且存在 `Feign` 类时激活；HC5 配置受 `httpclient.enabled` 独立守护 |
| `AtengFeignProperties` | 核心配置属性 | 绑定 `ateng.cloud.feign.*` 全局开关、日志级别、`slow-call-threshold`、`translate-network-exceptions` 及全部嵌套治理配置 | `@ConfigurationProperties(prefix = "ateng.cloud.feign")`，默认全局启用 |
| `AtengFeignHttpClientProperties` | 连接池属性 | 映射 HC5 连接上限、单路由并发、`LAX`/`LIFO` 策略、禁自动重试、禁重定向、兜底保活、TTL、空闲驱逐、SSL 校验与超时 | 默认 `LAX`/`LIFO`、`max-connections=200`、`max-connections-per-route=50`、`disable-automatic-retries=true`、`follow-redirects=false`、`default-keep-alive=60s` |
| `AtengFeignAdaptiveUnwrapProperties` | 自适应解包属性 | 控制双模自适应契约剥壳全局开关、严格信封匹配（`strict-envelope-match`）、扩展信封键（`extra-envelope-fields`）与豁免白名单 | 默认 `enabled=true`、`strict-envelope-match=true`、`extra-envelope-fields=[]`、`exclude-clients=[]` |
| `AtengFeignContextProperties` | 上下文传播属性 | 管控出站透传、入站还原、三态 `allow-inbound-ignore-tenant`、`Same-Token` 强校验、外部客户端排除、语种/调用源透传与白名单自定义头 | 默认 `enabled=true`、`inbound-enabled=true`、`check-same-token=false`、`allow-inbound-ignore-tenant=null`、`propagate-locale=true`、`propagate-origin-service=true` |
| `AtengFeignRetryProperties` | 弹性重试属性 | 管控全局防雪崩弹性重试开关、初始/最大退避窗口与最大尝试总次数 | 默认 `enabled=true`、`period=100ms`、`max-period=1s`、`max-attempts=2`（仅建连失败重试 1 次） |
| `AtengFeignPreheatProperties` | 饥饿预热属性 | 控制容器启动完成时的 Feign 子容器、代理 Bean 与连接池预热清单 | 默认 `enabled=true`、`clients=[]` 时自动预热全部扫描到的 `@FeignClient` |
| `AtengFeignPayloadProperties` | 载荷防爆属性 | 配置正常响应有界读取上限（`max-response-size`）与错误响应有界截断上限（`max-error-body-size`） | 强类型 `DataSize`，默认 `max-response-size=10MB`、`max-error-body-size=1MB` |
| `AtengFeignCompressionProperties` | 压缩传输属性 | 控制请求体 GZIP 压缩开关、响应 GZIP 协商开关、最小压缩阈值与精确 MIME 白名单 | 默认请求与响应压缩均为 `false`，最小阈值 `2KB` |
| `AtengFeignLoggingProperties` | 日志脱敏与截断属性 | 管控 `DEBUG+FULL` 日志体截断上限、增量自定义敏感头、URL 查询参数脱敏与 JSON 敏感字段脱敏 | 默认 `max-body-length=4KB`、`mask-query-params=true`、`mask-body-fields=true` |
| `AtengFeignCodecProperties` | 参数编解码属性 | 管控 `LocalDateTime`/`LocalDate`/`LocalTime` 格式模板与 `IBaseEnum` 枚举编码传递开关 | 默认 `format-temporal=true`（`yyyy-MM-dd HH:mm:ss` / `yyyy-MM-dd` / `HH:mm:ss`）、`format-base-enum=true` |
| `AtengFeignClientProperties` | 单 Client 隔离属性 | 按 `contextId` 优先配置单客户端超时、重试、解包、日志、防爆、慢调用、重定向、上下文/Same-Token 隔离与请求压缩覆盖 | 映射 `ateng.cloud.feign.clients.<name>.*`，未配项平滑继承全局基线 |
| `@AdaptiveUnwrap` | 声明式注解 | 显式开启 (`true`) 或关闭 (`false`) 指定 `@FeignClient` 接口或方法的 `Result<T>` 自动剥壳 | 可标注于类级与方法级；方法级优先级最高，可覆盖白名单与全局配置 |
| `FeignHeaderConstants` | 标头常量规约 | 收敛四维上下文、灰度三元组、`TX_XID`、`Same-Token`/`SA-SAME-TOKEN`/`SAME_TOKEN`、`Accept-Language`、`X-Origin-Service` 与 W3C `traceparent` 常量 | 消除硬编码魔法字符串，与核心底座及网关标头规约一致 |
| `AtengFeignDecoder` | 双模自适应解码器 | 流式白名单透传、`dismiss404` 处理、分级载荷防爆、GZIP/Deflate 透明有界解压、`Optional`/`ResponseEntity`/`HttpEntity`/`Result` 双模剥壳与原生类型 null 防卫 | 标配 `@ConditionalOnMissingBean`，严格信封保护第三方含数字 `code` 裸 DTO |
| `AtengFeignErrorDecoder` | 有界 HTTP 错误解码器 | 按 `min(max-error-body-size, max-response-size)` 有界截断读取错误体（兼容 GZIP/Deflate 解压），提取远端业务码与 `traceId`，映射标准 HTTP 状态码并保留 `FeignException` 因果链 | 标配 `@ConditionalOnMissingBean`，防大错误体 OOM 且绝不抛 413 掩盖真实 HTTP 状态 |
| `AtengFeignResponseInterceptor` | 响应前置拦截器 | 在进入 `SentinelInvocationHandler` 或任意自定义 `FallbackFactory` 前即剥壳 `DecodeException(BusinessException)` | 标配 `@ConditionalOnMissingBean(ResponseInterceptor.class)` |
| `AtengFeignRetryer` | 防雪崩重试器 | 非幂等写与读超时严格零重试；仅允许 `GET`/`HEAD` 建连异常（含 `NoRouteToHostException`）按带保底 Full Jitter 重试；非正退避参数防呆并上报指标 | 标配 `@ConditionalOnMissingBean(Retryer.class)`，可被单 Client `@FeignClient(configuration = ...)` 局部覆盖 |
| `AtengFeignInvocationHandlerFactory` | 动态代理调用工厂 | 剥离 `DecodeException` 包装、按开关转译网络层异常、守护 `Object#equals` 自反性；与 `SentinelFeign` 共存时经支持 `Advised` AOP 解包的后置处理器复用同源逻辑 | 默认开启异常剥壳；`translate-network-exceptions=true` 时激活网络异常转译 |
| `AtengFeignFormatterRegistrar` | 请求参数格式化器 | 为 `@RequestParam`/`@PathVariable` 注册时间类型（`LocalDateTime`/`LocalDate`/`LocalTime`）与 `IBaseEnum` 转换器 | 标配 `@ConditionalOnMissingBean`，按 `ateng.cloud.feign.codec.*` 生效 |
| `AtengFeignQueryMapEncoder` | 增强查询参数编码器 | 存在 Spring Data `Pageable` 时自动兼容 `PageableSpringQueryMapEncoder`，叠加时间与 `IBaseEnum`（含集合/数组）格式化 | 标配 `@ConditionalOnMissingBean(QueryMapEncoder.class)` |
| `FeignContextPropagationInterceptor` | 出站请求拦截器 | 以 `Ordered.HIGHEST_PRECEDENCE` 仅清洗受管上下文脏值，按单 Client 隔离策略注入四维上下文、对齐 `traffic` 配置的灰度、XID、语种、调用源、白名单头（禁 Hop-by-Hop）与 `Same-Token` | `context.enabled=true` 时自动装配，阻断外部三方客户端泄露内网凭据 |
| `FeignContextWebFilter` | 入站零信任对称过滤器 | 持有根 `AtengFeignProperties` 感知热更；三标头 `Same-Token` 验真、`X-Trace-Id` 白名单+W3C 回退、`X-Tenant-Id` 400 强检、三态 `X-Ignore-Tenant`、`UserSnapshot` RunAs 保护与 `Accept-Language` 还原清理 | Servlet Web 下 `inbound-enabled=true` 或 `check-same-token=true` 时注册 |
| `AtengFeignAcceptGzipEncodingInterceptor` | 响应压缩协商拦截器 | 为出站请求按需注入 `Accept-Encoding: gzip`（尊重调用方显式标头） | `compression.response-enabled=true` 时激活 |
| `AtengFeignContentGzipEncodingInterceptor` | 请求体压缩拦截器 | 以 `Ordered.LOWEST_PRECEDENCE` 末位执行，支持热更与单 Client `request-compression` 覆盖、精确 MIME 匹配与真实 GZIP 字节流压缩 | 随 Starter 自动装配，受全局或单 Client 开关动态控制 |
| `AtengFeignLogger` & `AtengFeignLoggerFactory` | 安全防爆日志门面 | `DEBUG+FULL` 跳过流式/压缩/超限响应防击穿 `Payload Guard`，支持体截断、扩展敏感头、URL 参数与 JSON 字段脱敏及 `IOException` 慢调用协同 | 标配 `@ConditionalOnMissingBean(FeignLoggerFactory.class)` |
| `FeignMetricsManager` | 全维度指标管理器 | 导出 HC5 连接池四项实时水位 Gauge 与五项低基数治理计数器，无 `MeterRegistry` 时仍提供内存只读快照 | 标配 `@ConditionalOnMissingBean` |
| `AtengFeignMetricsCapability` | 独立慢调用度量能力 | 在传输层独立计量 RPC 耗时，即便 `logger-level=NONE` 或读超时 `IOException` 仍稳定告警与计数，并与 `AtengFeignLogger` 协同防重 | 标配 `@ConditionalOnMissingBean`，单次注册零重复包装 |
| `AtengFeignPreheatListener` | 饥饿预热监听器 | 启动期预热 HC5 连接池、FeignClient 子容器与匹配代理 Bean，记录每客户端预热状态与耗时明细 | `preheat.enabled=true` 时生效 |
| `FeignClientsEndpoint` | 只读运维诊断端点 | 暴露 `/actuator/feignClients`，只读输出全局治理配置、HC5 连接池总/分路由水位、治理计数、预热明细与全量已注册客户端有效合并配置（URL 凭据全脱敏） | 存在 Spring Boot Actuator `Endpoint` 类时自动装配 |
| `SameTokenProvider` & `SaTokenSameTokenProvider` | 零信任凭据 SPI | 提供内部同源凭据提取与常量时间比对；类路径存在 `SaSameUtil` 时自动对接 Sa-Token | `@FunctionalInterface`，标配 `@ConditionalOnMissingBean` |
| `FeignTargetSupport` | 目标标识与占位符注册表 | 登记 Spring 已解析完成的 `${...}` 占位符 `contextId`/`name`/`url`，规范全组件 `contextId > name > Target#name` 查找序 | 彻底解决占位符 `contextId` 运行时配置失配 |
| `FeignErrorSupport` & `FeignStreamCompressionSupport` | 异常分类与流压缩支持 | 统一 HTTP 状态码映射（含 `504 -> GATEWAY_TIMEOUT`）、建连异常识别（含 `NoRouteToHostException`）与 GZIP/Deflate 有界流解压 | 统一收敛防爆读取与异常因果链保护原语 |
| `FeignContextHeaderSupport` / `FeignTrafficPropagationSupport` / `FeignSeataPropagationSupport` | 标头校验与反射桥梁 | 统一控制字符与 `TraceId`/`TenantId`/`Locale` 校验，零强依赖反射桥接 `TrafficContextHolder`（对齐动态配置）与 Seata `RootContext` | 缺失可选模块时静默降级至 MDC |

---

### 0.2 配置属性速查表 (`ateng.cloud.feign.*`)

| 配置项 | 类型 | 默认值 | 详细业务说明 |
| :--- | :--- | :--- | :--- |
| `ateng.cloud.feign.enabled` | `boolean` | `true` | 是否启用 `ateng-cloud-feign` 核心治理基础设施总开关 |
| `ateng.cloud.feign.logger-level` | `feign.Logger.Level` | `BASIC` | 全局 Feign 日志级别（`NONE` / `BASIC` / `HEADERS` / `FULL`；即使设为 `NONE`，慢调用探测仍由 `AtengFeignMetricsCapability` 独立生效） |
| `ateng.cloud.feign.slow-call-threshold` | `Duration` | `2s` | 全局慢调用 WARN 告警与指标阈值（设为 `0` 或负数关闭全局慢调用告警） |
| `ateng.cloud.feign.translate-network-exceptions` | `boolean` | `false` | 是否将穿透重试器的网络层与未转译 `FeignException` 转译为 `BusinessException`（默认 `false` 保留原生异常供熔断器统计） |
| `ateng.cloud.feign.httpclient.enabled` | `boolean` | `true` | 是否启用本 Starter 的 HC5 5.3 现代连接池装配（设为 `false` 时 HC5 Bean 100% 让位给原生装配） |
| `ateng.cloud.feign.httpclient.max-connections` | `int` | `200` | HC5 连接池全局最大物理连接数上限（`STRICT` 模式强制生效；`LAX` 模式下由每路由上限无锁限流） |
| `ateng.cloud.feign.httpclient.max-connections-per-route` | `int` | `50` | 单个目标微服务路由允许的最大并发连接数上限 |
| `ateng.cloud.feign.httpclient.pool-concurrency-policy` | `PoolConcurrencyPolicy` | `LAX` | 连接池并发策略：`LAX`（每路由无全局锁高并发，HC5 `getMaxTotal()` 返回 `0`）或 `STRICT`（全局硬限流） |
| `ateng.cloud.feign.httpclient.pool-reuse-policy` | `PoolReusePolicy` | `LIFO` | 连接池复用策略：`LIFO`（热连接集中复用，冷连接自然驱逐）或 `FIFO` |
| `ateng.cloud.feign.httpclient.disable-automatic-retries` | `boolean` | `true` | 是否禁用 HC5 内置 `DefaultHttpRequestRetryStrategy`，杜绝 429/503 静默重试非幂等写请求 |
| `ateng.cloud.feign.httpclient.follow-redirects` | `boolean` | `false` | 是否自动跟随 HTTP 3xx 重定向（默认 `false` 防跨跳泄露 `Same-Token`/`Authorization`，同步至 `FeignClientProperties`） |
| `ateng.cloud.feign.httpclient.default-keep-alive` | `Duration` | `60s` | 服务端未返回 `Keep-Alive` 响应头时的兜底保活上限，防范无限半开连接 |
| `ateng.cloud.feign.httpclient.disable-ssl-validation` | `boolean` | `false` | 是否禁用 HTTPS 证书与主机名校验（仅限内网受控自签测试环境，开启时打印安全告警） |
| `ateng.cloud.feign.httpclient.time-to-live` | `Duration` | `900s` | 物理长连接最大存活时限（TTL） |
| `ateng.cloud.feign.httpclient.connection-timeout` | `Duration` | `2000ms` | TCP 三次握手建立连接超时时限 |
| `ateng.cloud.feign.httpclient.connection-request-timeout` | `Duration` | `3000ms` | 从 HC5 连接池获取空闲连接的排队等待超时时限 |
| `ateng.cloud.feign.httpclient.socket-timeout` | `Duration` | `5000ms` | 等待远端服务响应的套接字读取超时时限 |
| `ateng.cloud.feign.httpclient.max-idle-time` | `Duration` | `60s` | 空闲物理连接最大空闲保留时间（同时驱动 `validateAfterInactivity=min(maxIdleTime, 5s)`） |
| `ateng.cloud.feign.httpclient.evict-idle-connections-interval` | `Duration` | `60s` | 未显式配置 `max-idle-time` 时的空闲连接驱逐回退时限 |
| `ateng.cloud.feign.httpclient.evict-expired-connections` | `boolean` | `true` | 是否后台主动驱逐超过 TTL 的失效物理连接 |
| `ateng.cloud.feign.adaptive-unwrap.enabled` | `boolean` | `true` | 是否全局开启 `Result<T>` 双模自适应契约剥壳解包 |
| `ateng.cloud.feign.adaptive-unwrap.strict-envelope-match` | `boolean` | `true` | 是否启用严格信封识别（要求数字 `code` + 伴随信封键 + 顶层键受控，防误杀第三方含数字 `code` 裸 DTO） |
| `ateng.cloud.feign.adaptive-unwrap.extra-envelope-fields` | `List<String>` | `[]` | 严格信封模式下额外放行的顶层信封扩展字段名列表（如 `requestId`） |
| `ateng.cloud.feign.adaptive-unwrap.exclude-clients` | `List<String>` | `[]` | 豁免自适应解包的客户端标识列表（支持 `contextId` 或服务 `name`） |
| `ateng.cloud.feign.context.enabled` | `boolean` | `true` | 上下文传播治理总开关（联动出站透传拦截器及服务端入站过滤器） |
| `ateng.cloud.feign.context.inbound-enabled` | `boolean` | `true` | 是否开启服务端 Servlet 入站上下文自动提取还原与 `finally` 无损恢复 |
| `ateng.cloud.feign.context.check-same-token` | `boolean` | `false` | 是否开启服务端入站 `Same-Token` 零信任强校验（Fail-Closed 模式） |
| `ateng.cloud.feign.context.allow-inbound-ignore-tenant` | `Boolean` | `null` | 三态入站 `X-Ignore-Tenant=true` 策略：`null` 仅在 `check-same-token=true` 验真通过时放行；`true` 始终允许；`false` 始终拒绝 |
| `ateng.cloud.feign.context.propagate-locale` | `boolean` | `true` | 是否开启 Spring `LocaleContextHolder` 与 `Accept-Language` 双向语种透传 |
| `ateng.cloud.feign.context.propagate-origin-service` | `boolean` | `true` | 是否自动向出站请求注入 `X-Origin-Service`（直接上游 `spring.application.name`） |
| `ateng.cloud.feign.context.passthrough-headers` | `List<String>` | `[]` | 允许从当前 Servlet 入站请求透传至下游 Feign 的业务标头白名单（内置 Hop-by-Hop 硬黑名单） |
| `ateng.cloud.feign.context.exclude-clients` | `List<String>` | `[]` | 禁止注入任何内部上下文与 `Same-Token` 的外部第三方客户端名单（`contextId` 或 `name`） |
| `ateng.cloud.feign.context.exclude-paths` | `List<String>` | `["/actuator/**", "/error", "/favicon.ico"]` | 开启入站 `Same-Token` 强校验时放行的 Ant 风格路径白名单 |
| `ateng.cloud.feign.context.filter-order` | `int` | `HIGHEST_PRECEDENCE + 100` | 服务端 `FeignContextWebFilter` 顺序（位于 `TraceFilter` 与 `TrafficContextFilter` 之后） |
| `ateng.cloud.feign.retry.enabled` | `boolean` | `true` | 是否启用全局防雪崩弹性重试策略 |
| `ateng.cloud.feign.retry.period` | `Duration` | `100ms` | 建连重试初始退避基准间隔 |
| `ateng.cloud.feign.retry.max-period` | `Duration` | `1s` | 建连重试退避间隔最大上限 |
| `ateng.cloud.feign.retry.max-attempts` | `int` | `2` | 最大请求尝试总次数（包含首次请求，`2` 表示最多执行 `1` 次建连重试） |
| `ateng.cloud.feign.preheat.enabled` | `boolean` | `true` | 是否在应用启动完成时饥饿预热 HC5 连接池、FeignClient 子容器与代理 Bean |
| `ateng.cloud.feign.preheat.clients` | `List<String>` | `[]` | 指定需预热的客户端清单（为空时自动预热全部已注册客户端） |
| `ateng.cloud.feign.payload.max-response-size` | `DataSize` | `10MB` | 全局正常响应载荷有界读取硬防爆上限（超限抛出 `413 PAYLOAD_TOO_LARGE`） |
| `ateng.cloud.feign.payload.max-error-body-size` | `DataSize` | `1MB` | HTTP 4xx/5xx 错误响应体有界截断读取上限（生效值 `min(max-error-body-size, max-response-size)`） |
| `ateng.cloud.feign.compression.request-enabled` | `boolean` | `false` | 是否全局启用出站请求体 GZIP 压缩 |
| `ateng.cloud.feign.compression.response-enabled` | `boolean` | `false` | 是否自动携带 `Accept-Encoding: gzip` 协商响应压缩 |
| `ateng.cloud.feign.compression.min-request-size` | `DataSize` | `2KB` | 触发出站请求 GZIP 压缩的最小请求体字节阈值 |
| `ateng.cloud.feign.compression.mime-types` | `List<String>` | `["text/xml", "application/xml", "application/json"]` | 允许执行请求体 GZIP 压缩的精确 `Content-Type` 媒体类型清单（支持 `type/*` 通配） |
| `ateng.cloud.feign.logging.max-body-length` | `DataSize` | `4KB` | `DEBUG + FULL` 模式下单条文本请求/响应体日志输出截断上限 |
| `ateng.cloud.feign.logging.sensitive-headers` | `List<String>` | `[]` | 增量追加的自定义敏感脱敏标头清单（与内置集合合并，忽略大小写） |
| `ateng.cloud.feign.logging.mask-query-params` | `boolean` | `true` | 是否自动对日志 URL 中的敏感查询参数（如 `token`/`api_key`/`password`/`sign`）掩码脱敏 |
| `ateng.cloud.feign.logging.mask-body-fields` | `boolean` | `true` | 是否对文本 JSON 请求/响应体日志中的敏感字段执行轻量正则脱敏 |
| `ateng.cloud.feign.logging.sensitive-body-fields` | `List<String>` | `["password", "passwd", "pwd", "secret", "appSecret", "clientSecret", "token", "accessToken", "refreshToken", "sameToken", "idCard", "mobile", "phone"]` | JSON 日志体敏感字段名称清单 |
| `ateng.cloud.feign.codec.format-temporal` | `boolean` | `true` | 是否为 `@RequestParam`/`@PathVariable`/`@SpringQueryMap` 自动格式化 `LocalDateTime`/`LocalDate`/`LocalTime` |
| `ateng.cloud.feign.codec.date-time-pattern` | `String` | `"yyyy-MM-dd HH:mm:ss"` | `LocalDateTime` 传输格式模板 |
| `ateng.cloud.feign.codec.date-pattern` | `String` | `"yyyy-MM-dd"` | `LocalDate` 传输格式模板 |
| `ateng.cloud.feign.codec.time-pattern` | `String` | `"HH:mm:ss"` | `LocalTime` 传输格式模板 |
| `ateng.cloud.feign.codec.format-base-enum` | `boolean` | `true` | 是否自动提取 `IBaseEnum#getCode()` 作为请求参数值传递 |
| `ateng.cloud.feign.clients.<name>.connect-timeout` | `Duration` | `null` | 单客户端独立建连超时（`<name>` 优先匹配运行期解析的 `contextId`，回退服务 `name`） |
| `ateng.cloud.feign.clients.<name>.read-timeout` | `Duration` | `null` | 单客户端独立读取超时（`socket-timeout` 为等价别名） |
| `ateng.cloud.feign.clients.<name>.socket-timeout` | `Duration` | `null` | 单客户端独立读取超时等价别名 |
| `ateng.cloud.feign.clients.<name>.adaptive-unwrap` | `Boolean` | `null` | 单客户端独立自适应解包覆盖开关 |
| `ateng.cloud.feign.clients.<name>.logger-level` | `feign.Logger.Level` | `null` | 单客户端独立日志级别覆盖 |
| `ateng.cloud.feign.clients.<name>.max-response-size` | `DataSize` | `null` | 单客户端独立响应载荷硬防爆上限 |
| `ateng.cloud.feign.clients.<name>.slow-call-threshold` | `Duration` | `null` | 单客户端独立慢调用阈值（设为 `0s` 或负数关闭） |
| `ateng.cloud.feign.clients.<name>.follow-redirects` | `Boolean` | `null` | 单客户端独立 3xx 重定向跟随开关覆盖 |
| `ateng.cloud.feign.clients.<name>.propagate-context` | `Boolean` | `null` | 单客户端独立内部上下文透传开关（设为 `false` 时默认联动禁止 `Same-Token` 外泄） |
| `ateng.cloud.feign.clients.<name>.propagate-same-token` | `Boolean` | `null` | 单客户端独立 `Same-Token` 凭据透传开关（调用第三方 API 建议显式设 `false`） |
| `ateng.cloud.feign.clients.<name>.request-compression` | `Boolean` | `null` | 单客户端独立出站请求体 GZIP 压缩开关覆盖 |
| `ateng.cloud.feign.clients.<name>.retry.*` | `AtengFeignRetryProperties` | 继承全局 | 单客户端独立弹性重试开关、`period`、`max-period` 与 `max-attempts` |

---

### 0.3 上下文透传与零信任防穿透标头矩阵

| 标头名称 (Header) | 常量标识 (`FeignHeaderConstants`) | 宿主载体 / MDC 键 | 双向流转与安全治理策略 |
| :--- | :--- | :--- | :--- |
| `x-trace-id` / `traceparent` | `TRACE_ID` / `W3C_TRACEPARENT` | `MDC` (`traceId`、`x-trace-id`) | 入站严格对齐 `TraceFilter` 校验（<=64 字符、`[a-zA-Z0-9\-_.:]`），非法值丢弃绝不覆写前置安全链路号，缺失时回退提取 W3C `traceparent` |
| `x-user-id` | `USER_ID` | `UserContextHolder` | 出站清洗脏值；入站基于 `capturePrevious()` / `restore(UserSnapshot)` 还原与清理，完整保护外层 `runWithUser(...)` RunAs 栈 |
| `x-tenant-id` | `TENANT_ID` | `TenantContextHolder` | 入站严格校验格式（`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$`、禁 `..`/尾点/控制符）与多值冲突，违规直接 Fail-Fast 返回 HTTP 400 |
| `x-ignore-tenant` | `IGNORE_TENANT` | `TenantContextHolder` | 仅当 `isIgnoreTenant()==true` 时出站；入站遵循三态 `allow-inbound-ignore-tenant` Fail-Closed 策略防横向越权 |
| `X-Traffic-Tag`（动态对齐） | `TRAFFIC_TAG` | `TrafficContextHolder` / `MDC` | 动态对齐 `ateng.cloud.traffic.header-name`、`enabled`、`lane-continuity`；尊从前置 `TrafficContextFilter` 剥离裁决 |
| `X-Traffic-Lane` / `X-Traffic-Rule` | `TRAFFIC_LANE` / `TRAFFIC_RULE` | `TrafficContextHolder` / `MDC` | 随灰度标签协同透传与无损快照还原 |
| `TX_XID` | `TX_XID` | Seata `RootContext` / `MDC` (`xid`) | 兼容 `org.apache.seata` 与 `io.seata`，仅解绑本次入站新绑定的事务 XID |
| `Accept-Language` | `ACCEPT_LANGUAGE` | Spring `LocaleContextHolder` | 出站按 BCP-47 编码，入站兼容 RFC 4647 权重列表还原并在 `finally` 恢复原语种 |
| `X-Origin-Service` | `ORIGIN_SERVICE` | `spring.application.name` | 自动标识直接上游调用服务名，无缝联动 Sentinel `AtengRequestOriginParser` 授权与来源限流 |
| `Same-Token` / `SA-SAME-TOKEN` / `SAME_TOKEN` | `SAME_TOKEN` / `SA_SAME_TOKEN` / `SAME_TOKEN_UPPER` | `SameTokenProvider` | 仅向受信任内网客户端注入（外部客户端可单控屏蔽）；入站三标头兼容验真、防路径穿越与 Fail-Closed 401 |
| 白名单自定义业务头 | `context.passthrough-headers` | `HttpServletRequest` | 仅转发白名单显式声明的业务标头；硬黑名单屏蔽 `Host`/`Connection`/`Transfer-Encoding`/`Content-Length` 等 Hop-by-Hop 传输头 |

---

### 0.4 Micrometer 指标与运维诊断端点矩阵

| 指标 / 端点名称 | 类型 | 低基数标签 (Tags) | 监控告警语义 |
| :--- | :--- | :--- | :--- |
| `ateng.feign.hc5.pool.leased` | Gauge | 无 | HC5 连接池当前租用中的活跃物理连接数 |
| `ateng.feign.hc5.pool.available` | Gauge | 无 | HC5 连接池当前空闲可复用连接数 |
| `ateng.feign.hc5.pool.pending` | Gauge | 无 | 排队等待获取连接的请求数（非零持续上升为连接池耗尽黄金预警） |
| `ateng.feign.hc5.pool.max` | Gauge | 无 | 连接池最大连接上限（`STRICT` 为全局上限，`LAX` 为已激活路由容量之和） |
| `ateng.feign.slow.calls.total` | Counter | `client`, `method`, `outcome` (`success`/`error`/`io_error`) | 超过 `slow-call-threshold` 的慢调用次数（脱离 `logger-level` 限制） |
| `ateng.feign.retries.total` | Counter | `client`, `method`, `outcome` (`scheduled`/`exhausted`) | 建连弹性重试触发与耗尽次数 |
| `ateng.feign.unwrap.errors.total` | Counter | `client`, `code` | 自适应解包捕获的非 200 业务异常与 HTTP 错误转译次数 |
| `ateng.feign.payload.guard.rejected.total` | Counter | `client`, `stage` (`content_length`/`stream_body`/`error_truncated`/`logger_skipped`) | 载荷防爆熔断、错误体有界截断与 `DEBUG+FULL` 防爆跳过次数 |
| `ateng.feign.same_token.rejected.total` | Counter | `reason` (`missing`/`no_provider`/`invalid`/`provider_error`) | 服务端入站零信任 `Same-Token` 校验拒绝次数 |
| `GET /actuator/feignClients` | Actuator 只读端点 | 无 | 一键自省全局治理配置、HC5 连接池总/分路由水位、治理计数快照、预热明细与全部已注册客户端有效合并配置（URL 账号密码与查询串全脱敏） |

---

## 1. 模块定位与 Maven 坐标

`ateng-cloud-feign` 作为面向高并发分布式微服务的声明式 HTTP 客户端治理 Starter，版本由 `ateng-cloud-bom` 统一锁定，下游业务模块引入时无需显式声明 `<version>`：

```xml
<dependency>
    <groupId>io.github.atengk</groupId>
    <artifactId>ateng-cloud-feign</artifactId>
</dependency>
```

> [!TIP]
> 本模块内置完整的 Servlet 条件守卫、零编译强依赖反射桥梁（`Sa-Token`、`Seata`、`ateng-cloud-traffic`）与可选 Actuator 端点守卫；与 `ateng-cloud-nacos` + `spring-cloud-starter-loadbalancer` 协同即可零样板代码完成服务发现态声明式 RPC 调用。

---

## 2. 核心架构与微服务调用拓扑

面对跨进程瞬态建连抖动、HC5 隐式重试破坏写幂等、302 重定向与外部客户端泄露 `Same-Token`、线程复用污染上下文、大报文与 `DEBUG+FULL` 日志击穿 JVM 堆内存等生产深水区难题，`ateng-cloud-feign` 构建了六层垂直正交防线：

```mermaid
flowchart TD
    Caller["调用方业务 (Service / Controller)"] --> Preheat["启动期预热与占位符登记 (AtengFeignPreheatListener & FeignTargetSupport)"]
    Caller --> OutInterceptor["出站上下文与外部客户端隔离 (FeignContextPropagationInterceptor)"]
    OutInterceptor --> GzipOut["末位请求体压缩 (AtengFeignContentGzipEncodingInterceptor)"]
    GzipOut --> SlowCap["传输层独立慢调用探测 (AtengFeignMetricsCapability)"]
    SlowCap --> HC5Pool["HC5 5.3 无锁连接池 / 禁自动重试 / 禁重定向 (HttpClientConnectionManager)"]

    subgraph ResilienceLayer ["双层防雪崩重试与前置剥壳治理"]
        HC5Pool --> ConnectCheck{"GET/HEAD TCP 建连握手失败 ?"}
        ConnectCheck -- "是 (ConnectTimeout/Connect/NoRouteToHost)" --> FullJitter["带保底 Full Jitter 弹性重试"]
        ConnectCheck -- "否 (写请求或任何读超时)" --> NoRetry["严格零重试阻断雪崩"]
        FullJitter --> RespInter["前置响应剥壳 (AtengFeignResponseInterceptor)"]
        NoRetry --> RespInter
        RespInter --> ErrorDecoder["有界截断错误解码 (AtengFeignErrorDecoder)"]
    end

    HC5Pool --> PeerHttp["HTTP / LoadBalancer 路由至对端微服务"]

    subgraph InboundLayer ["服务端入站零信任防卫 (FeignContextWebFilter)"]
        PeerHttp --> SameTokenCheck{"check-same-token=true ?"}
        SameTokenCheck -- "未放行且三标头无效" --> Reject401["Fail-Closed 401 + 拒绝指标"]
        SameTokenCheck -- "通过或白名单放行" --> Hygiene["TraceId/TenantId 强检与三态 IgnoreTenant"]
        Hygiene -- "TenantId 非法或冲突" --> Reject400["Fail-Fast HTTP 400"]
        Hygiene -- "校验通过" --> RestoreCtx["还原四维 / RunAs / 语种 / 灰度 / XID"]
        RestoreCtx --> BizExec["执行对端控制器 (finally 无损恢复快照)"]
    end

    BizExec --> LoggerGuard["安全脱敏与 DEBUG+FULL 防爆日志 (AtengFeignLogger)"]
    LoggerGuard --> DecodeAndObserve["流式透传 / GZIP+Deflate 有界防爆 / 严格信封双模剥壳 (AtengFeignDecoder)"]
    DecodeAndObserve --> Metrics["Micrometer 池水位与 /actuator/feignClients 诊断 (FeignMetricsManager)"]
```

---

## 3. 声明式远程调用、服务发现与严格信封自适应解包

### 3.1 服务发现态客户端与双模声明式剥壳

**① 本节专属 YAML 配置 (`application.yml`)**：

```yaml
spring:
  cloud:
    loadbalancer:
      retry:
        enabled: false # 关闭 LoadBalancer 叠加重试，由 AtengFeignRetryer 统一执行防雪崩纪律

ateng:
  cloud:
    feign:
      enabled: true
      adaptive-unwrap:
        enabled: true              # 全局开启 Result<T> 双模自适应契约剥壳（默认 true）
        strict-envelope-match: true # 启用严格信封识别，防误杀第三方含数字 code 裸 DTO（默认 true）
```

**② 真实 Sample 场景 Java 代码（摘自 `sample-cloud-feign` `DiscoveryProductFeignClient` & `ProductFeignClient`）**：

```java
// 1. 服务发现态 FeignClient（无硬编码 URL，直连 Nacos Discovery + LoadBalancer）
@FeignClient(name = "sample-cloud-feign", contextId = "discoveryProductFeignClient")
public interface DiscoveryProductFeignClient {

    @GetMapping("/sample/cloud/feign/remote/product/{id}")
    ProductDetailVO getProductById(@PathVariable("id") Long id);

    @GetMapping("/sample/cloud/feign/remote/tolerance/echo-governance-context")
    Map<String, String> echoGovernanceContext();
}

// 2. 直连/同源双模对照：业务实体自动剥壳 vs Result<T> 原样透传
@FeignClient(name = "product-client", url = "http://localhost:${test.server.port:8080}")
public interface ProductFeignClient {

    @GetMapping("/sample/cloud/feign/remote/product/{id}")
    ProductDetailVO getProductById(@PathVariable("id") Long id);

    @GetMapping("/sample/cloud/feign/remote/product/raw/{id}")
    Result<ProductDetailVO> getRawProductById(@PathVariable("id") Long id);
}
```

**③ 机制原理解析与严格信封防误杀**：

- **严格信封识别（`strict-envelope-match=true`）**：`FeignResultSupport.isResultObject` 要求 JSON 对象同时满足：① 含有数值型 `code`；② 至少包含一个伴随信封键（`msg`/`message`/`data`/`success`/`timestamp`/`traceId`）；③ 所有顶层字段均落入标准信封允许集合（可通过 `extra-envelope-fields` 扩展）。因此第三方接口返回的 `{"code": 110101, "name": "北京市东城区"}` 绝不会被误判为失败 `Result` 抛出异常，直接平滑反序列化为 `RegionCodeVO`。
- **业务失败前置剥壳**：若远端 `Result` 返回 `code != 200`，解码器立即计入 `ateng.feign.unwrap.errors.total` 并抛出携带远端 `traceId` 的 `BusinessException`；`AtengFeignResponseInterceptor` 在进入 `SentinelInvocationHandler` 或自定义 `FallbackFactory` 前即剥除 Feign 原生 `DecodeException` 外壳。

---

### 3.2 `Optional<T>`、`ResponseEntity<T>`、`dismiss404` 与精准豁免优先级

**① 本节专属 YAML 配置 (`application.yml`)**：

```yaml
ateng:
  cloud:
    feign:
      adaptive-unwrap:
        enabled: true
        strict-envelope-match: true
        exclude-clients:
          - excluded-client
      clients:
        external-partner-client:
          propagate-same-token: false # 外部合作伙伴接口严禁携带内网 Same-Token
```

**② 真实 Sample 场景 Java 代码（摘自 `ExternalPartnerFeignClient` & `FeignGovernanceController`）**：

```java
@FeignClient(
        name = "external-partner-client",
        url = "http://localhost:${test.server.port:8080}",
        dismiss404 = true
)
public interface ExternalPartnerFeignClient {

    // 1. 第三方含数字 code 裸 DTO：严格信封自动识别为非 Result 原样反序列化
    @GetMapping("/sample/cloud/feign/remote/product/external/region/{code}")
    RegionCodeVO getRegionCode(@PathVariable("code") Integer code);

    // 2. Optional<T> + dismiss404=true：404 或 data=null 安全返回 Optional.empty()，非 200 仍抛 BusinessException
    @GetMapping("/sample/cloud/feign/remote/product/external/optional/{id}")
    Optional<ProductDetailVO> findOptionalProduct(@PathVariable("id") Long id);

    // 3. ResponseEntity<T>：剥离 Result 外壳同时完整保留 HTTP 201 状态码与 X-Provider-Version 响应头
    @GetMapping("/sample/cloud/feign/remote/product/external/entity/{id}")
    ResponseEntity<ProductDetailVO> getProductEntity(@PathVariable("id") Long id);
}
```

**③ 机制原理解析与优先级顺序**：

- **`Optional<T>` / `ResponseEntity<T>` / `HttpEntity<T>` 一等公民支持**：`AtengFeignDecoder` 自动识别包装外层类型：`Optional<T>` 在 HTTP 204、404（`dismiss404=true`）或 `data==null` 时返回 `Optional.empty()` 杜绝 NPE；`ResponseEntity<T>` / `HttpEntity<T>` 剥壳重建并 100% 保留原始状态码与响应头，声明 `ResponseEntity<Result<T>>` 则原样透传。
- **解包五级降序覆盖优先级**：方法级 `@AdaptiveUnwrap` > 类级 `@AdaptiveUnwrap` > `clients.<contextId/name>.adaptive-unwrap` > `adaptive-unwrap.exclude-clients` > `adaptive-unwrap.enabled`。
- **原生基本类型 Null Fail-Fast 与 `void` 校验**：声明 `long`/`int`/`boolean` 等原生基本类型遇到 `data==null`、HTTP 204/404 或空体时立即 Fail-Fast 抛出 `BusinessException`；`decodeVoid()` 确保 `void` 方法遇非 200 同样抛错阻断。

---

## 4. 统一参数格式化、流式透传与全双工压缩防爆

### 4.1 `@SpringQueryMap`、`Pageable` 兼容与时间/`IBaseEnum` 统一格式化

**① 本节专属 YAML 配置 (`application.yml`)**：

```yaml
ateng:
  cloud:
    feign:
      codec:
        format-temporal: true
        date-time-pattern: "yyyy-MM-dd HH:mm:ss"
        date-pattern: "yyyy-MM-dd"
        time-pattern: "HH:mm:ss"
        format-base-enum: true # 自动提取 IBaseEnum#getCode() 序列化传输
```

**② 真实 Sample 场景 Java 代码（摘自 `ProductFeignClient` & `FeignGovernanceController`）**：

```java
// ProductSearchQueryDTO 内含 LocalDateTime startTime、LocalDate bizDate、ProductStatusEnum status (实现 IBaseEnum<Integer>)
@GetMapping("/sample/cloud/feign/remote/product/codec-search")
Map<String, String> searchWithTemporalAndEnum(
        @SpringQueryMap ProductSearchQueryDTO query,
        @RequestParam("statusParam") ProductStatusEnum statusParam,
        @RequestParam("queryTime") LocalDateTime queryTime);
```

**③ 机制原理解析**：

- **`Pageable` 零破坏兼容**：`AtengFeignQueryMapEncoder` 自动探测类路径是否存在 `org.springframework.data.domain.Pageable`——存在时内部委托 `PageableSpringQueryMapEncoder` 保留分页参数平铺，缺失时回退 `BeanQueryMapEncoder`，并在外层统一格式化 POJO 字段及集合/数组中的时间与 `IBaseEnum` 枚举。
- **全参数路径一致**：配套 `AtengFeignFormatterRegistrar` 覆盖 `@RequestParam` 与 `@PathVariable`，消除 Feign 默认 `toString()` 导致 `LocalDateTime` 含 `T` 分隔符或枚举传输名称字符串引起的对端绑定失败。

---

### 4.2 Multipart 上传、二进制流透传与全双工 GZIP/Deflate 防爆压缩

**① 本节专属 YAML 配置 (`application.yml`)**：

```yaml
ateng:
  cloud:
    feign:
      compression:
        request-enabled: false
        response-enabled: false
        min-request-size: 2KB
        mime-types:
          - text/xml
          - application/xml
          - application/json
      clients:
        batch-sync-client:
          request-compression: true # 仅针对大报文批同步客户端启用请求体 GZIP 压缩
```

**② 真实 Sample 场景 Java 代码（摘自 `ProductFeignClient`）**：

```java
@GetMapping(value = "/sample/cloud/feign/remote/product/invoice/download",
        produces = MediaType.APPLICATION_OCTET_STREAM_VALUE)
byte[] downloadInvoice();

@PostMapping(value = "/sample/cloud/feign/remote/product/attachment/upload",
        consumes = MediaType.MULTIPART_FORM_DATA_VALUE)
Result<String> uploadAttachment(@RequestPart("file") MultipartFile file,
                                @RequestParam("description") String description);
```

**③ 机制原理解析**：

- **双层流式豁免（`StreamPassthrough`）**：对 `byte[]`/`InputStream`/`File`/`Resource`/`feign.Response`（含 `ResponseEntity`/`HttpEntity` 嵌套），`AtengFeignLogger` 与 `AtengFeignDecoder` 双层前置豁免，零缓冲、零 JSON 解析无损透传；大文件传输仍遵循架构红线走 S3 预签名 URL 直传。
- **末位精确请求压缩与全双工解压**：`AtengFeignContentGzipEncodingInterceptor` 实现 `Ordered.LOWEST_PRECEDENCE` 确保晚于签名等自定义拦截器执行，持有根 `AtengFeignProperties` 感知热更并执行精确 MIME 匹配（不会将 `application/json+custom` 误判为 `application/json`）；响应协商仅声明 `Accept-Encoding: gzip`，解码层通过 `FeignStreamCompressionSupport` 同时兼容 `gzip` 与 `deflate`（标准 zlib 与 raw RFC 1951），并在解压流外部严格计字节防压缩炸弹。

---

## 5. 全链路双向上下文、零信任边界隔离与入站安全防卫

### 5.1 双向对称上下文（四维、语种、调用源、灰度、事务与白名单头）

**① 本节专属 YAML 配置 (`application.yml`)**：

```yaml
ateng:
  cloud:
    feign:
      context:
        enabled: true
        inbound-enabled: true
        propagate-locale: true
        propagate-origin-service: true
        passthrough-headers:
          - X-Biz-Channel # 仅显式白名单业务头允许跨跳透传（Hop-by-Hop 传输头硬黑名单自动拦截）
        exclude-clients:
          - public-partner-api # 彻底禁止向第三方公网 API 注入任何内部上下文与 Same-Token
      clients:
        external-partner-client:
          propagate-same-token: false # 细粒度屏蔽内网 Same-Token 外泄
```

**② 真实 Sample 场景 Java 代码（摘自 `DiscoveryAndHardeningFeignTest` & `RemoteToleranceProviderController`）**：

```java
// 消费端设置线程上下文后经由服务发现直调下游
MDC.put("traceId", "trace-discovery-2026");
MDC.put("X-Traffic-Tag", "canary-nacos");
UserContextHolder.setUserId("user-discovery-01");
TenantContextHolder.setTenantId("tenant-discovery-01");
LocaleContextHolder.setLocale(Locale.SIMPLIFIED_CHINESE);

Map<String, String> observed = discoveryProductFeignClient.echoGovernanceContext();
// 下游由 FeignContextWebFilter 自动还原 MDC、UserContextHolder、TenantContextHolder、LocaleContextHolder、TrafficContextHolder
```

**③ 机制原理解析与安全边界**：

- **受管标头作用域清洗**：`FeignContextPropagationInterceptor` 仅清洗受管上下文标头中的 `"null"` / 空白 / 控制字符脏值，绝不误删业务自定义头；严格按 `exclude-clients` 及单 Client `propagate-context` / `propagate-same-token` 隔离外部客户端（设置 `propagate-context: false` 时默认联动阻断 `Same-Token` 外泄）。
- **跨模块动态对齐与无损恢复**：通过零强依赖反射桥梁动态读取 `ateng.cloud.traffic.{header-name,enabled,lane-continuity}`，与 `ateng-cloud-traffic` 保持 100% 语义一致；入站使用 `UserContextHolder.capturePrevious()` / `restore(UserSnapshot)` 保护外层 `runWithUser(...)` RunAs 栈，并对称解析 RFC 4647 权重 `Accept-Language` 至 `LocaleContextHolder`，出口 `finally` 块 100% 恢复前态快照。

---

### 5.2 零信任 `Same-Token` 与入站纵深校验（`TraceId` / `TenantId` / 三态 `IgnoreTenant`）

**① 本节专属 YAML 配置 (`application.yml`)**：

```yaml
ateng:
  cloud:
    feign:
      context:
        enabled: true
        check-same-token: true            # 内网微服务生产建议开启零信任强校验
        allow-inbound-ignore-tenant: null # 默认 null（三态 Fail-Closed）：仅 Same-Token 验真通过才允许跳过租户隔离
        exclude-paths:
          - /actuator/**
          - /error
          - /favicon.ico
```

**② 零信任凭据 SPI 扩展 Java 代码**：

引入 `sa-token` 时框架自动装配 `SaTokenSameTokenProvider`（对接 `SaSameUtil`）；若需接入自有网关签名/密钥托管体系，可声明自定义 `@Configuration` 覆盖 `SameTokenProvider` Bean：

```java
@Configuration
public class CustomSameTokenConfiguration {

    @Bean
    public SameTokenProvider customSameTokenProvider(
            @Value("${security.internal.same-token:YOUR_INTERNAL_SAME_TOKEN}") String internalToken) {
        return () -> internalToken;
    }
}
```

**③ 机制原理解析**：

- **三标头零信任 Fail-Closed**：入站兼容 `Same-Token` / `SA-SAME-TOKEN` / `SAME_TOKEN` 三标头及常量时间比对，内置路径穿越/分号矩阵绕过防卫，拒绝时立即返回 HTTP 401 并累加 `ateng.feign.same_token.rejected.total`。
- **入站三道防卫线**：① `X-Trace-Id` 强制检验长度 `<= 64` 与白名单 `[a-zA-Z0-9\-_.:]`，非法值直接丢弃绝不覆盖前置 `TraceFilter` 链路号，缺失时回退提取 W3C `traceparent`；② `X-Tenant-Id` 检出非法字符、`..` 遍历、尾点或多值冲突时直接 Fail-Fast 返回 HTTP 400；③ `X-Ignore-Tenant: true` 默认 Fail-Closed，未通过 `Same-Token` 验真时静默忽略并打印 WARN 告警。

---

## 6. 双层防雪崩重试纪律与单 Client 物理隔离

### 6.1 HC5 禁自动重试 + `AtengFeignRetryer` 防雪崩纪律

**① 本节专属 YAML 配置 (`application.yml`)**：

```yaml
spring:
  cloud:
    loadbalancer:
      retry:
        enabled: false # 强烈建议关闭 LoadBalancer 叠加重试，避免与 Feign 形成双层重试放大

ateng:
  cloud:
    feign:
      httpclient:
        disable-automatic-retries: true # 关闭 HC5 内置 DefaultHttpRequestRetryStrategy（默认 true）
        connection-timeout: 2000ms
        socket-timeout: 5000ms
      retry:
        enabled: true
        period: 100ms
        max-period: 1s
        max-attempts: 2
```

**② 真实 Sample 场景 Java 代码（摘自 `OrderRemoteFeignClient` & `FeignToleranceController`）**：

```java
@FeignClient(name = "retry-client", url = "http://localhost:${test.server.port:8080}")
public interface OrderRemoteFeignClient {

    @PostMapping("/sample/cloud/feign/remote/tolerance/post-timeout")
    String postTimeout(); // POST 读超时严禁重试，对端实际调用严格为 1 次

    @GetMapping("/sample/cloud/feign/remote/tolerance/get-timeout")
    String getTimeout();  // GET 读超时同样零重试防打崩慢服务
}
```

**③ 机制原理解析与 Full Jitter 退避公式**：

- **堵死传输层隐式重试漏洞**：Apache HttpClient 5 默认激活 `DefaultHttpRequestRetryStrategy`，会在 HTTP 429/503 时无视请求方法对 `POST`/`PUT`/`DELETE` 静默重试。Starter 默认调用 `builder.disableAutomaticRetries()` 彻底关闭该隐式行为；同时启动期检测 `spring-retry` 与 LoadBalancer 共存叠加风险并输出 `WARN` 提醒。
- **精准建连重试与防呆**：仅对 `GET`/`HEAD` 且根因为建连失败（`ConnectTimeoutException` / `ConnectException` / `NoRouteToHostException`）执行带 `20ms` 封顶保底时间窗的 Full Jitter 随机抖动重试（非正数退避参数自动安全防呆），并计入 `ateng.feign.retries.total`：

$$\text{upper} = \min(\text{period} \times 1.5^{\text{attempt} - 1}, \text{maxPeriod}), \quad \text{floor} = \min(\min(\text{period} / 2, 20), \text{upper}), \quad \text{interval} = \text{floor} + \text{nextLong}(\text{upper} - \text{floor} + 1)$$

---

### 6.2 运行期占位符 `contextId` 注册表与单 Client 物理隔离

**① 本节专属 YAML 配置 (`application.yml`)**：

```yaml
ateng:
  cloud:
    feign:
      clients:
        isolated-timeout-client:
          connect-timeout: 300ms
          read-timeout: 300ms
        custom-retry-client:
          retry:
            enabled: true
            period: 20ms
            max-period: 80ms
            max-attempts: 3
        slow-call-client:
          slow-call-threshold: 100ms
        external-partner-client:
          propagate-same-token: false
          follow-redirects: false
```

**② 真实 Sample 场景 Java 代码（摘自 `IsolatedTimeoutFeignClient` & `CustomRetryFeignClient`）**：

```java
@FeignClient(name = "isolated-timeout-client", url = "http://localhost:${test.server.port:8080}")
public interface IsolatedTimeoutFeignClient {
    @GetMapping("/sample/cloud/feign/remote/tolerance/slow")
    String slow(); // 300ms 短读超时隔离，快速熔断 800ms 慢下游
}
```

**③ 机制原理解析**：

- **彻底修复 `${...}` 占位符 `contextId` 失配**：`AtengFeignAutoConfiguration` 在 `FeignClientFactoryBean` 初始化同步阶段将 Spring 已完成占位符求值的 `contextId`、`name`、`url` 登记至 `FeignTargetSupport` 运行期注册表，确保解码、重试、日志、防爆、慢调用与外部客户端隔离在动态占位符场景下 100% 精准命中。
- **尊重单 Client 局部 `@FeignClient(configuration = ...)` 定制**：`atengFeignBuilderCustomizer` 不再重复覆写根容器 `Capability` / `Retryer` / `QueryMapEncoder`，既消除 `MicrometerObservationCapability` 双重包装，又完整保留单客户端局部配置类优先级。

---

## 7. HC5 5.3 现代无锁连接池、分级载荷防爆与饥饿预热

### 7.1 Apache HttpClient 5.3 现代连接池、禁重定向防泄密与干净退让

**① 本节专属 YAML 配置 (`application.yml`)**：

```yaml
ateng:
  cloud:
    feign:
      httpclient:
        enabled: true
        pool-concurrency-policy: LAX # 默认 LAX 无全局锁高并发；需全局硬限流时切 STRICT
        pool-reuse-policy: LIFO      # 热连接集中复用，冷连接自然淘汰
        max-connections: 200
        max-connections-per-route: 50
        disable-automatic-retries: true
        follow-redirects: false      # 默认禁 3xx 重定向防 Same-Token 跨跳外泄
        default-keep-alive: 60s
        time-to-live: 900s
        max-idle-time: 60s
        evict-expired-connections: true
        connection-timeout: 2000ms
        connection-request-timeout: 3000ms
        socket-timeout: 5000ms
```

**② 真实 Sample 场景 Java 代码（摘自 `FeignGovernanceController`）**：

```java
@GetMapping("/tolerance/redirect-guard")
public Result<ToleranceResultVO> testRedirectGuard() {
    // 默认 follow-redirects=false 同时同步至 HC5 RequestConfig 与 FeignClientProperties，
    // 遇 HTTP 302 立即中止跨跳并抛出包含排查指引的 BusinessException
    orderRemoteFeignClient.getRedirect302();
    // ...
}
```

**③ 机制原理解析**：

- **HC5 5.3 现代 API 与 `LAX` 并发语义**：采用非弃用的 `ConnectionConfig` 与 `SocketConfig`；默认 `PoolConcurrencyPolicy.LAX`（`LaxConnPool`）按路由无锁限流（其 `getMaxTotal()` 按驱动规范返回 `0`），需要严格全局总连接封顶时设为 `STRICT`；所有非法池参数在启动期即 Fail-Fast。
- **双重同步堵死重定向旁路**：OpenFeign `ApacheHttp5Client` 每次执行都会用 `feign.Request.Options#isFollowRedirects()` 覆写 HC5 `RequestConfig`，Starter 同步将 `follow-redirects` 写入 `FeignClientProperties`（同时支持单 Client 覆盖），确保默认禁重定向 100% 落地。
- **开关关闭零残留**：当 `ateng.cloud.feign.httpclient.enabled=false` 时，`FeignHttpClient5Configuration` 整组条件退让，100% 交还 Spring Cloud OpenFeign 原生连接池装配，同时保留默认 `logger-level` 与 `follow-redirects` 同步。

---

### 7.2 正常响应硬防爆（10MB）与错误体有界截断（1MB）

**① 本节专属 YAML 配置 (`application.yml`)**：

```yaml
ateng:
  cloud:
    feign:
      payload:
        max-response-size: 10MB   # 正常响应超限直接熔断抛出 413 PAYLOAD_TOO_LARGE
        max-error-body-size: 1MB  # HTTP 4xx/5xx 错误体有界截断上限（保真实 HTTP 状态码且防 OOM）
      clients:
        report-query-client:
          max-response-size: 20MB
```

**② 真实 Sample 场景 Java 代码（摘自 `FeignGovernanceController` & `FeignToleranceController`）**：

```java
// 1. 正常响应超 10MB -> 触发 413 PAYLOAD_TOO_LARGE 熔断
orderRemoteFeignClient.largePayload();

// 2. HTTP 500 返回 256KB 超大堆栈 -> 按 max-error-body-size 有界截断，保留真实 500 状态码且不触发 413 掩盖或 OOM
orderRemoteFeignClient.getHuge500();
```

**③ 机制原理解析**：

- **正常响应与错误体分治**：正常 2xx 响应采用严格有界读取（`readBoundedStrict`），超限立即关闭底层流并抛出 `413`；错误响应采用有界截断读取（`readBoundedTruncated`），上限取 `min(max-error-body-size, max-response-size)` 并同样支持 GZIP/Deflate 解压，既防止海量堆栈 OOM 又避免 413 掩盖真实 4xx/5xx 故障码。

---

### 7.3 启动期饥饿预热与每客户端耗时追踪

**① 本节专属 YAML 配置 (`application.yml`)**：

```yaml
ateng:
  cloud:
    feign:
      preheat:
        enabled: true
        clients: [] # 为空预热全部已注册 @FeignClient；显式指定时同步触达对应代理 Bean 并记录耗时
```

**② 真实 Sample 场景 Java 代码（摘自 `SampleFeignApplication`）**：

```java
@SpringBootApplication
@EnableFeignClients
public class SampleFeignApplication {
    public static void main(String[] args) {
        // 单例装配完成后 AtengFeignPreheatListener 自动预热全部 FeignClient 子容器、代理与 HC5 连接池
        SpringApplication.run(SampleFeignApplication.class, args);
    }
}
```

**③ 机制原理解析**：

`AtengFeignPreheatListener` 在预热每个目标客户端时同步触达匹配的 `@FeignClient` 代理 Bean，并留存每客户端预热状态与耗时明细（`PreheatRecord`）供 `/actuator/feignClients` 诊断端点自省。

---

## 8. 因果异常解码、独立慢调用、防爆日志与全景诊断

### 8.1 全量 HTTP 状态码映射与 `AtengFeignResponseInterceptor` 协同

**① 本节专属 YAML 配置 (`application.yml`)**：

```yaml
ateng:
  cloud:
    feign:
      translate-network-exceptions: false # 默认保留原生 RetryableException 供熔断统计
```

**② 真实 Sample 场景 Java 代码（摘自 `FeignGovernanceController`）**：

```java
@GetMapping("/tolerance/http-504")
public Result<ToleranceResultVO> testHttp504() {
    // 对端纯文本 HTTP 504 -> 精准转译为 CommonResultCode.GATEWAY_TIMEOUT (504) 并保留原始 FeignException cause
    orderRemoteFeignClient.getHttp504();
    // ...
}
```

**③ 机制原理解析**：

- **完整状态码表**：`FeignErrorSupport.mapHttpStatusToResultCode` 完整覆盖 `400`/`401`/`403`/`404`/`405`/`406`/`408`/`409`/`412`/`413`/`415`/`422`/`423`/`429`/`501`/`502`/`503`/`504 -> GATEWAY_TIMEOUT`，3xx 响应附带重定向禁用提示。
- **任意 `FallbackFactory` 直接拿到真实 `BusinessException`**：`AtengFeignResponseInterceptor` 在进入 Sentinel 熔断器之前即完成 `DecodeException(BusinessException)` 剥壳；外层 `SentinelProxyBeanPostProcessor` 同步支持 Spring AOP `Advised` 代理，非 Sentinel `AtengFeignInvocationHandlerFactory` 保障 `equals()` 自反性。

---

### 8.2 脱离日志级别的独立慢调用探测与 Micrometer 指标

**① 本节专属 YAML 配置 (`application.yml`)**：

```yaml
ateng:
  cloud:
    feign:
      logger-level: NONE          # 即便关闭通信日志，慢调用 WARN 与指标依然 100% 生效
      slow-call-threshold: 2s
      clients:
        slow-call-client:
          slow-call-threshold: 100ms
```

**② 真实 Sample 场景 Java 代码与慢调用日志输出（摘自 `SlowCallFeignClient`）**：

```java
@FeignClient(name = "slow-call-client", url = "http://localhost:${test.server.port:8080}")
public interface SlowCallFeignClient {

    @GetMapping("/sample/cloud/feign/remote/tolerance/slow-ok")
    String slowOk(); // 下游耗时 180ms 超过单客户端 100ms 阈值，触发独立慢调用告警与指标
}
```

```text
WARN ... SlowCallFeignClient : Feign 慢调用告警: client=slow-call-client, method=SlowCallFeignClient#slowOk(), status=200, elapsed=188ms, threshold=100ms
```

**③ 机制原理解析**：

`AtengFeignMetricsCapability` 在传输层 `Client#execute` 包裹计量耗时，不仅彻底消除 `logger-level=NONE` 或读超时 `IOException` 导致的慢调用监控失明，还通过 `enrich(Logger)` 无状态传递防重标记与 `AtengFeignLogger` 协同，确保每次慢调用严格只打印 1 条 WARN 且只累加 1 次 `ateng.feign.slow.calls.total`。

---

### 8.3 `DEBUG + FULL` 日志防爆守卫与深度脱敏

**① 本节专属 YAML 配置 (`application.yml`)**：

```yaml
ateng:
  cloud:
    feign:
      logger-level: HEADERS # 排障时按需对单 Client 切至 FULL
      logging:
        max-body-length: 4KB
        sensitive-headers:
          - X-Partner-Secret
        mask-query-params: true
        mask-body-fields: true
```

**② 真实 Sample 场景 Java 调用与脱敏截断日志形态（摘自 `ProductFeignClient`）**：

```java
// 对任意标准 FeignClient 透明生效；流式/二进制返回（如 byte[]）在 DEBUG+FULL 下自动免缓冲跳过
ProductDetailVO product = productFeignClient.getProductById(1L);
byte[] invoice = productFeignClient.downloadInvoice();
```

```text
[product-client] ---> GET http://localhost:8080/api/orders?page=1&token=su******99 HTTP/1.1
[product-client] same-token: sa******56
[product-client] {"username":"ateng","password":"My******56","mobile":"13******00"}...(truncated, total 5120 bytes)
```

**③ 机制原理解析**：

OpenFeign 原生在调用 `Decoder` 之前执行 `logger.logAndRebufferResponse`。`AtengFeignLogger` 在 `DEBUG + FULL` 下前置跳过二进制流、压缩响应及超限 `Content-Length` 响应（对 2xx 超限 chunked 文本流触发 413 熔断；对 404 及超限非 2xx 错误体直接跳过预读交由 `AtengFeignErrorDecoder` 按 `max-error-body-size` 有界截断并保留真实故障状态码），彻底堵死开启全量日志击穿 `Payload Guard` 与 `StreamPassthrough` 的隐患；文本响应经脱敏与 `max-body-length` 截断后，仍向解码器还原 100% 原始完整报文。

---

### 8.4 `/actuator/feignClients` 只读全景诊断端点

**① 本节专属 YAML 配置 (`application.yml`)**：

```yaml
management:
  endpoints:
    web:
      exposure:
        include: health,info,metrics,feignClients
```

**② 真实 Sample 场景 Java 编程读取与 HTTP 体验命令（摘自 `FeignGovernanceController`）**：

```java
@GetMapping("/diagnostics")
public Result<Map<String, Object>> diagnostics() {
    FeignClientsEndpoint endpoint = feignClientsEndpointProvider.getIfAvailable();
    return Result.success(endpoint != null ? endpoint.diagnostics() : Map.of("enabled", false));
}
```

```bash
curl -s "http://localhost:8080/actuator/feignClients"
```

**③ 机制原理解析**：

当类路径存在 Spring Boot Actuator 时自动装配 `FeignClientsEndpoint`，只读汇总全局治理配置（含 `httpclient`、`adaptiveUnwrap`、`retry`、`context`、`payload`、`compression`、`logging`、`codec`）、HC5 连接池总/分路由水位、五大治理计数快照、预热明细以及全部已注册 `@FeignClient` 的有效合并配置；所有直连 URL 自动剥离明文 `userInfo` 与查询串，确保零凭据暴露。

---

## 9. 生产环境避坑与排障指南

| 现象 / 报错 | 根本原因分析 | 推荐解决方案 |
| :--- | :--- | :--- |
| 调用外部第三方接口后收到 HTTP 302 报错提示禁止重定向 | 默认开启 `httpclient.follow-redirects=false` 防止跨跳重定向将 `Same-Token`/`Authorization` 外泄 | 确认外部客户端已配 `propagate-same-token: false`（或加入 `context.exclude-clients`），仅在确需跳转的单客户端设置 `clients.<name>.follow-redirects: true` |
| 入站请求返回 HTTP `400` 提示租户标头非法或冲突 | 请求头 `X-Tenant-Id` 含有非法字符、`..` 遍历、尾点或存在多个冲突值 | 检查上游网关与调用方租户 ID 规范（须符合 `^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$` 且单值唯一） |
| 携带 `X-Ignore-Tenant: true` 但下游仍执行了租户过滤 | 默认三态 `allow-inbound-ignore-tenant: null` 遵循 Fail-Closed，未开启或未通过 `Same-Token` 验真时自动拒绝跳过租户隔离 | 生产开启 `context.check-same-token: true` 确保内网受信任链路验真；无网关测试环境可按需显式设 `allow-inbound-ignore-tenant: true` |
| HC5 连接池快照中 `maxTotal` 显示 `0` | 默认启用 HC5 `PoolConcurrencyPolicy.LAX`（`LaxConnPool`），驱动设计无全局锁并按每路由 `max-connections-per-route` 限流 | 属 `LAX` 正常行为；若需严格全局连接总数上限封顶，将 `httpclient.pool-concurrency-policy` 切换为 `STRICT` |
| 第三方接口返回含数字 `code` 的对象（如行政区划码）或自定义 `Result` 扩展字段 | 默认启用 `strict-envelope-match: true` 保护第三方裸 DTO 不被误杀；若自有封装添加了非标准顶层字段需显式登记 | 第三方裸 DTO 无需任何配置即自动保护；自有扩展信封将扩展键加入 `adaptive-unwrap.extra-envelope-fields` |
| 启动日志出现 `[FEIGN-RESILIENCE]` LoadBalancer 与 `spring-retry` 共存告警 | 类路径引入了 `spring-retry` 且开启了 LoadBalancer 默认重试，会与 `AtengFeignRetryer` 形成双层重试放大 | 在配置中显式关闭 `spring.cloud.loadbalancer.retry.enabled: false` |
| `SocketException: Connection reset` 或 `NoHttpResponseException` | 远端因 Keep-Alive 空闲超时关闭物理连接，客户端复用半关连接发送报文 | 保持 `httpclient.max-idle-time` 与 `default-keep-alive`（默认 `60s`）小于云负载均衡/Nginx 保活窗口并开启 `evict-expired-connections: true` |
| `BusinessException: 413` (`PAYLOAD_TOO_LARGE`) | 对端明文响应或 GZIP/Deflate 解压后字节超出当前客户端 `max-response-size` | 检查是否误返回全量无分页数据；合理大报文在 `clients.<name>.max-response-size` 独立放宽，大文件统一改走 S3 预签名直传 |
| 滚动发布首调超时或想核查全部客户端生效配置 | OpenFeign 原生懒加载子容器，或多级隔离配置叠加后需要核验最终生效值 | 确保 `preheat.enabled=true`，并请求 `GET /actuator/feignClients` 查看预热耗时、HC5 连接池水位与所有客户端合并配置 |

---

## 10. 完整 YAML 配置属性清单

```yaml
spring:
  application:
    name: order-service
  cloud:
    loadbalancer:
      retry:
        enabled: false

management:
  endpoints:
    web:
      exposure:
        include: health,info,metrics,feignClients

ateng:
  cloud:
    feign:
      enabled: true
      logger-level: HEADERS
      slow-call-threshold: 2s
      translate-network-exceptions: false
      # 1. Apache HttpClient 5.3 现代高并发连接池底座
      httpclient:
        enabled: true
        pool-concurrency-policy: LAX
        pool-reuse-policy: LIFO
        max-connections: 400
        max-connections-per-route: 100
        disable-automatic-retries: true
        follow-redirects: false
        default-keep-alive: 60s
        disable-ssl-validation: false
        time-to-live: 900s
        max-idle-time: 60s
        evict-idle-connections-interval: 60s
        evict-expired-connections: true
        connection-timeout: 2000ms
        connection-request-timeout: 3000ms
        socket-timeout: 5000ms
      # 2. 严格信封双模自适应契约解包
      adaptive-unwrap:
        enabled: true
        strict-envelope-match: true
        extra-envelope-fields: []
        exclude-clients:
          - third-party-client
      # 3. 全链路双向上下文与零信任纵深防卫
      context:
        enabled: true
        inbound-enabled: true
        check-same-token: true
        allow-inbound-ignore-tenant: null
        propagate-locale: true
        propagate-origin-service: true
        passthrough-headers: []
        exclude-clients:
          - public-partner-api
        exclude-paths:
          - /actuator/**
          - /error
          - /favicon.ico
        filter-order: -2147483548
      # 4. 防雪崩弹性重试纪律
      retry:
        enabled: true
        period: 100ms
        max-period: 1s
        max-attempts: 2
      # 5. 启动期客户端饥饿预热
      preheat:
        enabled: true
        clients: []
      # 6. 响应载荷有界防爆与错误体截断
      payload:
        max-response-size: 10MB
        max-error-body-size: 1MB
      # 7. 全双工 GZIP 传输压缩
      compression:
        request-enabled: false
        response-enabled: false
        min-request-size: 2KB
        mime-types:
          - text/xml
          - application/xml
          - application/json
      # 8. 日志防爆截断与深度脱敏
      logging:
        max-body-length: 4KB
        sensitive-headers: []
        mask-query-params: true
        mask-body-fields: true
        sensitive-body-fields:
          - password
          - passwd
          - pwd
          - secret
          - appSecret
          - clientSecret
          - token
          - accessToken
          - refreshToken
          - sameToken
          - idCard
          - mobile
          - phone
      # 9. 参数统一格式化（时间与 IBaseEnum）
      codec:
        format-temporal: true
        date-time-pattern: "yyyy-MM-dd HH:mm:ss"
        date-pattern: "yyyy-MM-dd"
        time-pattern: "HH:mm:ss"
        format-base-enum: true
      # 10. 单 Client 物理隔离（优先按运行期解析的 contextId 匹配）
      clients:
        payment-service:
          connect-timeout: 2000ms
          read-timeout: 10000ms
          slow-call-threshold: 5s
          max-response-size: 5MB
        external-partner-client:
          propagate-same-token: false
          follow-redirects: false
        inventory-service:
          connect-timeout: 500ms
          read-timeout: 1000ms
          adaptive-unwrap: true
          logger-level: BASIC
          request-compression: false
          retry:
            enabled: true
            period: 50ms
            max-period: 300ms
            max-attempts: 3
```

---

> 配套双模场景体验工程与 1:1 可运行 cURL 全量体验清单请参阅：[sample-cloud-feign README](../ateng-cloud-samples/sample-cloud-feign/README.md)。
