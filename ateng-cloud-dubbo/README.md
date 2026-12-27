# ateng-cloud-dubbo 高性能 RPC 通信与微服务生产治理套件

> 面向企业级高可用分布式生产环境的 Apache Dubbo 3.3 高性能 RPC 通信与微服务治理 Starter，单向锁定并复用 `ateng-boot-bom` 底座，提供 Triple/TCP 多协议端口隔离、七维上下文非破坏性还原、可插拔零信任 `Same-Token` SPI、集群层灰度路由、单引擎 Jakarta 3.0 参数防卫、双协议毫秒级 429 过载保护与 JDK 21+ 有界虚拟线程池、因果保真异常与 Sentinel 零依赖转译、全维度 Micrometer 观测、四态脱敏访问日志及 `/actuator/dubboServices` 只读诊断端点。

---

## 0. 特性与公共 API 全景速查矩阵 (100% 覆盖)

### 0.1 核心类、SPI、指标与端点清单（100% 覆盖全部 53 个公共类）

| 类 / 接口 | 归属包 | 核心职责 | 默认行为 / 装配条件 |
| :--- | :--- | :--- | :--- |
| `AtengDubboAutoConfiguration` | `autoconfigure` | Dubbo 核心通信与治理自动装配总入口：启动期 Fail-Fast 边界校验、最低优先级 `AtengDubboConfigBeanCustomizer` 注入生产基线、默认 `DubboSameTokenProvider` 与 `DubboMetricsManager` 装配、`SerializeSecurityManager` 策略注册及 `ApplicationReadyEvent` 线程池补绑与 `retries > 0` 审计 | `ateng.cloud.dubbo.enabled=true` 且类路径存在 Dubbo 时激活 |
| `AtengDubboActuatorAutoConfiguration` | `autoconfigure` | 只读治理自省端点 `/actuator/dubboServices` 条件自动装配 | 类路径存在 `Endpoint` 与 `AbstractConfig` 且端点启用时激活 |
| `AtengDubboEnvironmentPostProcessor` | `autoconfigure` | 向 Spring 环境以最低优先级预设优雅停机时限与 `qos-enable=false`；总开关为 `false` 时完整短路并标记禁用态 | 通过 `META-INF/spring.factories` 自动生效，原生配置绝对优先 |
| `AtengDubboPropertiesSyncConfiguration` | `autoconfigure` | 无论总开关为 `true`/`false`，启动最早期即无条件同步 `Environment` 与 `enabled=false` 禁用态至 `DubboPropertiesHolder`，防止非 Spring 托管 SPI Filter 逃逸执行 | 优先于 `AtengDubboAutoConfiguration` 无条件生效 |
| `AtengDubboProperties` | `properties` | 强类型根配置属性类（前缀 `ateng.cloud.dubbo`），统管 `timeout`、`retries`、`payload` 及全部治理子域 | 默认启用，超时 `5000ms`、重试 `0`、载荷上限 `16MB` |
| `AtengDubboProtocolProperties` | `properties` | 默认通信协议、暴露端口与序列化算法配置 | 默认 `tri`、`50051`、`fastjson2` |
| `AtengDubboApplicationProperties` | `properties` | 应用级服务发现模式、优雅停机时限与 QoS 端口总控 | 默认 `register-mode=instance`、`shut-wait=15000ms`、`qos-enable=false` |
| `AtengDubboContextProperties` | `properties` | 七维上下文透传、调用源、语种、三态 `ignoreTenant` 门控、白名单附件与出站豁免配置 | 默认 `enabled=true`、`propagate-locale=true`、`propagate-origin-service=true`、`allow-inbound-ignore-tenant=null` |
| `AtengDubboSameTokenProperties` | `properties` | 零信任 `Same-Token` 入站校验、缺失提供器 Fail-Closed 与入站/出站接口白名单配置 | 默认 `enabled=true`、`check=true`、`fail-closed-on-missing-provider=false` |
| `AtengDubboExceptionProperties` | `properties` | 因果异常保真、消费端精细 `RpcException` 转译与不可信 `cause` 递归剥离配置 | 默认 `enabled=true`、`translate-consumer-rpc-exception=false`、`sanitize-untrusted-cause=true` |
| `AtengDubboContractProperties` | `properties` | 双模契约断言、空壳 `Result` 守卫、`Optional` 空返回归一化与豁免接口配置 | 默认 `enabled=true`、`assert-non-null-result=true`、`normalize-null-optional=true` |
| `AtengDubboTrafficProperties` | `properties` | 金丝雀灰度染色标头名、`tag-force` 降级策略与 `provider-tag` 实例标签配置 | 默认 `enabled=true`、`tag-force=false`、`header-name=X-Traffic-Tag` |
| `AtengDubboOverloadProperties` | `properties` | 服务端过载保护线程池大小、零队列、磁盘 jstack 开关及 JDK 21+ 有界虚拟线程池配置 | 默认 `enabled=true`、`threads=200`、`queues=0`、`dump-jstack=false`、`virtual-threads=false`、`virtual-max-concurrency=500` |
| `AtengDubboValidationProperties` | `properties` | 单引擎 Jakarta 3.0 校验开关、容器遍历上限、Consumer 预校验与接口豁免配置 | 默认 `enabled=true`、`max-container-elements=1000`、`validate-on-consumer=false` |
| `AtengDubboSlowCallProperties` | `properties` | 慢调用监测开关、阈值、Consumer/Provider 监测范围与接口豁免配置 | 默认 `enabled=true`、`threshold=3000ms`、`include-consumer=true`、`include-provider=true` |
| `AtengDubboSecurityProperties` | `properties` | Dubbo 生产安全配置容器，挂载反序列化安全子配置 | 默认初始化 |
| `AtengDubboSerializeProperties` | `properties` | 反序列化检查级别（`STRICT`/`WARN`/`DISABLE`）、白名单、黑名单与自动信任深度配置 | 与 `SerializeSecurityManager` 启动期同步 |
| `AtengDubboMetricsProperties` | `properties` | 全维度 Micrometer 指标开关与 `dubbo.rpc.calls` 耗时分布 Timer 开关 | 默认 `enabled=true`、`record-rpc-timer=true` |
| `AtengDubboLoggingProperties` | `properties` | 四态有界脱敏 RPC 访问日志模式、载荷截断上限、敏感字段与包含/排除接口配置 | 默认 `mode=OFF`、`max-payload-length=4KB` |
| `DubboSameTokenProvider` | `spi` | 可插拔零信任凭据签发与验真扩展 SPI 接口 | 支持自定义 Spring Bean 覆盖默认实现 |
| `SaTokenDubboSameTokenProvider` | `spi` | 基于 Sa-Token `SaSameUtil` 的默认零信任凭据提供器实现 | 类路径存在 `SaSameUtil` 且无自定义 Bean 时自动装配 |
| `DubboSameTokenFilter` | `filter` | 零信任 `Same-Token` 双向拦截器：兼容三标头、凭据轮转安全清理、入/出站白名单与验真标记 | 双向激活（`order = -10100`），优先于上下文过滤器执行 |
| `DubboContextPropagationFilter` | `filter` | 七维上下文（含 `X-Origin-Service`、W3C `traceparent` 兜底、租户 400 校验、三态 `ignoreTenant` 门控与白名单附件）双向透传与非破坏性原线程快照还原 | 双向激活（`order = -10000`），`finally` 精准还原 |
| `DubboTrafficTagClusterFilter` | `filter` | 集群层流量染色路由器：在 `TagStateRouter` 前注入标签附件，协同节点层防重复覆盖 | Consumer 集群层激活（`ClusterFilter`, `order = -9800`） |
| `DubboConsumerExceptionClusterFilter` | `filter` | 消费端集群层精细因果转译过滤器（429/413/403/404/504/503/500）与内层 429 过载拆包器 | Consumer 集群层激活（`ClusterFilter`, `order = -9500`），无条件让路原生 `mock` |
| `DubboSlowCallFilter` | `filter` | Unary RPC 同步/异步耗时统计、慢调用 `WARN` 告警及 `dubbo.rpc.calls` / `dubbo.rpc.slow.calls` 打点 | 双向激活（`order = -9200`），豁免 `injvm`、流式与白名单接口 |
| `DubboAccessLogFilter` | `filter` | 四态有界脱敏 RPC 访问日志过滤器（`OFF`/`SUMMARY`/`FULL`/`ON_ERROR_OR_SLOW`） | 双向激活（`order = -9150`），自动跳过 `injvm`/`StreamObserver`/`byte[]` |
| `DubboValidationFilter` | `filter` | 单引擎 Jakarta Validation 3.0 过滤器：支持方法签名标量校验与带容量上限防 DoS 的容器递归校验 | Provider/Consumer 双向注册（`order = -9000`），默认仅 Provider 生效 |
| `DubboTrafficTagFilter` | `filter` | 节点层流量染色与直连兜底过滤器，与集群层 `DubboTrafficTagClusterFilter` 协同清理 | Consumer 节点层激活（`order = -8500`） |
| `DubboContractAssertFilter` | `filter` | 双模契约断言过滤器：非 200 `Result<T>` / 空壳 `Result` / 基本类型 `null` 防卫与 `Optional` 空归一化 | Consumer 端激活（`order = 1000`, SPI `contractAssert`） |
| `AtengDubboExceptionFilter` | `filter` | 服务端因果保真异常过滤器：优先放行 `throws` 声明异常、零依赖转译 Sentinel 限流/授权异常、递归剥离不可信 `cause` 并保留错误码与 `traceId` | Provider 端激活，接管原生 `ExceptionFilter` |
| `DubboOverloadFilter` | `overload` | 线程池过载异常拦截与 429 转译过滤器，内置幂等单一记账并无条件让路原生 `mock` | 双向激活（`order = -9500`） |
| `DubboOverloadHandler` | `overload` | 协议感知线程池拒绝执行处理器：默认关停磁盘 jstack（可选 10 分钟限频异步转储），经典 `dubbo` 抛 `DubboThreadPoolExhaustedException`，Triple 抛 HTTP 429 `HttpStatusException` | 绑定 `overload` 与 `virtual-overload` 线程池 |
| `DubboOverloadThreadPool` | `overload` | 挂载 `DubboOverloadHandler` 并实时向 `DubboMetricsManager` 登记的定长过载保护线程池 | Dubbo `ThreadPool` SPI（`threadpool=overload`） |
| `DubboVirtualOverloadThreadPool` | `overload` | JDK 21+ 有界 `Semaphore` 虚拟线程过载保护池，JDK 17 字节码兼容并自动平滑回退至 `DubboOverloadThreadPool` | Dubbo `ThreadPool` SPI（`threadpool=virtual-overload`） |
| `DubboThreadPoolExhaustedException` | `overload` | 线程池过载受管异常（`RejectedExecutionException` 子类），携带 `poolName` 与幂等记账标记 `counted` | 驱动经典协议 `AllChannelHandler#sendFeedback` 毫秒级快返 |
| `DubboOverloadListener` | `overload` | 监听 Dubbo `ThreadPoolExhaustedEvent` 并维护全局原子拒绝计数与最后触发时间戳 | Dubbo `ThreadPoolExhaustedListener` SPI |
| `DubboOverloadMetrics` | `overload` | 兼容旧版 Bean 契约的线程池指标门面，内部委托统一 `DubboMetricsManager` | 类路径存在 `MeterRegistry` 且指标开启时装配 |
| `DubboMetricsManager` | `metrics` | 100% 类隔离全维度 Micrometer 指标中心：统一管理 RPC 耗时 Timer、慢调用、实时线程池水位、零信任拒绝、校验拒绝、契约失败与异常转译指标，并提供只读内存快照 | 默认装配，无 Micrometer 依赖时仍提供内存快照 |
| `DubboServicesEndpoint` | `actuator` | 只读 `/actuator/dubboServices` 诊断端点：暴露全局摘要、已导出服务、已引用服务（含重试风险）、实时线程池水位、反序列化安全告警、Nacos 共存诊断与 6 大治理计数器 | 由 `AtengDubboActuatorAutoConfiguration` 条件装配 |
| `AbstractDubboTripleExceptionHandler` | `handler` | Triple 协议传输层异常处理器抽象模板，统一总开关/功能开关门控、流式豁免与 `traceId` 提取 | Triple `ExceptionHandler` SPI 基类 |
| `DubboBusinessExceptionHandler` | `handler` | Triple 传输层受管 `BusinessException` 保真回传与不可信 `cause` 清洗处理器 | Triple SPI（`order = -500`） |
| `DubboOverloadExceptionHandler` | `handler` | Triple 传输层 `RejectedExecutionException` 单一记账与 429 转译处理器 | Triple SPI（`order = -490`） |
| `DubboValidationExceptionHandler` | `handler` | Triple 传输层 `ConstraintViolationException` 400 结构化转译与脱敏处理器 | Triple SPI（`order = -480`） |
| `DubboAttachmentSupport` | `support` | 出站附件对称清理、接口通配匹配、服务名解析、`injvm` 判定与 `traceId` 统一解析工具 | 无状态静态辅助类 |
| `DubboContextHeaderSupport` | `support` | `X-Trace-Id` 64 字符清洗、W3C `traceparent` 兜底解析与入站 `X-Tenant-Id` 强防卫工具 | 无状态静态辅助类 |
| `DubboExceptionUtils` | `support` | 双协议过载判定、载荷超限判定、Sentinel 零依赖识别、消费端精细状态码映射、因果链递归白名单扫描与校验违规格式化工具 | 无状态静态辅助类 |
| `DubboMaskingSupport` | `support` | 访问日志与凭据日志脱敏截断引擎（支持自定义敏感字段、环路防卫与大载荷硬截断） | 无状态静态辅助类 |
| `DubboNacosCoexistenceDiagnostics` | `support` | Spring Cloud Nacos Discovery 与 Dubbo 同名共存启动诊断组件，输出脱敏 URL 诊断报告 `CoexistenceReport` | `SmartInitializingSingleton`，离线 `N/A` 与异名零误报 |
| `DubboPropertiesHolder` | `support` | 面向 Dubbo SPI 静态上下文的线程安全配置、环境、SPI 凭据提供器与指标管理器桥接容器 | 由自动装配初始化并在禁用/测试收尾重置 |
| `DubboSeataPropagationSupport` | `support` | Seata 全局事务 `TX_XID` 反射条件探测、双向透传与基于 `BindSnapshot` 的精准还原/解绑桥梁 | 缺失 Seata 时静默短路 |
| `DubboSlowCallMetrics` | `support` | 慢调用 Micrometer 指标兼容门面，委托 `DubboMetricsManager` 统一打点 | 类路径存在 `MeterRegistry` 且慢调用开启时装配 |
| `DubboTrafficPropagationSupport` | `support` | `TrafficContextHolder` 泳道元数据透传、基于 `InboundTrafficSnapshot` 的非破坏性还原与 `ateng.cloud.traffic.*` 配置对齐桥梁 | 缺失 Traffic 模块时自动回落至 MDC |

---

### 0.2 核心声明式注解与 SPI 扩展速查

| 注解 / SPI | 作用目标 | 核心属性与治理语义 | 生产推荐实践 |
| :--- | :--- | :--- | :--- |
| `@DubboReference` | 消费端注入字段 / 方法 | `check = false`（启动期解耦）、`retries = 0`（写接口禁重试铁律）、`timeout = 5000`、`mock = "true"`（原生同包兜底降级） | 保持默认 `retries = 0`，仅对纯读幂等方法按需显式设置 `retries = 1` |
| `@DubboService` | 服务端实现类 | `protocol = "tri"`（或双协议共存）、`version`、`group`、`timeout` | 配合 `register-mode: instance` 发布至应用级服务发现 |
| `DubboSameTokenProvider` | Spring Bean SPI | `getSameToken()`、`isValidSameToken(String)` | 默认自动桥接 Sa-Token；可注册自定义 Bean 对接企业 KMS/mTLS |
| `ThreadPool` SPI | `overload` / `virtual-overload` | `overload` 为定长零队列过载池；`virtual-overload` 为 JDK 21+ 有界虚拟线程过载池 | 常规生产默认 `overload`；JDK 21+ I/O 密集型服务可切换 `virtual-threads: true` |

---

### 0.3 配置属性速查表 (`ateng.cloud.dubbo.*`)

| 配置项 | 类型 | 默认值 | 业务说明 |
| :--- | :--- | :--- | :--- |
| `ateng.cloud.dubbo.enabled` | `boolean` | `true` | 全局核心总开关；设为 `false` 时自动装配、后置处理器与全部自定义过滤器完整短路 |
| `ateng.cloud.dubbo.timeout` | `Duration` | `5000ms` | 全局 RPC 默认调用超时（启动期 Fail-Fast 校验 `(0ms, Integer.MAX_VALUE ms]`） |
| `ateng.cloud.dubbo.retries` | `int` | `0` | 全局默认重试次数（写接口禁重试铁律；`> 0` 输出治理 `WARN`，`< 0` 启动 Fail-Fast） |
| `ateng.cloud.dubbo.payload` | `DataSize` | `16MB` | 单报文载荷硬防爆上限（启动期 Fail-Fast 校验） |
| `ateng.cloud.dubbo.protocol.name` | `String` | `"tri"` | 默认主通信协议（`tri` 或 `dubbo`） |
| `ateng.cloud.dubbo.protocol.port` | `Integer` | `50051` | 默认主协议暴露端口（仅对未声明协议或匹配主协议名的 `ProtocolConfig` 注入，多协议零冲突） |
| `ateng.cloud.dubbo.protocol.serialization` | `String` | `"fastjson2"` | 默认二进制序列化算法 |
| `ateng.cloud.dubbo.application.register-mode` | `String` | `"instance"` | 服务注册模式（仅允许 `instance` / `interface` / `all`，启动期 Fail-Fast 校验） |
| `ateng.cloud.dubbo.application.shut-wait` | `Duration` | `15000ms` | 优雅停机排空等待时限（同步注入 `dubbo.service.shutdown.wait` 与 `shutwait`） |
| `ateng.cloud.dubbo.application.qos-enable` | `Boolean` | `false` | 是否开启 Dubbo 内置 QoS 端口（生产默认关闭以防端口冲突与未授权运维面暴露） |
| `ateng.cloud.dubbo.context.enabled` | `boolean` | `true` | 是否开启七维上下文双向透传与非破坏性快照还原 |
| `ateng.cloud.dubbo.context.propagate-locale` | `boolean` | `true` | 是否双向透传 Spring `LocaleContextHolder` 语种上下文（`Accept-Language`） |
| `ateng.cloud.dubbo.context.propagate-origin-service` | `boolean` | `true` | 出站是否自动注入直接上游调用源服务名（`X-Origin-Service`，取自 `spring.application.name`） |
| `ateng.cloud.dubbo.context.allow-inbound-ignore-tenant` | `Boolean` | `null` | 入站 `X-Ignore-Tenant=true` 三态门控：`null` 仅放行经 `Same-Token` 验真请求、`true` 显式放行、`false` 绝对拒绝 |
| `ateng.cloud.dubbo.context.passthrough-attachments` | `List<String>` | `[]` | 允许跨跳续传的自定义业务 Attachment/Header 白名单（内置安全键与 `dubbo.*` 硬黑名单不可绕过） |
| `ateng.cloud.dubbo.context.exclude-interfaces` | `List<String>` | `[]` | 出站跳过内部上下文透传的接口全限定名/通配列表（防止向外部三方 RPC 泄露上下文） |
| `ateng.cloud.dubbo.same-token.enabled` | `boolean` | `true` | 是否开启零信任 `Same-Token` 双向拦截与凭据透传 |
| `ateng.cloud.dubbo.same-token.check` | `boolean` | `true` | Provider 端是否强制验真 `Same-Token`（非法或缺失直接 401 阻断） |
| `ateng.cloud.dubbo.same-token.fail-closed-on-missing-provider` | `boolean` | `false` | 开启 `check=true` 但缺失 Sa-Token 与自定义 `DubboSameTokenProvider` 时是否 Fail-Closed 强拒 401 |
| `ateng.cloud.dubbo.same-token.exclude-interfaces` | `List<String>` | `[]` | 豁免 Provider 端入站强校验的接口全限定名/通配列表 |
| `ateng.cloud.dubbo.same-token.exclude-outbound-interfaces` | `List<String>` | `[]` | 消费端出站跳过自动注入 `Same-Token` 的接口全限定名/通配列表（防向外部服务泄密） |
| `ateng.cloud.dubbo.exception.enabled` | `boolean` | `true` | 是否启用服务端因果保真异常过滤器与未知异常防反序列化转译 |
| `ateng.cloud.dubbo.exception.translate-consumer-rpc-exception` | `boolean` | `false` | 消费端无有效原生 `mock` 时是否将底层 `RpcException` 精细因果转译为 429/413/403/404/504/503/500 |
| `ateng.cloud.dubbo.exception.sanitize-untrusted-cause` | `boolean` | `true` | 是否递归校验并剥离非安全包前缀的第三方 `cause`/`suppressed` 并在消息附加 `[cause=<SimpleName>]` |
| `ateng.cloud.dubbo.exception.trusted-cause-packages` | `List<String>` | `[]` | 额外允许保留在异常 `cause` 中的受信任包前缀列表 |
| `ateng.cloud.dubbo.contract.enabled` | `boolean` | `true` | 是否启用双模契约断言与基本类型防拆箱 NPE 守卫 |
| `ateng.cloud.dubbo.contract.assert-non-null-result` | `boolean` | `true` | 返回类型为 `Result<T>` 且远端返回 `null` 空壳时是否断言抛出 `BusinessException` |
| `ateng.cloud.dubbo.contract.normalize-null-optional` | `boolean` | `true` | 返回类型为 `Optional<T>` 且远端返回 `null` 时是否归一化为 `Optional.empty()` |
| `ateng.cloud.dubbo.contract.exclude-interfaces` | `List<String>` | `[]` | 豁免双模契约断言的接口全限定名/通配列表 |
| `ateng.cloud.dubbo.traffic.enabled` | `boolean` | `true` | 是否启用集群层与节点层流量染色标签路由 |
| `ateng.cloud.dubbo.traffic.tag-force` | `boolean` | `false` | 标签路由是否强隔离（`false` 无灰度节点时平滑降级至基线；`true` 严格隔离报错） |
| `ateng.cloud.dubbo.traffic.header-name` | `String` | `"X-Traffic-Tag"` | 流量染色标头与 MDC 键名（自动协同 `ateng.cloud.traffic.*` 配置） |
| `ateng.cloud.dubbo.traffic.provider-tag` | `String` | `null` | 当前 Provider 实例静态灰度标签（同步注入 `ProviderConfig.setTag`，不覆写原生 `dubbo.provider.tag`） |
| `ateng.cloud.dubbo.overload.enabled` | `boolean` | `true` | 是否启用双协议服务端线程池过载保护与 429 转译 |
| `ateng.cloud.dubbo.overload.metrics-enabled` | `boolean` | `true` | 兼容旧开关：是否导出过载与线程池指标至 Micrometer（与 `metrics.enabled` 联动） |
| `ateng.cloud.dubbo.overload.threads` | `Integer` | `200` | `overload` 定长过载线程池工作线程数 |
| `ateng.cloud.dubbo.overload.queues` | `Integer` | `0` | `overload` 线程池队列容量（默认 `0` 零队列快速失败） |
| `ateng.cloud.dubbo.overload.dump-jstack` | `boolean` | `false` | 触发过载时是否以 10 分钟限频异步转储线程栈至临时目录（默认关闭防磁盘 I/O 抖动） |
| `ateng.cloud.dubbo.overload.virtual-threads` | `boolean` | `false` | 是否启用 JDK 21+ 有界虚拟线程过载池（`virtual-overload`；JDK 17 自动平滑回退至 `overload`） |
| `ateng.cloud.dubbo.overload.virtual-max-concurrency` | `Integer` | `500` | 有界虚拟线程过载池 `Semaphore` 并发许可上限 |
| `ateng.cloud.dubbo.validation.enabled` | `boolean` | `true` | 是否开启单引擎 Jakarta Validation 3.0 参数防卫 |
| `ateng.cloud.dubbo.validation.max-container-elements` | `int` | `1000` | 单次调用集合/Map/数组级联递归校验最大元素总数上限（`0` 表示不限制，防 CPU DoS） |
| `ateng.cloud.dubbo.validation.validate-on-consumer` | `boolean` | `false` | 是否在消费端出站前同步执行参数预校验，提前拦截非法入参节省网络开销 |
| `ateng.cloud.dubbo.validation.exclude-interfaces` | `List<String>` | `[]` | 豁免参数校验防卫的接口全限定名/通配列表 |
| `ateng.cloud.dubbo.slow-call.enabled` | `boolean` | `true` | 是否开启慢调用监测、`WARN` 告警与 `dubbo.rpc.slow.calls` 打点 |
| `ateng.cloud.dubbo.slow-call.threshold` | `Duration` | `3000ms` | 慢调用判定耗时阈值（`0` 或负数时关闭） |
| `ateng.cloud.dubbo.slow-call.include-consumer` | `boolean` | `true` | 是否在 Consumer 端执行慢调用监测 |
| `ateng.cloud.dubbo.slow-call.include-provider` | `boolean` | `true` | 是否在 Provider 端执行慢调用监测 |
| `ateng.cloud.dubbo.slow-call.exclude-interfaces` | `List<String>` | `[]` | 豁免慢调用告警与计数的接口全限定名/通配列表 |
| `ateng.cloud.dubbo.metrics.enabled` | `boolean` | `true` | 是否开启全维度 Micrometer 指标注册 |
| `ateng.cloud.dubbo.metrics.record-rpc-timer` | `boolean` | `true` | 是否采集按 `side/service/method/outcome` 低基数打标的 `dubbo.rpc.calls` Timer |
| `ateng.cloud.dubbo.logging.mode` | `Mode` | `OFF` | RPC 访问日志模式：`OFF` / `SUMMARY` / `FULL` / `ON_ERROR_OR_SLOW` |
| `ateng.cloud.dubbo.logging.max-payload-length` | `DataSize` | `4KB` | 访问日志单入参/出参序列化摘要最大长度上限（超长自动截断防爆盘） |
| `ateng.cloud.dubbo.logging.sensitive-fields` | `List<String>` | `[]` | 追加需要脱敏掩码的敏感字段名列表（与内置密码/令牌/手机/身份证等规则合并） |
| `ateng.cloud.dubbo.logging.include-interfaces` | `List<String>` | `[]` | 仅对命中的接口全限定名/通配模式输出访问日志（为空表示不限） |
| `ateng.cloud.dubbo.logging.exclude-interfaces` | `List<String>` | `[]` | 豁免输出访问日志的接口全限定名/通配列表 |
| `ateng.cloud.dubbo.security.serialize.check-status` | `String` | `null` | 反序列化安全检查级别（`STRICT` / `WARN` / `DISABLE`，留空沿用 Dubbo 默认） |
| `ateng.cloud.dubbo.security.serialize.allow-packages` | `List<String>` | `[]` | 允许反序列化的自定义业务包路径或精确类名白名单（包路径自动规范化尾随 `.`） |
| `ateng.cloud.dubbo.security.serialize.disallow-packages` | `List<String>` | `[]` | 显式禁止反序列化的高危包路径或精确类名黑名单 |
| `ateng.cloud.dubbo.security.serialize.auto-trust-serialize-class` | `Boolean` | `null` | 是否自动信任 RPC 接口签名直接引用的参数与返回值类型 |
| `ateng.cloud.dubbo.security.serialize.trust-serialize-class-level` | `Integer` | `null` | 自动信任类扫描最大递归层级 |

---

### 0.4 上下文标头、Micrometer 指标与只读诊断端点字典

#### 1. 跨进程标准标头与附件契约

| 标头 / Attachment 键 | 来源常量 / 配置 | 语义与流转防线 | 脱敏与清理策略 |
| :--- | :--- | :--- | :--- |
| `X-Trace-Id` / `traceId` / `traceparent` | `MessageHeaderConstants.TRACE_ID` | 全链路追踪标识，入站执行 64 字符清洗，缺失时自动从 W3C `traceparent` 兜底提取 | 明文透传，`finally` 还原原线程 MDC |
| `X-User-Id` | `MessageHeaderConstants.USER_ID` | 当前用户标识，出站从 `UserContextHolder` 提取，入站还原 | 原始透传，`finally` 非破坏性还原 |
| `X-Tenant-Id` | `MessageHeaderConstants.TENANT_ID` | 当前多租户标识，入站强校验空白/超长/控制字符，非法直接 400 Fail-Fast | 原始透传，`finally` 非破坏性还原 |
| `X-Ignore-Tenant` | `MessageHeaderConstants.IGNORE_TENANT` | 忽略多租户标记，入站受 `allow-inbound-ignore-tenant` 三态门控（默认仅放行经 `Same-Token` 验真请求） | 原始透传，`finally` 非破坏性还原 |
| `Accept-Language` | `DubboContextPropagationFilter.ACCEPT_LANGUAGE` | Spring `LocaleContextHolder` BCP-47 语种标签，兼容单标签与多权重列表解析 | 原始透传，`finally` 还原原 `LocaleContext` |
| `X-Origin-Service` | `DubboContextPropagationFilter.ORIGIN_SERVICE` | 直接上游调用方服务名（取自 `spring.application.name`），供审计与访问日志溯源 | 明文透传，`finally` 清理 |
| `X-Traffic-Tag` / `X-Traffic-Lane` / `X-Traffic-Rule` | `DubboTrafficPropagationSupport` | 流量染色、隔离泳道与命中规则，集群层自动映射至 Dubbo `TagStateRouter` | 原始透传，`finally` 按快照还原 |
| `TX_XID` / `tx_xid` | `DubboSeataPropagationSupport.TX_XID` | Seata 全局分布式事务 ID，按入站前 `BindSnapshot` 对称绑定与解绑/还原 | 内部透传，`finally` 对称还原 |
| `Same-Token` / `SA-SAME-TOKEN` / `SAME_TOKEN` | `DubboSameTokenFilter` | 零信任内部受信凭据，三标头兼容、凭据轮转安全清理与出站白名单防泄密 | **日志严格掩码，出口仅清框架自动注入值** |
| 自定义 `passthrough-attachments` | `ateng.cloud.dubbo.context.passthrough-attachments` | 白名单业务附件续传（自动桥接当前 Servlet 请求头），硬黑名单拦截 `Authorization`/`Cookie`/`Same-Token`/`dubbo.*` 等高危键 | 出站按白名单注入并在出口对称清理 |

#### 2. Micrometer 统一指标与 Actuator 端点

| 指标名 / 端点路径 | 类型 | 维度标签 (Tags) | 观测语义 |
| :--- | :--- | :--- | :--- |
| `dubbo.rpc.calls` | `Timer` | `side`, `service`, `method`, `outcome` | 全量 Unary RPC 耗时分布与调用吞吐 |
| `dubbo.rpc.slow.calls` | `Counter` | `side`, `service`, `method`, `outcome` | 达到或超过 `slow-call.threshold` 的慢调用累计次数 |
| `dubbo.threadpool.active` / `size` / `core` / `max` / `queue.size` / `completed` | `Gauge` | `pool`（虚拟池附带 `type=virtual`） | 实时登记的 Provider 平台线程池与有界虚拟线程过载池活跃/容量/排队/完成水位 |
| `dubbo.threadpool.reject` | `FunctionCounter` | 无 | Provider 线程池（含虚拟线程过载池）触发过载拒绝累计次数（严格单一记账） |
| `dubbo.rpc.same_token.rejected` | `Counter` | `reason` | 零信任 `Same-Token` 校验拦截次数（`missing` / `invalid` / `no_provider` / `provider_error`） |
| `dubbo.rpc.validation.rejected` | `Counter` | `side`, `service`, `method` | 单引擎 Jakarta Validation 参数校验拦截次数 |
| `dubbo.rpc.contract.assert.failures` | `Counter` | `service`, `method`, `reason` | 双模契约断言拦截次数（`non_200` / `null_result` / `null_primitive`） |
| `dubbo.rpc.exception.translated` | `Counter` | `side`, `type` | 服务端与消费端异常因果转译与不可信 `cause` 清洗次数 |
| `GET /actuator/dubboServices` | 只读端点 | 无 | 聚合展示 `summary`、`exportedServices`、`referredServices`、`threadPools`、`serializeSecurity`、`nacosCoexistence` 与 `governanceCounters` |

---

## 1. 模块定位与 Maven 坐标

`ateng-cloud-dubbo` 定位为 `ateng-cloud` 体系下的高性能微服务 RPC 底座，解决传统 Dubbo 落地中常见的多协议端口冲突、节点级标签路由失效、双重校验开销、线程池过载挂起至超时、三方异常反序列化崩溃、上下文线程污染与内网裸端口穿透等生产顽疾。

```xml
<dependency>
    <groupId>io.github.atengk</groupId>
    <artifactId>ateng-cloud-dubbo</artifactId>
</dependency>
```

> [!TIP]
> 依赖版本由 `ateng-cloud-bom` 与父工程根 `pom.xml` 集中纳管，业务微服务无需声明 `<version>`。如需暴露 `/actuator/dubboServices` 诊断端点与 Prometheus 指标，按需引入 `spring-boot-starter-actuator` 即可自动点亮。

---

## 2. 核心架构、拦截器链顺序与微服务 RPC 拓扑

模块按“消费端集群路由层 → 消费端节点拦截层 → Triple/TCP 协议传输层 → 服务端节点拦截层 → 过载保护执行器”分层编排，所有过滤器的激活顺序与职责边界正交清晰：

```mermaid
flowchart TD
    subgraph ClientLayer["客户端 / 网关接入层"]
        GW["ateng-cloud-gateway / 外部 HTTP 请求"]
    end

    subgraph ConsumerLayer["Dubbo 消费端 (Web 接入层)"]
        CTRL["DubboTradeConsumerController / DubboGovernanceConsumerController"]

        subgraph ClusterFilters["Consumer 集群层 (ClusterFilter)"]
            CF_TAG["DubboTrafficTagClusterFilter (-9800 TagStateRouter 前置染色)"]
            CF_EXC["DubboConsumerExceptionClusterFilter (-9500 精细转译 / 429 拆包)"]
        end

        subgraph NodeConsumerFilters["Consumer 节点层 (Filter)"]
            C_SAME["DubboSameTokenFilter (-10100 出站凭据注入)"]
            C_CTX["DubboContextPropagationFilter (-10000 七维上下文注入)"]
            C_OVL["DubboOverloadFilter (-9500 429 过载识别 / 让路 mock)"]
            C_SLOW["DubboSlowCallFilter (-9200 Timer + 慢调用计时)"]
            C_LOG["DubboAccessLogFilter (-9150 四态脱敏访问日志)"]
            C_VAL["DubboValidationFilter (-9000 可选消费端预校验)"]
            C_TAG["DubboTrafficTagFilter (-8500 直连染色协同)"]
            C_CON["DubboContractAssertFilter (1000 双模契约 / Optional 归一化)"]
        end
    end

    subgraph TransportLayer["Triple (HTTP/2) 与 Classic TCP 多协议传输层"]
        NET["tri://host:50051 或 dubbo://host:20880 | Fastjson2 JSONB | 16MB 载荷防爆"]
    end

    subgraph ProviderLayer["Dubbo 服务提供端 (RPC 执行层)"]
        POOL["DubboOverloadThreadPool / DubboVirtualOverloadThreadPool (毫秒级 429 拒绝)"]

        subgraph NodeProviderFilters["Provider 节点层 (Filter)"]
            P_SAME["DubboSameTokenFilter (-10100 零信任 401 验真)"]
            P_CTX["DubboContextPropagationFilter (-10000 七维还原 + finally 恢复)"]
            P_OVL["DubboOverloadFilter (-9500 429 过载转译)"]
            P_SLOW["DubboSlowCallFilter (-9200 Timer + 慢调用告警)"]
            P_LOG["DubboAccessLogFilter (-9150 四态脱敏访问日志)"]
            P_VAL["DubboValidationFilter (-9000 单引擎标量与有界容器校验)"]
            P_EXC["AtengDubboExceptionFilter (throws 优先 / Sentinel 转译 / 因果清洗)"]
        end

        BIZ["TradeBillingDubboServiceImpl / UserRpcServiceImpl"]
    end

    GW --> CTRL --> CF_TAG --> CF_EXC --> C_SAME --> C_CTX --> C_OVL --> C_SLOW --> C_LOG --> C_VAL --> C_TAG --> C_CON --> NET
    NET --> POOL --> P_SAME --> P_CTX --> P_OVL --> P_SLOW --> P_LOG --> P_VAL --> P_EXC --> BIZ
```

---

## 3. Triple 多协议基线、双模契约与 Optional 归一化

### 3.1 Triple 现代协议、多协议端口隔离与 QoS 生产关停

```yaml
# 本节专属 YAML 配置 (application.yml)
dubbo:
  application:
    name: sample-cloud-dubbo
    register-mode: instance        # 应用级服务发现注册模式
  protocol:
    name: tri                      # 现代原生 Triple (HTTP/2) 协议
    port: 50051                    # 默认主协议端口
    serialization: fastjson2       # Fastjson2 JSONB 二进制序列化
  consumer:
    check: false                   # 启动期不强检 Provider 在线状态
    direct-url: tri://127.0.0.1:50051

ateng:
  cloud:
    dubbo:
      enabled: true
      timeout: 5000ms              # 默认 RPC 调用超时（启动期强校验）
      retries: 0                   # 写请求禁重试防雪崩铁律
      application:
        register-mode: instance
        qos-enable: false          # 默认关停内置 QoS 22222 端口，防容器端口冲突与运维面暴露
```

面向高频交易结算与治理的 RPC 契约定义（提取自 `sample-cloud-dubbo`）：

```java
package io.github.atengk.cloud.sample.dubbo.api;

import io.github.atengk.boot.core.model.Result;
import io.github.atengk.cloud.sample.dubbo.model.TradeBillingRequest;
import io.github.atengk.cloud.sample.dubbo.model.TradeBillingResult;
import jakarta.validation.Valid;

/**
 * 高频交易撮合与结算 Dubbo RPC 契约接口
 */
public interface TradeBillingDubboService {

    /**
     * 单笔同步结算（原生强类型 POJO 契约）
     */
    TradeBillingResult settlePojo(@Valid TradeBillingRequest request);

    /**
     * 单笔包装结算（Result 强契约返回，由消费端 DubboContractAssertFilter 自动断言成功状态）
     */
    Result<TradeBillingResult> settleResult(@Valid TradeBillingRequest request);

    /**
     * 模拟结算失败（返回 Result.fail，触发消费端自动断言并转换为 BusinessException）
     */
    Result<TradeBillingResult> settleFailedResult(@Valid TradeBillingRequest request);
}
```

**核心机制与微服务边界防御**：
- **多协议端口物理隔离**：同时配置 `tri` 与经典 TCP `dubbo` 多协议共存时，`AtengDubboConfigBeanCustomizer` 仅当 `ProtocolConfig` 未指定协议名或匹配 `ateng.cloud.dubbo.protocol.name` 时才注入默认端口 `50051`，彻底避免多协议绑定同一端口触发 `BindException`；
- **原生配置绝对优先**：用户显式配置的 `dubbo.application.register-mode`、`dubbo.application.qos-enable`、`dubbo.protocol.name` 优先级始终高于框架默认值；
- **Nacos 同名共存主动诊断**：当 HTTP 侧与 Dubbo 应用同名注册至 Nacos 且使用 `instance`/`all` 模式但未开启非 HTTP 纯 Dubbo 实例剥离防线时，`DubboNacosCoexistenceDiagnostics` 主动打印 `WARN` 引导修复（离线 `N/A` 与异名零误报）。

---

### 3.2 原生 POJO 与统一 Result 双模契约调用

```yaml
# 本节专属 YAML 配置 (application.yml)
ateng:
  cloud:
    dubbo:
      contract:
        enabled: true                 # 开启消费端双模契约断言与基本类型防拆箱 NPE 守卫
        assert-non-null-result: true  # 远端返回 null 空壳 Result 时自动抛出 BusinessException
        normalize-null-optional: true # 远端对 Optional<T> 契约返回 null 时归一化为 Optional.empty()
        exclude-interfaces: []        # 需要原始透传非 200 Result 的桥接接口白名单
```

从 `sample-cloud-dubbo` 提取的业务与治理双模消费示例：

```java
package io.github.atengk.cloud.sample.dubbo.controller;

import io.github.atengk.boot.core.model.Result;
import io.github.atengk.cloud.sample.dubbo.api.TradeBillingDubboService;
import io.github.atengk.cloud.sample.dubbo.api.UserRpcService;
import io.github.atengk.cloud.sample.dubbo.model.TradeBillingRequest;
import io.github.atengk.cloud.sample.dubbo.model.TradeBillingResult;
import io.github.atengk.cloud.sample.dubbo.model.UserVO;
import jakarta.validation.Valid;
import org.apache.dubbo.config.annotation.DubboReference;
import org.springframework.web.bind.annotation.*;

import java.util.Optional;

@RestController
@RequestMapping("/sample/cloud/dubbo")
public class DubboContractUsageExample {

    @DubboReference(url = "${dubbo.consumer.direct-url:${dubbo.test.reference.url:tri://127.0.0.1:50051}}", check = false)
    private TradeBillingDubboService tradeBillingDubboService;

    @DubboReference(url = "${dubbo.consumer.direct-url:${dubbo.test.reference.url:tri://127.0.0.1:50051}}", check = false)
    private UserRpcService userRpcService;

    /**
     * 模式一：原生强类型 POJO 返回（零拆包损耗）
     */
    @PostMapping("/trade/settle/pojo")
    public Result<TradeBillingResult> settlePojo(@RequestBody @Valid TradeBillingRequest request) {
        return Result.success(tradeBillingDubboService.settlePojo(request));
    }

    /**
     * 模式二：统一 Result<T> 契约（非 200 状态码或 null 空壳自动转译为携带 traceId 的 BusinessException）
     */
    @PostMapping("/trade/settle/result")
    public Result<TradeBillingResult> settleResult(@RequestBody @Valid TradeBillingRequest request) {
        return tradeBillingDubboService.settleResult(request);
    }

    /**
     * Optional<T> 存量契约空返回安全兜底（远端返回 null 时自动归一化为 Optional.empty()）
     */
    @GetMapping("/governance/optional-user")
    public Result<UserVO> testOptionalUser(@RequestParam(defaultValue = "0") Long id) {
        Optional<UserVO> optional = userRpcService.findOptionalUser(id);
        return Result.success(optional.orElse(null));
    }
}
```

**核心机制与微服务边界防御**：
- **基本类型防拆箱 NPE**：声明返回 `int`/`long`/`boolean` 等非 `void` 基本类型但远端返回 `null` 时，`DubboContractAssertFilter` 在代理拆箱前直接拦截并抛出受管 `BusinessException`，同时累加 `dubbo.rpc.contract.assert.failures`；
- **`Optional<T>` 序列化最佳实践警示**：`java.util.Optional` 未实现 `java.io.Serializable`，在 Dubbo 3 默认开启 `checkSerializable=true` 的严格序列化检查下，远端直接返回非空 `Optional.of(vo)` 会触发 `SerializationException`；**生产 RPC 契约强烈建议直接返回强类型 POJO 或 `Result<T>`**，`normalize-null-optional=true` 定位为存量 `Optional` 契约返回 `null` 时的防 NPE 安全网。

---

## 4. 全链路七维上下文、Seata 事务与集群层灰度路由

### 4.1 七维上下文非破坏性还原、三态租户防卫与白名单附件透传

```yaml
# 本节专属 YAML 配置 (application.yml)
ateng:
  cloud:
    dubbo:
      context:
        enabled: true                    # 激活七维上下文双向透传与非破坏性快照还原
        propagate-locale: true           # 双向透传 Spring LocaleContextHolder (Accept-Language)
        propagate-origin-service: true   # 出站自动注入 X-Origin-Service (spring.application.name)
        allow-inbound-ignore-tenant: null # 三态门控：null 仅放行经 Same-Token 验真请求；true 放行；false 拒绝
        passthrough-attachments:         # 允许跨跳续传的自定义业务标头白名单
          - X-Biz-Channel
        exclude-interfaces: []           # 跳过内部上下文透传的外部三方 RPC 接口白名单
```

从 `sample-cloud-dubbo` 提取的上下文探测示例：

```java
package io.github.atengk.cloud.sample.dubbo.controller;

import io.github.atengk.boot.core.context.TenantContextHolder;
import io.github.atengk.boot.core.context.UserContextHolder;
import io.github.atengk.boot.core.model.Result;
import io.github.atengk.cloud.dubbo.filter.DubboContextPropagationFilter;
import io.github.atengk.cloud.sample.dubbo.api.TradeBillingDubboService;
import org.slf4j.MDC;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

@RestController
@RequestMapping("/sample/cloud/dubbo/trade")
public class DubboTradeContextExample {

    private TradeBillingDubboService tradeBillingDubboService;

    @GetMapping("/context/probe")
    public Result<Map<String, String>> probeContext(
            @RequestHeader(value = "X-Traffic-Tag", required = false) String trafficTag,
            @RequestHeader(value = "X-User-Id", required = false) String userId,
            @RequestHeader(value = "X-Tenant-Id", required = false) String tenantId) {

        if (userId != null && !userId.isBlank()) {
            UserContextHolder.setUserId(userId);
        }
        if (tenantId != null && !tenantId.isBlank()) {
            TenantContextHolder.setTenantId(tenantId);
        }
        if (trafficTag != null && !trafficTag.isBlank()) {
            MDC.put(DubboContextPropagationFilter.TRAFFIC_TAG, trafficTag);
        }

        try {
            // 下游自动还原 traceId / userId / tenantId / ignoreTenant / locale / originService / trafficTag
            return Result.success(tradeBillingDubboService.getProviderContext());
        } finally {
            UserContextHolder.clear();
            TenantContextHolder.clear();
            MDC.remove(DubboContextPropagationFilter.TRAFFIC_TAG);
        }
    }
}
```

**核心机制与微服务边界防御**：
- **七维快照非破坏性还原**：Provider 入站前记录原线程 `MDC`、`UserContextHolder`、`TenantContextHolder`、`ignoreTenant`、`LocaleContextHolder`、`TrafficContextHolder` 与 Seata `RootContext` 完整快照，出口 `finally` 按快照精确恢复原值（而非粗暴全清），彻底杜绝 Netty 线程复用脏读与 `injvm` 嵌套调用外层上下文被误抹除；
- **纵深安全防卫**：入站强制校验 `X-Tenant-Id`（拒绝空白、超长或控制字符，立即 400 Fail-Fast），对 `X-Trace-Id` 执行 64 字符清洗并支持 W3C `traceparent` 自动兜底提取；`X-Ignore-Tenant=true` 默认仅在同次调用通过 `DubboSameTokenFilter` 验真后才允许生效，彻底阻断伪造越权绕过多租户隔离；
- **硬黑名单守护白名单续传**：`passthrough-attachments` 自动桥接当前 Servlet 请求头，但硬黑名单永久禁止续传 `Authorization`、`Cookie`、`Same-Token`、`X-Ignore-Tenant` 及所有 `dubbo.*` 内部传输键。

---

### 4.2 Seata 全局分布式事务 XID 状态对称穿透

```yaml
# 本节专属 YAML 配置：无需额外开关，自动跟随 context.enabled 生效
ateng:
  cloud:
    dubbo:
      context:
        enabled: true # 类路径存在 Seata RootContext 时自动启用 XID 穿透与 BindSnapshot 对称还原
```

```java
// 消费端处于 Seata 全局分布式事务中
String globalXid = "192.168.1.50:8091:8877665544";
RootContext.bind(globalXid);
try {
    // DubboSeataPropagationSupport 自动将 XID 注入 TX_XID Attachment 穿透至 Provider
    tradeBillingDubboService.settlePojo(request);
} finally {
    RootContext.unbind();
}
```

**核心机制与微服务边界防御**：
- **基于 `BindSnapshot` 的精准还原**：服务端入站时记录原线程既有 XID 状态；若入站前后发生变化，出口 `finally` 精准解绑或恢复原 XID，严防全局事务上下文泄露或误解绑外层嵌套事务；未引入 Seata 时零异常静默短路。

---

### 4.3 集群层 `DubboTrafficTagClusterFilter` 与金丝雀灰度平滑降级

```yaml
# 本节专属 YAML 配置 (application.yml)
ateng:
  cloud:
    dubbo:
      traffic:
        enabled: true           # 开启集群层前置流量染色与标签路由
        tag-force: false        # 默认 false：灰度节点不可用时平滑降级至基线；true：严格隔离报错
        header-name: X-Traffic-Tag
        provider-tag: canary-v2 # 可选：为灰度部署的 Provider 节点自动注入 ProviderConfig.setTag("canary-v2")
```

```java
// 设置当前线程灰度标签与泳道元数据
TrafficContextHolder.setContext(TrafficContext.of("canary-v2", "trade-lane-01", "rule-vip-trade"));
try {
    // 集群层 DubboTrafficTagClusterFilter (-9800) 在 TagStateRouter 执行前注入 dubbo.tag=canary-v2
    // 若集群无 canary-v2 节点且 tag-force=false，自动弹性回退至基线节点响应
    tradeBillingDubboService.settlePojo(request);
} finally {
    TrafficContextHolder.clear();
}
```

**核心机制与微服务边界防御**：
- **真正打通真实 Nacos 注册中心路由**：普通节点级 `Filter` 在 Dubbo 路由选址之后执行，无法影响真实注册中心下 `TagStateRouter` 的决策；新增集群层 `DubboTrafficTagClusterFilter`（`ClusterFilter`, `order = -9800`）在路由选址前即注入 `CommonConstants.TAG_KEY` 与 `Constants.FORCE_USE_TAG`，并通过 `CLUSTER_INJECTED_ROUTE_ATTR` 与节点层 `DubboTrafficTagFilter` 协同防重复覆盖，已在真实 Nacos 集群 `local` 双模回归中验证通过。

---

## 5. 零信任 Same-Token SPI 防穿透与反序列化纵深安全

### 5.1 零信任 `Same-Token` 防穿透与可插拔 `DubboSameTokenProvider` SPI

```yaml
# 本节专属 YAML 配置 (application.yml)
ateng:
  cloud:
    dubbo:
      same-token:
        enabled: true                         # 开启零信任 Same-Token 双向拦截
        check: true                           # Provider 端强制 401 验真
        fail-closed-on-missing-provider: false # 缺失 Sa-Token 且无自定义 SPI 时是否强拒 401（生产强安全可设 true）
        exclude-interfaces:                   # 豁免入站强校验的开放接口白名单
          - "*OpenHealthRpcService"
        exclude-outbound-interfaces:          # 出站跳过自动注入凭据的外部接口白名单（防内网凭据外泄）
          - "com.thirdparty.*"
```

业务可通过注册自定义 `DubboSameTokenProvider` Spring Bean 无缝替换默认 Sa-Token 引擎（例如对接企业 KMS、mTLS 或自研签名凭据）：

```java
@Bean
public DubboSameTokenProvider customKmsSameTokenProvider(KmsTokenService kmsTokenService) {
    return new DubboSameTokenProvider() {
        @Override
        public String getSameToken() {
            return kmsTokenService.issueInternalToken();
        }

        @Override
        public boolean isValidSameToken(String token) {
            return kmsTokenService.verifyInternalToken(token);
        }
    };
}
```

消费端直连验真接口（提取自 `DubboGovernanceConsumerController`）：

```java
@GetMapping("/same-token")
public Result<String> testSameToken(@RequestHeader(value = "Same-Token", required = false) String sameToken) {
    if (sameToken != null) {
        RpcContext.getClientAttachment().setAttachment(DubboSameTokenFilter.SAME_TOKEN_KEY, sameToken);
        RpcContext.getClientAttachment().setAttachment(DubboSameTokenFilter.SA_SAME_TOKEN_KEY, sameToken);
    }
    try {
        String pingResult = userRpcService.ping("same-token-check");
        return Result.success("Same-Token 受信凭据校验通过: " + pingResult);
    } finally {
        RpcContext.removeClientAttachment();
    }
}
```

**核心机制与微服务边界防御**：
- **优先拦截与三标头兼容**：`DubboSameTokenFilter` 以 `order = -10100` 排在 `DubboContextPropagationFilter` 之前执行，统一识别 `Same-Token` / `SA-SAME-TOKEN` / `SAME_TOKEN` 三种标头，验真通过后写入 `SAME_TOKEN_VERIFIED_ATTR` 供下游租户门控使用；
- **凭据轮转安全与日志脱敏**：消费端仅记录自身自动注入的凭据值（`LAST_AUTO_INJECTED_TOKEN`），出口清理时仅清理与自动注入值匹配的键，绝不误删业务显式设置的凭据或在 Sa-Token 轮转窗口误清有效凭据；拒绝日志严格执行掩码脱敏并递增 `dubbo.rpc.same_token.rejected`。

---

### 5.2 反序列化检查级别、白名单规范化与黑名单治理

```yaml
# 本节专属 YAML 配置 (application.yml)
ateng:
  cloud:
    dubbo:
      security:
        serialize:
          check-status: STRICT            # 可选：STRICT / WARN / DISABLE
          allow-packages:                 # 业务 DTO/VO 白名单（包名自动补全尾随 "." 防宽前缀误放行）
            - io.github.atengk.cloud.sample.dubbo.model
            - com.company.biz.dto
          disallow-packages:              # 显式禁止反序列化的高危包/类名黑名单
            - com.company.legacy.unsafe
          auto-trust-serialize-class: true
          trust-serialize-class-level: 3
```

**核心机制与微服务边界防御**：
- **尾随点号规范化防宽前缀绕过**：配置包名 `com.company.biz.dto` 时自动规范化为 `com.company.biz.dto.`，防止恶意类 `com.company.biz.dto2.EvilGadget` 借前缀匹配绕过白名单；若末段首字母大写（标准 Java 类名，如 `com.company.biz.OrderDTO`）则按精确类名原样注册。

---

## 6. 双协议过载保护、有界虚拟线程池、单引擎参数校验与因果异常保真

### 6.1 双协议毫秒级 429 过载保护与 JDK 21+ 有界虚拟线程池

```yaml
# 本节专属 YAML 配置 (application.yml)
ateng:
  cloud:
    dubbo:
      overload:
        enabled: true              # 启用双协议服务端线程池过载保护与 429 快速失败
        metrics-enabled: true      # 实时向 Micrometer 导出线程池水位与拒绝次数
        threads: 200               # 定长过载池工作线程数
        queues: 0                  # 零队列快失败，避免请求积压拖垮服务端
        dump-jstack: false         # 容器基线默认关闭磁盘 jstack（开启后限频 10 分钟异步转储）
        virtual-threads: false     # JDK 21+ 可设为 true 启用有界虚拟线程过载池 (virtual-overload)
        virtual-max-concurrency: 500 # 虚拟线程并发许可 Semaphore 上限，防击穿下游连接池
```

从 `sample-cloud-dubbo` 提取的过载验证入口：

```java
@GetMapping("/overload")
public Result<String> testOverload() {
    // 线程池打满时毫秒级快速失败返回 429 BusinessException，彻底杜绝拖至 5000ms 超时挂起
    userRpcService.simulateOverload();
    return Result.success("未抛出预期异常");
}
```

**核心机制与微服务边界防御**：
- **双协议精准毫秒级快返 429（无 5 秒超时挂起）**：
  - **经典 TCP `dubbo` 协议**：`DubboOverloadHandler` 抛出 `DubboThreadPoolExhaustedException`（`RejectedExecutionException` 子类），触发 `AllChannelHandler#sendFeedback` 立即回传过载帧，消费端 `DubboOverloadFilter` 与 `DubboConsumerExceptionClusterFilter` 毫秒级转译为 429 `BusinessException`；
  - **Triple HTTP/2 协议**：`DubboOverloadHandler` 识别 `tri://` 后将 `DubboThreadPoolExhaustedException` 包装为 HTTP 429 `HttpStatusException`，驱动 `NettyHttp2FrameHandler` 立即发送 HTTP/2 `RST_STREAM(errorCode=429)`（避免回落为 500），消费端精准识别 `errorCode=429` 并毫秒级转译为 429 `BusinessException`；
- **全链路幂等单一记账与原生 `mock` 让路**：拒绝事件经由 `DubboThreadPoolExhaustedException#counted` 与 `Invocation` 幂等标记确保同一次拒绝严格只计数 1 次；消费端若配置了有效原生 `mock`，`DubboOverloadFilter` 与 `DubboConsumerExceptionClusterFilter` 无条件放行交由 `MockClusterInvoker` 执行降级；
- **JDK 21+ 有界虚拟线程平滑演进**：`DubboVirtualOverloadThreadPool` 通过反射调用 `Thread.ofVirtual()` 保持 JDK 17 字节码 100% 兼容，以有界 `Semaphore` 控制最大并发度；在 JDK 17 运行时打印清晰 `WARN` 并自动平滑回退至定长 `DubboOverloadThreadPool`。

---

### 6.2 单引擎 Jakarta Validation 3.0 标量与有界容器参数防卫

```yaml
# 本节专属 YAML 配置 (application.yml)
ateng:
  cloud:
    dubbo:
      validation:
        enabled: true              # 启用单引擎 Jakarta Validation 3.0 防卫（不注入 Dubbo 原生 validation=true）
        max-container-elements: 1000 # 单次调用集合/Map/数组级联遍历最大累计元素上限，防超大批量 CPU DoS
        validate-on-consumer: false  # 按需开启消费端前置预校验，拦截非法报文节省网络带宽
        exclude-interfaces: []       # 豁免校验的接口全限定名/通配列表
```

从 `sample-cloud-dubbo` 提取的单体 Bean、批量集合容器与方法签名标量校验示例：

```java
@RestController
@RequestMapping("/sample/cloud/dubbo/governance")
public class DubboValidationUsageExample {

    private UserRpcService userRpcService;

    /**
     * RPC 协议边界单体 Bean 参数校验
     */
    @PostMapping("/validation/rpc")
    public Result<UserVO> validateUserRpcDirect(@RequestBody UserCreateRequest request) {
        return Result.success(userRpcService.createUser(request));
    }

    /**
     * RPC 协议边界集合容器级联校验（带 [index] 路径前缀与 max-container-elements DoS 防卫）
     */
    @PostMapping("/validation/batch")
    public Result<List<UserVO>> validateUsersBatch(@RequestBody ValidList<UserCreateRequest> requests) {
        return Result.success(userRpcService.batchCreateUsers(requests));
    }

    /**
     * RPC 协议边界方法签名标量参数校验（如 @Min(1) Long accountId, @NotBlank String bizCode）
     */
    @GetMapping("/validation/scalar")
    public Result<String> testScalarValidation(
            @RequestParam(required = false) Long accountId,
            @RequestParam(required = false) String bizCode) {
        return Result.success(userRpcService.findAccountByScalar(accountId, bizCode));
    }
}
```

**核心机制与微服务边界防御**：
- **彻底告别双重校验开销**：自动装配不再向 `ProviderConfig` 注入原生 `validation="true"`，由 `DubboValidationFilter` 单引擎基于 `ExecutableValidator.validateParameters` 与有界容器递归校验器统一承接，兼顾标量约束（`@NotNull`/`@Min`/`@NotBlank`）与深层 `Collection`/`Map`/数组元素校验，失败统一输出 `BusinessException(400, "参数校验失败: ...")` 并按 `sanitize-untrusted-cause` 剥离不可序列化的 `ConstraintViolationException` `cause`。

---

### 6.3 因果异常保真、Sentinel 零依赖转译与消费端精细状态码映射

```yaml
# 本节专属 YAML 配置 (application.yml)
ateng:
  cloud:
    dubbo:
      exception:
        enabled: true                           # 启用服务端因果保真异常过滤器
        translate-consumer-rpc-exception: false # 消费端无 mock 时开启精细 RpcException 转译 (429/413/403/404/504/503/500)
        sanitize-untrusted-cause: true          # 递归校验 cause/suppressed 并剥离非白名单三方异常防反序列化崩溃
        trusted-cause-packages: []              # 额外信任的可透传异常包前缀
```

```java
@GetMapping("/business-exception")
public Result<String> testBusinessException() {
    // AtengDubboExceptionFilter 白名单放行 BusinessException，完整保留错误码、国际化键、参数与 traceId
    userRpcService.throwBusinessException();
    return Result.success("未抛出预期异常");
}

@GetMapping("/custom-exception")
public Result<String> testCustomException() {
    // 非白名单三方/未知异常在服务端记录完整堆栈后安全转译为 500 BusinessException，防消费端 ClassNotFoundException
    userRpcService.throwCustomException();
    return Result.success("未抛出预期异常");
}
```

**核心机制与微服务边界防御**：
- **`throws` 声明异常优先放行**：`AtengDubboExceptionFilter` 先于通用受检异常分支判定接口方法 `throws` 声明，受检业务契约异常原样透传不误吞；
- **Sentinel 零依赖无缝转译**：不引入任何 Sentinel 编译依赖，按类名层次零依赖探测 `BlockException`（转译 429 `TOO_MANY_REQUESTS`）与 `AuthorityException`（转译 403 `FORBIDDEN`）；
- **消费端 7 维精细因果映射**：开启 `translate-consumer-rpc-exception=true` 且无有效原生 `mock` 时，`DubboConsumerExceptionClusterFilter` 将过载/`LIMIT_EXCEEDED` → 429、载荷超限 → 413、鉴权拒绝 → 403、方法不存在 → 404、超时 → 504、网络/无提供者 → 503、其他 → 500，100% 保留原始 `RpcException` 作为 `cause` 并回填 `traceId`。

---

## 7. 全维度可观测性：Micrometer 指标、脱敏访问日志与 Actuator 诊断端点

### 7.1 慢调用主动监测与全维度 Micrometer 指标中心

```yaml
# 本节专属 YAML 配置 (application.yml)
ateng:
  cloud:
    dubbo:
      slow-call:
        enabled: true          # 开启慢调用主动监测与告警
        threshold: 3000ms      # 慢调用阈值（0 或负数关闭）
        include-consumer: true
        include-provider: true
        exclude-interfaces: [] # 长耗时离线任务等豁免接口
      metrics:
        enabled: true          # 启用类隔离 DubboMetricsManager 全维度指标注册
        record-rpc-timer: true # 采集 dubbo.rpc.calls (side/service/method/outcome) 耗时分布 Timer
```

```java
@GetMapping("/slow-call")
public Result<String> testSlowCall(@RequestParam(defaultValue = "3200") long sleepMillis) {
    long boundedSleepMillis = Math.max(0L, Math.min(sleepMillis, 10_000L));
    // 耗时 >= threshold 时输出 [DUBBO-SLOW-CALL] WARN 并累加 dubbo.rpc.slow.calls 与 dubbo.rpc.calls Timer
    return Result.success(userRpcService.slowEcho(boundedSleepMillis));
}
```

**核心机制与微服务边界防御**：
- **100% Micrometer 类隔离**：`DubboMetricsManager` 顶层零 `io.micrometer.*` 直接导入，在未引入 Micrometer 的极简模块中零 `NoClassDefFoundError` 且仍提供线程安全内存快照；
- **零漏绑实时线程池登记**：`DubboOverloadThreadPool` 与 `DubboVirtualOverloadThreadPool` 在构造执行器瞬间实时登记，`ApplicationReadyEvent` 阶段再次扫描 `ApplicationModel` DataStore 补绑延迟创建池。

---

### 7.2 四态有界脱敏 RPC 访问日志 (`DubboAccessLogFilter`)

```yaml
# 本节专属 YAML 配置 (application.yml)
ateng:
  cloud:
    dubbo:
      logging:
        mode: ON_ERROR_OR_SLOW # 推荐排障模式：正常快速调用零噪音，仅异常或慢调用输出脱敏诊断日志
        max-payload-length: 4KB # 单个入参/出参序列化摘要硬截断上限，严防大报文打爆磁盘
        sensitive-fields:       # 追加业务敏感字段（自动合并内置 password/secret/token/phone/idCard 等）
          - bankCardNo
          - cvv
        include-interfaces: []  # 限定输出访问日志的接口白名单
        exclude-interfaces: []  # 豁免输出访问日志的接口黑名单
```

**核心机制与微服务边界防御**：
- **四态精细控噪**：默认 `OFF` 零开销；`SUMMARY` 仅记录方向、服务、方法、耗时、结果、远端地址、`traceId`/`userId`/`tenantId`/`trafficTag`/`originService`；`FULL` 附加脱敏截断后的入参/出参；`ON_ERROR_OR_SLOW` 兼顾生产吞吐与故障现场保留；
- **二进制与流式防爆保护**：自动跳过 `injvm` 本地短路调用、`StreamObserver` 流式通信与 `byte[]` 二进制大载荷序列化，确保日志链路永不拖垮主业务线程。

---

### 7.3 只读治理全景自省端点 (`/actuator/dubboServices`)

```yaml
# 本节专属 YAML 配置 (application.yml)
management:
  endpoints:
    web:
      exposure:
        include: health,info,metrics,dubboServices
```

通过 `curl -s "http://localhost:8080/actuator/dubboServices"` 获取当前实例只读治理全景 JSON（已自动脱敏所有注册中心账号密码与查询凭据）：

- `summary`：全局开关、超时、重试、载荷上限、协议端口、注册模式、QoS 开关、过载/虚拟线程开关、访问日志模式、零信任状态与 `meterRegistryAvailable`；
- `exportedServices`：已导出 `@DubboService` 列表（`serviceKey`、`interfaceName`、`group`、`version`、`tag`、`timeout`、`retries`、`exported` 与脱敏 `urls`）；
- `referredServices`：已引用 `@DubboReference` 列表（含 `retriesRisk` 写接口重试雪崩风险标识与 `mock` 策略）；
- `threadPools`：实时平台线程池与有界虚拟线程过载池活跃度、最大并发、排队与完成任务水位快照；
- `serializeSecurity`：反序列化检查级别、白/黑名单及 `SerializeSecurityManager` 已触发告警类名清单（`warnedClasses`）；
- `nacosCoexistence`：Dubbo 与 Spring Cloud Nacos 同名共存风险诊断状态、生效注册模式与脱敏注册中心地址清单；
- `governanceCounters`：慢调用、过载拒绝、零信任拦截、参数校验拒绝、契约失败与异常转译 6 大治理事件累计统计。

---

## 8. 客户端原生 Mock 容灾、防重试雪崩纪律、流式通信与优雅停机

### 8.1 客户端原生同包 Mock 降级与过滤器自动让路

```yaml
# 本节专属 YAML 配置 (application.yml)
ateng:
  cloud:
    dubbo:
      timeout: 5000ms
      retries: 0 # 写请求绝对禁止自动重试防雪崩
```

```java
// 1. 同包声明原生降级实现：接口为 UserRpcService，同包降级类命名为 UserRpcServiceMock
public class UserRpcServiceMock implements UserRpcService {
    @Override
    public UserVO getUserById(Long id) {
        return new UserVO(id != null ? id : 0L, "mock-user-fallback", "mock@example.com");
    }
}

// 2. 消费端声明 mock = "true"
@DubboReference(url = "${dubbo.test.unreachable.url:tri://127.0.0.1:59999}", check = false, mock = "true", timeout = 1000)
private UserRpcService fallbackMockRpcService;

@GetMapping("/mock/fallback")
public Result<UserVO> testMockFallback(@RequestParam(required = false, defaultValue = "888") Long id) {
    return Result.success(fallbackMockRpcService.getUserById(id));
}
```

**核心机制与微服务边界防御**：
- **无条件让路原生 `mock`**：当目标引用配置了有效 `mock` 参数时，`DubboOverloadFilter` 与 `DubboConsumerExceptionClusterFilter` 主动放行原始 `RpcException`，确保外层 `MockClusterInvoker` 稳定触发降级回调；
- **启动期重试审计**：应用就绪后自动扫描所有 `@DubboReference`，若发现显式配置 `retries > 0`，输出治理 `WARN` 提醒核验接口幂等性。

---

### 8.2 Triple 原生 Server Stream、16MB 载荷防爆与 15 秒优雅停机

```yaml
# 本节专属 YAML 配置 (application.yml)
ateng:
  cloud:
    dubbo:
      payload: 16MB # 单个 RPC 请求/响应报文载荷硬防爆上限（强类型 DataSize）
      application:
        shut-wait: 15000ms # 优雅停机排空等待硬兜底（注入 dubbo.service.shutdown.wait 与 shutwait）
```

```java
@GetMapping("/stream/bills")
public Result<List<BillingStreamItemVO>> streamBillings(
        @RequestParam(required = false, defaultValue = "10001") Long accountId,
        @RequestParam(required = false, defaultValue = "5") Integer limit) {

    List<BillingStreamItemVO> items = new CopyOnWriteArrayList<>();
    CountDownLatch latch = new CountDownLatch(1);
    AtomicReference<Throwable> errorRef = new AtomicReference<>();

    tradeBillingDubboService.streamBillings(new BillingStreamQuery(accountId, 5, limit),
            new StreamObserver<BillingStreamItemVO>() {
                @Override
                public void onNext(BillingStreamItemVO data) {
                    items.add(data);
                }

                @Override
                public void onError(Throwable throwable) {
                    errorRef.set(throwable);
                    latch.countDown();
                }

                @Override
                public void onCompleted() {
                    latch.countDown();
                }
            });
    // 等待流式帧收齐并安全释放
    ...
}
```

**核心机制与微服务边界防御**：
- **流式全链路透传与无损豁免**：`StreamObserver` 调用照常透传七维上下文与 `Same-Token`，同时自动豁免契约断言、慢调用计数与访问日志载荷序列化；
- **16MB Netty 前置熔断与 15 秒无损下线**：超大畸形报文在传输解码层直接触发 `ExceedPayloadLimitException` 熔断（消费端开启精细转译时映射为 413）；容器退出时遵循“先注销注册表 → 排空在途请求（15s） → 销毁连接与线程池”无损停机时序。

---

## 9. 生产环境避坑与排障指南

### Q1: 为什么 Triple 或经典 `dubbo` 服务端线程池打满会直接毫秒级返回 `429 / TOO_MANY_REQUESTS`？

- **原因**：`ateng-cloud-dubbo` 默认将 `overload`（`threads=200, queues=0`）注入 `ProviderConfig` 与 `ProtocolConfig`。当物理工作线程耗尽时，经典 `dubbo` 协议经 `AllChannelHandler#sendFeedback` 回传，Triple 协议发送 HTTP/2 `RST_STREAM(errorCode=429)`，消费端毫秒级转译为 429 `BusinessException`，彻底避免传统阻塞至 5 秒超时雪崩。
- **排查与解决**：通过 `/actuator/dubboServices` 与 Prometheus `dubbo.threadpool.*` / `dubbo.threadpool.reject` 核查线程水位；按需调大 `ateng.cloud.dubbo.overload.threads`，或对 JDK 21+ I/O 密集型服务开启 `virtual-threads: true` 与合理的 `virtual-max-concurrency`。

### Q2: 为什么 RPC 接口返回 `Optional.of(dto)` 会报 `SerializationException: java.util.Optional has not implement Serializable`？

- **原因**：`java.util.Optional` 未实现 `java.io.Serializable`，Dubbo 3 默认开启 `checkSerializable=true` 严格序列化校验。
- **排查与解决**：RPC 接口契约请直接声明返回强类型 POJO 或 `Result<T>`，不要将 `Optional<T>` 作为新接口返回类型；`contract.normalize-null-optional=true` 仅用于兜底存量 `Optional` 契约返回 `null` 时的防 NPE 归一化。

### Q3: 真实 Nacos 集群下灰度标签路由（`X-Traffic-Tag`）未生效或找不到灰度节点？

- **原因**：节点级过滤器在路由选址之后执行，而灰度节点未配置静态标签或消费端开启了 `tag-force: true`。
- **排查与解决**：确保未禁用 `ateng.cloud.dubbo.traffic.enabled`（集群层 `DubboTrafficTagClusterFilter` 会在 `TagStateRouter` 前置注入标签），并在灰度 Provider 节点配置 `ateng.cloud.dubbo.traffic.provider-tag: canary-v2`（或原生 `dubbo.provider.tag`）；生产基线保持 `tag-force: false` 以保障无灰度节点时平滑降级至基线实例。

### Q4: 开启 `same-token.check=true` 后直连报 `401` 或启动打印缺失提供器警告？

- **原因**：内部微服务端口受 `DubboSameTokenFilter` 零信任保护；若类路径既无 Sa-Token 又未注册自定义 `DubboSameTokenProvider`，默认平滑降级并打印 `WARN`（开启 `fail-closed-on-missing-provider: true` 时直接 401 强拒）。
- **排查与解决**：内网调用经网关透传或在消费端装配 Sa-Token / 自定义 `DubboSameTokenProvider` Bean；对外公开或健康探测接口可配置 `same-token.exclude-interfaces`；调外部第三方 Dubbo 服务时配置 `same-token.exclude-outbound-interfaces` 防止内网凭据外泄。

### Q5: 为什么入站传递了 `X-Ignore-Tenant: true` 却没有跳过多租户隔离？

- **原因**：默认 `ateng.cloud.dubbo.context.allow-inbound-ignore-tenant` 为 `null`（零信任门控模式），仅当本次调用通过 `DubboSameTokenFilter` 验真时才允许跳过多租户隔离，防止外部伪造标头越权读全库。
- **排查与解决**：确保上游携带合法 `Same-Token` 凭据；若在纯受控内网且关闭 `Same-Token` 时确需放行，可显式配置 `allow-inbound-ignore-tenant: true`（严禁对公网入口开放）。

### Q6: 本地启动多个微服务实例或容器部署时，QoS `22222` 端口还会冲突吗？

- **原因**：Dubbo 默认开启 QoS `22222` 运维端口，同机多实例极易触发端口占用并暴露未授权运维命令面。
- **排查与解决**：`ateng-cloud-dubbo` 已默认设置 `ateng.cloud.dubbo.application.qos-enable: false`；若本地排障确需开启，可显式配置原生 `dubbo.application.qos-enable: true` 与独立 `dubbo.application.qos-port`。

### Q7: 在 JDK 17 环境开启了 `ateng.cloud.dubbo.overload.virtual-threads: true` 会崩溃吗？

- **原因**：`Thread.ofVirtual()` 仅存在于 JDK 21+ 运行时。
- **排查与解决**：不会崩溃。`DubboVirtualOverloadThreadPool` 采用反射探测，在 JDK 17 运行时输出清晰 `WARN` 日志并自动平滑回退至定长 `DubboOverloadThreadPool`，保持 100% 字节码与运行时向后兼容。

### Q8: 大批量列表参数调用时触发 `400` 校验失败提示元素超限？

- **原因**：触发了 `DubboValidationFilter` 的 `max-container-elements`（默认 `1000`）防 CPU DoS 保护护栏。
- **排查与解决**：建议遵循 `BatchSliceUtil` 分片批处理规范控制单次 RPC 批量大小；如业务确有受控大批量场景，可按需调大 `ateng.cloud.dubbo.validation.max-container-elements`（或设 `0` 取消上限）。

### Q9: 微服务同时暴露 HTTP Web 与 Dubbo Triple 接口且同名注册到 Nacos 时，如何防止网关/Feign 误投 Dubbo 端口？

- **原因**：默认 `register-mode: instance` 会将带 `:50051` 端口的实例注册至同一 Nacos 服务名；若 HTTP 侧未启用非 HTTP 纯 Dubbo 实例剥离防线，启动时 `DubboNacosCoexistenceDiagnostics` 会打印 `[DUBBO-NACOS-DIAG]` `WARN` 并在 `/actuator/dubboServices` 标红提示。
- **排查与解决**：① 推荐在网关与 HTTP 消费端引入 `ateng-cloud-nacos` 并保持默认 `ateng.cloud.nacos.loadbalancer.exclude-non-http-dubbo-instances=true`；② 或切换 `dubbo.application.register-mode=interface`；③ 或拆分 HTTP 与 Dubbo 应用名。

### Q10: 为什么反序列化报错 `ClassNotFoundException` 或安全检查拦截？

- **原因**：业务 DTO/VO 包路径未纳入 `SerializeSecurityManager` 白名单，或异常 `cause` 中携带了消费端缺失的第三方驱动异常类。
- **排查与解决**：在 `ateng.cloud.dubbo.security.serialize.allow-packages` 中声明业务 DTO/VO 包路径（自动补全尾随 `.`），并保持 `ateng.cloud.dubbo.exception.sanitize-untrusted-cause: true` 自动清洗非白名单 `cause`。

---

## 10. 完整 YAML 配置属性清单与配套回归命令

### 10.1 生产级全量配置属性字典

```yaml
# ==============================================================================
# ateng-cloud-dubbo 生产级全量配置属性速查清单
# ==============================================================================
ateng:
  cloud:
    dubbo:
      # 核心总开关（false 时所有自动装配、环境处理器与过滤器完整短路）
      enabled: true
      # 全局 RPC 默认调用超时时限（强类型 Duration）
      timeout: 5000ms
      # 写请求防重试雪崩铁律（默认 0，严禁非幂等写接口开启自动重试）
      retries: 0
      # 单个 RPC 请求/响应报文载荷硬防爆上限（强类型 DataSize）
      payload: 16MB

      # 协议基线配置（支持 tri + dubbo 多协议端口隔离共存）
      protocol:
        name: tri
        port: 50051
        serialization: fastjson2

      # 应用与优雅停机治理
      application:
        register-mode: instance
        shut-wait: 15000ms
        qos-enable: false

      # 全链路七维上下文、语种、调用源与白名单附件透传
      context:
        enabled: true
        propagate-locale: true
        propagate-origin-service: true
        allow-inbound-ignore-tenant: null
        passthrough-attachments: []
        exclude-interfaces: []

      # 零信任 Same-Token 内部防穿透（支持自定义 DubboSameTokenProvider SPI）
      same-token:
        enabled: true
        check: true
        fail-closed-on-missing-provider: false
        exclude-interfaces: []
        exclude-outbound-interfaces: []

      # 因果异常保真、Sentinel 零依赖转译与消费端精细状态码映射
      exception:
        enabled: true
        translate-consumer-rpc-exception: false
        sanitize-untrusted-cause: true
        trusted-cause-packages: []

      # 双模契约断言与 Optional 空返回归一化
      contract:
        enabled: true
        assert-non-null-result: true
        normalize-null-optional: true
        exclude-interfaces: []

      # 集群层金丝雀灰度流量染色与标签路由
      traffic:
        enabled: true
        tag-force: false
        header-name: X-Traffic-Tag
        provider-tag: ""

      # 双协议服务端线程池过载保护与 JDK 21+ 有界虚拟线程池
      overload:
        enabled: true
        metrics-enabled: true
        threads: 200
        queues: 0
        dump-jstack: false
        virtual-threads: false
        virtual-max-concurrency: 500

      # 单引擎 Jakarta Validation 3.0 标量与有界容器参数防卫
      validation:
        enabled: true
        max-container-elements: 1000
        validate-on-consumer: false
        exclude-interfaces: []

      # RPC 慢调用主动监测与指标打点
      slow-call:
        enabled: true
        threshold: 3000ms
        include-consumer: true
        include-provider: true
        exclude-interfaces: []

      # 全维度类隔离 Micrometer 指标采集
      metrics:
        enabled: true
        record-rpc-timer: true

      # 四态有界脱敏 RPC 访问日志（OFF / SUMMARY / FULL / ON_ERROR_OR_SLOW）
      logging:
        mode: OFF
        max-payload-length: 4KB
        sensitive-fields: []
        include-interfaces: []
        exclude-interfaces: []

      # Dubbo 3 反序列化安全策略（检查级别 / 尾随点白名单 / 黑名单）
      security:
        serialize:
          check-status: ""
          allow-packages: []
          disallow-packages: []
          auto-trust-serialize-class: true
          trust-serialize-class-level: 3
```

---

### 10.2 配套样例工程与双模回归验证命令

配套可交互微服务体验工程已落地于 [sample-cloud-dubbo](../ateng-cloud-samples/sample-cloud-dubbo/)，架构演进决策详见 [ADR-0005](../docs/adr/0005-dubbo-triple-context-propagation-and-contract-architecture.md) 与 [Dubbo 领域词汇表](./CONTEXT.md)。

```bash
# 阶梯二：离线自洽全量回归（Starter 白盒单测 + Sample 端到端集成测试）
mvn test -pl ateng-cloud-dubbo,ateng-cloud-samples/sample-cloud-dubbo -am -T 1C -nsu -B

# Local 真实 Nacos 集群双模回归（需预先在 sample-cloud-dubbo 配置本地 application-local.yml）
mvn test -pl ateng-cloud-dubbo,ateng-cloud-samples/sample-cloud-dubbo -Dspring.profiles.active=local -nsu -B
```
