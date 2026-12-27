# Dubbo Context

高性能 RPC 通信与微服务治理上下文，负责微服务间 Triple / TCP 协议通信、全链路七维上下文透传、零信任凭据 SPI 防穿透、集群层灰度路由、单引擎参数防卫、有界过载保护（含 JDK 21+ 虚拟线程）、全维度 Micrometer 观测与只读治理自省端点。

## Language

**Triple Protocol**:
基于 HTTP/2 协议栈与 gRPC 规范的 Dubbo 3 现代高性能通信协议，支持 POJO 与原生流式通信，并支持与经典 TCP `dubbo` 协议多协议端口隔离共存。
_Avoid_: gRPC协议, HTTP2 RPC, Dubbo3新协议

**4D Context Filter**:
在 Dubbo RPC 调用出入栈时自动完成七维上下文快照（`X-Trace-Id` 含 W3C `traceparent` 兜底、`X-User-Id`、`X-Tenant-Id` 强校验、`X-Ignore-Tenant` 三态门控、`Accept-Language`、`X-Origin-Service`、Seata `TX_XID`、`TrafficContext` 与自定义白名单 `passthrough-attachments`）双向穿透与非破坏性原线程快照还原的 SPI 过滤器（`order = -10000`）。
_Avoid_: 上下文拦截器, 隐式传参过滤器, RpcContext透传器

**Same-Token RPC Guard**:
在 Dubbo 传输边界通过 `DubboSameTokenProvider` SPI 校验内部受信凭证并拦截非法直连流量的零信任防线（`order = -10100`，优先于上下文过滤器执行）；兼容 `Same-Token` / `SA-SAME-TOKEN` / `SAME_TOKEN` 三标头、支持凭据轮转安全清理、`injvm` 豁免、入站/出站独立接口白名单及缺失提供器 Fail-Closed 选项。
_Avoid_: 内网Token拦截器, RPC鉴权过滤器, Dubbo安全拦截

**Same-Token Credential Provider SPI**:
面向零信任内部防穿透的可插拔凭据签发与验真扩展接口（`DubboSameTokenProvider`），默认由 `SaTokenDubboSameTokenProvider` 桥接 Sa-Token，允许业务方通过自定义 Spring Bean 平滑替换为企业 KMS、mTLS 或自研签名鉴权体系。
_Avoid_: Token工具类, 鉴权适配器, SaToken包装器

**Cluster Traffic Tag Router**:
运行于 Dubbo 集群路由层（`TagStateRouter` 执行前、`order = -9800`）的流量染色路由过滤器（`DubboTrafficTagClusterFilter`），从 `TrafficContextHolder` / MDC 提取染色标签压入 `Invocation` 附件，对齐 `ateng.cloud.traffic.*` 配置，并协同节点层 `DubboTrafficTagFilter` 与 `provider-tag` 保障真实注册中心场景下灰度路由与基线降级精准生效。
_Avoid_: 集群标签拦截器, 路由预处理切面, 灰度转发器

**Causal Exception Filter**:
阻断 Dubbo 原生对未受检异常的抹平行为，优先放行接口 `throws` 声明异常与受管业务异常，零依赖识别并转译 Sentinel `BlockException`（429）/ `AuthorityException`（403），递归校验完整 `cause` / `suppressed` 链并在剥离非白名单三方异常时保留 `resultCode` / `messageKey` / `args` / `traceId` 与 `[cause=<SimpleName>]` 标记的守护过滤器；消费端协同 `DubboConsumerExceptionClusterFilter` 实现 429/413/403/404/504/503/500 精细因果转译。
_Avoid_: Dubbo异常包装器, 异常转换器, 错误捕获过滤器

**Dual-Mode RPC Contract**:
同时兼容原生业务 POJO 与显式 `Result<T>` 的双模契约机制；自动断言非 200 业务结果、防卫非 `void` 基本类型与空壳 `Result<T>` 返回值，支持 `Optional<T>` 空返回自动归一化为 `Optional.empty()` 及接口白名单豁免，彻底消除消费端裸 NPE。
_Avoid_: 强契约封装, 结果自动解包, RPC统一返回

**Retry Storm Defense**:
在微服务 RPC 基线中默认彻底关闭写操作重试（`retries=0`），启动期 fail-fast 校验通信边界并对全局 `retries > 0` 与 `@DubboReference(retries > 0)` 输出治理审计告警的高可用生产防护纪律。
_Avoid_: 容错重试, 失败重试机制, 弹性调用轮询

**Overload Protection**:
在 Dubbo Provider 线程池打满时，默认关闭磁盘 jstack 落盘（支持 10 分钟限频按需异步转储），严格单一记账并按协议差异化快返：经典 `dubbo` 协议抛出 `DubboThreadPoolExhaustedException` 经 `AllChannelHandler#sendFeedback` 毫秒级回传，Triple 协议以 HTTP 429 `HttpStatusException` 封装发送 HTTP/2 `RST_STREAM(429)`，消费端统一转译为 429 `BusinessException`（且无条件让路原生 `mock`）。
_Avoid_: 线程池限流, 降级拦截, 拒绝策略包装

**Bounded Virtual Thread Overload Pool**:
面向 JDK 21+ 虚拟线程运行时的有界并发门控过载保护线程池（`DubboVirtualOverloadThreadPool`，SPI 名 `virtual-overload`），通过反射零硬绑定保持 JDK 17 字节码兼容，采用有界 `Semaphore` 限制并发许可防止击穿下游连接池，JDK 17 运行时自动平滑回退至定长 `DubboOverloadThreadPool`。
_Avoid_: 虚拟线程池, 协程池, 无限线程执行器

**Single-Engine Validation Guard**:
基于 Jakarta Validation 3.0 的单引擎参数防卫过滤器（`DubboValidationFilter`，不注入 Dubbo 原生 `validation=true` 杜绝双重校验与 Javassist 开销），支持方法签名标量/跨参 `ExecutableValidator` 校验与单体/集合/Map/数组递归级联校验，内置 `max-container-elements` 防 CPU DoS 护栏，并支持按需开启 Consumer 端预校验与接口豁免。
_Avoid_: 参数校验切面, Dubbo参数拦截器, JSR校验器

**Application-Level Discovery**:
以微服务应用名为唯一注册发现单元（`register-mode=instance`），默认关闭内置 QoS 端口（`qos-enable=false`），并通过 `DubboNacosCoexistenceDiagnostics` 结合脱敏注册中心报告守卫 HTTP / Dubbo 同名共存边界的现代服务发现机制。
_Avoid_: 接口级注册, Dubbo2服务发现, 细粒度注册

**Tag Router Gray Fallback**:
自动将 `X-Traffic-Tag` 转化为 Dubbo 标签路由，在 `tag-force=false` 基线下当灰度实例不可用时自动弹性降级至基线实例的金丝雀灰度治理机制。
_Avoid_: 标签路由过滤器, 灰度路由拦截器, 金丝雀降级机制

**Slow Call Detection**:
基于 `DubboSlowCallFilter`（`order = -9200`）在 Unary RPC 完成时精准计时的主动可观测性防线；自动豁免 `injvm`、流式通信与 `exclude-interfaces` 白名单，同步向类隔离 `DubboMetricsManager` 采集 `dubbo.rpc.calls` Timer 与 `dubbo.rpc.slow.calls` 慢调用计数器并输出全维 `WARN` 告警。
_Avoid_: 慢查询拦截器, 超时日志切面, Dubbo 延迟告警器

**Bounded Masked Access Log**:
基于 `DubboAccessLogFilter`（`order = -9150`）的可选有界脱敏 RPC 访问日志，支持 `OFF` / `SUMMARY` / `FULL` / `ON_ERROR_OR_SLOW` 四态模式，内置敏感字段脱敏、载荷长度硬截断以及 `injvm` / `StreamObserver` / `byte[]` 自动跳过防爆保护。
_Avoid_: RPC请求日志切面, 全量报文打印, 审计日志拦截器

**Dubbo Governance Actuator Endpoint**:
只读 Spring Boot Actuator 诊断端点（`/actuator/dubboServices`，由 `AtengDubboActuatorAutoConfiguration` 条件装配），聚合暴露全局治理摘要（`summary`）、已导出服务（`exportedServices`）、已引用服务（`referredServices`）、实时线程池水位（`threadPools`）、反序列化安全告警（`serializeSecurity`）、Nacos 共存诊断报告（`nacosCoexistence`）及 6 大治理计数器（`governanceCounters`），零敏感凭据外泄。
_Avoid_: Dubbo管理接口, 运维查询控制器, 诊断Controller

**Stream Passthrough**:
对 Triple 原生流式调用（`StreamObserver`）执行上下文预注入且自动豁免契约断言、慢调用与访问日志载荷序列化的流式传输机制。
_Avoid_: 流式解包, Stream拦截, 数据流转译

**Seata XID RPC Propagation**:
在 Dubbo RPC 跨进程通信中通过条件探测透明穿透并基于 `BindSnapshot` 精准还原或解绑 Seata 全局事务 ID（`TX_XID`）的防线。
_Avoid_: Dubbo事务拦截器, SeataFilter, XID透传器

**Dynamic Serialization Allowlist**:
支持通过配置属性统一声明反序列化检查级别（`STRICT` / `WARN` / `DISABLE`）、尾随点号规范化白名单（`allow-packages`）、显式黑名单（`disallow-packages`）与自动信任扫描深度的 Dubbo 3 反序列化安全治理机制。
_Avoid_: 序列化黑白名单, 自动信任包, Fastjson2类白名单

**Client Native Mock Fallback**:
在 Dubbo 消费端遵循原生同包契约，当下游服务宕机、过载或不可达时由 `DubboOverloadFilter` 与 `DubboConsumerExceptionClusterFilter` 无条件让路并自动触发 `*Mock` 保底实现的弹性容灾机制。
_Avoid_: 兜底拦截器, 降级切面, 客户端容错代理

**Hermetic Module Test Suite**:
在脱离物理注册中心与外部网络环境下，使用纯内存桩对 Starter 自动装配、过滤器链、指标与端点进行全分支对抗性验证的单测矩阵，并配套支持 `-Dspring.profiles.active=local` 真实 Nacos 双模联调的 1:1 沙箱工程。
_Avoid_: 集成测试套件, Dubbo单测, 本地测试用例

**Trade Billing Center**:
面向分布式高并发交易场景，基于 Triple 协议提供单笔结算、双模强契约断言及 Server Stream 实时分批对账推送的核心微服务领域模型。
_Avoid_: 交易服务, 计费服务, 结算模块

**Dual-Controller Consumer Architecture**:
将微服务接入层按职责正交拆分为高频业务消费（Trade）与生产治理容灾（Governance）两大独立控制器的领域分层架构。
_Avoid_: 混合控制器, 胖控制器, 演示接口集合
