# Dubbo 3.3 高性能 RPC、四维上下文透传与双模契约架构设计

## Context

在分布式微服务架构中，对于高并发、低延迟、大吞吐以及流式通信的核心计算链路，微服务间需要具备比 HTTP/REST 更轻量、高效的 RPC 传输底座。基于 Apache Dubbo 3.3 的微服务通信体系在生产落地面临以下典型架构挑战：

1. **统一契约与 RPC 接口共享矛盾**：框架推行 `Result<T>` 显式统一返回契约，但 Dubbo 倡导共享 Java 接口（在 `*-api` 中声明）。若强制要求接口方法返回 `Result<T>`，客户端可能遗漏 `isSuccess()` 检查导致脏数据逻辑穿透；若直接返回业务对象 `T` 或 `Optional<T>`，又需要防卫基本类型拆箱与空返回 NPE，并与 HTTP Feign 契约体系保持自洽。
2. **读超时重试风暴与资损风险**：Dubbo 默认配置对所有方法开启 `retries: 2`（总共调用 3 次），默认 `timeout: 1000ms`。在非幂等写接口（下单、支付、扣库）发生网络慢调用时，默认重试会导致下游重复落库，引发数据库锁死与全链路雪崩，直接触犯“写请求绝对禁止重试不变量”。
3. **跨进程上下文断链、线程池污染与内网穿透隐患**：RPC 跨进程通信若未能穿透 MDC `traceId`、`userId`、`tenantId`、`ignoreTenant`、`Locale`、`X-Origin-Service`、Seata `XID` 及流量染色标记（`X-Traffic-Tag`），会导致调用链断裂与多租户数据泄露；而在本地直调或嵌套调用场景下若盲目全清 `ThreadLocal` 又会破坏外层调用栈上下文；绕过网关直连内部 Dubbo 端口时缺乏零信任校验更会带来内网穿透漏洞。
4. **异常因果链抹平与反序列化崩溃**：Dubbo 原生 `ExceptionFilter` 会将未在接口 `throws` 中声明的自定义业务异常强制包装为裸 `RuntimeException`，导致客户端丢失错误码；而直接放行所有底层未知异常又容易因客户端类路径缺失引发 `ClassNotFoundException` 反序列化灾难。
5. **真实注册中心与高并发深水区治理挑战**：
   - 节点级 `Filter` 在 `TagStateRouter` 之后执行，若不在集群层前置注入标签附件，真实 Nacos 集群下静态/动态标签路由无法生效；
   - Dubbo 原生 `validation=true` 与自定义校验 Filter 并存会引发双重校验与 Javassist 额外开销，且缺乏大集合遍历 DoS 上限与方法签名标量校验；
   - 经典 `dubbo` 协议要求拒绝处理器抛出 `RejectedExecutionException` 触发 `AllChannelHandler#sendFeedback`，而 Triple HTTP/2 传输层 `NettyHttp2FrameHandler.exceptionCaught` 仅识别 `HttpStatusException` 状态码（其余异常默认发送 `RST_STREAM errorCode=500`），且默认磁盘 jstack 落盘在容器只读根目录易引发 I/O 抖动；
   - 启动期缺乏全维度 Micrometer 延迟分布/实时线程池水位观测、有界脱敏访问日志与只读运维自省端点。

## Decision

确立 `ateng-cloud-dubbo` 核心架构机制与生产防线：

1. **双核多协议端口隔离、QoS 关停与反序列化纵深安全**：
   - 默认主推云原生 **Triple 协议**（`tri`，默认端口 `50051`）与 **Fastjson2 JSONB** 二进制序列化，同时支持与经典 TCP `dubbo` 协议共存；`AtengDubboConfigBeanCustomizer` 仅当 `ProtocolConfig` 协议名未指定或匹配主协议名时才注入默认端口，杜绝多协议共存端口冲突；
   - 生产基线默认关闭 Dubbo 内置 QoS 端口（`ateng.cloud.dubbo.application.qos-enable=false`），同时尊重用户显式配置的原生 `dubbo.application.qos-enable`；
   - **反序列化纵深白/黑名单治理**：通过 `ateng.cloud.dubbo.security.serialize.*` 统一纳管 `check-status`（`STRICT` / `WARN` / `DISABLE`）、`allow-packages`、`disallow-packages`、`auto-trust-serialize-class` 与 `trust-serialize-class-level`；对包路径条目自动补全尾随点号（如 `com.foo.dto` → `com.foo.dto.`）以防宽前缀误放行同前缀兄弟包，精确类名（末段首字母大写）按原样保留。

2. **双模契约与结果守卫机制 (Dual-Mode RPC Contract)**：
   - **原生强类型实体与防拆箱 NPE 守卫**：基本类型（非 `void`）返回 `null` 时，`DubboContractAssertFilter`（`order = 1000`）在动态代理拆箱前 Fail-Fast 转译为受管 `BusinessException`；
   - **显式 `Result<T>` 强契约与空壳守卫**：非 200 响应码或空壳 `null`（`assert-non-null-result=true`）自动转译为 `BusinessException(code, message)` 并回填 `traceId`；
   - **`Optional<T>` 空返回归一化与接口豁免**：开启 `normalize-null-optional=true`（默认）时，声明返回 `Optional<T>` 的契约若收到 `null` 自动归一化为 `Optional.empty()`（生产建议 RPC 契约优先返回 POJO 或 `Result<T>`，避免 `java.util.Optional` 非 `Serializable` 触发 Dubbo 3 严格序列化校验）；支持 `contract.exclude-interfaces` 通配白名单与方法返回类型缓存。

3. **七维上下文非破坏性还原、三态租户门控与可插拔零信任 `Same-Token` SPI**：
   - **零信任 `Same-Token` 防线（`DubboSameTokenFilter`，`order = -10100`，优先于上下文还原执行）**：
     - 抽象 `DubboSameTokenProvider` SPI，默认由 `SaTokenDubboSameTokenProvider` 条件桥接 Sa-Token，允许业务通过自定义 Bean 替换；
     - 兼容 `Same-Token` / `SA-SAME-TOKEN` / `SAME_TOKEN` 三标头，采用凭据轮转安全的 `LAST_AUTO_INJECTED_TOKEN` 机制（仅当出站附件仍等于框架自动注入值时才在出口清理，绝不误删业务显式透传或新轮转凭据）；
     - 独立支持入站豁免 `exclude-interfaces` 与出站防外泄 `exclude-outbound-interfaces`，提供 `fail-closed-on-missing-provider` 开关控制缺失提供器时的降级/强拒策略，验真通过后向当前调用写入 `SAME_TOKEN_VERIFIED_ATTR` 供下游上下文过滤器协同判定。
   - **全链路上下文透传（`DubboContextPropagationFilter`，`order = -10000`）**：
     - 双向透传 `X-Trace-Id`（入站支持 64 字符清洗与 W3C `traceparent` 兜底提取）、`X-User-Id`、`X-Tenant-Id`（入站严格校验非法空白/超长/控制字符并 400 Fail-Fast）、`X-Ignore-Tenant`（三态门控 `allow-inbound-ignore-tenant`：`null` 零信任门控仅放行经 `Same-Token` 验真请求、`true` 显式放行、`false` 绝对拒绝）、`Accept-Language`（`LocaleContextHolder`）、`X-Origin-Service`（上游 `spring.application.name`）、Seata `TX_XID`（基于 `BindSnapshot` 精准还原/解绑）、`TrafficContext` 泳道元数据及受内置安全键与 `dubbo.*` 硬黑名单保护的自定义 `passthrough-attachments`（支持反射隔离的 Servlet 请求头桥接）；
     - 支持 `context.exclude-interfaces` 防向外部第三方 RPC 泄露内部上下文；
     - Provider 出口 `finally` 按入站前七维完整快照执行**非破坏性还原**（绝不在 `onResponse`/`onError` 二次抹除），确保 Netty 线程零污染且兼容 `injvm` 嵌套调用。

4. **集群层前置流量染色路由与金丝雀灰度平滑降级 (`DubboTrafficTagClusterFilter` + `DubboTrafficTagFilter`)**：
   - 引入集群层过滤器 `DubboTrafficTagClusterFilter`（`ClusterFilter`，`order = -9800`），在 Dubbo 3 `TagStateRouter` 执行**之前**从 `TrafficContextHolder` / MDC 提取染色标签并写入 `CommonConstants.TAG_KEY` 与 `Constants.FORCE_USE_TAG`，通过 `CLUSTER_INJECTED_ROUTE_ATTR` 与节点层 `DubboTrafficTagFilter`（`order = -8500`）协同防重复覆盖并在出口精确清理；
   - 支持 `ateng.cloud.dubbo.traffic.provider-tag` 声明当前 Provider 灰度标签并同步至 `ProviderConfig.setTag(...)`，同时动态对齐 `ateng.cloud.traffic.*` 配置键名；默认 `tag-force=false` 保障灰度实例全部下线时弹性回退基线实例。

5. **单引擎 Jakarta Validation 3.0 标量与有界容器防卫 (`DubboValidationFilter`)**：
   - `AtengDubboAutoConfiguration` 不再向 `ProviderConfig` 注入原生 `validation="true"`，彻底消除双重校验与 Javassist 代理开销；
   - `DubboValidationFilter`（`@Activate(group = {PROVIDER, CONSUMER}, order = -9000)`）统一通过 Jakarta Validation 3.0 `ExecutableValidator.validateParameters` 执行方法签名标量/跨参校验，并结合有界递归容器校验器覆盖单体 Bean 与 `Collection`/`Map`/数组级联元素；
   - 内置 `max-container-elements`（默认 `1000`）防超大批量请求 CPU DoS 护栏，支持按需开启 `validate-on-consumer=true` 消费端前置拦截及 `exclude-interfaces` 白名单；跨网传输时遵循 `sanitize-untrusted-cause` 剥离不可序列化的 `ConstraintViolationException` `cause`。

6. **协议感知毫秒级 429 过载保护与 JDK 21+ 有界虚拟线程池**：
   - `AtengDubboConfigBeanCustomizer` 将 `overload` / `virtual-overload` 与 `threads` / `queues` 同步注入 `ProviderConfig` 与 `ProtocolConfig`，保障 Triple 协议先行打开端口时同样受过载保护约束；
   - `DubboOverloadHandler` 默认关闭磁盘 jstack 落盘（`dump-jstack=false`，开启后以 10 分钟限频异步转储至临时目录），向 `ThreadPoolExhaustedListener` 派发事件并经单一记账兜底保证同一次拒绝仅累加 1 次：
     - **经典 `dubbo` 协议**：抛出 `DubboThreadPoolExhaustedException`（`RejectedExecutionException` 子类），触发 `AllChannelHandler#sendFeedback` 毫秒级回传；
     - **Triple (`tri`) 协议**：包装为 HTTP 429 `HttpStatusException`（保留 `DubboThreadPoolExhaustedException` 作为 `cause`），确保 `NettyHttp2FrameHandler.exceptionCaught` 发送 HTTP/2 `RST_STREAM(errorCode=429)` 而非回落为 `500`；
   - `DubboOverloadFilter` 与 `DubboConsumerExceptionClusterFilter` 在捕获同步异常与 `AsyncRpcResult.hasException()` 异常时统一识别过载信号并毫秒级转译为 429 `BusinessException`（消费端配置有效原生 `mock` 时无条件让路）；
   - 新增 `DubboVirtualOverloadThreadPool`（SPI `virtual-overload`，`ateng.cloud.dubbo.overload.virtual-threads=true`）：通过反射调用 JDK 21 `Thread.ofVirtual()` 保持 JDK 17 字节码 100% 兼容，借助有界 `Semaphore`（默认 `virtual-max-concurrency=500`）限制并发许可防击穿下游连接池，JDK 17 运行时平滑回退至定长 `DubboOverloadThreadPool`。

7. **因果异常保真、Sentinel 零依赖转译与消费端精细状态码映射**：
   - `AtengDubboExceptionFilter` 修复接口 `throws` 声明异常优先级（优先于通用受检异常检查直接放行），零依赖按类名层次探测 Sentinel `BlockException`（→ 429）与 `AuthorityException`（→ 403），剥离非白名单三方 `cause` 时 100% 保留原始 `BusinessException` 的 `resultCode` / `messageKey` / `args` / `traceId`；
   - `DubboConsumerExceptionClusterFilter`（`translate-consumer-rpc-exception=true` 且无有效 `mock` 时生效）按因果精细映射：过载/`LIMIT_EXCEEDED` → 429、载荷超限 → 413、鉴权拒绝 → 403、方法不存在 → 404、超时 → 504、网络/无可用提供者 → 503、其他未知 → 500，100% 保留原始 `RpcException` 作为 `cause` 并回填 `traceId`。

8. **启动 Fail-Fast 校验、全维度观测、脱敏访问日志与 `/actuator/dubboServices` 诊断**：
   - `AtengDubboAutoConfiguration` 启动期 Fail-Fast 校验 `timeout`、`retries`、`payload`、`port`、`register-mode`、`shut-wait`、`max-container-elements`、`virtual-max-concurrency` 与 `serialize.check-status`；在 `ApplicationReadyEvent` 阶段补绑延迟创建的 Dubbo 线程池并审计显式声明 `retries > 0` 的 `@DubboReference`；
   - 统一类隔离 `DubboMetricsManager`（零顶层 Micrometer 硬依赖），实时登记 `DubboOverloadThreadPool` / `DubboVirtualOverloadThreadPool` 并扫描 `ApplicationModel` DataStore，导出 `dubbo.rpc.calls`（Timer）、`dubbo.rpc.slow.calls`、`dubbo.threadpool.*`、`dubbo.rpc.same_token.rejected`、`dubbo.rpc.validation.rejected`、`dubbo.rpc.contract.assert.failures`、`dubbo.rpc.exception.translated`；
   - 新增 `DubboAccessLogFilter`（`order = -9150`），提供 `OFF` / `SUMMARY` / `FULL` / `ON_ERROR_OR_SLOW` 四态模式、内置敏感字段脱敏与载荷长度硬截断（默认 `4KB`），自动跳过 `injvm` / `StreamObserver` / `byte[]`；
   - 新增只读端点 `/actuator/dubboServices`（`AtengDubboActuatorAutoConfiguration` 条件装配），聚合导出全局摘要（`summary`）、已导出服务（`exportedServices`）、已引用服务（`referredServices`）、实时线程池水位（`threadPools`）、反序列化告警（`serializeSecurity`）、Nacos 共存诊断报告（`nacosCoexistence`）与 6 大治理计数器（`governanceCounters`），零敏感凭据泄露；
   - `AtengDubboEnvironmentPostProcessor` 在 `ateng.cloud.dubbo.enabled=false` 时完整短路并置位禁用态，启用时以最低优先级注入 `dubbo.service.shutdown.wait`、`dubbo.application.shut-down.wait` 与 `dubbo.application.qos-enable=false`；同步配合 `AtengDubboPropertiesSyncConfiguration` 在容器启动最早期无条件同步 `Environment` 与 `enabled=false` 禁用态至 `DubboPropertiesHolder`，防止非 Spring 托管 SPI Filter 逃逸执行。

9. **全自洽离线白盒单测与双模 1:1 沙箱工程**：
   - 在 `ateng-cloud-dubbo/src/test` 维护高覆盖离线白盒单测矩阵（自动装配、边界校验、SPI 凭据、过滤器链顺序、集群灰度、单引擎校验、双协议过载与虚拟线程池、指标与端点）；
   - 在 `ateng-cloud-samples/sample-cloud-dubbo` 配套双模沙箱：默认 `dubbo.registry.address=N/A` 100% 离线跑通全部场景（含真实物理 `threads=1, queues=0` Triple 与经典 `dubbo` 过载 429 压测），激活 `-Dspring.profiles.active=local` 后直连真实 Nacos 集群端到端验证应用级发现、`TagStateRouter` 灰度路由与 `/actuator/dubboServices` 脱敏输出。

## Consequences

1. **真实集群灰度与多协议并存可靠落地**：集群层前置染色打通了真实 Nacos 下 `TagStateRouter` 路由闭环，多协议端口隔离消除了 `tri` + `dubbo` 共存端口冲突。
2. **双协议毫秒级过载免疫与虚拟线程演进就绪**：经典 TCP 与 Triple HTTP/2 均具备确定性 429 快速失败防挂起能力，且可按需切换 JDK 21+ 有界虚拟线程池同时保持 JDK 17 兼容。
3. **零信任与单引擎校验纵深加固**：可插拔 `DubboSameTokenProvider` SPI、三态租户防卫、七维非破坏性快照还原与单引擎 Jakarta 3.0 校验在降低运行时开销的同时消除了上下文污染与越权隐患。
4. **生产级可观测与双模验证闭环**：统一 Micrometer 指标、四态脱敏访问日志与 `/actuator/dubboServices` 端点提供了全链路排障抓手，离线与 `local` 真实 Nacos 双模回归确保演进安全。
