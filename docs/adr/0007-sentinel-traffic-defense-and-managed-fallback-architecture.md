# Sentinel 流量防卫、受管熔断降级与 Nacos 动态持久化架构设计

## Context

在分布式微服务架构中，突发高并发流量冲击、非预期慢调用与级联超时常引发严重的服务雪崩。原生开源组件在企业级生产落地中常面临以下深层次痛点：

1. **阻断异常契约脱节与脏数据扩散**：原生 Sentinel 在拦截流量时默认输出不友好的裸文本，未与微服务全局标准的强类型 `Result<Void>` 响应契约对齐，且丢失 HTTP 物理状态码对齐（429 Too Many Requests / 503 Service Unavailable）；且在响应已被上游提交（`response.isCommitted()`）时容易引发次生 `IllegalStateException`；
2. **RESTful 动态路径导致资源监控树内存无界泄漏**：在 Spring MVC 中，带路径参数的 RESTful 接口（如 `/api/v1/orders/1001`）若未收敛清洗，将被作为不同资源统计，导致 Sentinel 内部资源树发生无界膨胀，最终引发 JVM 堆内存 OOM 崩溃；此外缺乏对监控探针（如 `/actuator/**`、Swagger/OpenAPI 等）的排除机制；
3. **OpenFeign 降级工厂异常误抹平与次生 NPE**：OpenFeign 开启 Sentinel 后，`SentinelInvocationHandler` 会将下游已解码的 `BusinessException` 及客户端 `FlowException` 一并送入 `FallbackFactory`。若通用降级工厂无差别包装为 `DEGRADE (4202)` 会抹平下游业务语义；且当降级钩子对集合/可选容器返回 `null` 或调用接口 `default` 方法时易违背空安全保底原则；
4. **全局异常切面吞噬导致 Web 熔断失效与因果链黑盒**：Spring MVC 全局 `@RestControllerAdvice` 提前消化异常后，`SentinelWebInterceptor#afterCompletion` 收到的 `ex` 恒为 `null`，导致生产环境 Web 接口异常比例与异常数熔断静默失效；且阻断快照若缺失 `traceId` 与调用源 `origin`，线上排障无法串联全链路日志；
5. **@SentinelResource 注解切面逃逸与出站降级状态码脱节**：业务层标注 `@SentinelResource` 未配 `blockHandler`（含反射/代理包装异常）或出站 Feign 抛出携带 `SentinelResultCode` 的受管异常时，若未统一拦截对齐 HTTP 429/503，会导致误报 500 或物理状态码失真；
6. **Feign 联动的隐性开关暗坑**：若开发者漏配 `feign.sentinel.enabled=true`，Feign 客户端在故障时将彻底静默失效，超时直接裸抛 FeignException；
7. **规则易失、语义脏数据穿透与配置持久化繁琐**：Sentinel 规则默认驻留内存，重启即失；且在 Nacos 推送的规则 JSON 存在语法失误或核心语义非法（如字段名写错导致 `resource=null`、负数阈值 `count < 0`）时，若直接覆盖内存会导致有效规则被清空或替换为残废规则；
8. **Nacos 连接参数配置冗余割裂**：微服务通常已在 Spring Cloud 原生配置了 Nacos 连接凭据，但 Sentinel 规则持久化往往需要二次配置连接，存在配置冗余与环境不同步暗坑；
9. **运行时规则黑盒与缺乏全景可观测性**：线上 SRE 无法直观探测微服务内存中 5 大规则的加载快照、已启用 Nacos 数据源的真实订阅状态、Rule Fail-Safe 容错拦截记录以及含全链路上下文的实时阻断指标。

## Decision

确立 `ateng-cloud-sentinel` 核心架构机制与生产防线：

1. **专注 Servlet / Spring MVC 纯净正交底座**：
   - 严格与 WebFlux 响应式网关（`ateng-cloud-gateway`）及 Dubbo RPC 物理隔离，保持深模块正交性。
2. **独立错误码体系、退避响应头与物理状态码双重对齐 (Block Dual-Alignment Contract)**：
   - 在 `ResultCodeSegment.NETWORK_RPC` (4200~4299) 区段建立强类型 `SentinelResultCode`（细分 `FLOW_LIMIT`、`DEGRADE`、`PARAM_FLOW_LIMIT`、`SYSTEM_BLOCK`、`AUTHORITY_BLOCK`）；
   - 提供 `AtengBlockExceptionHandler` 与 `SentinelBlockExceptionAdvice`，默认 `BlockCodeMode.SENTINEL_CODE` 输出 `4201~4205`，并支持通过 `code-mode: HTTP_STATUS` 对齐网关 `GatewayGlobalExceptionHandler` 输出标准 `429`/`503`/`403`（`429` 未显式覆写时自动附带 `Retry-After: 1`）。
3. **RESTful 路径归一化与资源树防爆 (Resource Tree Explosion Defense)**：
   - 提供 `AtengUrlCleaner`，仅在当前请求路径匹配且路由模板非泛化通配符（`/**`）时提取 Spring MVC `HandlerMapping.BEST_MATCHING_PATTERN_ATTRIBUTE`，并对模板二次校验白名单；
   - 统一归一化非根路径尾部斜杠，内置 36 位 UUID、24/32 位 Hex 哈希串与纯数字收敛，并支持配置预编译的有序 `custom-patterns` 正则规则；
   - 支持 `exclude-patterns` 白名单机制（默认收敛 `/actuator/**`、`/v3/api-docs/**` 等探针），命中时返回空字符串，跳过 Sentinel 资源创建。
4. **多维调用源解析器 (Multi-Dimensional Origin Resolution)**：
   - 提供 `AtengRequestOriginParser`，默认保持 `X-Origin-Service` $\rightarrow$ `X-Gateway-Caller` $\rightarrow$ 可选多租户上下文（`TenantContextHolder`，带 `tenant:` 命名空间前缀） $\rightarrow$ 客户端真实 IP $\rightarrow$ 默认值 优先级不变；同时支持可选有序 `origin-headers` 列表（如 `X-App-Key`）、`BEFORE_INTERNAL`/`AFTER_INTERNAL` 顺位控制、全局或按头前缀映射以及非法字符清洗与长度截断，支撑开放应用级、服务级、网关级与租户级授权与流控。
5. **受管 Feign 降级工厂基类 (Managed Fallback Factory)**：
   - 提供抽象基类 `AtengFallbackFactory<T>`：① 若 `cause` 已是下游普通 `BusinessException` 则原样透传；② 若包含 `BlockException` 则按具体规则类型精准映射为对应 `SentinelResultCode` 并源头联动 `SentinelBlockCounter`；③ 其余网络异常转译为携带原始 `cause` 的 `BusinessException(SentinelResultCode.DEGRADE)`；④ 放行接口 `default` 方法，并对 `List`/`Set`/`Map`/`Optional` 的空降级返回自动执行空集合/`Optional.empty()` 安全保底。
6. **注解切面逃逸防御与 Web 异常熔断追踪桥接 (Aspect Escape Defense & Exception Trace Bridge)**：
   - `SentinelBlockExceptionAdvice` 全局拦截 `@SentinelResource` 逃逸的 `BlockException`（含 `UndeclaredThrowableException` 与 `InvocationTargetException` 包装）以及携带 `SentinelResultCode` 的 `BusinessException`，统一对齐 HTTP 429/503 且通过防重守卫避免重复计数；
   - 提供 `ExceptionTraceBridge`，在全局 `@RestControllerAdvice` 消化异常前自动将非豁免的系统异常喂入 `Tracer.trace(ex)`（默认豁免 `BlockException`、Spring 4xx 参数校验/协议异常与常规 `BusinessException`，支持自定义 `ignore-exceptions`），根治 Web 接口异常比例/异常数熔断静默失效问题。
7. **Feign 熔断防呆自动装配与总开关尊重 (Foolproof Feign Activation)**：
   - 通过 `EnvironmentPostProcessor` 探测到 Classpath 存在 OpenFeign 且未设置 `ateng.cloud.sentinel.enabled=false` 时，默认激活 `feign.sentinel.enabled=true`，支持业务通过总开关或显式声明 `feign.sentinel.enabled=false` 覆盖。
8. **Nacos 5 大规则全家桶开箱即用持久化 (Full-Spectrum Nacos Rule Bridge)**：
   - 完整覆盖 FlowRule、DegradeRule、ParamFlowRule、SystemRule、AuthorityRule 5 大规则，统一规范为 `${dataIdPrefix}-{type}.json` 契约，支持按需启停与动态无感热加载。
9. **规则防暴毙容错防御 (Rule Fail-Safe Invariant)**：
   - 在 `RuleListConverter` 中实施语法与语义双重防卫：当 Nacos 推送的 JSON 格式非法，或反序列化后的规则存在 `null` 元素、非系统规则 `resource` 为空、阈值 `count < 0` 等语义错误时，立即抛出异常阻断更新并保持最后已知有效规则（Last Known Good Rules），同时原子累加 Fail-Safe 拦截计数与错误摘要。
10. **Nacos 连接参数四级平滑自适应继承 (Nacos Connection Auto-Inheritance)**：
    - 确立 `ateng.cloud.sentinel.nacos-rules.*` 显式配置 $\rightarrow$ `spring.cloud.nacos.config.*` $\rightarrow$ `spring.cloud.nacos.discovery.*` $\rightarrow$ 默认值 的四级继承时序，彻底消除重复配置。
11. **Sentinel 全景健康与动态规则自省端点 (Sentinel Panorama Diagnostics Endpoint)**：
    - 在存在 Actuator 时自动暴露只读端点 `/actuator/sentinel-panorama`，一屏汇聚基础信息、精确过滤的已启用 Nacos 数据源订阅状态与 Fail-Safe 容错统计、5 大规则内存快照、清洗器与多维溯源配置，以及包含 `traceId` 与 `origin` 的轻量阻断事件快照。
12. **阻断响应已提交状态前置防卫 (Committed Response Defense)**：
    - 在 `AtengBlockExceptionHandler` 写入响应前置断言 `response.isCommitted()`，若已提交则记录告警并安全跳过，防止次生异常污染堆栈。
13. **WebMVC 上游缺陷修复与五入口统一对称异常豁免 (Symmetric Trace Exemption)**：
    - 通过 `BeanPostProcessor` 将原生 `SentinelWebInterceptor` 无感升级为 `AtengSentinelWebInterceptor`（用户自定义子类自动退让），彻底修复 Sentinel 1.8.8 `webmvc_v6x` 遗漏 `httpMethodSpecify` 方法前缀与配置 `context-path` 击穿 `excludePatterns` 白名单两处上游缺陷，同时兜底 `/**` 通配回落与 `preHandle` 异常路径上下文清理；
    - 抽取宿主中立的 `SentinelTracePolicy`，贯穿 WebMVC（补齐 `ClientAbortException`/`AsyncRequestNotUsableException`/`Broken pipe` 断连豁免）、`@SentinelResource`（`AtengSentinelResourceAspect` 对默认配置豁免普通 `BusinessException` 并同步跳过 `fallback`）、OpenFeign（`AtengSentinelFeignBuilder` 兼容 `AtengFeignInvocationHandlerFactory` 与 `BaseBuilder.enrich()`，豁免普通 `BusinessException` 与非 408/429 的 4xx，保留下游 5xx/408/429/网络故障 `FeignException` 计入熔断）、编程式门面与出站 HTTP 客户端，消除五入口熔断统计口径割裂。
14. **可信代理防伪造与来源基数 OOM 守卫 (Trusted Origin Cardinality Guard)**：
    - 复用 `ateng-boot-core` `CidrMatcher` 引入可信代理 CIDR 白名单（`trusted-proxy-cidrs`）与自右向左跳数剥离（`trusted-proxy-count=1`）提取权威客户端 IP，封堵左侧 `X-Forwarded-For` 欺诈；
    - 对所有来源渠道统一执行字符清洗与 `origin-max-length` 截断，并设立有界来源基数上限（`max-distinct-origins=256`，超限归并至 `__overflow__`），阻断 `ClusterNode.originCountMap` 无界膨胀与锁风暴；
    - 抽取零 Servlet 依赖的 `OriginCardinalityStats` 接口供指标、探针与诊断端点消费，确保缺失 `jakarta.servlet-api` 的纯非 Web 宿主零 `NoClassDefFoundError`。
15. **零依赖 Seata 活跃分布式事务柔性降级防卫 (Transactional Fallback Guard)**：
    - `AtengFallbackFactory` 集成 `SeataTransactionGuard`（弱探测 Seata 1.x/2.x `RootContext.getXID()`）：仅当子类覆写 `handleFallback` 试图在活跃全局事务内返回柔性假数据或空容器时自动拦截，优先委托 `SeataFallbackDefense` 输出 `5104`（无 Seata 模块时退回保留因果链的 `4202`）强制回滚，并开放 `allowSoftFallbackInGlobalTransaction()` 钩子与配置开关供弱依赖只读场景显式放行。
16. **编程式同步/异步门面、异步上下文透传与 HTTP 客户端保护**：
    - 提供 `AtengSentinelTemplate`（同步、热点参数、指定 `EntryType`/`origin`、`CompletableFuture` `SphU.asyncEntry` 确定性单次退出与统一豁免策略）；
    - 注册 `SentinelAsyncContextSnapshotProvider`（`ServiceLoader` SPI 接入 `ateng-boot-core` `AsyncContext`），为异步子线程安全重建独立 `(contextName, origin)` 上下文并在出口确定性还原，避免跨线程共享可变 `Context` 引发 `curEntry` 竞态；
    - 提供 `AtengSentinelHttpRequestInterceptor` 保护 Spring `RestClient`/`RestTemplate`，复用 `AtengUrlCleaner` 归一化出站资源并按需通过 `http-client.auto-register=true` 自动挂载。
17. **受管 Nacos 规则引擎（共享连接、全量语义防暴毙、本地快照与 Dashboard 双向回写）(Managed Nacos Rule Engine)**：
    - 默认数据源工厂升级为自研 `ManagedNacosRuleDataSource`：连接一致时复用 Spring `NacosConfigManager`，否则跨 5 规则共享单一 `ConfigService` 与单一 `CustomizableThreadFactory` 守护执行器，全程零明文凭据日志且支持可配置 `read-timeout=3s`；
    - `SentinelRuleValidator` 对齐 Sentinel 1.8.8 执行 5 类规则全量语义校验（封堵 `SystemRule` 尾条非法或 `highestCpuUsage > 1.0` 导致全量系统保护静默失效的缺陷）；
    - 默认开启空推送防误清空守卫（`allow-empty-rules=false`）与基于 `FileUtil` 的纯 JSON 原子本地 Failover 快照（`local-snapshot.enabled=true`），冷启动 Nacos 不可达时自动回放 Last-Known-Good；
    - 支持按需开启 `writable-enabled=true` 注册 5 类 `NacosWritableRuleDataSource`（`ReentrantLock` 串行校验 + SHA-256 Anti-Echo 防回环），实现 Sentinel Dashboard 修改实时回写 Nacos 且销毁期对称注销。
18. **启动期 Fail-Fast 强校验、低基数指标、无阻塞 K8s 探针与停机治理 (Sentinel Telemetry & Capacity Probe)**：
    - `AtengSentinelPropertiesValidator` 在启动期阻断非法 `retry-after`/CIDR/正则/基数/超时配置并输出高风险告警，所有日志与诊断摘要经 `SentinelMaskingUtil` 脱敏与防 CRLF 注入；
    - `SentinelMetricsManager` 采用字节码物理类隔离封装低基数 `ateng.sentinel.*` Micrometer 指标（零 `resource`/`origin` 高基数 Tag）与 `LongAdder` 兜底，配合 `SentinelSlotMetricsCallback`、`SentinelCircuitBreakerObserver`（发布 `SentinelCircuitBreakerStateChangeEvent`）与升级为 `LongAdder` + 32 条环形历史的 `SentinelBlockCounter`（可选 `SentinelBlockEvent`）；
    - `AtengSentinelHealthIndicator` 纯内存零阻塞接管原生阻塞式探针（监控 `Constants.ON`、资源/上下文/来源容量 `0.80` 预警比例、Nacos 订阅健康与活跃熔断数，默认 `down-on-degraded=false` 保活）；`AtengSentinelActuatorAutoConfiguration` 通过原生 `PathMapper` 受控映射连字符路径 `sentinel-panorama`；`AtengSentinelLifecycleManager` 在 JVM 停机阶段幂等优雅关闭 `CommandCenter` 并对称清理全局静态回调。

## Consequences

- 业务微服务接入 `ateng-cloud-sentinel` 即可获得端到端规范化的流量防卫与熔断降级能力，且按核心 / Servlet WebMVC / AspectJ / OpenFeign / HTTP Client / Micrometer / Actuator 严格分层类隔离，兼容纯 Dubbo/MQ 非 Servlet 容器；
- 统一了 WebMVC、切面、Feign、编程式与 HTTP 客户端五入口的异常豁免与阻断响应契约，消除了 500 误报警、上游 `webmvc_v6x` 缺陷、业务异常误熔断及资源/来源基数 OOM 隐患；
- Feign 客户端熔断兼具 `AtengFeignInvocationHandlerFactory` 兼容、双模空安全保底、因果链可追溯性与活跃 Seata 全局事务防假提交能力；
- Nacos 规则引擎实现单连接复用、零明文泄密、5 规则全量语义防暴毙、防误清空、本地快照冷启容灾及可选 Dashboard 双向持久化闭环；
- 具备低基数 Prometheus 指标、纯内存无阻塞 K8s 健康探针、升级版 `/actuator/sentinel-panorama` 五维诊断端点与优雅停机治理；
- 单测与 Sample 100% 离线自洽，并支持 `local` Profile 直连真实 Nacos 与 Sentinel Dashboard 双模联调验证。
