# ateng-cloud-traffic 微服务全链路流量染色与金丝雀灰度

> 面向企业级高可用分布式生产环境的微服务全链路流量三元组染色、零信任入站防伪、16 谓词无 SpEL 万分位规则引擎、前置可路由健康复合调度链、受管 Nacos 动态规则热更与跨协议（HTTP / WebFlux / Gateway / Dubbo）泳道隔离 Starter，单向依赖消费已发布的 `ateng-boot-bom`，专注于打造垂直正交、开箱即用、零侵入的高可用微服务流量管控基础设施。

---

## 0. 特性与公共 API 全景速查矩阵 (100% 覆盖)

### 1. 核心类、门面与扩展模型 (`58` 个公共类型 100% 全量覆盖)

| 类 / 接口 / 枚举 | 类型 | 核心职责 | 默认行为 / 装配条件 |
| :--- | :--- | :--- | :--- |
| `AtengTrafficAutoConfiguration` | 自动装配类 | 全链路流量治理、配置强校验、Servlet 过滤器、同步客户端与指标/上下文桥接自动装配总入口 | 注册于 `AutoConfiguration.imports`，`ateng.cloud.traffic.enabled=true`（默认）激活 |
| `AtengTrafficReactiveAutoConfiguration` | 自动装配类 | WebFlux 响应式入站过滤器 `ReactiveTrafficContextWebFilter` 物理隔离自动装配 | 仅在 `REACTIVE` 环境且存在 `WebFilter` 时激活，严守零 Servlet 污染 |
| `AtengTrafficWebClientAutoConfiguration` | 自动装配类 | `WebClientCustomizer` 独立自动装配，使 Servlet 与 WebFlux 服务使用 `WebClient` 均可透传三元组 | 仅受 `@ConditionalOnClass(WebClient.class)` 守卫，首位插入 `TrafficExchangeFilterFunction` |
| `AtengTrafficLoadBalancerAutoConfiguration` | 自动装配类 | Spring Cloud LoadBalancer 复合责任链自动装配与父上下文 `LoadBalancerCacheProperties` TTL 校准 | 在 `AtengNacosLoadBalancerAutoConfiguration` 之前装配；未显式配缓存 TTL 时收敛至 `cache-ttl` |
| `AtengTrafficLoadBalancerClientConfiguration` | 客户端配置类 | 子上下文五级复合调度链构建器（`NonHttpDubbo` ➔ `RoutableHealth` ➔ `Tag` ➔ `Zone` ➔ `Warmup`） | 标配 `@Primary`，缺失 `ateng-cloud-nacos` 时零异常直通降级 |
| `AtengTrafficNacosAutoConfiguration` | 自动装配类 | 受管 Nacos 动态规则分级监听引擎自动装配 | 类级双条件校验 `ateng.cloud.traffic.enabled` 与 `nacos.enabled` 且存在 `NacosTemplate` |
| `AtengTrafficFeignAutoConfiguration` | 自动装配类 | OpenFeign 出站流量三元组拦截器独立自动装配 | 存在 `feign.RequestInterceptor` 且缺失全量 `ateng-cloud-feign` 拦截器时平滑装配 |
| `AtengTrafficGatewayBridgeAutoConfiguration` | 自动装配类 | 响应式网关动态分流规则零侵入桥接自动装配 | 检测到 `ateng-cloud-gateway` `TrafficTagResolver` 且 `gateway-bridge.enabled=true` 时激活 |
| `AtengTrafficActuatorAutoConfiguration` | 自动装配类 | `/actuator/traffic` 诊断端点与双栈纯内存无阻塞 K8s 健康探针独立隔离装配 | 仅在类路径存在 Spring Boot Actuator 时加载，缺失 Actuator 零异常 |
| `AtengTrafficEnvironmentPostProcessor` | 环境后置处理器 | 预设客户端实例缓存 `cache-ttl` 至 `3s` 并解耦 Nacos 默认客户端 Supplier | `ateng.cloud.traffic.enabled=false` 时完全让位；`@AutoConfiguration` 收敛于 `AutoConfiguration.imports` |
| `AtengTrafficProperties` | 强类型配置类 | `ateng.cloud.traffic.*` 主配置属性与服务/标签级严格隔离、白名单判断原语 | 含 `tag`、入口门控、可信代理 IP、`response-echo`、`metrics`、`health`、`gateway-bridge` 等 |
| `AtengTrafficPropertiesValidator` | 启动强校验器 | 零依赖 `InitializingBean` 启动期配置 Fail-Fast 校验与 `[ATENG-TRAFFIC-DIAG]` 高危预警 | 非法标头/缓存 TTL/CIDR/状态码/本地规则立即阻断启动 |
| `TrafficNacosProperties` | 强类型配置类 | `ateng.cloud.traffic.nacos.*` 受管 Nacos 双级监听、报文上限、防误清空与本地快照配置 | 含 `max-content-size`（`DataSize`）、`ignore-blank-config`、`allow-empty-rules`、`local-snapshot` |
| `TrafficActuatorProperties` | 强类型配置类 | `ateng.cloud.traffic.actuator.*` 诊断端点、规则明细脱敏与沙箱演练门禁配置 | 默认 `enabled=true`、`simulate-enabled=true`、`include-rule-details=true` |
| `TrafficWhitelistAction` | 安全策略枚举 | 未授权或格式非法流量染色标签的安全处置策略枚举 | 定义 `STRIP`（物理剥离降级基线，默认）与 `REJECT`（`4212` 快速阻断） |
| `TrafficConstants` | 公共常量类 | 流量三元组标头、Query 参数、MDC 键、网关上下文键、重试排除属性与溢出归并标签常量 | `HEADER_TRAFFIC_TAG` / `HEADER_TRAFFIC_LANE` / `HEADER_TRAFFIC_RULE`、`__unauthorized__`、`__overflow__` 等 |
| `TrafficResultCode` | 强类型错误码 | 实现 `IResultCode`，统一定义 `4210~4219` 流量治理业务错误码 | 含 `4210`、`4211`、`4212`、`4213`（详见第 `0.3` 节对照表） |
| `TrafficRoutingException` | 受管业务异常 | 继承 `BusinessException`，严格泳道隔离未命中健康灰度实例时抛出 | 携带目标 `serviceId` 与未命中灰度 `tag` |
| `TrafficSanitizer` | 安全清洗工具 | 标头/标签格式校验、基线别名归一、日志防 CRLF 注入脱敏与双模式可信代理 IP 解析器 | 复用 `ateng-boot-core` `CidrMatcher`，严格拦截 `"null"`、控制字符与非法代理头 |
| `TrafficContextHolder` | 核心门面类 | 流量三元组线程上下文持有者（TTL + 3 键 MDC 双写、读路径零副作用与对称作用域） | 提供 `setTriad`、`getExplicitContext`、`captureSnapshot`、`restoreSnapshot`、`openScope` |
| `TrafficContext` | 不可变值对象 | 强类型流量三元组不可变上下文快照 | 封装 `tag`、`laneName`、`matchedRule` 与只读 `metadata`，存入 Reactor Context 与 TTL |
| `TrafficContextSnapshotProvider` | 异步快照器 | 实现 `AsyncContextSnapshotProvider` SPI 实现受管线程池三元组穿透与还原 | 支持 `capturePrevious` 嵌套还原与 `equals`/`hashCode` 防重复注册 |
| `TrafficContextThreadLocalAccessor` | 上下文桥接器 | 实现 Micrometer `context-propagation` `ThreadLocalAccessor<TrafficContext>` | 可选依赖存在时自动注册至 `ContextRegistry`，融入 Reactor 3.5+ / Spring 6.1+ 自动传播 |
| `TrafficInboundTagResolver` | 传输无关解析器 | 收敛入口通道门控、`Header ➔ Query ➔ Rule` 三级染色、格式校验、白名单守卫与回显判定 | 被 Servlet、WebFlux 与网关桥接复用，100% 统一双栈与网关评估语义 |
| `TrafficContextFilter` | Servlet 过滤器 | Servlet 入站三元组评估、伪造头包装清洗、按需响应回显与 `finally` 无条件清理 | `shouldNotFilterAsyncDispatch=false` 守护异步派发，经轻量请求包装器向业务层呈现权威三元组 |
| `ReactiveTrafficContextWebFilter` | WebFlux 过滤器 | WebFlux 入站三元组评估、下游标头对称改写/清洗、Reactor Context 写入与 `beforeCommit` 回显 | `REJECT` 时按 `reject-http-status` 输出 4212 UTF-8 JSON 并确定性释放 Netty `DataBuffer` |
| `TrafficGatewayTagResolverBridge` | 网关 SPI 桥接 | 实现 `ateng-cloud-gateway` `TrafficTagResolver`，复用网关验真身份/IP/规范路径接入动态规则引擎 | 零修改网关源码即可让边缘网关共享全套 16 谓词、万分位切流与 Nacos 热更能力 |
| `TrafficClientHttpRequestInterceptor` | 同步出站拦截器 | `RestTemplate` 与 Spring 6 `RestClient` 共享出站流量三元组透传拦截器 | 首位插入执行（`Ordered.HIGHEST_PRECEDENCE`），不覆盖调用方显式有效标头并清洗脏值 |
| `TrafficExchangeFilterFunction` | 响应式出站拦截器 | `WebClient` 跨调度器线程出站流量三元组透传过滤器 | 优先级：`TrafficContext.class` ➔ `ateng.gateway.trafficTag` ➔ `TrafficContextHolder`，不覆盖显式标头 |
| `TrafficFeignRequestInterceptor` | Feign 拦截器 | OpenFeign 独立出站流量三元组透传与脏值清洗拦截器 | 独立引入 OpenFeign 时激活，存在全量 `ateng-cloud-feign` 时自动让位 |
| `TrafficRoutableHealthServiceInstanceListSupplier` | 健康防线调度器 | 前置可路由健康防线（`Routable Health Guard`），提前剔除僵尸实例与重试排除节点 | 剔除 `nacos.healthy=false`、`weight <= 0/NaN/Inf`、`enabled=false` 及 `ATTR_RETRY_EXCLUDED_INSTANCES` |
| `TrafficTagServiceInstanceListSupplier` | 灰度隔离调度器 | 按 `metadata.tag` 精准过滤灰度实例，支持平滑降级、多粒度强隔离与 `fallback_denied` 度量 | `Flux.deferContextual` 优先取显式 `RequestData` 标头，其次 Reactor Context，再次线程上下文 |
| `TrafficTag` | 声明式注解 | 方法/类级声明式流量染色与泳道绑定注解 | 支持静态文本、`${...}` 占位符、`lane`、基线别名清标与 `override` 控制（零 SpEL） |
| `TrafficTagAspect` | 声明式切面类 | `@TrafficTag` AOP 环绕拦截，原生兼容同步方法与响应式 `Mono` / `Flux` `.contextWrite` | 同步 `finally` 还原前置快照，响应式按类隔离桥接零污染绑定 Reactor Context |
| `TrafficEvaluationContext` | 评估上下文接口 | 规则评估抽象视图（含 `getMethod()` 与 Fail-Closed 身份/IP 公共契约） | 统一屏蔽 Servlet、WebFlux 与网关交换对象差异 |
| `ServletTrafficEvaluationContext` | Servlet 评估适配 | 基于 `HttpServletRequest` 的无分配评估上下文实现 | 绑定 `AtengTrafficProperties` 强制走可信代理 IP 守卫与默认关闭 Query 身份回退 |
| `ReactiveTrafficEvaluationContext` | Reactive 评估适配 | 基于 `ServerHttpRequest` 的无分配响应式评估上下文实现 | 绑定 `AtengTrafficProperties` 与 Reactor 上下文，适配 WebFlux 与网关桥接 |
| `SimpleTrafficEvaluationContext` | 内存模拟评估上下文 | 基于不可变属性快照的纯净规则评估上下文（含 `method` 与线程回退隔离） | 默认 `fallbackToThreadContext=false`，彻底隔离 `/actuator/traffic/simulate` 管理员线程 |
| `TrafficRule` | 规则领域模型 | 支持多维谓词、`laneName`、`applyServices`、`[validFrom, validTo)`、万分位与盐值的规则模型 | `validFrom`/`validTo` 自带零模块 Jackson ISO-8601/Epoch 毫秒双向序列化器 |
| `TrafficCondition` | 谓词条件模型 | 单条属性匹配条件，封装字段来源、操作符、期望值集合与大小写敏感度 | 支持单值 `expectedValue` 与多值集合 `expectedValues` |
| `TrafficConditionRelation` | 条件逻辑枚举 | 多条件组合逻辑操作符枚举 | 支持 `AND`（默认，全量匹配）与 `OR`（任一匹配） |
| `TrafficFieldSource` | 字段来源枚举 | 谓词匹配与哈希种子的请求字段来源枚举（8 种） | 含 `HEADER`、`QUERY`、`COOKIE`、`PATH`、`METHOD`、`USER_ID`、`TENANT_ID`、`IP` |
| `TrafficMatchOperator` | 谓词操作符枚举 | 无 SpEL 原生高性能谓词匹配操作符枚举（16 种） | 含 `EXACT`/`IN`/`PREFIX`/`SUFFIX`/`CONTAINS`/`CIDR` 及其 `NOT_*`、`REGEX`、`ANT_PATH`、`EXISTS`/`NOT_EXISTS` |
| `TrafficRuleMergeStrategy` | 规则合并策略枚举 | 三级规则来源消解与合并策略枚举 | `OVERWRITE`（三层瀑布覆盖）与 `MERGE`（三层合并按优先级升序排序） |
| `TrafficRuleValidator` | 规则语义校验器 | 启动期与 Nacos 热推共用的全量规则语义与静态 ReDoS 校验引擎（`4213`） | 拦截非法标签、坏 CIDR、坏正则/嵌套量词 ReDoS、越界百分比、`validFrom >= validTo` 等 |
| `TrafficPredicateMatcher` | 轻量谓词匹配器 | 纯原生 16 谓词高性能匹配器 | 复用 `CidrMatcher` 零 DNS、`AntPathMatcher`、`REGEX` 4096 字符熔断与 `ReentrantLock` 256 LRU 缓存 |
| `TrafficRuleMatcher` | 规则决策引擎 | 预排序零分配快速路径决策引擎，支持 `applyServices`、时间窗、万分位放量与 `evaluateWithTrace` | 优先级：`percentageRange ➔ percentageDecimal ➔ percentage`；100% 放行缺失 `hashKey` 仍命中 |
| `StickyHashPartitioner` | 粘性哈希分发器 | 基于 **10,000 万分位基点空间（`0~9999`）** 且兼容 100 桶的一致性粘性分发器 | 支持 `0.01%` 精度放量与 `hashSalt` 正交实验盐值，与既有 100 桶零横跳兼容 |
| `MurmurHash3` | 一致性哈希算法 | 无状态 32 位 MurmurHash3（x86_32）本地哈希算法实现 | 零外部依赖，保证离散分布均匀性与跨平台哈希确定性 |
| `TrafficRuleProvider` | 规则提供者 SPI | 流量分流规则统一读取契约接口 | 标配 `@ConditionalOnMissingBean`，支持业务方声明 `@Primary` 平滑接管 |
| `PropertiesTrafficRuleProvider` | 本地规则提供者 | 基于 `ateng.cloud.traffic.rules` 的预排序不可变静态保底规则缺省实现 | 未启用 Nacos 时作为默认 `TrafficRuleProvider` 生效 |
| `NacosTrafficRuleListener` | 受管 Nacos 引擎 | 先监听后拉取、SHA-256 防回声、1MB 上限、4213 Fail-Safe、防误清空、本地快照与重连自愈引擎 | 修复 `prefer-app-rule=false` 双策略语义，`ReentrantLock` 串行更新 + `AtomicReference` 无锁读取 |
| `TrafficLocalSnapshotStore` | 本地快照存储器 | 复用 `FileUtil` 路径清洗与原子写盘的纯 JSON Failover 规则快照存储器 | `ReentrantLock` 串行落盘；显式 `[]` 清空同步覆盖写盘防重启旧规则复活 |
| `TrafficMetricsManager` | 低基数指标管理器 | 纯字节码隔离（`MicrometerBridge`）的低基数 Micrometer 指标与无锁内存计数器管理器 | `__unauthorized__` 归并防 OOM、服务/标签基数上限 `__overflow__` 封顶、全上报 `Throwable` 旁路 |
| `TrafficHealthSnapshotBuilder` | 健康快照构建器 | 纯内存零 I/O 流量健康诊断快照构建器（供 Servlet/WebFlux 健康探针与端点复用） | 汇总本机标签、活跃规则、Nacos 订阅/Fail-Safe/快照状态及指标基数溢出水位 |
| `AtengTrafficHealthIndicator` | Servlet 健康探针 | 纯内存无阻塞 `HealthIndicator`（接入 `/actuator/health`） | 默认 `down-on-degraded=false` 保持 `UP + degraded=true`，防 K8s 探针雪崩 |
| `AtengTrafficReactiveHealthIndicator` | WebFlux 健康探针 | 纯内存无阻塞 `ReactiveHealthIndicator`（响应式网关/WebFlux `/actuator/health`） | 仅在 `REACTIVE` 环境激活，与 Servlet 探针物理隔离 |
| `TrafficEndpoint` | Actuator 诊断端点 | `/actuator/traffic` 只读全景诊断与 `POST /simulate` 全管线沙箱演练端点 | 输出 `instanceTag`、Nacos 指纹、基数水位、逐条 `ruleTraces` 与 `routingPrediction` |

---

### 2. 配置属性速查表 (`ateng.cloud.traffic.*`)

| 配置项 | 类型 | 默认值 | 详细业务说明 |
| :--- | :--- | :--- | :--- |
| `ateng.cloud.traffic.enabled` | `boolean` | `true` | 是否激活 `ateng-cloud-traffic` 全链路流量灰度治理底座（`false` 时 `EnvironmentPostProcessor` 一并让位） |
| `ateng.cloud.traffic.tag` | `String` | `""` | 当前微服务实例所属的灰度泳道标签（空表示基线节点，供 Nacos 元数据、Dubbo Provider 及健康诊断统一读取） |
| `ateng.cloud.traffic.header-name` | `String` | `"X-Traffic-Tag"` | 流量染色 HTTP 标准标头键名（支持 `resolveHeaderName()` 缺省兜底） |
| `ateng.cloud.traffic.param-name` | `String` | `"traffic_tag"` | 流量染色 URL Query 参数键名（支持 `resolveParamName()` 缺省兜底） |
| `ateng.cloud.traffic.allow-inbound-tag` | `boolean` | `true` | 是否允许直接接受外部入站流量染色标记总开关（`false` 时剥离外部标头并继续走动态/静态规则评估） |
| `ateng.cloud.traffic.allow-header-tag` | `boolean` | `true` | 是否允许从入站 HTTP 请求头提取流量染色标签 |
| `ateng.cloud.traffic.allow-query-tag` | `boolean` | `true` | 是否允许从入站 URL Query 参数提取流量染色标签（生产公网入口建议关闭防 URL 拼接蹭灰度） |
| `ateng.cloud.traffic.fallback-to-default` | `boolean` | `true` | 目标灰度实例全下线或未命中时，是否平滑降级至基线实例（关闭时拒绝降级并记录 `fallback_denied`） |
| `ateng.cloud.traffic.strict-lane` | `boolean` | `false` | 是否开启全局金融级严格隔离模式（未命中健康灰度实例直接阻断抛出 `4210` 异常，并联动 Dubbo `tag.force`） |
| `ateng.cloud.traffic.strict-lane-services` | `Set<String>` | `[]` | 按下游目标 `serviceId` 精细化激活严格泳道强隔离的服务名集合（忽略大小写，同步联动 Dubbo） |
| `ateng.cloud.traffic.strict-lane-tags` | `Set<String>` | `[]` | 按流量染色标签精细化激活严格泳道强隔离的标签集合（忽略大小写，同步联动 Dubbo） |
| `ateng.cloud.traffic.lane-continuity` | `boolean` | `true` | 是否开启跨跳泳道穿透保持语义（中间节点降级后，下游节点依然优先重回灰度泳道） |
| `ateng.cloud.traffic.filter-order` | `int` | `HIGHEST_PRECEDENCE + 50` | 入站流量染色过滤器执行顺序（位于链路追踪 Filter 之后） |
| `ateng.cloud.traffic.cache-ttl` | `Duration` | `3s` | 客户端负载均衡本地实例缓存收敛时效（同步校准父上下文 `LoadBalancerCacheProperties`，尊重用户显式配置） |
| `ateng.cloud.traffic.allowed-tags` | `Set<String>` | `[]` | 允许放行的合法流量染色标签白名单集合（非空时忽略大小写，覆盖入站标头与规则产出 `targetTag`） |
| `ateng.cloud.traffic.whitelist-action` | `TrafficWhitelistAction` | `STRIP` | 未授权或格式非法流量标签的处置策略：`STRIP`（剥离降级基线）、`REJECT`（`4212` 阻断） |
| `ateng.cloud.traffic.reject-http-status` | `int` | `200` | 触发 `REJECT` 阻断时返回的物理 HTTP 状态码（默认 `200` 保持 `Result` 契约，可选 `400` / `403`） |
| `ateng.cloud.traffic.trusted-proxy-cidrs` | `List<String>` | `[]` | 可信反向代理 IP/CIDR 白名单（非空时启用 CIDR Fail-Closed 模式，仅物理对端命中网段时采信代理头） |
| `ateng.cloud.traffic.trusted-proxy-count` | `int` | `0` | 前置可信反向代理跳数（仅 `trusted-proxy-cidrs` 为空时生效；`0` 表示 Fail-Closed 仅取直连 `remoteAddr`） |
| `ateng.cloud.traffic.allow-header-identity-fallback` | `boolean` | `true` | `USER_ID`/`TENANT_ID` 在业务线程上下文为空时，是否允许回退读取 `X-User-Id`/`X-Tenant-Id` 标头 |
| `ateng.cloud.traffic.allow-query-identity-fallback` | `boolean` | `false` | `USER_ID`/`TENANT_ID` 是否允许回退读取 URL Query 参数 `userId`/`tenantId`（默认关闭防越权） |
| `ateng.cloud.traffic.response-echo.enabled` | `boolean` | `false` | 是否开启响应头流量三元组（`X-Traffic-Tag`/`Lane`/`Rule`）调试回显（默认关闭防公网信息泄露） |
| `ateng.cloud.traffic.response-echo.debug-header-name` | `String` | `""` | 按需触发调试回显的请求头名称（如 `X-Traffic-Debug`；为空时随 `enabled=true` 全量回显） |
| `ateng.cloud.traffic.metrics.max-distinct-services` | `int` | `128` | Micrometer 指标允许注册的最大不同 `service` 基数上限（超限归并至 `__overflow__`） |
| `ateng.cloud.traffic.metrics.max-distinct-tags` | `int` | `64` | Micrometer 指标允许注册的最大不同合法 `tag` 基数上限（超限归并至 `__overflow__`） |
| `ateng.cloud.traffic.health.enabled` | `boolean` | `true` | 是否启用纯内存无阻塞 K8s 健康探针（`/actuator/health` `traffic` 组件） |
| `ateng.cloud.traffic.health.down-on-degraded` | `boolean` | `false` | 当 Nacos 降级、Fail-Safe 或回放本地快照时是否将健康状态切为 `DOWN`（默认 `false` 保活防雪崩） |
| `ateng.cloud.traffic.gateway-bridge.enabled` | `boolean` | `true` | 当与 `ateng-cloud-gateway` 共存时，是否自动桥接 `TrafficTagResolver` SPI 接入动态规则引擎 |
| `ateng.cloud.traffic.rules` | `List<TrafficRule>` | `[]` | 本地静态配置的流量分流规则列表（未启用 Nacos 时作为默认源，启用 Nacos 时作三级兜底/合并源） |
| `ateng.cloud.traffic.actuator.enabled` | `boolean` | `true` | 是否启用 `/actuator/traffic` 运维诊断端点 |
| `ateng.cloud.traffic.actuator.simulate-enabled` | `boolean` | `true` | 是否允许调用 `POST /actuator/traffic/simulate` 沙箱演练接口（生产高敏环境可关闭） |
| `ateng.cloud.traffic.actuator.include-rule-details` | `boolean` | `true` | `GET /actuator/traffic` 与沙箱响应中是否展开输出完整规则明细与逐条轨迹 |
| `ateng.cloud.traffic.nacos.enabled` | `boolean` | `true` | 是否启用受管 Nacos 动态流量分流规则引擎 |
| `ateng.cloud.traffic.nacos.group` | `String` | `"DEFAULT_GROUP"` | Nacos 动态规则配置分组 GroupId |
| `ateng.cloud.traffic.nacos.global-data-id` | `String` | `"traffic-rules.json"` | 全局公共流量分流规则 DataId |
| `ateng.cloud.traffic.nacos.app-data-id` | `String` | `null` | 应用专属流量分流规则 DataId（缺省时平滑回退至 `${spring.application.name}-traffic-rules.json`） |
| `ateng.cloud.traffic.nacos.prefer-app-rule` | `boolean` | `true` | 是否优先应用专属规则（`true`: `app -> global -> local`；`false`: `global -> app -> local`） |
| `ateng.cloud.traffic.nacos.merge-strategy` | `TrafficRuleMergeStrategy` | `OVERWRITE` | 三级规则合并策略：`OVERWRITE`（瀑布覆盖）、`MERGE`（三层合并并按优先级升序排序） |
| `ateng.cloud.traffic.nacos.max-content-size` | `DataSize` | `1MB` | 单个规则配置报文最大允许字节容量（超限触发 Fail-Safe 保留 LKG 快照，防超大畸形 JSON 引发 OOM） |
| `ateng.cloud.traffic.nacos.ignore-blank-config` | `boolean` | `true` | 已有非空快照时，是否忽略 Nacos 意外推送的空白/null 内容以防误清空 |
| `ateng.cloud.traffic.nacos.allow-empty-rules` | `boolean` | `true` | 已有非空快照时，是否允许显式 JSON 空数组 `[]` 清空当前层规则（生产严防清空可设为 `false`） |
| `ateng.cloud.traffic.nacos.local-snapshot.enabled` | `boolean` | `true` | 是否启用本地磁盘 Failover 规则快照（校验通过后原子写盘，冷启脱网自动回放） |
| `ateng.cloud.traffic.nacos.local-snapshot.directory` | `String` | `""` | 本地快照存储目录（缺省自动落盘至 `${java.io.tmpdir}/ateng-traffic-snapshots/${appName}`） |

---

### 3. 标准错误码契约对照表 (`TrafficResultCode`)

| 错误码枚举 | 编码值 (`code`) | 物理 HTTP 映射 | 业务描述与阻断场景 |
| :--- | :--- | :--- | :--- |
| `STRICT_LANE_BLOCK` | `4210` | `200 OK (Result) / 503` | 严格泳道隔离阻断：命中全局 `strict-lane`、受保护 `strict-lane-services` 或 `strict-lane-tags` 但下游无健康匹配灰度实例，Fail-Fast 阻断严禁脏写基线 |
| `TRAFFIC_ROUTING_ERROR` | `4211` | `200 OK (Result) / 500` | 流量染色与灰度调度异常：规则评估、参数校验或路由计算过程发生受控业务异常 |
| `UNAUTHORIZED_TRAFFIC_TAG` | `4212` | 可配 `200` / `400` / `403` | 未授权或格式非法的流量染色标签：入站标头或规则产出标签未通过格式校验或 `allowed-tags` 白名单（`whitelist-action=REJECT` 时触发），Fail-Fast 防伪阻断 |
| `INVALID_TRAFFIC_RULE` | `4213` | 启动 Fail-Fast / 推送 Fail-Safe | 流量分流规则配置或语义非法：规则缺少合法 `targetTag`、含非法 CIDR/正则或嵌套量词 ReDoS、越界百分比或 `validFrom >= validTo` |

---

## 1. 模块定位与 Maven 坐标

`ateng-cloud-traffic` 是微服务分布式调用网格中的流量路由决策与泳道染色核心，负责在双栈与网关入口完成零信任规则评估与白名单防卫、在东西向同步（`RestTemplate` / Spring 6 `RestClient` / OpenFeign / Dubbo）与响应式（`WebClient` / WebFlux）通信中透明传递流量三元组，并依据可路由健康防线与多粒度隔离策略完成服务实例的精准选址。

在微服务业务工程的 `pom.xml` 中引入依赖（版本由 `ateng-cloud-bom` / 根 `pom.xml` 统一纳管）：

```xml
<dependency>
    <groupId>io.github.atengk</groupId>
    <artifactId>ateng-cloud-traffic</artifactId>
</dependency>
```

> **物理隔离与可选协同意向**：`spring-webflux`、`ateng-cloud-gateway`、`ateng-cloud-nacos`、`spring-cloud-starter-openfeign`、`micrometer-core` 与 `context-propagation` 在本模块中均以 `optional=true` 保持物理隔离。纯响应式网关引入本模块时**严禁**混入 `ateng-boot-web` 或 `spring-boot-starter-web`；标准 Servlet 微服务若同时引入 `WebClient` 依赖，无需任何额外配置即可自动获得 `TrafficExchangeFilterFunction` 三元组透传。

---

## 2. 核心架构与设计不变量

### 2.1 电商履约微服务调用拓扑

以真实电商履约链路（`order-service` ➔ `inventory-service` ➔ `logistics-service`）为领域原型，全链路流量管控拓扑如下：

```mermaid
flowchart LR
    Client["客户端 / 响应式网关入口"] --> OS["Order Service (订单服务)<br>v2 灰度 / default 基线"]
    OS --> IS["Inventory Service (库存服务)<br>default 基线 (模拟未发版)"]
    IS --> LS["Logistics Service (物流服务)<br>v2 灰度 / default 基线"]
```

### 2.2 前置健康与复合负载均衡调度责任链 (Routable-Health Three-Tier Chain)

在微服务调用选址过程中，`ateng-cloud-traffic` 联合 `ateng-cloud-nacos` 构筑了五级严格时序嵌套的复合责任链：

```mermaid
flowchart TD
    Req["东西向服务调用请求<br>(RestClient / RestTemplate / Feign / WebClient)"] --> Cache["缓存实例供给<br>(DiscoveryClient + Caching 3s)"]
    Cache --> L0["前置协议剥离防线<br>(NonHttpDubboServiceInstanceListSupplier, 可选)"]
    L0 -->|"剔除纯 Dubbo RPC 实例"| L0H["可路由健康前置防线<br>(TrafficRoutableHealthServiceInstanceListSupplier)"]
    L0H -->|"剔除 unhealthy / weight<=0 / enabled=false / 重试排除节点"| L1["业务灰度版本隔离级<br>(TrafficTagServiceInstanceListSupplier)"]
    L1 -->|"精准匹配 metadata.tag"| GrayPool["健康灰度实例池 (v2/v3)"]
    L1 -->|"无 tag 或非保护目标平滑回退"| BasePool["健康基线实例池 (default)"]
    L1 -->|"命中严格隔离且缺失健康实例"| FailFast["4210 异常阻断 (STRICT_LANE_BLOCK)"]
    GrayPool --> L2["拓扑机房亲和级<br>(ZonePreferenceServiceInstanceListSupplier)"]
    BasePool --> L2
    L2 -->|"优先筛选同机房 / 跨机房容灾"| L3["实例选择与平滑预热级<br>(NacosWarmupLoadBalancer / RoundRobin)"]
    L3 --> Target["最终选定服务实例<br>(ServiceInstance)"]
```

- **前置僵尸剔除铁律**：`TrafficRoutableHealthServiceInstanceListSupplier` 位于灰度过滤之前，保证当灰度池中仅存 `nacos.healthy=false`、`nacos.weight <= 0 / NaN / Infinite` 或 `nacos.enabled=false` 僵尸节点时，灰度过滤能够准确感知“无可用健康灰度实例”并触发平滑降级或 `4210` 强阻断，绝不将请求打入僵尸节点黑洞；同时自动规避请求属性 `ATTR_RETRY_EXCLUDED_INSTANCES` 中的失败重试实例。
- **父子上下文缓存对齐**：`AtengTrafficEnvironmentPostProcessor`（`enabled=false` 时让位）与父上下文 `static BeanPostProcessor` 双向校准全局 `LoadBalancerCacheProperties.ttl` 至 `ateng.cloud.traffic.cache-ttl`（默认 `3s`），并在检测到用户显式配置 `spring.cloud.loadbalancer.cache.ttl` 时尊重用户值。

### 2.3 跨跳泳道穿透保持时序图 (Lane Continuity)

当中间微服务尚未发版时，`ateng-cloud-traffic` 具备跨跳泳道穿透保持能力，消除中间断层导致整链脱离灰度的通病：

```mermaid
sequenceDiagram
    autonumber
    actor Client as "客户端"
    participant OS as "Order Service (已发版 v2)"
    participant IS as "Inventory Service (未发版 基线)"
    participant LS as "Logistics Service (已发版 v2)"

    Client->>OS: "POST /sample/cloud/traffic/order/precision-canary (命中规则 lane-precision-v2)"
    Note over OS: "命中 inst-order-gray (tag=v2, lane=lane-precision-v2)"
    OS->>IS: "东西向调用 (无 v2 节点，平滑降级至 inst-inv-base)"
    Note over IS: "出站拦截器持续透传 Traffic Triad (Tag/Lane/Rule)"
    IS->>LS: "东西向调用 (下游存在 v2，自动重回灰度泳道 inst-logistics-gray)"
    LS-->>Client: "全链路响应 (OrderFulfillmentVO + 可选响应头调试回显)"
```

### 2.4 双栈物理隔离、网关桥接与跨协议协同

- **Servlet 阻塞栈**：`TrafficContextFilter` 经 `ServletTrafficEvaluationContext` 调用 `TrafficInboundTagResolver`，将流量三元组写入 `TrafficContextHolder`（TTL + 3 键 MDC），以轻量请求包装器对下游隐藏已剥离伪造标头并呈现权威三元组，出口 `finally` 无条件清空；出站由首位插入的 `TrafficClientHttpRequestInterceptor`（`RestTemplate` & `RestClient`）、`TrafficFeignRequestInterceptor`（独立 OpenFeign）及 `TrafficExchangeFilterFunction`（Servlet 场景独立 `WebClient`）透明透传。
- **WebFlux 与网关零侵入桥接**：`AtengTrafficReactiveAutoConfiguration` 仅在 `REACTIVE` 环境激活 `ReactiveTrafficContextWebFilter`；当与 `ateng-cloud-gateway` 共存时，`AtengTrafficGatewayBridgeAutoConfiguration` 自动注入 `TrafficGatewayTagResolverBridge`，复用网关已验真身份/IP/规范路径直接调用动态规则引擎。
- **Dubbo 跨协议协同**：`ateng-cloud-dubbo` Provider 标签自动读取 `ateng.cloud.traffic.tag` 兜底链，集群层 `DubboTrafficTagClusterFilter` 与 `DubboTrafficTagFilter` 实时联动 `ateng.cloud.traffic.strict-lane*` 与 `fallback-to-default=false`，入站附件执行对称基线别名归一与格式清洗。

---

## 3. 全链路流量三元组染色、双栈透传与跨协议协同

### 3.1 HTTP 染色、Traffic Triad 三元组透传与按需响应头回显

#### ① 专属 YAML 配置片段

```yaml
ateng:
  cloud:
    traffic:
      enabled: true
      tag: "v2"                                 # 本机实例所属泳道标签（基线留空）
      header-name: "X-Traffic-Tag"              # 流量染色 HTTP 标准标头键名
      param-name: "traffic_tag"                 # 流量染色 URL Query 参数键名
      lane-continuity: true                     # 开启跨跳泳道穿透保持
      response-echo:
        enabled: true                           # 开启响应头三元组回显（生产默认 false）
        debug-header-name: "X-Traffic-Debug"    # 仅携带该调试头时回显 X-Traffic-Tag/Lane/Rule
```

#### ② 面向实战的真实微服务业务代码

（1:1 提取自 `sample-cloud-traffic-gray` 的 `TrafficOrderDispatchController#precisionCanaryDispatch`）：

```java
@PostMapping("/precision-canary")
public Result<OrderFulfillmentVO> precisionCanaryDispatch(
        @RequestParam(value = "orderNo", required = false) String orderNo) {
    String effectiveOrderNo = TrafficDownstreamClientSupport.normalizeOrderNo(orderNo, "ORD-20261227-PREC");
    String currentTag = TrafficContextHolder.getTag();
    String currentLane = TrafficContextHolder.getLaneName();
    String matchedRule = TrafficContextHolder.getMatchedRule();

    OrderFulfillmentVO vo = TrafficDownstreamClientSupport.invokeTopologyService(
            restTemplate, "order-service", currentTag, effectiveOrderNo);
    vo.prependVisitedNode("PrecisionEntry[tag=" + (currentTag != null ? currentTag : "none")
            + ", lane=" + (currentLane != null ? currentLane : "none")
            + ", rule=" + (matchedRule != null ? matchedRule : "none") + "]");
    return Result.success(vo);
}
```

#### ③ 核心机制与微服务边界防御说明

- **Traffic Triad 全链路伴生**：一次规则命中或入站染色同时产出 $\langle\text{X-Traffic-Tag}, \text{X-Traffic-Lane}, \text{X-Traffic-Rule}\rangle$，自动同步至 TTL、3 键 SLF4J MDC、Reactor Context 及跨进程 HTTP 标头；读路径严禁反向写入 TTL 以防线程残留。
- **受控调试回显防泄露**：`response-echo.enabled` 默认 `false` 杜绝公网暴露内部规则 ID 与泳道命名；开启并指定 `debug-header-name` 后，仅当请求显式携带非 `false`/`0` 调试头时，才在响应提交前写入三元组响应头。
- **异步派发与容器清理**：`TrafficContextFilter` 设置 `shouldNotFilterAsyncDispatch=false` 保护 Servlet 异步派发，并在 `finally` 中强制清理 `TrafficContextHolder` 与三元组 MDC。

---

### 3.2 Spring 6 `RestClient` 灰度透传与显式出站标头覆写

#### ① 专属 YAML 与负载均衡客户端装配

```yaml
ateng:
  cloud:
    traffic:
      enabled: true
      lane-continuity: true
      fallback-to-default: true
```

（1:1 提取自 `SampleCloudTrafficApplication`）：

```java
@Bean
@LoadBalanced
public RestClient.Builder loadBalancedRestClientBuilder(ObjectProvider<RestClientCustomizer> customizers) {
    SimpleClientHttpRequestFactory requestFactory = new SimpleClientHttpRequestFactory();
    requestFactory.setConnectTimeout(Duration.ofSeconds(3));
    requestFactory.setReadTimeout(Duration.ofSeconds(10));
    RestClient.Builder builder = RestClient.builder().requestFactory(requestFactory);
    customizers.orderedStream().forEach(customizer -> customizer.customize(builder));
    return builder;
}
```

#### ② 面向实战的真实微服务业务代码

（1:1 提取自 `TrafficOrderDispatchController#explicitHeaderOverrideDispatch`）：

```java
@GetMapping("/explicit-override")
public Result<OrderFulfillmentVO> explicitHeaderOverrideDispatch(
        @RequestParam("overrideTag") String overrideTag,
        @RequestParam(value = "orderNo", required = false) String orderNo) {
    String effectiveOrderNo = TrafficDownstreamClientSupport.normalizeOrderNo(orderNo, "ORD-20261227-OVR");
    String incomingTag = TrafficContextHolder.getTag();

    Result<OrderFulfillmentVO> body = restClient.get()
            .uri(ORDER_SERVICE_URI_TEMPLATE, effectiveOrderNo)
            .header(TrafficConstants.HEADER_TRAFFIC_TAG, overrideTag)
            .retrieve()
            .body(TrafficDownstreamClientSupport.ORDER_FULFILLMENT_TYPE);
    OrderFulfillmentVO vo = (body != null && body.getData() != null)
            ? body.getData()
            : TrafficDownstreamClientSupport.buildEmptyFulfillmentVO(overrideTag, effectiveOrderNo);
    vo.prependVisitedNode("ExplicitOverrideEntry[incoming=" + (incomingTag != null ? incomingTag : "none")
            + ", override=" + overrideTag + "]");
    return Result.success(vo);
}
```

#### ③ 核心机制与微服务边界防御说明

- **拦截器首位插入与显式标头最高优先级**：`AtengTrafficAutoConfiguration` 将 `TrafficClientHttpRequestInterceptor` 插入 `RestTemplate` / `RestClient` 拦截器列表索引 `0`（早于 `LoadBalancerInterceptor`），确保选址前即完成标头规范化；同时 `TrafficTagServiceInstanceListSupplier` 赋予 `RequestData` 显式标头高于线程上下文的优先级——调用方显式指定 `X-Traffic-Tag: v3` 或 `baseline` 时即时生效，不覆写且自动剔除 `"null"` 或含控制字符的脏标头。

---

### 3.3 OpenFeign 声明式透传与 `ateng-cloud-dubbo` 跨协议协同

#### ① 专属 YAML 配置片段

```yaml
ateng:
  cloud:
    traffic:
      enabled: true
      tag: "v2"                            # 同时作为 Dubbo Provider 标签兜底真源
      lane-continuity: true
      strict-lane-services:
        - "order-service"                  # 同步驱动 HTTP LoadBalancer 与 Dubbo tag.force=true
      strict-lane-tags:
        - "vip-v3"                         # 同步驱动 HTTP LoadBalancer 与 Dubbo tag.force=true
```

#### ② 面向实战的真实微服务业务代码

（1:1 提取自 `InventoryFeignClient` 与 `TrafficOrderDispatchController#feignDispatch`）：

```java
@FeignClient(name = "inventory-service", path = "/sample/cloud/traffic/topology/inventory-service")
public interface InventoryFeignClient {

    @GetMapping("/process")
    Result<OrderFulfillmentVO> processOrder(
            @RequestParam(value = "orderNo", required = false) String orderNo,
            @RequestHeader(value = "X-Selected-Instance-Id", required = false) String instanceId,
            @RequestHeader(value = "X-Selected-Instance-Tag", required = false) String instanceTag);
}
```

```java
@GetMapping("/feign-dispatch")
public Result<OrderFulfillmentVO> feignDispatch(
        @RequestParam(value = "orderNo", required = false) String orderNo) {
    String effectiveOrderNo = TrafficDownstreamClientSupport.normalizeOrderNo(orderNo, "ORD-20261103-FEIGN");
    String currentTag = TrafficContextHolder.getTag();
    OrderFulfillmentVO vo = inventoryFeignClient != null
            ? inventoryFeignClient.processOrder(effectiveOrderNo, null, null).getData()
            : TrafficDownstreamClientSupport.buildEmptyFulfillmentVO(currentTag, effectiveOrderNo);
    vo.prependVisitedNode("FeignGateway[tag=" + (currentTag != null ? currentTag : "none") + "]");
    return Result.success(vo);
}
```

#### ③ 核心机制与微服务边界防御说明

- **OpenFeign 独立让位与三元组透传**：`AtengTrafficFeignAutoConfiguration` 通过 `@ConditionalOnMissingBean(name = "feignContextPropagationInterceptor")` 按需装配 `TrafficFeignRequestInterceptor`，存在全量 `ateng-cloud-feign` 时无缝让位。
- **Dubbo 跨协议语义对齐**：当微服务同时经 Dubbo RPC 通信时，`ateng-cloud-dubbo` 按 `dubbo.provider.tag ➔ ateng.cloud.dubbo.traffic.provider-tag ➔ ateng.cloud.traffic.tag ➔ X_TRAFFIC_TAG ➔ ateng.cloud.nacos.metadata.traffic-tag` 自动填充 Provider 标签（忽略基线别名）；`DubboTrafficTagClusterFilter` 与 `DubboTrafficTagFilter` 实时读取 `ateng.cloud.traffic.strict-lane*` 及 `fallback-to-default=false` 计算 `tag.force`，且入站附件执行统一基线别名归一与格式清洗。

---

### 3.4 WebFlux 双栈评估、Servlet 独立 `WebClient` 与网关零侵入桥接

#### ① 专属 YAML 配置片段

```yaml
ateng:
  cloud:
    traffic:
      enabled: true
      lane-continuity: true
      gateway-bridge:
        enabled: true              # 与 ateng-cloud-gateway 共存时自动桥接动态规则引擎
      allowed-tags:
        - "v2"
        - "v3"
      whitelist-action: REJECT
      reject-http-status: 403      # 可选 200 / 400 / 403
```

#### ② 面向实战的响应式装配与调用模式

在纯 WebFlux 服务、响应式网关或引入了 `WebClient` 的标准 Servlet 服务中，业务直接注入受管 `WebClient.Builder` 即可实现跨线程零丢失透传：

```java
WebClient client = webClientBuilder.build();
Mono<String> downstreamResult = client.get()
        .uri("http://order-service/sample/cloud/traffic/topology/order-service/process?orderNo=ORD-REACTIVE-01")
        .publishOn(Schedulers.boundedElastic())
        .retrieve()
        .bodyToMono(String.class);
```

#### ③ 核心机制与微服务边界防御说明

- **Servlet + `WebClient` 解耦**：`AtengTrafficWebClientAutoConfiguration` 仅依赖 `@ConditionalOnClass(WebClient.class)` 而不再绑定 `REACTIVE` 应用类型，且将 `TrafficExchangeFilterFunction` 插入首位，彻底打通 Servlet 业务服务使用 `WebClient` 调用下游时的灰度透传。
- **网关零侵入规则桥接**：`AtengTrafficGatewayBridgeAutoConfiguration`（`@AutoConfigureBefore(AtengGatewayAutoConfiguration)`）在检测到 `ateng-cloud-gateway` 时自动注册 `TrafficGatewayTagResolverBridge`，直接复用网关已验真属性（`ATTR_USER_ID`、`ATTR_TENANT_ID`、`ATTR_CLIENT_IP`、`ATTR_NORMALIZED_PATH`）驱动本模块规则引擎，无需修改任何网关代码。
- **Netty 内存零泄漏**：WebFlux `4212` 拒绝响应经 `Mono.fromSupplier(...).doOnDiscard(DataBuffer.class, DataBufferUtils::release)` 释放堆外缓冲区；`beforeCommit` 回调实现按需三元组响应回显。

---

### 3.5 声明式 `@TrafficTag`（同步/响应式双支持与基线临时清标）

#### ① 专属 YAML 配置片段

```yaml
ateng:
  cloud:
    traffic:
      enabled: true
```

#### ② 面向实战的真实微服务业务代码

（1:1 提取自 `TrafficCanaryPolicyController#declarativeTagDispatch` 与 `declarativeBaselineDispatch`）：

```java
@GetMapping("/declarative-tag")
@TrafficTag(tag = "v2", lane = "lane-declarative-v2")
public Result<OrderFulfillmentVO> declarativeTagDispatch(
        @RequestParam(value = "orderNo", required = false) String orderNo) {
    return dispatchPolicyOrder(orderNo, "ORD-20261103-DECL", "DeclarativeEntry");
}

@GetMapping("/declarative-baseline")
@TrafficTag("baseline")
public Result<OrderFulfillmentVO> declarativeBaselineDispatch(
        @RequestParam(value = "orderNo", required = false) String orderNo) {
    return dispatchPolicyOrder(orderNo, "ORD-20261227-BASE", "DeclarativeBaselineEntry");
}
```

#### ③ 核心机制与微服务边界防御说明

- **同步/响应式全栈覆盖与基线清标**：`@TrafficTag` 支持指定 `tag`、`lane`、`${...}` 占位符与 `override`（严禁 SpEL 防 RCE）；当目标标签为基线别名（`baseline`/`default`/`none`）时在当前方法作用域临时清空上游染色并在退出后完整恢复；当方法返回 Reactor `Mono` / `Flux` 时，通过类隔离桥接自动追加 `.contextWrite(...)` 写入权威 `TrafficContext` 并移除旧 `ateng.gateway.trafficTag` 键，确保下游客户端与负载均衡器始终以当前注解作用域为准。

---

### 3.6 跨跳泳道穿透保持与异步/Micrometer 上下文传播

#### ① 专属 YAML 配置片段

```yaml
ateng:
  cloud:
    traffic:
      enabled: true
      fallback-to-default: true
      lane-continuity: true
```

#### ② 编程式局部作用域与异步穿透模式

```java
try (TrafficContextHolder.TrafficScope scope = TrafficContextHolder.openScope(
        TrafficContext.of("v2", "lane-batch-v2", "job-sync"))) {
    // 当前线程及提交至 ateng-boot-core 受管线程池 / Reactor 自动传播的子任务均自动携带三元组
    orderSyncService.syncAsync();
}
// 退出 try-with-resources 后确定性恢复前序三元组快照
```

#### ③ 核心机制与微服务边界防御说明

- **三通道异步桥接**：除 `TransmittableThreadLocal` 与 `ateng-boot-core` `AsyncContextSnapshotProvider`（含前序快照还原与同实例去重）外，当类路径存在 `io.micrometer:context-propagation` 时，`AtengTrafficAutoConfiguration` 自动向全局 `ContextRegistry` 注册 `TrafficContextThreadLocalAccessor`，原生兼容 Reactor 3.5+ 自动上下文传播与 Spring 6.1+ 观测上下文。

---

## 4. 16 谓词规则引擎、万分位放量与受管 Nacos 热更

### 4.1 一致性哈希万分位放量 (`percentageDecimal`) 与正交实验盐值 (`hashSalt`)

#### ① 专属动态规则配置 (JSON)

```json
[
  {
    "id": "rule-precision-triad",
    "name": "万分位高精度正交实验放量至 v2",
    "priority": 10,
    "targetTag": "v2",
    "laneName": "lane-precision-v2",
    "percentageDecimal": 0.25,
    "hashKeySource": "QUERY",
    "hashKeyName": "userId",
    "hashSalt": "exp-checkout-2026q4"
  }
]
```

#### ② 面向实战的真实微服务业务代码

（1:1 提取自 `TrafficOrderDispatchController#canaryHashDispatch`）：

```java
@GetMapping("/canary-hash")
public Result<OrderFulfillmentVO> canaryHashDispatch(
        @RequestParam("userId") String userId,
        @RequestParam(value = "orderNo", required = false) String orderNo) {
    try {
        UserContextHolder.setUserId(userId);
        return dispatchOrder(orderNo);
    } finally {
        UserContextHolder.clear();
    }
}
```

#### ③ 核心机制与微服务边界防御说明

- **万分位基点与 100 桶单调兼容**：`StickyHashPartitioner` 将 32 位 MurmurHash3 映射至 **10,000 基点空间（`0 ~ 9999`）**，通过 `bucket = basisPoint / 100` 保证与既有 100 桶语义 100% 兼容；放量评估优先级严格遵循 `percentageRange ➔ percentageDecimal ➔ percentage`，100% 全量放行时即便请求缺失 `hashKey` 仍确定命中。
- **正交实验盐值隔离**：当 `hashSalt` 非空时参与哈希计算，使并行开展的多组灰度实验拥有相互独立的桶分布，避免总是命中同一批尾部用户。

---

### 4.2 多版本 `percentageRange` 互斥区间分桶放量

#### ① 专属动态规则配置 (JSON)

```json
[
  {
    "id": "rule-order-v2-range",
    "name": "金丝雀 v2 命中 [0, 50)",
    "priority": 1,
    "targetTag": "v2",
    "percentageRange": [0, 50],
    "hashKeySource": "QUERY",
    "hashKeyName": "userId"
  },
  {
    "id": "rule-order-v3-range",
    "name": "金丝雀 v3 命中 [50, 100)",
    "priority": 2,
    "targetTag": "v3",
    "percentageRange": [50, 100],
    "hashKeySource": "QUERY",
    "hashKeyName": "userId"
  }
]
```

#### ② 面向实战的真实微服务业务代码

（1:1 提取自 `TrafficOrderDispatchController#multiCanaryDispatch`）：

```java
@GetMapping("/multi-canary")
public Result<OrderFulfillmentVO> multiCanaryDispatch(
        @RequestParam("userId") String userId,
        @RequestParam(value = "orderNo", required = false) String orderNo) {
    try {
        UserContextHolder.setUserId(userId);
        return dispatchOrder(orderNo);
    } finally {
        UserContextHolder.clear();
    }
}
```

#### ③ 核心机制与微服务边界防御说明

- **互斥分桶与单调扩缩**：`percentageRange: [min, max)` 遵循左闭右开语义（`0 <= min < max <= 100`），与 `percentage` 共享同一坐标空间；扩量时既有命中用户严格保留零横跳。

---

### 4.3 16 种无 SpEL 扩展谓词、`applyServices` 作用域与生效时间窗

#### ① 专属动态规则配置 (JSON)

（与 `SampleCloudTrafficIntegrationTest#testPrecisionCanaryTriadPropagationAndResponseEcho` 对齐）：

```json
[
  {
    "id": "rule-precision-triad",
    "name": "限时定向 POST 订单精密灰度放量",
    "priority": 5,
    "targetTag": "v2",
    "laneName": "lane-precision-v2",
    "applyServices": ["sample-cloud-traffic-gray", "order-service"],
    "validFrom": "2026-01-01T00:00:00Z",
    "validTo": "2027-01-01T00:00:00Z",
    "hashSalt": "exp-precision-2026",
    "percentageDecimal": 100.0,
    "conditionRelation": "AND",
    "conditions": [
      { "fieldSource": "METHOD", "operator": "EXACT", "expectedValue": "POST" },
      { "fieldSource": "PATH", "operator": "ANT_PATH", "expectedValue": "/sample/cloud/traffic/order/**" },
      { "fieldSource": "HEADER", "fieldName": "X-Promo-Token", "operator": "EXISTS" },
      { "fieldSource": "IP", "operator": "NOT_CIDR", "expectedValue": "198.51.100.0/24" }
    ]
  }
]
```

#### ② 面向实战的真实微服务业务代码

（1:1 提取自 `TrafficOrderDispatchController#exclusionPredicateDispatch`）：

```java
@GetMapping("/exclusion-predicate")
public Result<OrderFulfillmentVO> exclusionPredicateDispatch(
        @RequestParam(value = "orderNo", required = false) String orderNo) {
    String effectiveOrderNo = TrafficDownstreamClientSupport.normalizeOrderNo(orderNo, "ORD-20261113-EXCL");
    String currentTag = TrafficContextHolder.getTag();

    OrderFulfillmentVO vo = TrafficDownstreamClientSupport.invokeTopologyService(
            restTemplate, "order-service", currentTag, effectiveOrderNo);
    vo.prependVisitedNode("ExclusionEntry[tag=" + (currentTag != null ? currentTag : "none") + "]");
    return Result.success(vo);
}
```

#### ③ 核心机制与微服务边界防御说明

- **16 谓词零 SpEL 安全防线**：全面覆盖 `EXACT` / `NOT_EXACT`、`IN` / `NOT_IN`、`PREFIX` / `NOT_PREFIX`、`SUFFIX` / `NOT_SUFFIX`、`CONTAINS` / `NOT_CONTAINS`、`CIDR` / `NOT_CIDR`（复用 `CidrMatcher` 纯字节零 DNS 阻塞，兼容 IPv4/IPv6）、`ANT_PATH`、`EXISTS` / `NOT_EXISTS` 与 `REGEX`（内建 4096 字符输入熔断、静态嵌套量词 ReDoS 拒绝及 `ReentrantLock` 256 容量 LRU 缓存）。
- **作用域与自动过期时间窗**：`applyServices` 允许在全局公共 `traffic-rules.json` 中精准限定某条规则仅对特定微服务生效；`[validFrom, validTo)` 半开时间窗到期自动失效，无需运维半夜手工摘除活动灰度规则。

---

### 4.4 受管 Nacos 动态规则引擎、4213 语义防暴毙与本地 Failover 快照

#### ① 专属 YAML 配置片段

```yaml
ateng:
  cloud:
    traffic:
      nacos:
        enabled: true
        group: "DEFAULT_GROUP"
        global-data-id: "traffic-rules.json"
        prefer-app-rule: true                   # false 时严格切换为 global -> app -> local
        merge-strategy: OVERWRITE               # OVERWRITE (瀑布覆盖) 或 MERGE (三层合并排序)
        max-content-size: 1MB                   # 防超大畸形配置引发 OOM
        ignore-blank-config: true               # 防 Nacos 意外推送空白误清空已有快照
        allow-empty-rules: true                 # 是否允许显式 [] 清空当前层（严防清空可设 false）
        local-snapshot:
          enabled: true                         # 校验通过后原子写盘纯 JSON，冷启脱网自动回放
          directory: ""                         # 缺省落盘至 ${java.io.tmpdir}/ateng-traffic-snapshots/${appName}
      rules:
        - id: "rule-local-canary-fallback"
          name: "本地静态保底灰度规则"
          priority: 100
          target-tag: "v2"
          condition-relation: AND
          conditions:
            - field-source: HEADER
              field-name: "X-Local-Canary"
              operator: EXACT
              expected-value: "enabled"
```

#### ② 面向实战的真实微服务业务代码

（1:1 提取自 `TrafficCanaryPolicyController#hierarchicalRulesDispatch`）：

```java
@GetMapping("/hierarchical-rules")
public Result<OrderFulfillmentVO> hierarchicalRulesDispatch(
        @RequestParam(value = "orderNo", required = false) String orderNo) {
    return dispatchPolicyOrder(orderNo, "ORD-20261113-HIER", "HierarchicalRuleEntry");
}
```

#### ③ 核心机制与微服务边界防御说明

- **受管 Nacos 八重韧性防线**：
  1. 启动期严格遵循「先注册监听器再初始拉取」消除窗口期竞态，且当 `app-data-id` 与 `global-data-id` 相同时物理去重；
  2. 通过 `ReentrantLock` 串行更新与 `destroyed` 销毁标志防范虚拟线程 Pinning 及容器关闭后的回调竞态；
  3. 对推送报文依次执行容量上限检查（`max-content-size`）、Jackson `FAIL_ON_TRAILING_TOKENS` 严格解析、SHA-256 指纹防回声与 `TrafficRuleValidator`（`4213`，含 ReDoS/CIDR/时间窗校验）全量核验，任一异常立即 Fail-Safe 保留 LKG 旧快照并记录 `nacos_failsafe` 指标；
  4. 通过 `TrafficLocalSnapshotStore`（`FileUtil` 路径清洗与原子写盘）持久化合法快照，冷启脱网自动回放；当远端显式推送 `[]` 下线规则时同步落盘 `[]` 防止重启后旧规则复活；
  5. 监听 Nacos `CONNECTED` 重连事件自动触发补偿拉取对账，修复断网期间丢失的动态推送。

---

## 5. 可路由健康防线、多粒度严格隔离与零信任入站安全

### 5.1 前置可路由健康防线 (`Routable Health Guard`)

#### ① 专属 YAML 配置片段

```yaml
ateng:
  cloud:
    traffic:
      enabled: true
      fallback-to-default: true        # 灰度仅剩僵尸节点被提前剔除后，非强隔离服务平滑降级基线
      strict-lane-services:
        - "order-service"              # 受保护服务仅剩僵尸节点被剔除后立即触发 4210 强阻断
```

#### ② 面向实战的真实微服务业务代码

（1:1 提取自 `TrafficCanaryPolicyController#zombieHealthGuardDispatch`）：

```java
@GetMapping("/zombie-health-guard")
public Result<OrderFulfillmentVO> zombieHealthGuardDispatch(
        @RequestParam(value = "orderNo", required = false) String orderNo) {
    return dispatchPolicyOrder(orderNo, "ORD-20261227-HEALTH", "ZombieGuardEntry");
}
```

#### ③ 核心机制与微服务边界防御说明

- **彻底消灭僵尸灰度黑洞**：`TrafficRoutableHealthServiceInstanceListSupplier` 自动挂载于 `TrafficTagServiceInstanceListSupplier` 之前，统一剔除 `nacos.healthy=false`、`nacos.weight <= 0 / NaN / Infinite`、`nacos.enabled=false` / `enabled=false` 实例与重试排除节点，保障“下线摘流 ➔ 权重归零 ➔ 灰度降级或强阻断”语义 100% 闭环。

---

### 5.2 全局与细粒度严格泳道强隔离与平滑降级

#### ① 专属 YAML 配置片段

```yaml
ateng:
  cloud:
    traffic:
      enabled: true
      strict-lane: false               # 全局开关关闭，启用下方精细化隔离矩阵
      strict-lane-services:
        - "order-service"              # 仅核心订单服务缺失健康灰度实例时 4210 阻断
      strict-lane-tags:
        - "vip-v3"                     # 仅重要压测/VIP 标签缺失健康灰度实例时 4210 阻断
      fallback-to-default: true        # 非受保护服务或普通标签仍保持平滑降级（false 时记录 fallback_denied）
```

#### ② 面向实战的真实微服务业务代码

（1:1 提取自 `TrafficCanaryPolicyController#strictLaneByServiceDispatch` 与 `strictLaneByTagDispatch`）：

```java
@GetMapping("/strict-lane-service")
public Result<OrderFulfillmentVO> strictLaneByServiceDispatch(
        @RequestParam(value = "targetService", defaultValue = "order-service") String targetService,
        @RequestParam(value = "orderNo", required = false) String orderNo) {
    String normalizedService = TrafficDownstreamClientSupport.validateTopologyService(targetService);
    String effectiveOrderNo = TrafficDownstreamClientSupport.normalizeOrderNo(orderNo, "ORD-20261113-STRICT-SVC");
    String currentTag = TrafficContextHolder.getTag();
    OrderFulfillmentVO vo = TrafficDownstreamClientSupport.invokeTopologyService(
            restTemplate, normalizedService, currentTag, effectiveOrderNo);
    vo.prependVisitedNode("StrictServiceEntry[service=" + normalizedService
            + ", tag=" + (currentTag != null ? currentTag : "none") + "]");
    return Result.success(vo);
}

@GetMapping("/strict-lane-tag")
public Result<OrderFulfillmentVO> strictLaneByTagDispatch(
        @RequestParam(value = "orderNo", required = false) String orderNo) {
    return dispatchPolicyOrder(orderNo, "ORD-20261113-STRICT-TAG", "StrictTagEntry");
}
```

#### ③ 核心机制与微服务边界防御说明

- **三选一命中即强隔离**：`AtengTrafficProperties#isStrictLaneRequired(serviceId, tag)` 综合判定 `strictLane || strictLaneServices(忽略大小写) || strictLaneTags(忽略大小写)`；命中保护条件且无可用健康灰度实例时，立即抛出 `TrafficRoutingException`（`4210 STRICT_LANE_BLOCK`），严防核心账务数据脏写基线库；未列入强隔离的非核心服务继续平滑降级基线（零 503）。

---

### 5.3 零信任入口门控、可信代理 IP 守卫与纵深防伪白名单

#### ① 专属 YAML 配置片段

```yaml
ateng:
  cloud:
    traffic:
      enabled: true
      allow-inbound-tag: true
      allow-header-tag: true
      allow-query-tag: false                   # 生产公网推荐关闭 URL Query 染色防蹭灰度
      trusted-proxy-cidrs:
        - "10.0.0.0/8"                         # 仅当直连物理对端命中网段时采信代理头（默认空=Fail-Closed）
        - "172.16.0.0/12"
      trusted-proxy-count: 0                   # 未配 CIDR 时按跳数反溯；0=始终只信任直连 remoteAddr
      allow-header-identity-fallback: true
      allow-query-identity-fallback: false     # 默认关闭，防 URL 拼接 ?userId=vip 越权命中灰度
      allowed-tags:
        - "v2"
        - "v3"
      whitelist-action: STRIP                  # STRIP (剥离清洗降级) 或 REJECT (4212 阻断)
      reject-http-status: 200                  # REJECT 物理 HTTP 状态码（200 / 400 / 403）
```

#### ② 面向实战的真实微服务业务代码

（1:1 提取自 `TrafficCanaryPolicyController#whitelistCheck`）：

```java
@GetMapping("/whitelist-check")
public Result<OrderFulfillmentVO> whitelistCheck(
        @RequestParam(value = "orderNo", required = false) String orderNo) {
    return dispatchPolicyOrder(orderNo, "ORD-20261103-WHITELIST", "WhitelistEntry");
}
```

#### ③ 核心机制与微服务边界防御说明

- **Fail-Closed 真实 IP 与零信任纵深防卫**：
  - `TrafficSanitizer#resolveClientIp` 默认 Fail-Closed（仅信物理 `remoteAddr`），彻底免疫公网伪造 `X-Forwarded-For` / `X-Real-IP` 绕过 IP 灰度或 `CIDR` 规则；支持 CIDR 白名单（`CidrMatcher`）与可信跳数双模式，自动剥离端口与 IPv6 scope。
  - 标签格式强制校验 `^[A-Za-z0-9._-]{1,64}$` 并拒绝 `"null"` 与控制字符；`STRIP` 模式下，Servlet 通过轻量 `HttpServletRequestWrapper` 对业务控制器与日志隐藏已被剥离的伪造标头，WebFlux 通过 `mutate()` 对称移除；所有审计日志均经 CRLF 清洗防日志注入。

---

### 5.4 自定义 `TrafficRuleProvider` SPI 扩展与无侵入接管

#### ① 专属激活配置片段

```yaml
ateng:
  cloud:
    traffic:
      sample:
        custom-rule-provider-enabled: true
```

#### ② 面向实战的真实配置代码

（1:1 提取自 `CustomTrafficRuleConfiguration`）：

```java
@Configuration
@ConditionalOnProperty(prefix = "ateng.cloud.traffic.sample", name = "custom-rule-provider-enabled", havingValue = "true")
public class CustomTrafficRuleConfiguration {

    @Bean
    @Primary
    public TrafficRuleProvider customTrafficRuleProvider() {
        return () -> List.of(
                TrafficRule.builder()
                        .id("rule-vip-channel")
                        .targetTag("v2")
                        .conditions(List.of(
                                TrafficCondition.builder()
                                        .fieldSource(TrafficFieldSource.HEADER)
                                        .fieldName("X-Channel")
                                        .operator(TrafficMatchOperator.EXACT)
                                        .expectedValue("vip_wechat")
                                        .build()
                        ))
                        .build()
        );
    }
}
```

#### ③ 核心机制与微服务边界防御说明

- **缺省让位契约**：框架内置规则提供者均标配 `@ConditionalOnMissingBean(TrafficRuleProvider.class)`，业务侧声明 `@Primary TrafficRuleProvider` 即可无缝接入数据库、Redis 或自研配置中心。

---

## 6. 低基数监控、纯内存无阻塞 K8s 探针与升级版诊断沙箱

### 6.1 `/actuator/health` 纯内存无阻塞 K8s 健康探针

#### ① 专属 YAML 配置片段

```yaml
management:
  endpoints:
    web:
      exposure:
        include: "health,info,traffic"
  endpoint:
    health:
      show-details: always

ateng:
  cloud:
    traffic:
      health:
        enabled: true
        down-on-degraded: false    # 默认保活 UP + degraded=true，严防单中间件抖动触发 K8s 级联重启
```

#### ② 体验 cURL 与真实探针返回快照

```bash
curl "http://localhost:8080/actuator/health"
```

```json
{
  "status": "UP",
  "components": {
    "traffic": {
      "status": "UP",
      "details": {
        "enabled": true,
        "instanceTag": "baseline",
        "activeRulesCount": 1,
        "degraded": false,
        "nonBlocking": true,
        "nacos": {
          "enabled": true,
          "subscriptionHealthy": true,
          "usingLocalSnapshot": false,
          "lastRefreshSuccess": true,
          "failSafeCount": 0,
          "appDataId": "sample-cloud-traffic-gray-traffic-rules.json",
          "globalDataId": "traffic-rules.json",
          "group": "DEFAULT_GROUP"
        },
        "metricsCardinality": {
          "meterRegistryBound": true,
          "trackedServices": 0,
          "maxDistinctServices": 128,
          "serviceOverflows": 0,
          "trackedTags": 0,
          "maxDistinctTags": 64,
          "tagOverflows": 0
        }
      }
    }
  }
}
```

#### ③ 核心机制与微服务边界防御说明

- **零网络 I/O 双栈隔离**：`AtengTrafficActuatorAutoConfiguration` 按 `SERVLET`/`REACTIVE` 自动装配 `AtengTrafficHealthIndicator` 或 `AtengTrafficReactiveHealthIndicator`，全程仅读取内存快照（`nonBlocking: true`），毫秒级返回，绝不向 Nacos 发起同步网络调用阻塞 K8s 探针线程。

---

### 6.2 `/actuator/traffic` 全景只读快照

#### ① 专属 YAML 配置片段

```yaml
ateng:
  cloud:
    traffic:
      actuator:
        enabled: true
        include-rule-details: true     # 生产脱敏可设为 false 隐藏完整规则正文仅暴露计数与指纹
        simulate-enabled: true         # 生产高敏环境可设为 false 禁用沙箱写操作
```

#### ② 体验 cURL 与真实只读聚合快照

```bash
curl "http://localhost:8080/actuator/traffic"
```

```json
{
  "status": "UP",
  "serviceName": "sample-cloud-traffic-gray",
  "instanceTag": "baseline",
  "properties": {
    "enabled": true,
    "headerName": "X-Traffic-Tag",
    "paramName": "traffic_tag",
    "allowInboundTag": true,
    "allowHeaderTag": true,
    "allowQueryTag": true,
    "strictLane": false,
    "fallbackToDefault": true,
    "laneContinuity": true,
    "cacheTtl": "PT3S",
    "whitelistAction": "STRIP",
    "rejectHttpStatus": 200,
    "trustedProxyCount": 0,
    "responseEchoEnabled": false
  },
  "rules": {
    "activeRulesCount": 1,
    "localRulesCount": 1,
    "nacos": {
      "strategy": "OVERWRITE",
      "preferApp": true,
      "appRulesCount": 0,
      "globalRulesCount": 0,
      "initialized": true,
      "subscriptionHealthy": true,
      "usingLocalSnapshot": false,
      "failSafeCount": 0,
      "appFingerprint": null,
      "globalFingerprint": null
    }
  },
  "metrics": {
    "totalRequests": 1,
    "meterRegistryBound": true,
    "statusCounts": {
      "gray_hit": 1,
      "baseline_hit": 0,
      "fallback": 0,
      "fallback_denied": 0,
      "strict_blocked": 0,
      "whitelist_stripped": 0,
      "whitelist_rejected": 0,
      "rule_matched": 0,
      "nacos_failsafe": 0
    },
    "cardinality": {
      "trackedServices": 1,
      "maxDistinctServices": 128,
      "serviceOverflows": 0,
      "trackedTags": 1,
      "maxDistinctTags": 64,
      "tagOverflows": 0
    }
  }
}
```

#### ③ 核心机制与微服务边界防御说明

- **全量运维修缮视图**：端点一站式呈现本机实例标签、全量安全/调度配置、Nacos 同步指纹与 Fail-Safe 历史及监控维度基数水位，便于灰度放量前后的自动化巡检。

---

### 6.3 `POST /actuator/traffic/simulate` 全管线无副作用沙箱演练

#### ① 演练 cURL 命令与入参

```bash
curl -X POST "http://localhost:8080/actuator/traffic/simulate" \
  -H "Content-Type: application/json" \
  -d '{
    "headers": "{\"X-Local-Canary\":\"enabled\"}",
    "method": "GET",
    "path": "/sample/cloud/traffic/policy/hierarchical-rules",
    "userId": "user-vip-999",
    "targetService": "order-service"
  }'
```

#### ② 模拟判定返回结果

```json
{
  "success": true,
  "durationNanos": 4200,
  "rulesEvaluatedCount": 1,
  "serviceName": "sample-cloud-traffic-gray",
  "resolvedSource": "RULE",
  "effectiveTag": "v2",
  "laneName": null,
  "formatValid": true,
  "whitelistAllowed": true,
  "matched": true,
  "matchedRuleId": "rule-local-canary-fallback",
  "matchedRuleName": "本地静态保底灰度规则",
  "priority": 100,
  "targetTag": "v2",
  "hashKey": "user-vip-999",
  "hashBucket": 38,
  "hashBasisPoint": 3842,
  "strictLaneRequired": false,
  "routingPrediction": {
    "targetService": "order-service",
    "effectiveTag": "v2",
    "strictLaneRequired": false,
    "fallbackToDefault": true,
    "decision": "ROUTE_GRAY_OR_FALLBACK_BASELINE"
  }
}
```

#### ③ 核心机制与微服务边界防御说明

- **管理员线程隔离与全链路预测**：演练引擎构造 `fallbackToThreadContext=false` 的纯净 `SimpleTrafficEvaluationContext`，完整推演 `Header ➔ Query ➔ Rule ➔ Whitelist ➔ 路由强隔离预测`（含逐条 `ruleTraces`、`hashBasisPoint` 与 `routingPrediction`），全程零写入 `TrafficContextHolder`/MDC、零上报监控指标，且受 `actuator.simulate-enabled` 门禁保护。

---

### 6.4 字节码隔离低基数 Micrometer 度量指标

`TrafficMetricsManager` 将全部 `io.micrometer.*` 引用隔离至静态内部类 `MicrometerBridge`（缺失 Micrometer 零 `NoClassDefFoundError` 且全上报 `Throwable` 旁路），自动向 `MeterRegistry` 注册以下指标：

- **`ateng.cloud.traffic.requests.total`** (`Counter`)：按 `service`（目标服务，超 `max-distinct-services` 归并至 `__overflow__`）、`tag`（合法标签，超 `max-distinct-tags` 归并至 `__overflow__`；白名单异常强制归并至 `__unauthorized__` 彻底免疫高基数 OOM 攻击）与 `status`（`gray_hit`、`baseline_hit`、`fallback`、`fallback_denied`、`strict_blocked`、`whitelist_stripped`、`whitelist_rejected`、`rule_matched`、`nacos_failsafe`）维度聚合；
- **`ateng.cloud.traffic.rules.active`** (`Gauge`)：实时反映当前内存中活跃的分流规则数量。

---

## 7. 生产环境避坑与高可用调优指南

1. **WebFlux 网关与 Servlet 物理隔离红线**：响应式网关引入 `ateng-cloud-traffic` 时**严禁**同时引入 `ateng-boot-web` 或 `spring-boot-starter-web`；一旦类路径出现 Servlet 容器，Spring Boot 默认按 `SERVLET` 推导并使 `AtengTrafficReactiveAutoConfiguration` 自动让位。
2. **公网边缘入口务必收紧 Query 染色与代理信任**：面向公网的服务建议显式设置 `allow-query-tag: false`（或配置严格 `allowed-tags` 白名单）并按真实 L7 代理网段配置 `trusted-proxy-cidrs`；保持 `allow-query-identity-fallback: false`（默认）与 `response-echo.enabled: false`（默认），防止外部用户构造 URL 蹭灰度或探测内部规则名。
3. **反向排除谓词（`NOT_*`）缺省字段语义与入口限定**：当请求完全未携带目标字段时，`NOT_EXACT`/`NOT_IN`/`NOT_PREFIX`/`NOT_SUFFIX`/`NOT_CONTAINS`/`NOT_CIDR` 均判定为 `true`；在多跳共享规则拓扑中，务必搭配 `PATH`（或 `ANT_PATH`）/ `applyServices` 精准限定触发入口。
4. **全局严格隔离 vs 细粒度严格隔离与 Dubbo 联动**：`strict-lane: true` 会同时在 HTTP LoadBalancer 与 Dubbo RPC 集群层强制要求下游存在健康灰度实例；生产推荐仅对核心账务/下单服务或压测标签配置 `strict-lane-services` 与 `strict-lane-tags`，兼顾防脏写与非核心链路平滑降级。
5. **Nacos 规则下线与防误清空权衡**：`ignore-blank-config: true` 默认拦截 Nacos 意外空白推送保留 LKG 快照；正常下线某层动态规则请显式推送标准 JSON 空数组 `[]`（同时会覆盖更新本地 Failover 快照防止重启复活）。若核心业务严禁任何空数组清空，可设 `allow-empty-rules: false`。
6. **万分位与 100 桶平滑演进**：同一实验从整型 `percentage` 升级至万分位 `percentageDecimal` 或 `percentageRange` 时保持 `hashKeySource`、`hashKeyName` 与 `hashSalt` 不变即可保证 100% 单调零横跳；需要多实验互不干扰时才为新实验指定独立 `hashSalt`。
7. **HTTP Actuator POST `/simulate` 复合参数格式**：通过 HTTP POST 调用 `/actuator/traffic/simulate` 时，`headers`、`queryParams` 与 `cookies` 需传入 JSON 字符串（如 `"{\"X-Local-Canary\":\"enabled\"}"`），以兼容 Spring Boot 3.3 Actuator `@WriteOperation` 标量入参反序列化协议。

---

## 8. 完整 YAML 配置属性清单 (全量速查附录)

```yaml
ateng:
  cloud:
    traffic:
      # 是否激活全链路流量灰度治理底座 (默认: true)
      enabled: true
      # 当前微服务实例所属灰度泳道标签，空表示基线节点 (默认: "")
      tag: ""
      # 流量染色 HTTP 标准标头键名 (默认: "X-Traffic-Tag")
      header-name: "X-Traffic-Tag"
      # 流量染色 URL Query 参数键名 (默认: "traffic_tag")
      param-name: "traffic_tag"
      # 入站染色通道总开关与 Header/Query 细分门控 (默认均为 true；公网建议关闭 allow-query-tag)
      allow-inbound-tag: true
      allow-header-tag: true
      allow-query-tag: true
      # 目标健康灰度实例全下线或未命中时，是否平滑降级至基线实例 (默认: true)
      fallback-to-default: true
      # 是否开启全局金融级严格隔离模式 (默认: false)
      strict-lane: false
      # 按下游目标服务名精细化激活严格泳道隔离的服务集合 (默认: 空)
      strict-lane-services: []
      # 按流量染色标签精细化激活严格泳道隔离的标签集合 (默认: 空)
      strict-lane-tags: []
      # 是否开启跨跳泳道穿透保持语义 (默认: true)
      lane-continuity: true
      # 入站流量染色过滤器执行顺序 (默认: Ordered.HIGHEST_PRECEDENCE + 50)
      filter-order: -2147483598
      # 客户端负载均衡本地实例缓存收敛时效 (默认: 3s)
      cache-ttl: 3s
      # 允许放行的合法流量染色标签白名单集合 (默认: 空，全量放行合法格式标签)
      allowed-tags: []
      # 未授权或非法格式流量标签的安全处置策略 (STRIP: 剥离降级; REJECT: 4212 阻断; 默认: STRIP)
      whitelist-action: STRIP
      # REJECT 阻断时返回的物理 HTTP 状态码 (默认: 200; 可选 400 / 403)
      reject-http-status: 200
      # 可信反向代理 IP/CIDR 白名单集合 (非空时启用 CIDR Fail-Closed 代理头校验; 默认: 空)
      trusted-proxy-cidrs: []
      # 前置可信反向代理跳数 (仅 trusted-proxy-cidrs 为空时生效; 0 表示 Fail-Closed 仅取直连 remoteAddr)
      trusted-proxy-count: 0
      # USER_ID / TENANT_ID 上下文为空时是否允许回退读取请求头 / Query 参数
      allow-header-identity-fallback: true
      allow-query-identity-fallback: false
      # 响应头流量三元组调试回显配置
      response-echo:
        enabled: false
        debug-header-name: ""
      # Micrometer 监控指标低基数防爆上限配置
      metrics:
        max-distinct-services: 128
        max-distinct-tags: 64
      # K8s 纯内存无阻塞健康探针配置
      health:
        enabled: true
        down-on-degraded: false
      # 响应式网关动态规则桥接配置
      gateway-bridge:
        enabled: true
      # 本地静态配置的流量分流规则列表 (默认: 空)
      rules: []
      # Actuator 诊断与沙箱端点配置
      actuator:
        enabled: true
        simulate-enabled: true
        include-rule-details: true
      # 受管 Nacos 动态规则分级监听与本地 Failover 快照配置
      nacos:
        enabled: true
        group: "DEFAULT_GROUP"
        global-data-id: "traffic-rules.json"
        app-data-id: null
        prefer-app-rule: true
        merge-strategy: OVERWRITE
        max-content-size: 1MB
        ignore-blank-config: true
        allow-empty-rules: true
        local-snapshot:
          enabled: true
          directory: ""
```

---

## 9. Sample-First 全真回归验证索引

本模块文档所有 Java 示例、YAML 配置与调用轨迹均 1:1 逆向提取自已跑通的场景样例工程 [sample-cloud-traffic-gray](../ateng-cloud-samples/sample-cloud-traffic-gray/README.md)，并受以下多层次测试套件共同守护：

- **`ateng-cloud-traffic` 单元测试**：`193` 项离线全绿（覆盖配置启动强校验、16 谓词/ReDoS/万分位/正交盐值/时间窗/`applyServices`、三元组与 `context-propagation` 桥接、双栈安全清洗与可信代理 IP、Routable Health Guard、受管 Nacos 八重防线与本地快照、Gateway SPI 桥接、字节码隔离低基数指标、纯内存双栈健康探针与升级版诊断沙箱）；
- **`ateng-cloud-dubbo` 跨协议协同测试**：`172` 项离线全绿（含 `DubboTrafficCrossProtocolSyncTest` 专项验证 Provider 标签兜底、`strict-lane*`/`fallback-to-default=false` 与 `tag.force` 实时联动及入站标签归一清洗）；
- **`sample-cloud-smoke-test` 全家桶冒烟测试**：`6` 项离线全绿（在无 Actuator 依赖下同步核验核心流量 Bean 装配与零冲突运行）；
- **`sample-cloud-traffic-gray` 端到端双模集成测试**：`25` 项用例（离线 `24` 项通过 + `1` 项 `local` 真实 Nacos 闭环在激活 `-Dspring.profiles.active=local` 后全量直连真机 Config & Naming 集群实测通过并零残留清理）：

| 编号 | 测试用例名称 | 核心验证场景与断言依据 |
| :---: | :--- | :--- |
| 1 | `testOrderDispatchBaselineRouting` | 未染色普通订单调度全链路调度至基线实例（`inst-order-base ➔ inst-inv-base ➔ inst-logistics-base`） |
| 2 | `testOrderDispatchHeaderStainingAndCrossHopLaneContinuity` | 静态 Header 染色与跨跳泳道穿透（`inst-order-gray ➔ inst-inv-base ➔ inst-logistics-gray`） |
| 3 | `testOrderDispatchQueryParamStaining` | URL Query 参数 `traffic_tag=v2` 动态染色与全链路透传 |
| 4 | `testOrderDispatchRestClientPropagationAndTrajectory` | Spring 6 `RestClient` 东西向灰度调度透传与 `OrderFulfillmentVO` 轨迹返回 |
| 5 | `testOrderDispatchFeignRouting` | OpenFeign 声明式跨微服务调用出站标头透明传递与泳道穿透 |
| 6 | `testOrderDispatchCanaryHashAndSessionStickiness` | 一致性哈希百分比切流与单用户会话粘性保障 |
| 7 | `testOrderDispatchMultiCanaryPercentageRangeMutualExclusion` | 多金丝雀 `percentageRange` 互斥分桶放量与会话粘性验证 |
| 8 | `testOrderDispatchNotExactAndNotInExclusionPredicate` | `NOT_EXACT` 与 `NOT_IN` 反向排除谓词精准分流与黑名单回退基线 |
| 9 | `testOrderDispatchUserIdPredicateMatching` | 根据 `X-User-Id` 谓词规则匹配实现 VIP 用户精准分流与基线隔离 |
| 10 | `testOrderDispatchNacosRuleHotReload` | Nacos 动态流量分流规则秒级原子热更与回退验证 |
| 11 | `testOrderDispatchSuffixAndContainsPredicateRouting` | 零分配 `SUFFIX` 与 `CONTAINS` 谓词规则匹配切流 |
| 12 | `testPolicyDeclarativeTagAspect` | 声明式 `@TrafficTag(tag="v2", lane="lane-declarative-v2")` 绑定泳道、跨跳穿透与出口还原 |
| 13 | `testPolicyWhitelistDefense` | 应用层外部标签白名单防线（`STRIP` 剥离清洗与 `REJECT` 4212 阻断） |
| 14 | `testPolicyStrictLaneIsolationFailFast` | 全局严格泳道强隔离阻断（未命中灰度返回 `4210` `STRICT_LANE_BLOCK`） |
| 15 | `testPolicyGranularStrictLaneByServiceAndTag` | 按服务名（`strict-lane-services`）与按标签（`strict-lane-tags`）细粒度严格泳道隔离 |
| 16 | `testPolicyHierarchicalRuleResolutionAndMerge` | 三级规则消解（`App ➔ Global ➔ Local YAML`）`OVERWRITE` 与 `MERGE` 闭环验证 |
| 17 | `testPolicyResilientFallback` | 灰度节点全下线弹性平滑降级（零 503 报警，无感平滑回退至基线） |
| 18 | `testActuatorTrafficEndpointAndSimulationSandbox` | `/actuator/traffic` 全景查询与 `/simulate` 纳秒级无副作用沙箱模拟演练 |
| 19 | `testPrecisionCanaryTriadPropagationAndResponseEcho` | `Traffic Triad` 三元组透传、扩展谓词（`METHOD`+`ANT_PATH`+`EXISTS`+万分位+盐值）与按需响应回显 |
| 20 | `testZombieGrayNodesEliminatedByRoutableHealthGuard` | `Routable Health Guard` 提前剔除灰度僵尸节点（`unhealthy`/`weight=0`），平滑降级或 `4210` 强阻断 |
| 21 | `testExplicitOutboundOverrideAndDeclarativeBaseline` | 显式出站标头覆写线程上下文与声明式 `@TrafficTag("baseline")` 临时回归基线 |
| 22 | `testActuatorHealthProbeAndEnhancedSimulate` | `/actuator/health` 纯内存无阻塞 `traffic` 探针与升级版 `/actuator/traffic/simulate` 路由预测 |
| 23 | `testCustomTrafficRuleProviderTakesEffect` | 自定义 `@Primary TrafficRuleProvider` SPI 扩展无侵入接管分流规则生效验证 |
| 24 | `shouldPassOfflineHealthAndTrafficEndpointSelfCheck` | 离线默认自洽断言：无外部中间件时 `/actuator/health` 非阻塞探针与 `/actuator/traffic` 毫秒级 `UP` |
| 25 | `shouldVerifyRealNacosDynamicRulesAndMultiInstanceRoutingInLocalProfile` | `local` 真机闭环：真实 Nacos Config 动态热更/损坏与 ReDoS Fail-Safe/本地快照冷启回放/显式 `[]` 清理 + 真实 Naming 批量多实例 `Routable Health Guard + TrafficTag` 选路与 `@AfterEach` 零残留清理 |
