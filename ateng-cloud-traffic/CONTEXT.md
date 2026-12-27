# Traffic Context

微服务全链路流量染色、泳道隔离与金丝雀灰度路由限界上下文，负责统一纳管微服务全域流量染色三元组、双栈零信任入站评估与安全清洗、启动期与运行期规则语义防卫、Spring Cloud LoadBalancer 前置健康与灰度复合调度责任链、万分位高精度正交实验粘性切流、受管 Nacos 动态规则引擎与本地 Failover 快照、响应式网关与 Dubbo 跨协议协同，以及低基数可观测度量与纯内存 K8s 健康探针。

## Language

**Traffic Tag**:
贯穿微服务全调用链路的流量染色标记（标准标头 `X-Traffic-Tag`），用于在分布式调用拓扑中精确指示当前请求所属的灰度版本或隔离环境（合法格式 `^[A-Za-z0-9._-]{1,64}$`，大小写不敏感基线别名 `default` / `baseline` / `none` 统一归基线）。
_Avoid_: 灰度标识, 环境参数, 分组标签, 流量头

**Traffic Triad**:
贯穿入站、线程上下文、MDC 日志、Reactor 上下文、Micrometer `context-propagation` 与跨进程 HTTP 标头的流量三元组 $\langle\text{X-Traffic-Tag}, \text{X-Traffic-Lane}, \text{X-Traffic-Rule}\rangle$，支持按需受控响应头调试回显（`response-echo`），完整承载流量标签、逻辑泳道与命中规则溯源信息。
_Avoid_: 三标签, 灰度扩展头, 附加路由头

**Traffic Lane**:
由具有相同流量染色标签或相同服务版本的微服务实例子集构成的逻辑隔离调用通路（分为基线默认泳道与金丝雀灰度泳道）。
_Avoid_: 灰度集群, 虚拟环境, 隔离分组

**Routable Health Guard**:
位于协议剥离防线之后、灰度版本过滤之前的实例可路由健康前置屏障（`TrafficRoutableHealthServiceInstanceListSupplier`），提前剔除 `nacos.healthy=false`、`nacos.weight <= 0 / NaN / Infinite`、`nacos.enabled=false` 等僵尸实例及重试排除节点，防止僵尸灰度节点骗过空池检测而引发请求黑洞或逃逸严格隔离。
_Avoid_: 节点过滤, 僵尸清理, 健康筛选器

**Three-Tier Routing Chain**:
按照「前置协议剥离防线（Non-HTTP Dubbo Instance Guard）➔ 可路由健康前置防线（Routable Health Guard）➔ 业务版本隔离（Traffic Tag）➔ 拓扑机房亲和（Zone Preference）➔ 启动平滑预热加权（Warmup Weight）」严格时序级联执行的 Spring Cloud LoadBalancer 复合调度责任链（父上下文同步校准 `LoadBalancerCacheProperties` 缓存 TTL）。
_Avoid_: 负载均衡过滤器, 实例选择器链, 级联路由

**Lane Continuity**:
在多级微服务调用链中，当下游中间某个服务未发布灰度节点而触发降级至基线后，仍保留原始流量三元组并在后续向外出站调用（`RestTemplate` / `RestClient` / `WebClient` / OpenFeign / Dubbo）中重新回升至目标灰度泳道的穿透保持语义。
_Avoid_: 跨跳穿透, 标签保留, 泳道回升, 跨级灰度

**Sticky Canary Partitioning**:
基于无状态 32 位 `MurmurHash3` 一致性哈希算法、支持 **10,000 万分位精细桶空间（`0 ~ 9999`，`0.01%` 精度 `percentageDecimal`）** 且兼容既有 100 桶（`0 ~ 99`）语义的百分比流量切流机制，确保同一业务实体（用户 ID、租户 ID、客户端 IP、Cookie、Header 等）在多次请求与扩缩容区间演进中始终稳定命中同一泳道。
_Avoid_: 随机分流, 比例切流, 随机抽样

**Orthogonal Experiment Salt**:
流量规则级可选哈希盐值（`hashSalt`），将不同并行灰度实验映射至相互正交独立的哈希桶空间，避免多组并发灰度实验始终重叠命中同一批尾部用户。
_Avoid_: 随机种子, 混淆盐, 哈希偏移

**Resilient Fallback**:
当目标服务实例列表中不包含匹配标签的健康灰度实例时，调度引擎自动平滑回退至基线稳定实例并记录降级指标（`fallback`）与告警日志的生产级高可用容灾兜底策略；关闭时（`fallback-to-default=false`）拒绝降级并记录 `fallback_denied`。
_Avoid_: 兜底路由, 降级重试, 找不到节点回退

**Strict Lane Isolation**:
在金融交易或关键隔离场景下，当请求携带灰度标签但在下游未命中对应健康灰度实例时（支持按全局、目标服务名或特定灰度标签精细化界定隔离范围，并与 Dubbo 集群层 `tag.force` 跨协议对齐），立即抛出受管业务异常（`4210 STRICT_LANE_BLOCK`）并 Fail-Fast 阻断请求的强隔离策略。
_Avoid_: 强行报错, 隔离中断, 熔断拦截

**Dual-Stack Traffic Evaluation**:
在纯响应式网关/WebFlux（含与 `ateng-cloud-gateway` 共存时的 `TrafficGatewayTagResolverBridge` SPI 桥接）与阻塞式业务微服务（Servlet + 可选 `WebClient` 独立装配）双栈架构中，保持运行时物理隔离并复用同一套规则、入口门控与白名单语义完成入站评估、响应回显与出站透传的双模治理机制。
_Avoid_: 混合过滤器, 通用拦截器, 跨栈包装

**Trusted Proxy IP Guard**:
入站真实客户端 IP 与身份字段提取的零信任 Fail-Closed 安全防线：默认 `trusted-proxy-count=0` 且 `trusted-proxy-cidrs=[]` 仅采信物理对端 `remoteAddr`，支持基于 `CidrMatcher` 的可信代理网段校验或受控跳数反溯，并配合入口通道门控（`allow-inbound-tag` / `allow-header-tag` / `allow-query-tag`）与默认关闭的 `allow-query-identity-fallback` 全面封堵公网伪造代理头与 URL 越权蹭灰度。
_Avoid_: XFF 解析, 代理头信任, IP 透传

**Hierarchical Rule Resolution**:
按照「应用专属动态规则 ➔ 全局公共动态规则 ➔ 本地静态保底规则」（支持 `prefer-app-rule=false` 切换为全局优先）三级优先级消解或按序合并（`OVERWRITE` / `MERGE`）的流量分流规则供给契约，规则支持 16 种无 SpEL 谓词操作符（含 `CIDR`、`NOT_CIDR`、`ANT_PATH`、`EXISTS`、`NOT_EXISTS` 与全系列反向谓词）、`METHOD` 字段、`applyServices` 作用域与 `[validFrom, validTo)` 时间窗。
_Avoid_: 本地规则覆盖, 静态配置表, 混合规则列表

**Managed Nacos Rule Engine**:
具备“先注册监听后拉取防竞态、SHA-256 指纹防回声、1MB 报文上限防 OOM、`TrafficRuleValidator`（`4213`）与 ReDoS 防卫 Fail-Safe 保留 LKG 快照、空白推送防误清与显式 `[]` 控制、原子磁盘本地 Failover 快照（`TrafficLocalSnapshotStore`）及断网重连自动对账自愈”的受管 Nacos 动态规则引擎。
_Avoid_: 简单监听器, Nacos 拉取器, 规则订阅器

**Declarative Lane Binding**:
通过声明式 `@TrafficTag` 注解在方法或类级别显式绑定流量标签与可选泳道名（支持字面量、`${...}` 占位符与基线别名临时清标，严禁 SpEL），原生兼容同步方法与响应式 `Mono` / `Flux` 返回值，并在退出作用域时确定性还原前置三元组快照。
_Avoid_: 动态代理切标, 临时改标, 注解切流

**Canary Hash Range**:
在一致性哈希分桶模型中基于半开区间 `[min, max)` 实现多金丝雀灰度版本互斥放量与并行验证的切流区间契约。
_Avoid_: 灰度范围, 分流比例段, 权重区间

**Traffic Tag Whitelist Guard**:
微服务应用层防御外部恶意伪造或格式非法流量染色标头的纵深校验屏障（覆盖入站 Header/Query 与规则产出 `targetTag`），支持 `STRIP`（物理剥离降级基线并清理请求头视图）与 `REJECT`（`4212` 快速阻断与可配物理 HTTP 状态码），监控维度强制归并至 `__unauthorized__` 防止高基数 OOM。
_Avoid_: 标签过滤, 防伪拦截, 安全名单

**Non-Blocking Traffic Health Probe**:
纯内存零网络 I/O 的双栈 K8s 健康探针（`AtengTrafficHealthIndicator` / `AtengTrafficReactiveHealthIndicator`），实时汇总实例标签、规则数量、Nacos 订阅与 Fail-Safe 状态及指标基数水位；默认 `down-on-degraded=false` 保持 `UP` 并标示 `degraded=true`，杜绝配置中心抖动引发 K8s 探针级联雪崩。
_Avoid_: 远程探活, Nacos Ping 探针, 同步健康检查

**Standalone Feign Propagation**:
在未引入全量 Feign 治理底座的轻量微服务中，按需独立装配 Feign 出站染色拦截器（支持三元组透传与脏值清洗）并在全量组件存在时自动平滑让位的正交解耦透传机制。
_Avoid_: Feign自动注入, 拦截器让位, 独立Feign适配

**Order Fulfillment Lane Trajectory**:
以电商订单履约（`order-service` ➔ `inventory-service` ➔ `logistics-service`）为领域原型的微服务灰度全链路调用轨迹模型，以强类型 `OrderFulfillmentVO` 显式呈现每个微服务节点真实选中的实例 ID、版本标签、泳道名与命中规则。
_Avoid_: 链路日志, 追踪报告, TraceReport, 测试链路
