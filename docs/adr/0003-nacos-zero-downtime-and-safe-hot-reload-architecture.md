# Nacos 流量无损上下线与配置安全热更架构设计

## Context

在分布式微服务高并发生产环境中，服务节点的滚动发布、水平伸缩及配置变更面临两大典型故障隐患：
1. **发布期 502 / 调用超时风暴**：当节点关机时，若直接关闭 Spring 容器并销毁连接池与 Web 容器，上游网关与调用端（Feign / Dubbo）由于服务注册表缓存未刷新，仍会将流量路由至下线节点，造成请求失败；新节点启动时，因 JVM JIT 尚未完成和连接池冷启动，突发全量请求易致使节点瞬时打崩。
2. **`@RefreshScope` 状态断裂隐患**：滥用 Spring Cloud 原生 `@RefreshScope` 对 `@Service`、`@Component` 等单例进行物理重建，在高并发下会导致未完成事务断裂、并发锁悬挂及内部线程池脏读。

此外，微服务单元测试与 GitHub Actions CI 构建必须保持 100% 离线自洽，严禁强依赖外部物理 Nacos 集群。

## Decision

确立 `ateng-cloud-nacos` 核心治理架构契约：

1. **无损上下线双阶段状态机 (Graceful Deregistration & In-flight Draining)**：
   - 实现最高优先级 `SmartLifecycle`（`phase = Integer.MAX_VALUE`）停机生命周期编排：
     - **第一阶段（主动注销与流量阻断）**：主动向 Nacos 撤销实例注册，并联动切换 Actuator 探针为 `ReadinessState.REFUSING_TRAFFIC`（返回 `OUT_OF_SERVICE`），通知外部 SLB / K8s 切断新流量；
     - **第二阶段（安全排空窗口）**：受控阻塞排空 `drain-timeout`（生产默认 10s，强类型 `Duration`），等待全网注册表缓存刷新并在途请求处理完毕；
     - **第三阶段（放行销毁）**：放行后续容器销毁与资源释放。
   - **并发排空等待、停机永锁与领域事件**：底层采用 `ReentrantLock` + `CountDownLatch` 取代纯 CAS 立即返回——当 `markOffline()` 正处于 `DRAINING` 窗口时若容器同步收到 `SIGTERM` 停机信号，`markOfflineForShutdown()` 会严格等待排空窗口完成再放行容器销毁；一旦进入停机排空则锁定 `shuttingDown` 终态标志，禁止滞后的 `markOnline()` 运维指令在停机中复活注册；所有状态迁移（`UP -> DRAINING -> OUT_OF_SERVICE -> UP`）均广播强类型 `NacosLifecycleStateChangeEvent`；`/actuator/nacosService` 运维端点支持 `ateng.cloud.nacos.endpoint.write-enabled` 写操作护栏。

2. **平滑启动预热 (Startup Preheating)、统一拓扑解析与多维元数据增强**：
   - 由 `NacosTopologyResolver` 统管单一真源的 Zone（`metadata.zone > properties.zone > spring.cloud.loadbalancer.zone > ZONE > REGION`）与 Cluster（`metadata.cluster > properties.cluster > spring.cloud.nacos.discovery.cluster-name`）消解，消除元数据注入、`NacosTemplate`、负载均衡、健康探针与端点之间的拓扑漂移；
   - 节点注册时统一使用 Kebab-Case 自动注入：`startup-time`（启动时间戳）、`warmup-duration`（默认 60s，支持 `0s` 显式关闭预热及 `DurationStyle` 全格式解析）、`version`、`env`、`zone`、`cluster` 与 `traffic-tag`；过滤空键值并在启动日志边界经 `ConfigMasker.maskMap` 脱敏；
   - `NacosDiscoveryPropertiesPostProcessor` 以 `PriorityOrdered` 高优先级挂载，仅当用户未显式覆盖默认集群时同步注入规范化集群名；对外暴露 `NacosMetadataCustomizer` SPI 支持按 `Ordered` 顺序扩展。

3. **单例 Bean 不可变性、影子预绑原子回滚与解析安全防线 (Safe Hot-Reload & Parser Hardening)**：
   - **全维度 `@RefreshScope` 阻断 (`SingletonImmutabilityGuard`)**：通过 `AnnotatedElementUtils.isAnnotated` 覆盖直接注解、元注解组合、`@Bean` 工厂方法及 `scopedTarget.*` 代理，同时拦截 `@Service`/`@Repository`/`@RestController` 与 `@ConfigurationProperties` 单例挂载 `@RefreshScope`；
   - **影子预绑与 Last-Known Good 原子回滚 (`NacosConfigRefreshEngine`)**：实现 `Ordered.LOWEST_PRECEDENCE` 配合 `ReentrantLock` 串行化刷新，以带 TTL 的一次性 `AtomicReference<PendingRefreshSource>` 消除跨次刷新源串台；仅针对变更键命中的 `@ConfigurationProperties` 单例先在影子副本上执行 `Binder` 预绑定与 `ValidatorUtil` JSR-303 校验（兼容 POJO、Java `record` 与 `@ConstructorBinding`），任一违规即全量拒绝（All-or-Nothing）并将已被 Spring Cloud 原生 `ConfigurationPropertiesRebinder` 改写的线上 Bean 原子回滚至 Last-Known Good 基线且不推进快照指针；捕获重绑/校验/监听器异常经 `ConfigMasker.maskMessage` 脱敏并合并 `addSuppressed` 后广播 `SafeConfigRefreshFailureEvent`，同步更新 `/actuator/nacosService` 与 Micrometer 计时/失败指标；
   - **多格式解析与反炸弹防线 (`NacosConfigParser`)**：默认执行 `ateng.cloud.nacos.config.max-content-size`（`DataSize`，默认 `2MB`）容量护栏，YAML 启用 SnakeYAML `SafeConstructor` + `LoaderOptions` 阻断 Alias Bomb、嵌套深度炸弹、递归键与非安全标签，JSON 开启 `FAIL_ON_TRAILING_TOKENS`，Properties 原生支持点号嵌套对象与数组下标展开及干净 UTF-8 无时间戳序列化；
   - **统一上下文屏障 (`NacosContextBarrier`)**：复用 `ateng-boot-core` `AsyncContext` 快照能力，区分同步透传（`run`/`call`/`callWithTrace`）与异步洁净隔离（`runIsolated`/`callIsolated`/`callIsolatedWithTrace`），杜绝跨线程租户/用户上下文串台。

4. **对称运维抽象门面与单订阅串行最新优先派发 (`NacosTemplate` & `NacosSubscriptionDispatcher`)**：
   - **对称治理与原子快照 CAS**：提供完备对称的实例上下线（`markOnline` / `markOffline`）、单实例与批量编程式注册/注销（`registerInstance`/`deregisterInstance`/`batchRegisterInstances`/`batchDeregisterInstances`）、三维坐标节点探测（`selectOneHealthyInstance` 按实例动态权重执行加权随机选路）、批量原子元数据维护（单次 gRPC 推送、同步 `metadataProvider` 并在远端失败时原子回滚本地属性）以及配置原子快照与乐观锁（`ConfigSnapshot`、`computeConfigMd5`、`getConfigSnapshot`、`getConfigOrDefault` 与全重载 `publishConfigCas`）；
   - **单订阅串行最新优先异步订阅 (`NacosSubscriptionDispatcher`)**：`subscribeConfig` 与删除感知型 `subscribeConfigOptional` 统一采用 `ConfigService.getConfigAndSignListener` 消除首次拉取到挂接监听窗口漏推；`subscribeInstances` 先注册监听器再拉取首帧并通过 `healthyOnly`（默认 `true`）保证首帧与增量推送口径 100% 一致；所有回调默认卸载至受管线程池 `nacosSubscriptionExecutor`，由 `NacosSubscriptionDispatcher` 保证同一句柄严格单线程串行、高频突刺自动折叠保留最新一帧、关闭即刻熔断在途交付，配置回调异常自动联动 `SafeConfigRefreshFailureEvent` 与 `NacosMetricsManager`；
   - **异常因果转译与无过时 SDK 依赖**：100% 拦截底层 `NacosException` 转译为携带完整 `cause` 链的 `BusinessException`，移除已废弃的 `NacosServiceManager.getNamingService(Properties)` 调用，且在 `isDiscoveryAvailable()` 严格核验 `spring.cloud.nacos.discovery.enabled`。

5. **客户端负载均衡、3s 缓存协同、预热加权与 Push Storm 边界决策**：
   - **LoadBalancer 3s 缓存 TTL 协同**：在 `AtengNacosLoadBalancerAutoConfiguration` 中通过 `static BeanPostProcessor` 非侵入式收敛 `LoadBalancerCacheProperties.ttl` 至 `ateng.cloud.nacos.loadbalancer.cache-ttl`（默认 `3s`，显式配置 `spring.cloud.loadbalancer.cache.ttl` 时优先尊重后者），消除 Spring Cloud 默认 35s 实例变更滞后引发的发布期幽灵路由，且不产生重复 Bean 冲突；
   - **同机房亲和与 `ReentrantLock` SWRR**：`ZonePreferenceServiceInstanceListSupplier` 委托 `NacosTopologyResolver` 统管可用区解析并拦截 `NaN`/`Infinity` 非法权重；`NacosWarmupLoadBalancer` 以 `ReentrantLock` 守护 SWRR 调度状态（兼容 JDK 21+ 虚拟线程防 Pinning），对 `floorRatio` 严格钳制在 `[0.0, 1.0]`，并通过 `fallback-on-all-zero-weight`（默认 `true` 保底，设为 `false` 时单/多全零权重均严格返回 `EmptyResponse` Fail-Closed）支持严苛摘流隔离；
   - **自适应资源加权与 Push Storm 防线边界（Explicit Non-Goal）**：`AdaptiveInstanceWeightCalculator` 改用 `ConcurrentLruCache` 并以 `serviceId:host:port` 隔离跨服务缓存槽，免疫 `NaN`/`Infinity` 指标。**架构明确不内置后台高频采集并向 Nacos 推送 CPU/内存元数据的定时上报器**：在百/千节点集群中，高频修改实例元数据会诱发 Nacos 服务端全网 Push Storm 与 Raft/Distro 写放大拖垮注册中心；自适应调谐仅消费低频静态/外部治理面注入指标或业务自定义 `InstanceWeightCalculator` SPI 扩展；
   - **非 HTTP 纯 Dubbo 应用级实例协议剥离防线 (`Non-HTTP Dubbo Instance Guard`)**：在 `AtengNacosLoadBalancerClientConfiguration` 中显式编排 `Discovery -> [Caching] -> NonHttpDubboServiceInstanceListSupplier -> ZonePreferenceServiceInstanceListSupplier` 责任链（尊重 `spring.cloud.loadbalancer.cache.enabled`），全过滤为空时严格 Fail-Closed 返回空列表，不误杀第三方普通 HTTP 实例。

6. **长连接通信事件总线与低开销可观测性 (`Connection Event Bus` & `NacosMetricsManager`)**：
   - `NacosConnectionEventListener` 优先读取 `RpcClient.getLabels().get("module")` 与 `Connection.serverInfo` 解析模块类型与远端地址，回调受 `NacosContextBarrier.runIsolated` 隔离；`NacosConnectionManager` 配备 `AtomicBoolean destroyed` 终态护栏阻断容器销毁后的滞后注册，并与 `NacosTemplate` 懒探测协同补齐延迟初始化客户端监听；
   - `NacosMetricsManager` 对 `nacos.instances.healthy` 启用 5s Single-Flight `ConcurrentLruCache` 防 Prometheus 高频拉取打爆 Nacos 服务端；新增 `nacos.config.refresh.duration`（Timer）与 `nacos.subscriptions.active`（Gauge），并将 `nacos.lifecycle.state` 细化为三态（`1.0=UP`、`0.5=DRAINING`、`0.0=OUT_OF_SERVICE`）。

7. **全景健康诊断器、K8s 降级防雪崩健康探针与智能网卡侦测**：
   - **K8s 降级防雪崩探针 (`NacosHealthIndicator`)**：条件隔离装配于可选 `HealthIndicator`，`DRAINING`/`OUT_OF_SERVICE` 上报 `OUT_OF_SERVICE`，双关离线返回 `UP (OFFLINE/DISABLED)`，Nacos 瞬断或快照不可写时默认（`down-on-disconnected=false`）保持 `UP` 并附带 `degraded=true` 与告警列表，杜绝注册中心抖动引发 K8s 全集群级联重启雪崩；
   - **多网卡精准侦测 (`NacosNetworkAddressDetector`)**：扩展容器/K8s/VPN/桌面虚拟网卡默认黑名单，支持 CIDR、通配符与前缀匹配，结合 OS 内核 UDP 路由探测与 `NetworkInterface.getIndex()` 确定性排序，识别全段回环（`127.x`/`::1`）并提供 `fail-on-missing-interface` 守卫；
   - **全景启动诊断 (`NacosHealthChecker`)**：双关离线跳过物理快照目录创建，启用时校验 `config` 与 `naming` 双目录可写性，复用缓存网卡结果并在 `UNKNOWN` 服务端状态时不伪造 `UP`。

8. **100% 离线自洽单测铁律与双模联调**：
   - 默认配置 `discovery.enabled: false` 与 `config.enabled: false` 时，所有治理组件自动平滑 No-Op 降级，保障 CI 环境秒级绿灯；
   - 针对公网/私有真实 Nacos（注册发现与配置中心）的联调测试，收敛于 `application-local.yml` 本地 profile 触发并在 `@AfterEach` 确定性清理临时配置与元数据。

## Consequences

1. **全场景工业级覆盖**：系统性消除了多网卡 IP 漂移、敏感配置明文泄露、跨机房高延迟、网络分区断连雪崩、权重失灵及 K8s 停机强杀等高频生产故障。
2. **零 502 滚动发布保障**：全自动的主动注销与排空窗口配合平滑预热，彻底消除了微服务滚动发布时的瞬间调用报错与冷启动雪崩。
3. **生命周期绝对安全**：彻底杜绝 `@RefreshScope` 滥用引发的深层内存泄漏与锁悬挂问题。
4. **CI/CD 高度稳定**：离线单测与本地真实联调彻底解耦，杜绝因外部网络抖动导致 GitHub CI 构建失败。
5. **全链路拓扑感知与热更闭环运维**：业务不仅可实时、轻量订阅微服务实例变动并优雅反注册，还能解耦捕获配置热更失败事件与审计网卡绑定拓扑，形成从开发编码、启动自检到运行时应急的全维高可用闭环。
