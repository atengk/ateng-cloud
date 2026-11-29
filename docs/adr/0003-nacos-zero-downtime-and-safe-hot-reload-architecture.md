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
   - **双模与并发防重**：提供 `/actuator/nacosService` 运维端点支持显式提前摘牌，底层采用 `AtomicReference` 原子状态机保障并发防重与幂等，避免重复睡眠。

2. **平滑启动预热 (Startup Preheating) 与多维元数据增强**：
   - 节点注册时统一使用 Kebab-Case 自动注入：`startup-time`（启动时间戳）、`warmup-duration`（默认 60s）、`version`、`env`、`zone`、`cluster` 与 `traffic-tag`；
   - 对外暴露 `NacosMetadataCustomizer` SPI，支持业务按需扩展元数据字典。

3. **单例 Bean 不可变性与配置安全热更 (Safe Hot-Reload)**：
   - 严禁在承载业务与事务的单例 Bean 上标注 `@RefreshScope`；
   - 动态配置热更严格收敛于 `@ConfigurationProperties` 纯属性 POJO 增量热绑；
   - 对外提供 `NacosConfigChangeListener` SPI 接口与强类型 `SafeConfigRefreshEvent` 事件双模回调，附带 MDC 日志隔离与异常捕获屏障；
   - **配置热更异常隔离屏障、JSR-303 兜底校验与失败领域事件 (`SafeConfigRefreshFailureEvent`)**：增量重绑后自动对受管 `@ConfigurationProperties` 单例执行 JSR-303 约束校验；当属性重绑失败、JSR-303 数据校验违规或受管监听器抛出未捕获异常时，框架不吞咽异常亦不阻断 Spring 容器，广播强类型 `SafeConfigRefreshFailureEvent`（封装 `dataId`、`group`、`changedKeys`、`errorMessage`、`cause` 与 `traceId`），同时联动更新 Actuator `/actuator/nacosService` 端点 `lastRefresh` 失败快照，赋能企业级机器人告警与运维排障。

4. **对称运维抽象门面 (`NacosTemplate`)**：
   - 提供完备对称的实例上下线（`markOnline` / `markOffline`）、三维坐标节点探测（按 `serviceName`、`groupName`、`clusters` 支持 `getAllInstances` / `getHealthyInstances` / `getInstances` / ` getSameZoneInstances` 返回空集合保底，`selectOneHealthyInstance` / `getMyInstance` 返回 `Optional<Instance>`）、元数据动态增删及配置读写 API；
   - 拦截底层 `NacosException`，统一转译为携带完整 `cause` 因果链的受管 `BusinessException`；
   - **多格式强类型解析、复杂泛型 (`TypeReference<T>`) 与发布预检**：支持单类型 `Class<T>` 与复杂泛型集合/字典 `TypeReference<T>` 读取及弹性查询（`getConfig` / `findConfig`，依据 DataId 扩展名自动推断 YAML/JSON/Properties），写接口发布前执行语法 Fail-Fast 校验；
   - **编程式强类型订阅门面 (`subscribeConfig`)**：对称支持 `Class<T>` 与 `TypeReference<T>` 动态配置监听，内置 $\langle\text{MDC traceId}, \text{UserContextHolder}, \text{TenantContextHolder}\rangle$ 上下文快照隔离屏障与异常捕获屏障，返回 `AutoCloseable` 并在容器停机时受管自动注销；
   - **编程式微服务实例动态变更订阅门面 (`subscribeInstances`)**：提供完备对称的 4 组重载（支持指定服务名、配置分组与集群列表），在订阅建立时立即拉取并触发首帧快照派发，自动注入并在 `finally` 恢复/清理 $\langle\text{MDC traceId}, \text{UserContextHolder}, \text{TenantContextHolder}\rangle$ 上下文快照，单次回调抛错由独立异常隔离屏障拦截，返回不可变 `AutoCloseable` 订阅句柄以实现确定性生命周期注销与资源清理。

5. **客户端负载均衡、平滑预热加权调度与自适应资源降权 (Zone & Warmup Load Balancing & Adaptive Weighting)**：
   - 基于 `@ConditionalOnClass(ServiceInstanceListSupplier.class)` 条件自动装配定制 `ZonePreferenceServiceInstanceListSupplier` 与 `NacosWarmupLoadBalancer`；
   - **同机房亲和优先**：优先向同可用区（Zone）健康实例路由流量，本区无可用节点时平滑跨区容灾降级；
   - **静态基准权重常驻与平滑加权预热算法**：始终消费实例 `nacos.weight` 基准权重，并在开启预热时结合 `startup-time` 与 `warmup-duration` 采用“连续线性升权（$\text{floorRatio} + (1.0 - \text{floorRatio}) \times (\text{uptime} / \text{warmupDuration})$）+ 10% 底噪保底权重”计算实时有效权重，通过 Nginx 平滑加权轮询（SWRR）调度；当所有候选实例有效权重完全相等时自动极速退化为均匀轮询；
   - **基于节点自身资源的自适应动态加权 (Adaptive Resource Weighting)**：对外提供 `InstanceWeightCalculator` SPI 扩展点，支持结合实例自身 CPU/内存等过载指标进行阶梯阻尼平滑降权（5s~10s 低频采样 + $\pm 15\%$ 防抖），并在全集群过载时触发安全熔断保底退化为均匀轮询，严防雪崩。
   - **非 HTTP 纯 Dubbo 应用级实例协议剥离防线 (`Non-HTTP Dubbo Instance Guard`)**：当同一微服务沿用相同应用名向 Nacos 同时注册 Spring Cloud HTTP 实例与 Apache Dubbo 3 应用级 RPC 实例时，负载均衡默认开启 `ateng.cloud.nacos.loadbalancer.exclude-non-http-dubbo-instances=true`（支持显式关闭以向后兼容）；由无状态 `NonHttpDubboInstanceGuard` 与前置 `NonHttpDubboServiceInstanceListSupplier`（并在 `ZonePreferenceServiceInstanceListSupplier` 保留纵深防线）协同识别：`preserved.register.source`（忽略大小写）非 `SPRING_CLOUD` 且元数据包含 `dubbo.metadata-service.url-params`、`dubbo.endpoints`、`dubbo.metadata.revision`、`dubbo.metadata.storage-type` 或 `dubbo.metadata-service.urls` 非空白值时判定为纯 Dubbo 实例并剔除（不带 `preserved.register.source` 的第三方或手工普通 HTTP 实例绝不误杀）；全过滤为空时严格 Fail-Closed 返回空列表并记录清晰告警日志，绝不向 Dubbo 端口误投 HTTP 流量；`NacosTemplate` 与 `ZoneAffinityInstanceFilter` 维持原始全量可见性不变。

6. **长连接通信事件总线 (Connection Event Bus)**：
   - 注册底层 Nacos 原生 gRPC `ConnectionEventListener`，在断开或重连时向 Spring 上下文广播强类型 `NacosConnectionEvent`（封装 `NAMING`/`CONFIG` 模块标识、`CONNECTED`/`DISCONNECTED` 状态与远端地址）；
   - 联动 `NacosMetricsManager` 实时统计连接抖动标尺并输出结构化告警日志。

7. **全景健康诊断器与深水区安全预检 (`NacosHealthChecker`)**：
   - 统一收敛启动健康自检（实现 `SmartInitializingSingleton`），集中输出配置导入规范、长连接状态与元数据拓扑全景报告；
   - **K8s 停机排空安全时限对比预警**：排查 `drain-timeout`，超过 25s 安全阈值时输出明确 WARN 引导，防范容器被 `SIGKILL` 强杀；
   - **容灾快照 (Failover Snapshot) 磁盘可写性预检**：启动期主动探测本地快照缓存目录写入权限，防御容器只读根文件系统导致容灾失效；
   - **预热可观测性透出**：在 `/actuator/nacosService` 端点与 Micrometer 标尺中透出预热剩余倒计时（`warmupRemainingSeconds`）与完成态标识；
   - **智能网卡绑定探测与 127.0.0.1 回环高危安全防御 (`NetworkAddressResult`)**：以不可变结构体形式绑定物理网卡名称与选中的宿主 IP，并在启动 ASCII 横幅中全景透出；检测到 `127.0.0.1` 回环地址时输出高危安全 WARN 告警，开启 `fail-on-loopback: true` 时 Fail-Fast 阻断启动；按自然字典序格式化输出注入注册中心的实例元数据全景快照字典。

8. **100% 离线自洽单测铁律**：
   - 默认配置 `discovery.enabled: false` 与 `config.enabled: false` 时，所有治理组件自动平滑 No-Op 降级，保障 CI 环境秒级绿灯；
   - 针对公网/私有真实 Nacos 的联调测试，收敛于 `application-local.yml` 本地 profile 触发。

## Consequences

1. **全场景工业级覆盖**：系统性消除了多网卡 IP 漂移、敏感配置明文泄露、跨机房高延迟、网络分区断连雪崩、权重失灵及 K8s 停机强杀等高频生产故障。
2. **零 502 滚动发布保障**：全自动的主动注销与排空窗口配合平滑预热，彻底消除了微服务滚动发布时的瞬间调用报错与冷启动雪崩。
3. **生命周期绝对安全**：彻底杜绝 `@RefreshScope` 滥用引发的深层内存泄漏与锁悬挂问题。
4. **CI/CD 高度稳定**：离线单测与本地真实联调彻底解耦，杜绝因外部网络抖动导致 GitHub CI 构建失败。
5. **全链路拓扑感知与热更闭环运维**：业务不仅可实时、轻量订阅微服务实例变动并优雅反注册，还能解耦捕获配置热更失败事件与审计网卡绑定拓扑，形成从开发编码、启动自检到运行时应急的全维高可用闭环。
