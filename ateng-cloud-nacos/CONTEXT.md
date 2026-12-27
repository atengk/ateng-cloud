# Nacos Context

Nacos 服务注册发现与动态配置中心治理上下文，负责微服务集群节点动态寻址、元数据拓扑及基于 Spring Boot 3 标准规范的配置热更。

## Language

**Registration**:
微服务实例向 Nacos 注册中心主动上报自身网络地址、端口及元数据的生命周期行为。
_Avoid_: 发布, 挂载, 登记

**Discovery**:
服务调用方从 Nacos 服务端按服务名、分组与集群列表（`serviceName`、`groupName`、`clusters`）三维坐标拉取可用健康节点拓扑并建立本地缓存路由表的过程。
_Avoid_: 寻址, 探测, 查表

**Namespace**:
Nacos 租户层级的最高物理隔离单元，用于开发、测试与生产等不同运行环境的物理隔离。
_Avoid_: 环境名, 租户空间

**Group**:
同一命名空间下用于隔离不同业务线、项目群或应用集合的次级配置聚合分组。
_Avoid_: 分类, 分组名

**DataId**:
Nacos 配置中心中特定配置集文件的唯一资源标识符（通常对齐应用名与扩展名，如 `order-service.yaml`）。
_Avoid_: 配置文件名, 配置键

**Ephemeral Instance**:
基于心跳探针保活的临时服务节点，当心跳丢失时由注册中心自动摘除（微服务应用默认模式）。
_Avoid_: 动态节点, 瞬态实例

**Persistent Instance**:
基于主动健康检查由服务端主动探测的持久化服务节点，即使健康状态异常也不会自动从注册表注销。
_Avoid_: 静态节点, 固定实例

**Graceful Deregistration**:
微服务在停机前主动向 Nacos 撤销实例注册并阻断新流量接入的生命周期行为。
_Avoid_: 停机, 实例杀死, 强制注销

**In-flight Draining**:
实例注销后、Spring 容器物理销毁前，安全等待全网客户端刷新注册表缓存并处理完毕已有在途请求的时间窗口。
_Avoid_: 睡眠等待, 延迟停机, 悬挂

**Startup Preheating**:
节点注册时注入启动时间戳元数据，协同调用端负载均衡器在预热期内按平滑权重曲线分配流量的冷启动防御机制。
_Avoid_: 热身, 慢启动, 启动延迟

**Safe Hot-Reload**:
恪守单例 Bean 不可变性铁律（严禁 `@RefreshScope` 物理重建），通过受控串行化与影子预绑验证对 `@ConfigurationProperties` 纯属性 POJO 实施增量绑定，并在校验失败时原子回滚至 Last-Known Good 基线快照的安全热更模型。
_Avoid_: 动态刷新, 重构Bean, 动态重载

**Shadow Pre-Bind & Atomic Rollback**:
在配置热更正式生效前，先对受影响的 `@ConfigurationProperties` 影子副本执行 `Binder` 预绑定与 JSR-303 全量约束校验；任一违规即全量拒绝（All-or-Nothing），并将已被原生重绑器改写的线上单例原子回滚至 Last-Known Good 基线值且保持快照指针不前移的容灾防线。
_Avoid_: 试运行校验, 软回退, 脏值覆盖

**Instance Metadata**:
附加于微服务注册节点上的多维描述键值字典（涵盖版本、环境、启动时间戳、流量染色与机房拓扑）。
_Avoid_: 节点标签, 实例属性, 自定义标头

**Zone Affinity**:
优先将调用流量路由至同机房可用区健康节点、并在本区全宕时平滑跨区容灾降级的亲和调度机制。
_Avoid_: 区域绑定, 机房路由, 局部调用

**Failover Snapshot**:
当 Nacos 服务端不可达或长连接网络分区时，客户端自动读取的本地磁盘配置快照与内存服务拓扑熔断备份。
_Avoid_: 本地兜底, 离线缓存, 静态备份

**Protection Threshold**:
微服务健康实例占比低于设定安全水位时触发的过载保护状态，客户端感知该状态以防盲目剔除幸存节点导致雪崩。
_Avoid_: 限流阈值, 熔断水位, 警戒线

**Dual-Mode Adaptive Test**:
基于 `@Profile("!local")` 在同一测试套件中无缝切换离线自洽 Mock 与本地真实网络通信的测试集成架构。
_Avoid_: 本地双跑测试, 离线测试分离, 双套测试

**Resilient Config Import**:
基于 Spring Boot 3 `optional:classpath:` 探测规范在外部配置缺失时静默降级而不阻断容器启动的弹性加载机制。
_Avoid_: 静默加载, 隐式配置, 容错导入

**Bean Immutability Guard**:
在容器启动阶段扫描拦截通过直接注解、元注解或 `@Bean` 工厂方法将 `@RefreshScope` 挂载于 `@Service`/`@Repository`/`@RestController`/`@ConfigurationProperties` 等受管单例的非法声明，强行杜绝物理销毁导致在途事务断裂与锁悬挂的架构防卫机制。
_Avoid_: 作用域拦截器, 刷新检查器

**Sensitive Desensitization Barrier**:
在审计日志、异常消息、`toString` 打印、Actuator 诊断输出与监控导出边界对命中内置及自定义敏感特征键（`password`、`secret`、`token`、`api_key`、`private_key`、`authorization`、`cert`、`pem` 等）及校验回显值自动实施星号掩码，且在业务内存中 100% 保留真实明文的防御屏障。
_Avoid_: 日志脱敏器, 敏感字段擦除

**Connection Event Bus**:
Nacos 客户端底层长连接（gRPC）生命周期状态变更时向 Spring 上下文广播的强类型领域事件体系，携带模块类型、连接状态与远端地址。
_Avoid_: 连接轮询器, 断线重连器, 状态探针

**Zone & Warmup Load Balancing**:
协同 Spring Cloud LoadBalancer 实现的同机房可用区就近亲和、实例静态基准权重（`nacos.weight`）感知与启动预热期连续线性升权平滑加权轮询（SWRR）调度机制。
_Avoid_: 局部负载均衡, 客户端寻址器, 权重放大器

**Adaptive Resource Weighting**:
协同下游节点自身系统负载（CPU/内存）与调用端选择器，在实例过载时按阶梯阻尼曲线动态调低调度权重并在全集群过载时自动兜底防雪崩的自适应保护机制。
_Avoid_: 动态权重, 动态限流, 资源调度

**Non-HTTP Dubbo Instance Guard**:
在 Spring Cloud LoadBalancer 负载均衡链路中，依据实例元数据特征与注册来源精准识别并剥离同名 Nacos 服务下非 HTTP 的纯 Dubbo 应用级 RPC 实例的协议隔离防线，对正常 Spring Cloud 与第三方普通 HTTP 实例保持零误杀。
_Avoid_: Dubbo过滤开关, 协议拦截器, 端口黑名单

**Typed Config Subscription**:
基于强类型 `Class<T>` 与复杂泛型 `TypeReference<T>`（集合/字典）自动反序列化、原子拉取挂接（`getConfigAndSignListener`）、删除清空感知（`subscribeConfigOptional`）、基于 `AsyncContext` 的上下文隔离屏障、受管线程池单订阅串行最新优先派发（Serialized Latest-Wins）与生命周期受管注销的动态配置编程式订阅机制。
_Avoid_: 动态监听器, 原始回调, 字符串钩子

**Instance Change Subscription**:
基于受管生命周期、自动注销句柄（`AutoCloseable`）、首帧与增量推送口径一致（`healthyOnly` 可选）及单订阅串行最新优先派发的服务实例拓扑（支持按服务、分组与集群列表三维坐标）动态变更编程式订阅机制。
_Avoid_: 节点监听, 实例回调钩子, 原始监听器

**Serialized Latest-Wins Subscription**:
将 Nacos SDK 回调卸载至受管线程池并保证同一订阅句柄任意时刻至多单线程串行执行、高频突刺推送自动折叠保留最新一帧且关闭句柄即刻熔断在途交付的异步派发调度模型（`NacosSubscriptionDispatcher`）。
_Avoid_: 异步线程池回调, 无序广播, 队列堆积

**Config Snapshot & CAS**:
将 Nacos 配置正文与其同口径 UTF-8 32 位小写十六进制 MD5 摘要封装为不可变原子快照（`ConfigSnapshot`），协同 `publishConfigCas` 构成并发乐观锁更新闭环的读写模型。
_Avoid_: 配置版本对象, 哈希缓存

**Topology Resolution**:
由 `NacosTopologyResolver` 统管单一真源的可用区（Zone）与集群（Cluster）优先级消解策略，确保元数据注入、`NacosTemplate`、负载均衡器、健康探针与运维端点拓扑口径 100% 一致。
_Avoid_: 机房兜底读取, 环境变量硬取

**Degraded-Safe Health Indicator**:
遵循 Kubernetes 生产防雪崩语义的 Spring Boot Actuator 健康探针（`NacosHealthIndicator`）：优雅下线期返回 `OUT_OF_SERVICE`，双关离线返回 `UP`，注册中心瞬断默认保持 `UP` 并标注 `degraded=true` 防级联重启雪崩（支持显式开启 `down-on-disconnected=true` 转报 `DOWN`）。
_Avoid_: 强失败探针, Nacos心跳接口

**Safe Config Refresh Failure Event**:
在配置动态热更流程中，当配置属性增量重绑、JSR-303 数据校验未通过或受管监听器处理过程抛出未捕获异常时触发派发的强类型 Spring 领域事件，携带错误描述、根因链、受影响键集及 MDC 链路追踪上下文。
_Avoid_: 刷新错误监听器, 热更异常回调, 报错日志

**Network Address Detection**:
自动遍历宿主网卡、清洗虚拟/桥接/VPN 网卡，支持 CIDR/通配符/前缀首选网段筛选与 OS 内核 UDP 路由首选网卡探测并绑定私网 IP 的侦测机制，附带全网段回环（`127.x` / `::1`）高危告警与缺失显式网卡 Fail-Fast 守卫。
_Avoid_: 本地IP获取, 网卡轮询, 自动抓取IP

**Order Config**:
集中管控电商交易生命周期中的运费费率、免邮门槛、支付通道凭据与超时关单阈值的动态业务配置模型。
_Avoid_: 订单参数, 业务变量, 订单属性

**Trade Rule**:
用于在交易下单与支付环节实时计算风控阻断与限额的高频动态业务规则模型。
_Avoid_: 交易风控配置, 风控文件, 规则字符串

