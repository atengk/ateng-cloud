# Traffic Context

微服务全链路流量染色、泳道隔离与金丝雀灰度路由限界上下文，负责统一纳管微服务全域流量染色规则、双写上下文生命周期管理、Spring Cloud LoadBalancer 东西向灰度路由责任链、一致性哈希粘性百分比切流、Nacos 动态规则分级热更，以及多跳调用中的平滑降级与跨跳泳道穿透。

## Language

**Traffic Tag**:
贯穿微服务全调用链路的流量染色标记（标准标头 `X-Traffic-Tag`），用于在分布式调用拓扑中精确指示当前请求所属的灰度版本或隔离环境。
_Avoid_: 灰度标识, 环境参数, 分组标签, 流量头

**Traffic Lane**:
由具有相同流量染色标签或相同服务版本的微服务实例子集构成的逻辑隔离调用通路（分为基线默认泳道与金丝雀灰度泳道）。
_Avoid_: 灰度集群, 虚拟环境, 隔离分组

**Three-Tier Routing Chain**:
按照「前置协议剥离防线（Non-HTTP Dubbo Instance Guard）➔ 业务版本隔离（Traffic Tag）➔ 拓扑机房亲和（Zone Preference）➔ 启动平滑预热加权（Warmup Weight）」严格时序级联执行的 Spring Cloud LoadBalancer 复合调度责任链。
_Avoid_: 负载均衡过滤器, 实例选择器链, 级联路由

**Lane Continuity**:
在多级微服务调用链中，当下游中间某个服务未发布灰度节点而触发降级至基线后，仍保留原始流量标签并在后续向外出站调用中重新回升至目标灰度泳道的穿透保持语义。
_Avoid_: 跨跳穿透, 标签保留, 泳道回升, 跨级灰度

**Sticky Canary Partitioning**:
基于 `MurmurHash3` / 一致性哈希算法，以用户 ID 或客户端 IP 为哈希种子源的百分比流量抽样切流机制，确保同一业务实体在多次请求中始终稳定命中同一泳道。
_Avoid_: 随机分流, 比例切流, 随机抽样

**Resilient Fallback**:
当目标服务实例列表中不包含匹配标签的灰度实例时，调度引擎自动平滑回退至基线稳定实例并记录告警日志的生产级高可用容灾兜底策略。
_Avoid_: 兜底路由, 降级重试, 找不到节点回退

**Strict Lane Isolation**:
在金融交易或关键隔离场景下，当请求携带灰度标签但在下游未命中对应灰度实例时（支持按全局、目标服务名或特定灰度标签精细化界定隔离范围），立即抛出受管业务异常并 Fail-Fast 阻断请求的强隔离策略。
_Avoid_: 强行报错, 隔离中断, 熔断拦截

**Dual-Stack Traffic Evaluation**:
在纯响应式网关与阻塞式业务微服务双栈架构中，保持运行时物理隔离并复用同一套规则与白名单语义完成入站流量评估与出站泳道透传的双模治理机制。
_Avoid_: 混合过滤器, 通用拦截器, 跨栈包装

**Hierarchical Rule Resolution**:
按照「应用专属动态规则 ➔ 全局公共动态规则 ➔ 本地静态保底规则」三级优先级消解或按序合并的流量分流规则供给契约。
_Avoid_: 本地规则覆盖, 静态配置表, 混合规则列表

**Declarative Lane Binding**:
通过声明式注解在方法或类级别显式限定执行链路的流量标签，脱离 HTTP 传输边界在异步任务、消息消费及业务方法内部实现确定的泳道绑定与安全上下文恢复。
_Avoid_: 动态代理切标, 临时改标, 注解切流

**Canary Hash Range**:
在一致性哈希分桶模型中基于半开区间 `[min, max)` 实现多金丝雀灰度版本互斥放量与并行验证的切流区间契约。
_Avoid_: 灰度范围, 分流比例段, 权重区间

**Traffic Tag Whitelist Guard**:
微服务应用层防御外部恶意伪造流量染色标头的合法性校验白名单屏障，对未授权或非预期灰度标头执行物理清洗或拦截阻断。
_Avoid_: 标签过滤, 防伪拦截, 安全名单

**Standalone Feign Propagation**:
在未引入全量 Feign 治理底座的轻量微服务中，按需独立装配 Feign 出站染色拦截器并在全量组件存在时自动平滑让位的正交解耦透传机制。
_Avoid_: Feign自动注入, 拦截器让位, 独立Feign适配

**Order Fulfillment Lane Trajectory**:
以电商订单履约（`order-service` ➔ `inventory-service` ➔ `logistics-service`）为领域原型的微服务灰度全链路调用轨迹模型，以强类型 `OrderFulfillmentVO` 显式呈现每个微服务节点真实选中的实例 ID 与版本标签。
_Avoid_: 链路日志, 追踪报告, TraceReport, 测试链路
