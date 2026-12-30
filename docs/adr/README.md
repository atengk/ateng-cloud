# 架构决策记录 (Architecture Decision Records - ADR)

本目录收录了 `ateng-cloud` 微服务基础设施套件在演进过程中的关键架构决策记录（ADR）。每份记录详细阐述了当时的技术背景、面临的分布式痛点、备选方案权衡以及最终确立的架构红线。

## 决策矩阵总览 (Decision Matrix)

| 编号 | 决策标题 | 状态 | 核心收益与权衡 | 核心关联模块 | 详细文档 |
| :--- | :--- | :---: | :--- | :--- | :---: |
| **0001** | **多仓物理隔离与单向锁定 `ateng-boot-bom` 底座架构** | 🟢 已采纳 (Accepted) | 物理剥离 `ateng-boot` 单体底座与 `ateng-cloud` 微服务套件，单向消费发布态 `ateng-boot-bom`，杜绝跨仓 SNAPSHOT 污染与职责耦合 | `ateng-cloud-bom`, 全域模块 | [查看](./0001-multi-repo-and-upstream-bom-baseline.md) |
| **0002** | **微服务核心依赖基线选型与代际升级策略** | 🟢 已采纳 (Accepted) | 锚定 `ateng-boot-bom:1.3.0`（Spring Boot `3.3.13`）、Spring Cloud `2023.0.x`、Spring Cloud Alibaba `2023.0.x`、Dubbo `3.3.x` 与 Seata `2.5.0` 黄金基线，确立面向 `dev` 的 Dependabot 双轨分组与分层锁定策略 | `ateng-cloud-bom`, `.github/dependabot.yml` | [查看](./0002-microservice-dependency-baseline-and-upgrade-strategy.md) |
| **0003** | **Nacos 流量无损上下线与配置安全热更架构设计** | 🟢 已采纳 (Accepted) | 采用现代 `spring.config.import` 协议，确立优雅停机排空并发同步与停机永锁、影子预绑与 Last-Known Good 原子回滚、YAML/容量解析安全防线、单订阅串行最新优先异步派发、`ConfigSnapshot`+CAS 乐观锁、3s LoadBalancer 缓存对齐、K8s 降级防雪崩 `HealthIndicator` 与非 HTTP 纯 Dubbo 实例剥离防线 | `ateng-cloud-nacos` | [查看](./0003-nacos-zero-downtime-and-safe-hot-reload-architecture.md) |
| **0004** | **Feign 声明式 HTTP 通信、自适应解包与防雪崩重试架构设计** | 🟢 已采纳 (Accepted) | HC5 5.3 现代无锁池与禁用隐式自动重试/3xx 重定向防泄密、严格信封双模解包（含 `Optional`/`ResponseEntity`/`dismiss404`）与有界错误解码、单 Client 零信任防外泄与入站三态/租户/链路防卫、双向语种与调用源透传、`DEBUG+FULL` 防爆脱敏日志、独立慢调用与 HC5 连接池 Micrometer 指标及 `/actuator/feignClients` 只读诊断 | `ateng-cloud-feign` | [查看](./0004-feign-adaptive-unwrap-and-retry-storm-defense.md) |
| **0005** | **Dubbo 3.3 高性能 RPC、四维上下文透传与双模契约架构设计** | 🟢 已采纳 (Accepted) | Triple/TCP 多协议端口隔离与 QoS 关停、七维上下文非破坏性还原与三态租户门控、可插拔 `DubboSameTokenProvider` SPI、集群层 `TagStateRouter` 灰度路由、单引擎 Jakarta 3.0 标量与有界容器校验、双协议毫秒级 429 过载保护与 JDK 21+ 有界虚拟线程池、因果保真与 Sentinel 零依赖转译、全维度 Micrometer 指标、有界脱敏访问日志及 `/actuator/dubboServices` 只读诊断 | `ateng-cloud-dubbo` | [查看](./0005-dubbo-triple-context-propagation-and-contract-architecture.md) |
| **0006** | **Gateway WebFlux 响应式底座、零信任安全与动态治理架构设计** | 🟢 已采纳 (Accepted) | 坚守 WebFlux/Netty 纯响应式底座（严禁引入 Servlet 依赖），确立两阶段 15 层边缘安全与治理管道（9 `WebFilter` + 6 `GlobalFilter`）、启动期 15 组配置 Fail-Fast 强校验与现代 OWASP 安全默认态（OpenAPI 默认 `DISABLED`、`X-XSS-Protection: 0`、HTTPS 条件 HSTS），收敛 Sa-Token 集中鉴权、RFC 6455 WS 短票据原子换票与 `Same-Token` 签发，提供 `STANDARD_V2` 多算法双向签名与 $O(1)$ 抗洪泛/Redis 防重放、边缘 `STRICT` AAD/HKDF 混合加解密与 `Encrypt-then-Sign` 协同、动态路径级 CORS SPI（含 Opt-in 自定义协议白名单与永久危险协议黑名单）、同 ID 遮蔽双轨动态路由、可路由健康前置复合灰度链、全维度 Micrometer 指标及 `/actuator/health` 与 `/actuator/atengGateway` 六维诊断 | `ateng-cloud-gateway` | [查看](./0006-gateway-reactive-architecture-and-zero-trust-defense.md) |
| **0007** | **Sentinel 流量防卫、受管熔断降级与 Nacos 动态持久化架构设计** | 🟢 已采纳 (Accepted) | 启动期配置 Fail-Fast 校验、修复 WebMVC 上游 `httpMethodSpecify`/`context-path` 缺陷、五入口统一对称异常豁免、可信代理防伪造与来源基数封顶、受管 `FallbackFactory` 与零依赖 Seata 活跃事务防卫、编程式同步/异步门面与 `RestClient`/`RestTemplate` 保护、共享单连接受管 Nacos 5 规则引擎（全量语义防暴毙、防误清空、本地快照与 Dashboard 双向回写）、低基数 Micrometer 指标、纯内存无阻塞健康探针及 `/actuator/sentinel-panorama` 全景诊断 | `ateng-cloud-sentinel` | [查看](./0007-sentinel-traffic-defense-and-managed-fallback-architecture.md) |
| **0008** | **流量染色、泳道隔离与金丝雀灰度路由架构设计** | 🟢 已采纳 (Accepted) | 构建 `TrafficContextHolder` 三元组与 Micrometer `context-propagation` 桥接、零信任入口门控/可信代理 IP 与纵深白名单防伪、启动期与运行期规则语义/ReDoS 防卫、16 谓词+万分位/正交盐值/时间窗/应用范围粘性引擎、前置非 HTTP Dubbo 剥离与可路由健康防线的复合灰度链、受管 Nacos 规则引擎（先监听后拉取/SHA-256 防回声/Fail-Safe/本地 Failover 快照/断网自愈）、Gateway 桥接/Dubbo 跨协议协同/Servlet+`WebClient`/响应式 `@TrafficTag`、字节码隔离低基数指标、纯内存无阻塞 K8s 健康探针及升级版 `/actuator/traffic` 诊断沙箱 | `ateng-cloud-traffic`, `ateng-cloud-dubbo` | [查看](./0008-traffic-gray-routing-and-lane-isolation-architecture.md) |
| **0009** | **分布式事务增强、TCC 防悬挂屏障与跨进程协同架构设计** | 🟢 已采纳 (Accepted) | 升级 Apache Seata 2.5.0 官方 Starter 基线，构建低优先级原生属性桥接与启动期 `degrade-check` 阻断校验、最外层因果异常转译与编程式 `SeataTransactionTemplate`+生命周期钩子、可插拔二阶段失败治理、本地事务+`FOR UPDATE`+防 AT 劫持的 TCC 刚性屏障与唯一分级清理器、多协议（Feign/Web/Dubbo/`RestTemplate`/`RestClient`/`WebClient`）及五维异步快照透传、三拆分无环自动装配（含无损就地动态数据源代理与双层防冲突、`SeataAwareDynamicDatasourceGuard` 统一切源守卫与 `SeataTenantIgnoreTableProvider` SPI）、低基数 Micrometer 指标、纯内存无阻塞 K8s 健康探针及 `/actuator/atengSeata` 只读全景诊断 | `ateng-cloud-seata` | [查看](./0009-seata-distributed-transaction-and-tcc-fence-architecture.md) |
| **0010** | **微服务全家桶冒烟准出门禁与 CI 敏捷测试矩阵架构设计** | 🟢 已采纳 (Accepted) | 建立 `ateng-cloud-all` 聚合装配与 `sample-cloud-smoke-test` 全家桶冒烟工程，零衝突点亮微服务核心组件 | `ateng-cloud-all`, `ateng-cloud-samples` | [查看](./0010-microservice-all-in-one-smoke-test-and-ci-agile-matrix-architecture.md) |

---

## 编写与维护规范 (ADR Governance & Anti-Inflation)

1. **防膨胀铁律（Anti-Inflation Rule）**：仅当发生**从 0 到 1 孵化新微服务模块、引入全新分布式协议/中间件、或推翻既有跨模块架构契约**时，才允许新建独立 ADR 文件（按序递增四位编号 `NNNN-kebab-case-title.md`）。
2. **存量优先修订（Update Over Create）**：针对既有微服务模块的常规特性扩展、拦截器加固、配置项调优或局部重构，**严禁新建碎片化 ADR**；必须优先在所属模块的既有 ADR 文档中增量修订（更新决策章节或演进记录），并同步维护本索引表与 [`CONTEXT-MAP.md`](../../CONTEXT-MAP.md)。
3. **单一职责与真实追溯**：每份 ADR 聚焦一个核心架构领域，正文中引用的配置前缀、类名与模块路径必须与当前代码库保持一致。
