# Context Map

## Contexts

- [BOM](./ateng-cloud-bom/CONTEXT.md) — 微服务全域依赖版本物料清单、上游 `ateng-boot-bom` 基线统管与依赖收敛仲裁（[ADR-0001](./docs/adr/0001-multi-repo-and-upstream-bom-baseline.md), [ADR-0002](./docs/adr/0002-microservice-dependency-baseline-and-upgrade-strategy.md)）
- [Nacos](./ateng-cloud-nacos/CONTEXT.md) — 微服务动态注册发现、流量无损上下线、统一拓扑与多网卡智能探测、非 HTTP 纯 Dubbo 实例剥离、客户端负载均衡 3s 缓存协同、K8s 降级防雪崩健康探针及支持影子预绑原子回滚与单订阅串行最新优先派发的 Nacos 现代配置中心治理（[ADR-0003](./docs/adr/0003-nacos-zero-downtime-and-safe-hot-reload-architecture.md)）
- [Feign](./ateng-cloud-feign/CONTEXT.md) — 声明式 HTTP/RPC 客户端通信、HC5 5.3 现代无锁连接池与禁自动重试/重定向、严格信封双模自适应解包（含 `Optional`/`ResponseEntity`/`dismiss404`）、双向四维/语种/调用源/灰度/事务上下文传播与零信任纵深防卫、单 Client 凭据防外泄隔离、安全防爆日志、独立慢调用度量、HC5 池水位指标与 `/actuator/feignClients` 诊断端点（[ADR-0004](./docs/adr/0004-feign-adaptive-unwrap-and-retry-storm-defense.md)）
- [Dubbo](./ateng-cloud-dubbo/CONTEXT.md) — 高性能 RPC 通信与治理、Triple/TCP 多协议端口隔离、七维上下文非破坏性还原与入站灰度标签清洗及 `X-Origin-Service`/白名单附件透传、可插拔 `DubboSameTokenProvider` 零信任 SPI、集群层 `DubboTrafficTagClusterFilter` 与 `ateng.cloud.traffic.*` 多粒度严格隔离/基线别名协同、单引擎 Jakarta 3.0 标量与有界容器校验、协议感知毫秒级 429 过载保护与 JDK 21+ 有界虚拟线程池、因果保真异常与 Sentinel 零依赖转译、全维度 Micrometer 观测、有界脱敏访问日志及 `/actuator/dubboServices` 只读诊断（[ADR-0005](./docs/adr/0005-dubbo-triple-context-propagation-and-contract-architecture.md)）
- [Gateway](./ateng-cloud-gateway/CONTEXT.md) — WebFlux 纯响应式网关、两阶段 15 层边缘安全与治理管道（9 `WebFilter` + 6 `GlobalFilter`）、启动期 15 组配置 Fail-Fast 强校验、现代 OWASP 安全基线、Sa-Token 集中鉴权与 RFC 6455 WS 短票据原子换票、零信任 `Same-Token` 签发、`STANDARD_V2` 多算法双向签名与 $O(1)$ 抗洪泛/Redis 防重放、边缘 `STRICT` AAD/HKDF 混合加解密、动态路径级响应式 CORS（含 Opt-in 自定义 Origin 协议白名单与永久危险协议黑名单）、同 ID 遮蔽双轨动态路由、可路由健康前置复合灰度链、全维度 Micrometer 指标及 `/actuator/health` 与 `/actuator/atengGateway` 六维诊断（[ADR-0006](./docs/adr/0006-gateway-reactive-architecture-and-zero-trust-defense.md)）
- [Sentinel](./ateng-cloud-sentinel/CONTEXT.md) — 流量防卫与熔断降级底座、启动期配置 Fail-Fast 强校验、WebMVC 拦截器上游缺陷修复（`httpMethodSpecify`/`context-path` 白名单）、RESTful 路径防爆与可信代理来源防伪造/基数封顶守卫、Web/`@SentinelResource`/OpenFeign/编程式/HTTP 客户端五入口对称异常豁免、OpenFeign 受管降级与零依赖 Seata 活跃事务防卫、异步上下文透传、共享单连接受管 Nacos 5 规则引擎（全量语义校验、空推送防误清空、本地 Failover 快照与可选 Dashboard 双向回写）、低基数 Micrometer 指标、纯内存无阻塞 K8s 健康探针与 `/actuator/sentinel-panorama` 全景自省诊断（[ADR-0007](./docs/adr/0007-sentinel-traffic-defense-and-managed-fallback-architecture.md)）
- [Traffic](./ateng-cloud-traffic/CONTEXT.md) — 全链路流量三元组染色、零信任入口门控与可信代理 IP/白名单防伪、启动期与运行期规则语义/ReDoS 防卫、16 谓词+万分位/正交盐值/时间窗/应用范围粘性分流引擎、Servlet/WebFlux/Gateway 桥接/Dubbo 跨协议协同与响应式 `@TrafficTag`、前置可路由健康防线的复合灰度调度链、受管 Nacos 规则引擎（SHA-256 防回声/Fail-Safe/本地 Failover 快照/断网自愈）、字节码隔离低基数 Micrometer 指标、纯内存无阻塞 K8s 健康探针及升级版 `/actuator/traffic` 诊断沙箱（[ADR-0008](./docs/adr/0008-traffic-gray-routing-and-lane-isolation-architecture.md)）
- [Seata](./ateng-cloud-seata/CONTEXT.md) — 分布式事务治理底座（Apache Seata 2.5.0 官方基线）、低优先级原生配置桥接与启动期 `degrade-check` Fail-Fast 强校验、AT/TCC/XA 多核驱动、编程式 `SeataTransactionTemplate` 与事务钩子隔离、可插拔二阶段失败治理、事务级 `FOR UPDATE` TCC 防悬挂屏障与防 AT 劫持保护、Feign/Web/Dubbo/`RestTemplate`/`RestClient`/`WebClient` 多协议 XID/BranchType 透传与五维异步快照、防双层代理的动态多数据源无损就地包装与假切源守卫、SPI 零侵入多租户内部表排除、低基数 Micrometer 指标、纯内存无阻塞 K8s 健康探针及 `/actuator/atengSeata` 只读全景诊断（[ADR-0009](./docs/adr/0009-seata-distributed-transaction-and-tcc-fence-architecture.md)）
- [All](./ateng-cloud-all/CONTEXT.md) — 通用微服务骨干构件聚合全家桶、响应式网关隔离与裁剪边界（[ADR-0010](./docs/adr/0010-microservice-all-in-one-smoke-test-and-ci-agile-matrix-architecture.md)）
- [Samples](./ateng-cloud-samples/CONTEXT.md) — 1:1 真实微服务场景验证展厅（`sample-cloud-*`）、双模联调测试套件与全家桶冒烟工程（[ADR-0010](./docs/adr/0010-microservice-all-in-one-smoke-test-and-ci-agile-matrix-architecture.md)）

## Relationships

- **BOM → All Microservices & Cloud Starters**: 作为唯一权威物料清单，统管微服务全域版本基线，消除传递依赖冲突
- **All → Standard Business Microservices**: 为标准 Servlet 微服务提供一站式起步全家桶，聚合 Nacos、Feign、Dubbo、Sentinel 与 Traffic 骨干能力；`Seata` 保持独立按需引入、网关保持可选隔离
- **Gateway → Internal Microservices**: 统一收口公网南北向流量，执行外部标头清洗与 Sa-Token 鉴权，向下游安全注入四维上下文与 Same-Token
- **Sentinel → All Servlet Microservices**: 为 WebMVC 接口提供流量过载防护与路径防爆，为 Feign 客户端提供受管熔断降级
- **Nacos → All Microservices**: 提供基础服务实例寻址表与全域动态配置源（包含 Gateway 动态路由定义与 Sentinel 动态规则）
- **Feign → Cross-Service RPC**: 承载微服务间声明式 HTTP 同步调用，消费 Nacos 实例路由并透明透传四维上下文与灰度标签
- **Dubbo → Cross-Service RPC**: 承载微服务间高性能二进制/Triple RPC 通信，与 Feign 正交共存，透明透传四维上下文与灰度标签
- **Traffic → All Microservices & Gateway**: 统管全域流量染色上下文（`TrafficContextHolder`）与动态分流规则，为 Spring Cloud LoadBalancer 供给三层灰度责任链并守护跨跳泳道穿透
- **Seata → All Microservices & Feign/Dubbo**: 为跨服务与跨库强一致性业务提供分布式事务协调，通过 Feign/Dubbo 对称透传 XID，与动态数据源假切源守卫无缝协同
- **Samples Matrix → All Cloud Starters**: 每个 Starter 对应独立 `sample-cloud-<module>` 沙箱与 `sample-cloud-smoke-test` 全家桶冒烟验证，严格遵守零共享代码与非分发隔离契约
- **Boot Base → Cloud Ecosystem**: `ateng-cloud` 单向消费 `ateng-boot-bom` 作为通用单体基础设施底座

## Architectural Decisions

全量架构决策记录索引、状态矩阵与维护规范统一收敛于 **[架构决策记录看板 (docs/adr/README.md)](./docs/adr/README.md)**。
