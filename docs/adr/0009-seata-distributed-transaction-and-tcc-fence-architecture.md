# 分布式事务增强、TCC 防卫屏障与跨进程协同架构设计

## Context

在分布式微服务与 SaaS 多租户分库架构中，跨微服务 RPC 调用（Feign / Dubbo / `RestClient` / `RestTemplate` / `WebClient`）与跨物理数据库写入不可避免地打破了传统单体数据库的 ACID 本地事务边界。在生产级高可用落地中，分布式事务治理面临以下核心痛点与架构深坑：

1. **上游依赖过时与原生配置空转 (Legacy Wrapper & Configuration Drift)**：
   历史 `spring-cloud-starter-alibaba-seata` 桥接包装层已停止演进，停留在旧版 Seata 2.1.0；且若框架自定义 `ateng.cloud.seata.*` 超时、锁重试、TCC 序列化与清理参数未桥接至原生 `seata.*`，会出现配置项“写了不生效”、Boot 3 缺少 fastjson 1.x 导致声明式 `@LocalTCC` 序列化崩溃、以及 `seata.client.tm.degrade-check=true` 静默绕过 TC 造成单边脏写等隐患；
2. **切面顺序倒挂、编程式边界缺失与二阶段故障黑盒 (Aspect Order Inversion & Two-Phase Blind Spot)**：
   若异常转译切面位于 Seata TM 拦截器（`Integer.MIN_VALUE + 1000`）内侧，TM 提交/回滚阶段抛出的 `TransactionException`、`LockConflictException` 与 `SQLUndoDirtyException` 将逃逸转译；同时缺少与 `@GlobalTransactional` 对齐的编程式事务模板、`REQUIRES_NEW` 钩子隔离保护及可插拔二阶段故障治理中枢；
3. **两阶段 TCC 并发竞态、AT 劫持与双清理冲突 (TCC Concurrency, AT Hijack & Dual Cleaner)**：
   业务编写 TCC 分布式事务时，除面临“空回滚”、“业务悬挂”与“重复调用”三大顽疾外，在并发二阶段回调与 Try 竞争中还面临无行锁竞态、业务回调异常后屏障状态残留、在 AT 全局事务中直接操作 `tcc_fence_log` 被 AT 代理误拦截生成多余 `undo_log`，以及 Seata 原生粗粒度清理任务提前物理删除 `SUSPENDED` 护盾等问题；
4. **数据源双层代理冲突、就地替换误杀连接池与假切源串库 (Dual Proxy & False Switch Conflict)**：
   在同时引入 Baomidou `dynamic-datasource`、`ateng-boot-datasource` 与 Seata 自动代理时，容易触发 `DynamicRoutingDataSource` 与底层连接池双层代理死锁、启动期 `checkUndoLogTableExist()` 早于 `schema.sql` 失败、调用 `routingDs.addDataSource()` 覆写已有键意外关闭正在服役的 Hikari 连接池，以及 `DynamicDatasourceGuard` 双层误杀或普通单连接事务假切源串库；
5. **多协议 XID/BranchType 断流、异常标头注入与异步五维上下文缺失 (Propagation & Context Loss)**：
   微服务不仅使用 OpenFeign 与 Dubbo，还广泛使用 Spring `RestTemplate`、Spring 6 `RestClient` 与 `WebClient`；同时 Seata 原生 HTTP 拦截器无所有权语义容易提前解绑外层事务，入站标头缺乏 CRLF/超长/伪 `"null"` 校验，异步线程池仅透传 `XID` 亦会丢失 `BranchType` 与 `GlobalLockConfig`；
6. **MyBatis-Plus 多租户优化路径破坏与内部表污染 (Tenant Plugin Collision)**：
   直接暴力包裹 `DefaultTenantLineHandler` 会破坏 `ateng-boot-mybatis-plus` 内部高速路径；而未放行自定义 `undo_log` 与 `tcc_fence_log` 则会导致回滚与防悬挂 SQL 被拼接 `tenant_id` 崩溃；
7. **生产可观测缺失、探针雪崩风险与离线自洽诉求 (Observability & Hermetic Testing)**：
   缺少低基数 Micrometer 指标、无阻塞 K8s 探针与只读脱敏全景诊断端点，且传统 Seata 测试强依赖物理 TC 节点导致 CI 不稳定。

## Decision

确立 `ateng-cloud-seata` 作为微服务分布式事务协调与数据一致性基础设施 Starter，并按以下架构决策演进与固化：

1. **二元分流架构与按需独立 Starter 定位 (Bifurcated Model & Standalone Starter)**：
   - 主干海量高并发业务坚持使用 `ateng-boot-rocketmq` 事务消息最终一致性；`ateng-cloud-seata` 专注中后台、跨服务结算与财务记账等强一致场景，保持独立按需引入，**不**默认打包进入 `ateng-cloud-all`；
   - 依赖基线升级至 Apache 官方 **`org.apache.seata:seata-spring-boot-starter:2.5.0`**（收敛全部 `seata-*` 坐标至 `2.5.0`，显式排除冗余 `dubbo-filter-seata`，新增 `spring-boot-starter-aop` 与可选 `spring-webflux`、`ateng-boot-datasource`、`micrometer-core`、`spring-boot-starter-actuator`）。
2. **原生属性低优先级桥接与启动期 Fail-Fast 强校验 (Seata Environment Bridge & Validator)**：
   - 通过 `AtengSeataEnvironmentPostProcessor`（`Ordered.LOWEST_PRECEDENCE` + `PropertySources.addLast`）将 `ateng.cloud.seata.*` 低优先级桥接至原生 `seata.*`（包含全局超时、锁重试、`degrade-check=false`、`http.interceptor-enabled=false`、`tcc.context-json-parser-type=jackson`、`tcc.fence.clean-period=PT0S` 及动态数据源 `excludes-for-auto-proxying`），绝对尊重用户显式原生配置；
   - 通过 `AtengSeataPropertiesValidator` 在启动期校验时长/批次/表名白名单正则，并在 `allow-degrade-check=false`（默认）下遇到 `seata.client.tm.degrade-check=true` 时直接 Fail-Fast 阻断启动，贯彻金融级零静默单边落库红线。
3. **外层因果转译、编程式全局事务模板与可插拔二阶段失败治理**：
   - 将 `SeataExceptionTranslationAspect` 执行顺序提升至 `Ordered.HIGHEST_PRECEDENCE + 500`（严格位于 Seata TM 拦截器 `Integer.MIN_VALUE + 1000` 外侧），同时兼容 `org.apache.seata` 与 `io.seata` 双包注解，自动同步 TM 发起端 MDC `xid`、保护 `REQUIRES_NEW` 外层事务钩子并采集慢事务指标；
   - `SeataExceptionTranslator` 环安全遍历异常链，精准转译锁冲突/锁等待超时（`5102`）、全局超时（`5106`）、AT 脏写回滚冲突（通过类名识别 package-private `SQLUndoDirtyException` → `5107`）、二阶段提交/回滚失败（`5108`）、TC 断连（`5103`）与 TCC Fence 异常，100% 保留原始 `cause` 链；
   - 新增编程式 `SeataTransactionTemplate` + 不可变 `SeataTransactionOptions`（默认 `rollbackFor=Exception.class`、`LockStrategyMode.PESSIMISTIC`）+ `SeataTransactionHookSupport`（事务外 Fail-Fast 与 `REQUIRES_NEW` 钩子快照隔离）；
   - 新增 `AtengSeataFailureHandler`（以 Seata 约定 Bean 名 `failureHandler` 注册并通过懒加载 `Supplier` 解耦业务监听器，规避 `@DependsOn` 循环依赖），向可插拔 `SeataFailureListener` SPI 派发脱敏结构化 `SeataTransactionFailureEvent` 并联动指标上报。
4. **事务级 TCC Fence 刚性屏障、声明式 `@LocalTCC` 协同与唯一分级清理器**：
   - `TccFenceBarrier` 在具备 `PlatformTransactionManager` 与 JDBC 仓储时，以本地 `TransactionTemplate` + `SELECT ... FOR UPDATE` 行锁 + 回调前 CAS 状态更新驱动 Try/Confirm/Cancel，回调返回 `false` 或抛异常时原子回滚屏障状态；纯内存/无事务管理器场景退化为 256 分段 `ReentrantLock` 并发防卫与 Try 失败补偿；
   - 屏障内部增设 **AT 劫持防卫**：执行 `tcc_fence_log` SQL 前将分支类型临时切换为 `BranchType.TCC` 并解绑 `GlobalLockFlag`，`finally` 中完整恢复，避免在 AT 全局事务内触发不必要的 `undo_log` 记录；
   - `JdbcTccFenceRepository` 实行多数据库方言严格主键冲突码识别（MySQL/MariaDB `1062`、PostgreSQL/H2 `23505`、Oracle `1`、SQL Server `2627`/`2601`、DM8 `-6602`）；
   - 原生声明式 `@LocalTCC` + `@TwoPhaseBusinessAction(useTCCFence = true)` 协同方面：桥接 `jackson` 上下文解析器、同步自定义表名至 `SpringFenceConfig`/`CommonFenceStoreDataBaseDAO`、支持 `@Qualifier("seataSpringFenceDataSource")` / `@Qualifier("seataSpringFenceTransactionManager")` 独立装配，并默认停用原生粗清理任务（`clean-period=PT0S`），统一由 `TccFenceLogCleanScheduler` 执行“终态 `logTtl`（3d）+ 悬挂态 `3x`（9d）+ `TRIED` 永不删除”的分级批量物理清理。
5. **高并发 `@GlobalLock` 内侧协同与退避重试**：
   - 将 `SeataGlobalLockAspect` 默认顺序置为 `Ordered.HIGHEST_PRECEDENCE + 2000`（位于 Seata 原生切面内侧），确保 `SeataProperties.LockProperties` 回退参数不被原生切面覆盖，并与 `SeataGlobalLockTemplate` 统一接入指标计数与 `5102` 精准转译。
6. **三拆分无环自动装配、动态数据源无损代理与多租户 SPI 零侵入协同**：
   - 将自动装配拆分为三大无环装配单元并注册于 `AutoConfiguration.imports`：`AtengSeataDatasourceBridgeAutoConfiguration`（数据源与 `undo_log` 桥接）、`AtengSeataAutoConfiguration`（核心事务/TCC/透传/多租户）、`AtengSeataActuatorAutoConfiguration`（健康探针与诊断端点）；
   - `SeataAutoProxyExcludePostProcessor` 与环境桥接双重将 `DynamicRoutingDataSource` / `AtengDynamicRoutingDataSource` 加入 `seata.excludes-for-auto-proxying`，杜绝双层代理；
   - `UndoLogPreProxyBeanPostProcessor`（`PriorityOrdered`）配合多方言 `UndoLogTableInitializer` 在 `auto-init-undo-log=true`（仅沙箱开启，生产默认 `false`）时于 Seata 2.5.0 `DataSourceProxy.checkUndoLogTableExist()` 前自动建表；
   - `SeataDynamicDataSourceCoordinator` 支持双包 `SeataDataSourceProxy` 探测、保留 `p6spy`、默认 `failOnProxyError=true` 阻断静默裸奔，并通过 **无损就地替换（直接更新 `dataSourceMap` 与 `groupDataSources`）** 规避 Baomidou `addDataSource` 意外关闭活跃 Hikari 连接池的致命问题；
   - 新增 `SeataAwareDynamicDatasourceGuard` 继承并统一接管 `ateng-boot-datasource` 的 `DynamicDatasourceGuard`，消除双层切源守卫在活跃全局事务下互相误杀；`SeataDynamicDatasourceGuardAspect`（`Ordered.HIGHEST_PRECEDENCE`）支持 Baomidou `DsProcessor` `#SpEL` 动态键解析与四重合法放行通道，非法单连接假切源默认抛出 `5105`；
   - 新增 `SeataTenantIgnoreTableProvider` 实现 `ateng-boot-core` 的 `TenantIgnoreTableProvider` SPI，自动排除 `undo_log` 与自定义 TCC 表并保留 `DefaultTenantLineHandler` 优化路径；`SeataTenantLineHandlerPostProcessor` 仅对非 `DefaultTenantLineHandler` 的业务自定义处理器执行兜底包装。
7. **多协议对称透传、畸形标头防卫与五维异步快照**：
   - 通过 `SeataContextPropagationSupport` 统一执行 XID 合法性校验（拒绝 CRLF、超长、伪 `"null"`）、多键兼容提取（`TX_XID` / `TX-XID` / `tx_xid`）与 `TX_BRANCH_TYPE` 同步透传及自适应幂等所有权快照；
   - 覆盖 OpenFeign（`SeataFeignContextInterceptor`）、Servlet WebMVC（`SeataWebHandlerInterceptor`）、Dubbo 3.3（`SeataDubboFilter` 实现 `BaseFilter.Listener` 清理消费端 `ClientAttachment`）、Spring `RestTemplate` & Spring 6 `RestClient`（`SeataClientHttpRequestInterceptor`）以及可选 `WebClient`（`SeataWebClientExchangeFilterFunction`）；
   - `SeataAsyncContextSnapshotProvider` 升级为五维事务上下文快照（`XID`、`explicitBranchType`、`globalLockRequired`、`globalLockConfig`、`MDC xid`）并按 LIFO 确定性还原清理；
   - `SeataFallbackDefense` 坚守活跃全局事务下 Sentinel 降级强制抛出 `5104` 阻断假提交红线，并接入指标与日志脱敏。
8. **低基数 Micrometer 遥测、无阻塞 K8s 探针与只读全景诊断**：
   - `SeataMetricsManager` 严守低基数 Tag 规范（严禁 XID/branchId/SQL 作为 Tag），无 Micrometer 依赖时自动零开销退化为纯内存 `LongAdder` 计数与有界最近事件环；
   - `AtengSeataHealthIndicator` 为纯内存无阻塞 K8s 健康探针，零网络调用、零懒加载 Netty，默认 `down-on-degraded=false` 保持 `UP + degraded=true` 防探针雪崩；
   - `SeataPanoramaEndpoint`（`@Endpoint(id = "atengSeata")`，可选 `PathMapper` 映射 `/actuator/ateng-seata`）只读输出经 `SeataMaskingUtil` 全量脱敏的身份、配置快照、已注册 RM 资源、计数器与故障事件。
9. **双模真假全验与 1:1 场景工程闭环**：
   - 单元测试与 `sample-cloud-seata` 默认 100% 离线自洽通过；同时在 `local` Profile 下完成真实 MariaDB + Apache Seata Server 2.5.0 TC 端到端闭环实测（涵盖 AT 两阶段提交与 `undo_log` 补偿回滚、跨双物理库动态多数据源 AT、强一致 XA 两阶段、`SeataTransactionTemplate`+钩子、声明式 `@LocalTCC(useTCCFence = true)`、跨线程 `GlobalLock` 锁冲突 `5102` 及 `/actuator/health` & `/actuator/atengSeata`）。

## Consequences

- 彻底淘汰停滞的旧桥接包，对齐 Apache Seata 2.5.0 官方生态基线，实现配置“所配即所得”与启动期安全护栏；
- 消除了切面顺序倒挂、原生 fastjson 缺类、双清理误删悬挂护盾、动态数据源双层代理与就地替换关池等高危生产隐患；
- 完整打通声明式与编程式全局事务、AT/TCC/XA 多核模式、多协议 HTTP/RPC 与五维异步上下文的端到端治理闭环；
- 具备低基数可观测指标、防雪崩 K8s 探针与只读脱敏诊断视图，并通过离线自洽单测与真实 TC/数据库双模集成验证确保长期演进可靠性。
