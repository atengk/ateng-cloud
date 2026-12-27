# ateng-cloud-seata 分布式事务增强底座

> 面向企业级高可用分布式生产环境的微服务分布式事务协调与数据一致性基础设施 Starter，基于 Apache Seata `2.5.0` 官方协议与 `ateng-boot-bom` 底座深度打造，提供开箱即用、零冲突、全链路可观测的 AT / TCC / XA 多核分布式事务治理能力。

全面涵盖低优先级原生属性桥接与启动期 `degrade-check` Fail-Fast 强校验、外层因果异常转译、编程式 `SeataTransactionTemplate` 与事务生命周期钩子隔离、可插拔二阶段失败治理、声明式 `@LocalTCC(useTCCFence = true)` 协同与事务级 `FOR UPDATE` TCC 防悬挂屏障（含防 AT 劫持与唯一分级清理器）、高并发 `@GlobalLock` 轻量全局锁防脏读、多协议（OpenFeign / WebMVC / Dubbo 3.3 / `RestTemplate` / `RestClient` / `WebClient`）XID 与 `TX_BRANCH_TYPE` 对称透传、五维受管异步上下文快照、Baomidou 动态多数据源无损就地代理与统一假切源安全守卫、MyBatis-Plus 多租户 SPI 零侵入表排除、低基数 Micrometer 指标、纯内存无阻塞 K8s 健康探针及 `/actuator/atengSeata` 只读全景自省诊断。

---

## 0. 特性与公共 API 全景速查矩阵 (100% 覆盖)

### 0.1 核心类、接口与扩展点矩阵 (61 个公开类型全覆盖)

| 类 / 接口 | 类型 | 核心职责 | 默认行为 / 装配条件 |
| :--- | :--- | :--- | :--- |
| `AtengSeataAutoConfiguration` | 自动装配类 | 核心事务增强、TCC 屏障、二阶段失败治理、多协议透传与多租户排除总入口（含 `SeataMarker` 凭据 Bean） | `ateng.cloud.seata.enabled=true` 时激活 |
| `AtengSeataDatasourceBridgeAutoConfiguration` | 自动装配类 | 动态多数据源代理协同、统一假切源守卫与 `undo_log` 前置建表桥接装配（独立拆分解耦循环依赖） | 独立注册于 `AutoConfiguration.imports`，在数据源与 Seata 自动代理装配之前按条件激活 |
| `AtengSeataActuatorAutoConfiguration` | 自动装配类 | K8s 无阻塞健康探针、`/actuator/atengSeata` 全景诊断端点与可选连字符 `PathMapper` 自动装配 | 类路径存在 Spring Boot Actuator 相关类型时按条件激活 |
| `SeataWebMvcConfigurer` | MVC 配置器 | 向 Spring MVC 注册入站 XID/BranchType 绑定与清理拦截器 | `@ConditionalOnWebApplication(type = SERVLET)` 且 `propagation.enabled=true` |
| `SeataProperties` | 强类型配置 | `ateng.cloud.seata.*` 全域根配置类（含 `tx`/`lock`/`tcc`/`dynamicDatasource`/`propagation`/`metrics`/`health`/`endpoint` 八大嵌套组） | `@ConfigurationProperties`，时间统一 `Duration` |
| `AtengSeataPropertiesValidator` | 启动校验器 | 启动期校验超时/重试/批次/合法 SQL 表名，默认阻断未授权的 `seata.client.tm.degrade-check=true` | `ateng.cloud.seata.enabled=true` 自动生效，非法配置启动 Fail-Fast |
| `AtengSeataEnvironmentPostProcessor` | 环境桥接器 | 低优先级将 `ateng.cloud.seata.*` 桥接至原生 `seata.*`（含 `jackson`、`PT0S`、禁原生 HTTP 拦截器与自动代理排除） | 注册于 `META-INF/spring.factories`，`addLast` 绝对尊重显式原生配置 |
| `SeataConstants` | 常量契约 | 统一配置前缀、XID/BranchType 多键标头、MDC `xid`、内部表名、独立 TCC Fence Bean 名与指标/端点常量 | 静态常量类，全模块共享唯一真源 |
| `SeataResultCode` | 强类型错误码 | 分布式事务专属错误码枚举（`5101` ~ `5108`、`5110` ~ `5114`） | 实现 `IResultCode`，遵循 `PERSISTENCE_TX` 编码段 |
| `SeataMaskingUtil` | 脱敏工具 | JDBC URL 凭据剔除、敏感片段掩码与防 CRLF 日志注入清洗 | 供失败事件、指标事件环与全景诊断端点统一调用 |
| `SeataTransactionTemplate` | 编程式模板 | 编程式全局事务执行门面（`execute`/`executeWithoutResult`），内建 MDC `xid` 同步、异常因果转译与慢事务遥测 | 自动装配，标配 `@ConditionalOnMissingBean` |
| `SeataTransactionOptions` | 不可变选项 | 编程式全局事务不可变参数（事务名、超时、传播级别、锁策略与回滚异常集） | 默认 `rollbackFor=Exception.class`、`LockStrategyMode.PESSIMISTIC` |
| `SeataTransactionCallback<T>` | 函数式接口 | 编程式全局事务业务回调契约 | 允许抛出受检异常并按回滚策略受控裁决 |
| `SeataTransactionHookSupport` | 生命周期门面 | 事务钩子注册门面（`afterCommit`/`afterRollback`/`afterCompletion`）与 `REQUIRES_NEW` 外层钩子快照隔离 | 事务外调用直接 Fail-Fast 报错，严禁静默丢失回调 |
| `SeataExceptionTranslationAspect` | 声明式切面 | 最外层（`Ordered.HIGHEST_PRECEDENCE + 500`）拦截 `@GlobalTransactional` 与 `@GlobalLock`（兼容 `org.apache.seata` 与 `io.seata`） | 位于 TM 切面外侧，同步发起端 MDC `xid`、保护 `REQUIRES_NEW` 钩子并采集慢事务指标 |
| `SeataExceptionTranslator` | 异常转译门面 | 环安全遍历异常链，精准识别锁冲突、超时、AT 脏写回滚冲突（`SQLUndoDirtyException`）、TC 断连与二阶段失败 | 100% 保留原始 `cause` 链，统一转译为 `BusinessException` |
| `AtengSeataFailureHandler` | 二阶段失败中枢 | 实现 Seata `FailureHandler` 并按契约注册为 Bean 名 `failureHandler`，驱动告警、指标与监听器派发 | 通过懒加载 `Supplier` 解耦监听器与指标，规避 `@DependsOn` 循环依赖 |
| `SeataFailureListener` | 失败扩展 SPI | 二阶段提交/回滚及开启失败的可插拔监听接口（用于告警通知、补偿工单入库） | 业务注册任意数量 Spring Bean 即自动接入，单监听器异常相互隔离 |
| `SeataFailureStage` | 失败阶段枚举 | 标识失败发生阶段：`BEGIN`、`COMMIT`、`ROLLBACK`、`ROLLBACKING` | 随故障事件与指标标签统一输出 |
| `SeataTransactionFailureEvent` | 失败事件模型 | 继承 `ApplicationEvent` 的不可变结构化故障事件（`stage`/`xid`/`globalStatus`/`errorMessage`/`cause`/`occurredAtMs`） | 摘要字段经 `SeataMaskingUtil` 脱敏清洗 |
| `SeataFallbackDefense` | 降级防卫组件 | 活跃全局事务下 Sentinel 熔断降级防卫核心门面 | 活跃 XID 存在时强制抛出 `5104` 阻断假提交并记录指标 |
| `SeataAssert` | 语义化断言 | 分布式事务状态（活跃事务/非事务/XID 合法性）语义化断言工具 | 边界 Fail-Fast 校验，避免脏状态穿透 |
| `SeataGlobalLockAspect` | 声明式切面 | 拦截 `@GlobalLock`（`Ordered.HIGHEST_PRECEDENCE + 2000`，位于原生切面内侧），提供默认重试回退与指标采集 | 类路径存在 `GlobalLock` 与 AspectJ 时装配 |
| `SeataGlobalLockTemplate` | 编程式模板 | 高并发轻量全局锁执行与退避重试模板（`execute`/`executeWithRetry`/`executeWithoutResult`） | 默认沿用 `lock.retry-interval`/`retry-times` 并上报锁结果指标 |
| `GlobalLockCallback<T>` | 函数式接口 | 编程式全局锁执行回调接口 | 支持抛出业务异常并保持因果链 |
| `TccFenceBarrier` | 业务防卫屏障 | TCC 两阶段防空回滚、防业务悬挂与幂等状态机（本地事务 + `FOR UPDATE` + 回调前 CAS + 防 AT 劫持切 `BranchType.TCC`） | 无事务管理器时自动退化为 256 分段 `ReentrantLock` 并发防卫与 Try 失败补偿 |
| `SeataTccFenceTemplate` | 编程式模板 | 编程式 TCC Fence 执行门面（`executePrepare`/`executeCommit`/`executeRollback`） | `tcc.fence-enabled=true` 自动装配 |
| `TwoPhaseAction` | 业务契约接口 | TCC 两阶段提交与回滚动作标准业务契约接口 | 声明 `commit(actionContext)` 与 `rollback(actionContext)` |
| `TccFenceCallback<T>` | 函数式接口 | TCC 防卫屏障包裹下的单阶段业务执行回调 | 与防卫状态流转同事务原子提交或回滚 |
| `TccFenceRepository` | 仓储扩展 SPI | TCC 防卫日志持久化标准 SPI（含 `findByXidAndBranchIdForUpdate` 悲观锁查询） | 标配 `@ConditionalOnMissingBean`，支持平滑替换存储引擎 |
| `JdbcTccFenceRepository` | JDBC 仓储 | 基于 JDBC 的防卫日志仓储（`SELECT ... FOR UPDATE`、多方言严格主键冲突码识别与双阶段键集批删） | 存在物理 `DataSource` 时自动优先装配 |
| `InMemoryTccFenceRepository` | 内存仓储 | 无物理数据源时的纯内存自洽 TCC Fence 仓储实现 | 无 `DataSource` 时的离线保底装配 |
| `TccFenceRecord` | 数据实体 | TCC 防卫日志记录实体（`xid`/`branchId`/`actionName`/`status`/时间戳） | 对应 `tcc_fence_log` 主键与索引结构 |
| `TccFenceStatus` | 状态枚举 | TCC 防卫状态枚举：`TRIED(1)`、`COMMITTED(2)`、`ROLLBACKED(3)`、`SUSPENDED(4)` | 驱动严密单向状态机流转 |
| `TccFenceLogCleanScheduler` | 分级清理器 | 基于 `SmartLifecycle` 的分级生命周期批量物理清理调度器（终态 `1x`、悬挂 `3x`、`TRIED` 永不删） | 受管线程池调度，替代原生粗清理避免提前删除悬挂护盾 |
| `TccFenceCleanResult` | 清理摘要模型 | 封装单次分级清理的终态删除数、悬挂删除数与总物理删除数 | 同步写入指标管理器最近清理快照 |
| `TccFenceTableInitializer` | 建表初始化器 | TCC 防卫日志表多方言按需自愈建表初始化器（自动解包 `SeataDataSourceProxy`） | 仅当 `tcc.auto-init-table=true` 时激活（生产默认 `false`） |
| `TccFenceException` | 业务异常 | TCC 防卫屏障受管异常基类 | 继承自 `BusinessException`，携带 `5110`~`5114` 错误码 |
| `TccFenceHangingException` | 悬挂异常 | 延迟 Try 遭遇 `SUSPENDED` 标记时抛出的专属异常 | 继承自 `TccFenceException`，固定错误码 `5110` |
| `SeataContextPropagationSupport` | 传播协同核心 | 入站 XID 合法性校验（拒 CRLF/超长/`"null"`）、多键提取、`TX_BRANCH_TYPE` 绑定与自适应幂等所有权快照 | 供 Web、Dubbo、Feign 及 HTTP 客户端统一复用 |
| `SeataFeignContextInterceptor` | Feign 拦截器 | OpenFeign 出站透明注入 `TX_XID` 与 `TX_BRANCH_TYPE` 标头 | 类路径存在 `feign.RequestInterceptor` 且 `propagation.enabled=true` |
| `SeataWebHandlerInterceptor` | Web 拦截器 | Servlet WebMVC 入站多键 XID/BranchType 绑定、MDC `xid` 联动与出口对称清理 | 遵循所有权快照，不误解绑外层既有事务 |
| `SeataDubboFilter` | Dubbo 过滤器 | Dubbo 3.3 RPC 消费端/提供端 XID 与 `TX_BRANCH_TYPE` 透传、自适应幂等与 `injvm` 短路 | 实现 `BaseFilter.Listener`，响应/异常回调中确定性清理消费端 `ClientAttachment` |
| `SeataClientHttpRequestInterceptor` | HTTP 拦截器 | Spring `RestTemplate` 与 Spring 6 `RestClient` 出站 XID/BranchType 透传拦截器 | 通过 `RestTemplateCustomizer` 与 `RestClientCustomizer` 自动注入 |
| `SeataWebClientExchangeFilterFunction` | 响应式过滤器 | Spring `WebClient` 出站 XID/BranchType 透传过滤器 | 类路径存在 `WebClient` 且 `propagation.web-client-enabled=true` 时按需装配 |
| `SeataAsyncContextSnapshotProvider` | 异步快照 SPI | 受管异步线程池五维事务上下文快照捕获、恢复与 LIFO 清理（`XID`/`BranchType`/`GlobalLock`/MDC） | 注册于 `META-INF/services/...AsyncContextSnapshotProvider` |
| `SeataAutoProxyExcludePostProcessor` | 代理防冲突器 | 自动将动态路由数据源类名写入 `seata.excludes-for-auto-proxying`，杜绝双层代理冲突 | `dynamic-datasource.exclude-routing-from-seata-auto-proxy=true` 时生效 |
| `SeataDynamicDataSourcePropertiesCustomizer` | 属性定制器 | 协同 `DynamicDataSourceProperties` 自动开启原生 Seata 代理与 AT/XA 模式 | 类路径存在 Baomidou `DynamicDataSourceProperties` 时生效 |
| `SeataDynamicDataSourceCoordinator` | 代理协调器 | 启动期巡检全部物理连接池并执行无损就地代理替换（不关闭活跃 Hikari 池、保留 `p6spy`、`failOnProxyError=true`） | 类路径存在 `DynamicRoutingDataSource` 且 `auto-proxy=true` 时生效 |
| `UndoLogTableInitializer` | 建表初始化器 | 多方言（MySQL/MariaDB/PG/Oracle/H2）AT `undo_log` 表结构按需初始化（遍历动态多数据源全池） | 仅当 `tx.auto-init-undo-log=true` 时激活（生产默认 `false`） |
| `UndoLogPreProxyBeanPostProcessor` | 前置建表处理器 | `PriorityOrdered` 处理器，在 Seata 2.5.0 `DataSourceProxy.checkUndoLogTableExist()` 前确保 `undo_log` 就绪 | 仅当 `tx.auto-init-undo-log=true` 时注册 |
| `SeataDynamicDatasourceGuard` | 切源守卫 | 校验单连接本地事务下切源合法性（活跃全局事务/`@DSTransactional`/同源/`REQUIRES_NEW` 四通道放行） | 非法假切源默认抛出 `5105` 并记录指标 |
| `SeataAwareDynamicDatasourceGuard` | 统一守卫桥 | 继承 `ateng-boot-datasource` 的 `DynamicDatasourceGuard`，在活跃 Seata 全局事务下统一放行避免双层误杀 | 类路径存在 `DynamicDatasourceGuard` 时通过 `@AutoConfigureBefore` + `@ConditionalOnMissingBean` 协同替代 |
| `SeataDynamicDatasourceGuardAspect` | 切源切面 | 以 `Ordered.HIGHEST_PRECEDENCE` 在 `@DS` 压栈前完成风险校验，支持 `DsProcessor` `#SpEL` 动态键解析 | `dynamic-datasource.guard-enabled=true` 时装配 |
| `SeataTenantIgnoreTableProvider` | 多租户 SPI | 实现 `ateng-boot-core` 的 `TenantIgnoreTableProvider`，零侵入排除 `undo_log` 与自定义 TCC 表 | 保留 `DefaultTenantLineHandler` 内部优化路径 |
| `SeataTenantLineHandlerPostProcessor` | 租户后置器 | 为业务自定义 `TenantLineHandler` 兜底注入内部表排除包装，自动跳过已受 SPI 保护的 `DefaultTenantLineHandler` | 类路径存在 MyBatis-Plus `TenantLineHandler` 时装配 |
| `SeataTenantLineHandlerWrapper` | 租户装饰器 | 剥离表名引号与大小写差异，动态放行 `undo_log` 与自定义 `tcc.table-name` | 仅包装非默认租户处理器，零冗余开销 |
| `SeataMetricsManager` | 遥测管理器 | 低基数 Micrometer 指标上报 + 无锁 `LongAdder` 计数 + 有界最近故障/慢事务事件环与清理快照 | 无 Micrometer 时自动零开销退化为纯内存模式 |
| `AtengSeataHealthIndicator` | 健康探针 | 纯内存无阻塞 K8s 健康指示器，零网络调用、零懒加载 Netty | 默认 `down-on-degraded=false`，降级时上报 `UP + degraded=true` 防雪崩 |
| `SeataPanoramaEndpoint` | 诊断端点 | `@Endpoint(id = "atengSeata")` 只读运维全景诊断端点（可选 `PathMapper` 映射 `/actuator/ateng-seata`） | 仅暴露 `@ReadOperation`，JDBC URL 与凭据全量脱敏 |
| `SeataPanoramaReport` | 诊断视图模型 | 不可变 Record 模型（含 `ConfigSnapshot`、`ManagedResourceView`、`CleanExecutionSnapshot`、`RecentDiagnosticEvent`） | 与业务 Controller `/sample/cloud/seata/observability/panorama` 同源 |

---

### 0.2 配置属性速查表 (`ateng.cloud.seata.*` 与原生桥接映射)

| 配置项 | 类型 | 默认值 | 原生桥接 / 业务说明 |
| :--- | :--- | :--- | :--- |
| `ateng.cloud.seata.enabled` | `boolean` | `true` | 是否开启 Seata 分布式事务增强底座 |
| `ateng.cloud.seata.tx.default-timeout` | `Duration` | `30s` | 全局事务默认超时时长；自动低优先级桥接至 `seata.client.tm.default-global-transaction-timeout` |
| `ateng.cloud.seata.tx.slow-threshold` | `Duration` | `null` | 慢全局事务 WARN 与指标告警阈值；未配置时自动复用 `tx.default-timeout` |
| `ateng.cloud.seata.tx.allow-degrade-check` | `boolean` | `false` | 是否允许原生 `seata.client.tm.degrade-check=true`；默认 `false` 时启动校验器直接 Fail-Fast 阻断，防无 TC 保障单边落库 |
| `ateng.cloud.seata.tx.auto-init-undo-log` | `boolean` | `false` | 是否在数据源代理初始化前按方言自动创建 `undo_log`（生产环境坚决默认 `false`，仅开发/沙箱按需开启） |
| `ateng.cloud.seata.tx.sync-native-properties` | `boolean` | `true` | 是否启用 `AtengSeataEnvironmentPostProcessor` 低优先级原生属性桥接 |
| `ateng.cloud.seata.lock.retry-interval` | `Duration` | `50ms` | 全局锁冲突重试退避间隔；自动桥接至 `seata.client.rm.lock.retry-interval` |
| `ateng.cloud.seata.lock.retry-times` | `int` | `30` | 全局锁冲突最大重试次数（默认总上限约 1.5s 后 Fail-Fast 释放本地连接）；自动桥接至 `seata.client.rm.lock.retry-times` |
| `ateng.cloud.seata.tcc.fence-enabled` | `boolean` | `true` | 是否开启 TCC 两阶段刚性业务防卫屏障 |
| `ateng.cloud.seata.tcc.clean-enabled` | `boolean` | `true` | 是否开启 `TccFenceLogCleanScheduler` 分级生命周期定时清理调度 |
| `ateng.cloud.seata.tcc.clean-period` | `Duration` | `1d` | 分级清理调度周期 |
| `ateng.cloud.seata.tcc.log-ttl` | `Duration` | `3d` | TCC 终态日志（`COMMITTED`/`ROLLBACKED`）基础保留期 |
| `ateng.cloud.seata.tcc.clean-batch-size` | `int` | `500` | 单批次物理删除上限（防御长事务锁表与慢查询） |
| `ateng.cloud.seata.tcc.suspended-retention-multiplier` | `int` | `3` | 悬挂防卫标记（`SUSPENDED`）超长保留倍数（默认 `3 x 3d = 9d`） |
| `ateng.cloud.seata.tcc.auto-init-table` | `boolean` | `false` | 是否按需自动初始化 `tcc_fence_log` 表（生产环境坚决默认 `false`） |
| `ateng.cloud.seata.tcc.table-name` | `String` | `"tcc_fence_log"` | TCC 防卫日志表名；同步至 `seata.tcc.fence.log-table-name`、`SpringFenceConfig` 与多租户自动排除 |
| `ateng.cloud.seata.tcc.context-json-parser-type` | `String` | `"jackson"` | 原生 TCC `BusinessActionContext` JSON 序列化器；自动桥接至 `seata.tcc.context-json-parser-type` 规避 Boot 3 缺少 fastjson 1.x 报错 |
| `ateng.cloud.seata.tcc.disable-native-clean-task` | `boolean` | `true` | 是否停用 Seata 原生粗粒度清理任务（自动桥接 `seata.tcc.fence.clean-period=PT0S`），防止提前误删 `SUSPENDED` 护盾 |
| `ateng.cloud.seata.dynamic-datasource.enabled` | `boolean` | `true` | 是否开启 Baomidou `dynamic-datasource` 协同增强 |
| `ateng.cloud.seata.dynamic-datasource.mode` | `String` | `"AT"` | 动态数据源 Seata 事务代理模式（`AT` 或 `XA`） |
| `ateng.cloud.seata.dynamic-datasource.auto-proxy` | `boolean` | `true` | 是否在启动期巡检并对未代理物理连接池执行无损就地包装 |
| `ateng.cloud.seata.dynamic-datasource.guard-enabled` | `boolean` | `true` | 是否开启统一假切源安全守卫与 `@DS` 前置校验切面 |
| `ateng.cloud.seata.dynamic-datasource.fail-on-false-switch` | `boolean` | `true` | 检测到单连接本地事务假切源时是否抛出 `5105` 阻断（`false` 降级为 `WARN` 放行） |
| `ateng.cloud.seata.dynamic-datasource.fail-on-proxy-error` | `boolean` | `true` | 物理池代理包装失败时是否快速失败阻断启动，杜绝静默裸奔无事务代理 |
| `ateng.cloud.seata.dynamic-datasource.exclude-routing-from-seata-auto-proxy` | `boolean` | `true` | 自动将 `DynamicRoutingDataSource` / `AtengDynamicRoutingDataSource` 加入 `seata.excludes-for-auto-proxying` 防双层代理 |
| `ateng.cloud.seata.propagation.enabled` | `boolean` | `true` | 是否开启跨进程 HTTP/RPC 透传治理（同步桥接 `seata.client.http.interceptor-enabled=false` 接管原生无所有权拦截器） |
| `ateng.cloud.seata.propagation.propagate-branch-type` | `boolean` | `true` | 是否同步跨进程透传 `TX_BRANCH_TYPE`（AT/TCC/XA/SAGA） |
| `ateng.cloud.seata.propagation.max-xid-length` | `int` | `128` | 入站 `TX_XID` 合法长度上限，拒绝畸形超长与 CRLF 注入标头 |
| `ateng.cloud.seata.propagation.rest-template-enabled` | `boolean` | `true` | 是否自动为 Spring `RestTemplate` 注入出站 XID/BranchType 透传拦截器 |
| `ateng.cloud.seata.propagation.rest-client-enabled` | `boolean` | `true` | 是否自动为 Spring 6 `RestClient` 注入出站 XID/BranchType 透传拦截器 |
| `ateng.cloud.seata.propagation.web-client-enabled` | `boolean` | `true` | 类路径存在 `WebClient` 时是否按需装配响应式出站 XID/BranchType 过滤器 |
| `ateng.cloud.seata.metrics.enabled` | `boolean` | `true` | 是否开启低基数 Micrometer 指标注册（关闭时仍保留轻量内存计数） |
| `ateng.cloud.seata.health.enabled` | `boolean` | `true` | 是否启用纯内存无阻塞 K8s 健康指示器 |
| `ateng.cloud.seata.health.down-on-degraded` | `boolean` | `false` | 处于降级预警态时是否上报 `DOWN`（默认 `false` 保持 `UP + degraded=true` 防 K8s 误摘流雪崩） |
| `ateng.cloud.seata.health.failure-warning-threshold` | `long` | `1` | 累计二阶段提交/回滚失败达到该阈值时触发健康降级预警 |
| `ateng.cloud.seata.endpoint.enabled` | `boolean` | `true` | 是否启用 `/actuator/atengSeata` 只读全景诊断端点 |
| `ateng.cloud.seata.endpoint.hyphenated-path` | `boolean` | `false` | 是否通过 Actuator 原生 `PathMapper` 映射连字符路径 `/actuator/ateng-seata`（尊重用户显式 `path-mapping`） |
| `ateng.cloud.seata.endpoint.recent-event-history-size` | `int` | `50` | 诊断端点保留的最近故障与慢事务环形事件上限（`0` ~ `1000`） |

---

### 0.3 标准错误码契约对照表 (`SeataResultCode`)

| 错误码枚举 | 编码值 (`code`) | 物理 HTTP 映射 | 业务描述与阻断场景 |
| :--- | :--- | :--- | :--- |
| `SEATA_TRANSACTION_FAILED` | `5101` | `200 OK (Result) / 500` | 全局分布式事务执行失败，下游分支或业务断言回滚并已保留因果链转译抛出 |
| `SEATA_LOCK_CONFLICT` | `5102` | `200 OK (Result) / 409` | 分布式全局行锁竞争冲突或锁等待超时，避免脏写并及时释放数据库连接 |
| `SEATA_TC_UNAVAILABLE` | `5103` | `200 OK (Result) / 503` | 分布式事务协调器（TC）不可达、网络断连或通信故障，刚性 Fail-Fast 阻断 |
| `SEATA_DEGRADE_BLOCKED` | `5104` | `200 OK (Result) / 500` | 下游跨微服务调用触发 Sentinel 熔断降级，活跃全局事务强制阻断假提交触发原子回滚 |
| `SEATA_FALSE_DATASOURCE_SWITCH` | `5105` | `200 OK (Result) / 409` | Spring 单连接本地事务非法跨库假切源阻断，防止静默写偏主库造成串库资损 |
| `SEATA_TRANSACTION_TIMEOUT` | `5106` | `200 OK (Result) / 504` | 分布式全局事务执行超时或 TC 协调判定超时回滚 |
| `SEATA_DIRTY_WRITE_ROLLBACK_FAILED` | `5107` | `200 OK (Result) / 409` | AT 模式二阶段回滚前后镜像校验发现脏写冲突（识别原生 `SQLUndoDirtyException`） |
| `SEATA_TWO_PHASE_FAILED` | `5108` | `200 OK (Result) / 500` | 分布式事务二阶段提交或回滚协调失败，触发 `AtengSeataFailureHandler` 告警与监听回调 |
| `TCC_FENCE_SUSPENDED` | `5110` | `200 OK (Result) / 409` | TCC 分支已被业务悬挂拦截：Cancel 先行插旗，迟到 Try 被拒绝 |
| `TCC_FENCE_EMPTY_ROLLBACK` | `5111` | `200 OK (Result) / 200` | TCC 分支已被空回滚拦截：Try 未曾执行，Cancel 写入 `SUSPENDED` 后静默放行 |
| `TCC_FENCE_DUPLICATE_CALL` | `5112` | `200 OK (Result) / 200` | TCC 分支二阶段 Confirm/Cancel 重复调用命中终态幂等放行 |
| `TCC_FENCE_RECORD_NOT_EXISTS` | `5113` | `200 OK (Result) / 500` | TCC 防卫记录缺失，非法进入二阶段确认流转 |
| `TCC_FENCE_STATE_ERROR` | `5114` | `200 OK (Result) / 500` | TCC 防卫状态机检测到非法生命周期逆转 |

---

## 1. 模块定位与 Maven 坐标

### 1.1 分布式微服务一致性痛点与架构选型边界

在微服务分布式架构中，跨服务、跨物理库的写操作（如电商下单 `Order` ➔ `Storage` ➔ `Account`）面临严峻的数据一致性风险与生产级深坑：

1. **选型失配与全局锁雪崩**：海量高并发主干链路应优先走 `ateng-boot-rocketmq` 事务半消息最终一致；`ateng-cloud-seata` 专注中后台、跨库结算与账务强一致场景，并保持按需独立引入（**不**默认打入 `ateng-cloud-all`）；
2. **原生配置漂移与静默降级风险**：Boot 3 环境缺少 fastjson 1.x 会导致原生 `@LocalTCC` 序列化异常；未受控开启 `seata.client.tm.degrade-check=true` 会在 TC 异常时静默退化单边落库；
3. **切面顺序倒挂与二阶段黑盒**：异常转译切面若落在 TM 切面内侧将遗漏提交/回滚阶段异常，二阶段协调失败若无统一监听与指标则沦为资损黑盒；
4. **TCC 并发竞态、AT 劫持与双清理误删**：无本地事务与 `FOR UPDATE` 行锁难以抵御并发二阶段竞争；AT 全局事务内操作 `tcc_fence_log` 易被误生成 `undo_log`；原生粗清理若未关闭可能提前删除 `SUSPENDED` 护盾；
5. **动态数据源双层代理与假切源串库**：`DynamicRoutingDataSource` 与物理池双层代理冲突、就地替换误关活跃 Hikari 池、单连接本地事务下 `@DS` 静默失效以及多租户插件误拼内部表均会引发灾难性故障。

### 1.2 Maven 依赖坐标

在需要强一致分布式事务的业务微服务 `pom.xml` 中引入（版本号由 `ateng-cloud-bom` 集中纳管，子模块免配 `<version>`）：

```xml
<dependency>
    <groupId>io.github.atengk</groupId>
    <artifactId>ateng-cloud-seata</artifactId>
</dependency>
```

> 底座对齐 Apache Seata 官方 **`org.apache.seata:seata-spring-boot-starter:2.5.0`**，自动排除冗余 `dubbo-filter-seata`，按需协同 `ateng-boot-datasource`、`micrometer-core`、`spring-boot-starter-actuator` 与 `spring-webflux`。

---

## 2. 核心架构与设计不变量

### 2.1 三拆分无环装配与多核事务架构拓扑

```mermaid
flowchart TD
    EnvBridge["AtengSeataEnvironmentPostProcessor (低优先级属性桥接)"] --> Validator["AtengSeataPropertiesValidator (启动期 Fail-Fast 校验)"]
    Validator --> TMOuter["SeataExceptionTranslationAspect (Order: MIN+500 最外层)"]
    TMOuter --> SeataTM["Seata TM 切面 / SeataTransactionTemplate (Order: MIN+1000)"]
    SeataTM --> TC["Apache Seata 2.5.0 TC 协调器"]
    SeataTM -.->|二阶段失败回调| FailureHub["AtengSeataFailureHandler (failureHandler + Listener SPI)"]

    subgraph CoreModes["多核分支事务引擎"]
        ATXA["AT / XA 代理层 (UndoLogPreProxy + 无损动态数据源代理 + 假切源守卫)"]
        TCC["TCC 屏障层 (@LocalTCC + TccFenceBarrier FOR UPDATE + 唯一分级清理器)"]
        Lock["高并发防脏读 (@GlobalLock + SeataGlobalLockTemplate 退避重试)"]
    end

    subgraph CrossBoundary["跨边界协同与可观测治理"]
        Prop["多协议透传 (Feign / Web / Dubbo / RestTemplate / RestClient / WebClient + 五维异步快照)"]
        Tenant["MyBatis-Plus 多租户排除 (SeataTenantIgnoreTableProvider SPI)"]
        Obs["可观测三件套 (低基数 Micrometer + 无阻塞 K8s Health + /actuator/atengSeata)"]
    end

    SeataTM --> CoreModes
    CoreModes --> CrossBoundary
    FailureHub --> Obs
```

### 2.2 核心设计不变量

1. **三拆分无环自动装配**：物理拆分为 `AtengSeataDatasourceBridgeAutoConfiguration`、`AtengSeataAutoConfiguration` 与 `AtengSeataActuatorAutoConfiguration`，彻底根除与 `DynamicDataSourceAutoConfiguration`、Actuator 间的循环依赖；
2. **切面精准分层**：`SeataExceptionTranslationAspect`（`MIN + 500`）包住 Seata TM（`MIN + 1000`），捕获含二阶段提交/回滚在内的全部协调异常；`SeataGlobalLockAspect`（`MIN + 2000`）位于原生锁切面内侧确保默认重试参数回退不被覆盖；`SeataDynamicDatasourceGuardAspect`（`HIGHEST_PRECEDENCE`）在 `@DS` 压栈前拦截假切源；
3. **金融级 Fail-Fast 与因果保真**：默认禁止 `degrade-check=true`、默认开启 `fail-on-proxy-error=true`、活跃事务降级必抛 `5104`，全部驱动异常转译为 `BusinessException` 并 100% 保留原始 `cause` 链；
4. **低基数与无阻塞观测**：Micrometer Tag 严禁包含 `xid`/`branchId`/SQL；K8s 健康探针纯内存执行绝不阻塞探测线程。

---

## 3. 全局事务编排：声明式 AT/XA、编程式模板与二阶段失败治理

### 3.1 声明式 `@GlobalTransactional` 与原生配置桥接

#### ① 专属 YAML 配置片段

```yaml
ateng:
  cloud:
    seata:
      enabled: true
      tx:
        default-timeout: 30s          # 自动低优先级桥接至 seata.client.tm.default-global-transaction-timeout
        slow-threshold: 10s           # 慢全局事务 WARN 与指标告警阈值（省略时回退 default-timeout）
        allow-degrade-check: false    # 默认禁止 seata.client.tm.degrade-check=true，防无 TC 单边落库
        auto-init-undo-log: false     # 生产环境坚决 false；开发/测试沙箱可开启按方言自动建表
        sync-native-properties: true  # 开启低优先级属性桥接（绝对尊重用户显式 seata.* 配置）

seata:
  enabled: true
  application-id: sample-cloud-seata
  tx-service-group: default_tx_group
  service:
    vgroup-mapping:
      default_tx_group: default
    grouplist:
      default: 127.0.0.1:8091
```

#### ② 实战 Java 示例代码

以下代码 `1:1` 提取自 `sample-cloud-seata` 场景工程 [`OrderService.java`](../ateng-cloud-samples/sample-cloud-seata/src/main/java/io/github/atengk/cloud/sample/seata/service/OrderService.java) 与 [`SeataProgrammaticAndObservabilityController.java`](../ateng-cloud-samples/sample-cloud-seata/src/main/java/io/github/atengk/cloud/sample/seata/controller/SeataProgrammaticAndObservabilityController.java)：

**纯 AT 两阶段全局事务编排 (`OrderService.java`)**：

```java
/**
 * 纯 Seata AT 两阶段全局事务编排（不开启外层本地事务，各分支独立提交并生成 undo_log，供真实 TC 二阶段回滚实测）
 */
@GlobalTransactional(name = "sample-global-at-order", rollbackFor = Exception.class)
public Long createOrderGlobalAt(String userId, String commodityCode, int orderCount, boolean forceRollback) {
    return executePurchaseFlow(userId, commodityCode, orderCount, forceRollback);
}

private Long executePurchaseFlow(String userId, String commodityCode, int orderCount, boolean forceRollback) {
    int orderMoney = orderCount * DEFAULT_UNIT_PRICE;
    log.info("开启下单事务 (XID: [{}]): 用户 [{}], 商品 [{}], 数量 [{}], 金额 [{}], 模拟回滚 [{}]",
            RootContext.getXID(), userId, commodityCode, orderCount, orderMoney, forceRollback);

    // 1. 扣减库存（独立本地事务分支）
    storageService.deduct(commodityCode, orderCount);

    // 2. 扣减账户余额（独立本地事务分支）
    accountService.debit(userId, orderMoney);

    // 3. 创建订单记录
    Long orderId = insertOrderRecord(userId, commodityCode, orderCount, orderMoney);

    // 4. 显式模拟异常触发全局两阶段原子回滚
    if (forceRollback) {
        throw new BusinessException(SeataResultCode.SEATA_TRANSACTION_FAILED, "模拟业务异常触发全局两阶段原子回滚: 用户 " + userId);
    }
    return orderId;
}
```

**接入端点 (`SeataProgrammaticAndObservabilityController.java`)**：

```java
@PostMapping("/global-at-order")
public Result<PurchaseOrderVO> createOrderGlobalAt(@Valid @RequestBody PurchaseOrderDTO dto) {
    Long orderId = orderService.createOrderGlobalAt(
            dto.getUserId(),
            dto.getCommodityCode(),
            dto.getCount(),
            Boolean.TRUE.equals(dto.getForceRollback())
    );
    PurchaseOrderVO vo = new PurchaseOrderVO();
    vo.setOrderId(orderId);
    vo.setUserId(dto.getUserId());
    vo.setCommodityCode(dto.getCommodityCode());
    vo.setCount(dto.getCount());
    vo.setOrderMoney(dto.getCount() * OrderService.DEFAULT_UNIT_PRICE);
    vo.setStockRemaining(storageService.getStock(dto.getCommodityCode()));
    vo.setBalanceRemaining(accountService.getBalance(dto.getUserId()));
    vo.setXid(RootContext.getXID() != null ? RootContext.getXID() : "COMPLETED");
    vo.setStatus("COMMITTED");
    return Result.success(vo);
}
```

#### ③ 核心机制与边界防卫

- **最外层因果转译与 TM 发起端 MDC 同步**：`SeataExceptionTranslationAspect` 以 `Ordered.HIGHEST_PRECEDENCE + 500` 包裹 Seata TM 拦截器，同时支持 `org.apache.seata` 与 `io.seata` 双包注解；在 TM 发起端同步写入并对称清理 SLF4J MDC `xid`，且准确拦截二阶段提交/回滚异常（`5102`/`5103`/`5106`/`5107`/`5108`）；
- **启动期强校验与配置桥接**：`AtengSeataEnvironmentPostProcessor` 以 `addLast` 最低优先级同步原生配置，绝不覆写业务显式配置的 `seata.*`；`AtengSeataPropertiesValidator` 严禁在未开启 `allow-degrade-check=true` 时启用 `degrade-check=true`。

---

### 3.2 编程式 `SeataTransactionTemplate` 与事务生命周期钩子

#### ① 专属 YAML 配置片段

```yaml
ateng:
  cloud:
    seata:
      enabled: true
      tx:
        default-timeout: 30s
        slow-threshold: 10s
      lock:
        retry-interval: 50ms
        retry-times: 30
```

#### ② 实战 Java 示例代码

以下代码 `1:1` 提取自 [`OrderService.java`](../ateng-cloud-samples/sample-cloud-seata/src/main/java/io/github/atengk/cloud/sample/seata/service/OrderService.java) 与 [`SeataProgrammaticAndObservabilityController.java`](../ateng-cloud-samples/sample-cloud-seata/src/main/java/io/github/atengk/cloud/sample/seata/controller/SeataProgrammaticAndObservabilityController.java)：

```java
public Long createOrderProgrammatic(
        String userId,
        String commodityCode,
        int orderCount,
        boolean forceRollback,
        @Nullable Runnable afterCommitAction,
        @Nullable Runnable afterRollbackAction) {
    return seataTransactionTemplate.execute(
            SeataTransactionOptions.named("sample-programmatic-order"),
            () -> {
                if (RootContext.inGlobalTransaction()) {
                    if (afterCommitAction != null) {
                        SeataTransactionHookSupport.afterCommit(afterCommitAction);
                    }
                    if (afterRollbackAction != null) {
                        SeataTransactionHookSupport.afterRollback(afterRollbackAction);
                    }
                }
                return executePurchaseFlow(userId, commodityCode, orderCount, forceRollback);
            }
    );
}
```

```java
@PostMapping("/programmatic-order")
public Result<ProgrammaticTxVO> createOrderProgrammatic(@Valid @RequestBody PurchaseOrderDTO dto) {
    AtomicBoolean committedHookRan = new AtomicBoolean(false);
    Long orderId = orderService.createOrderProgrammatic(
            dto.getUserId(),
            dto.getCommodityCode(),
            dto.getCount(),
            Boolean.TRUE.equals(dto.getForceRollback()),
            () -> committedHookRan.set(true),
            null
    );
    return Result.success(new ProgrammaticTxVO(
            orderId,
            dto.getUserId(),
            dto.getCommodityCode(),
            storageService.getStock(dto.getCommodityCode()),
            accountService.getBalance(dto.getUserId()),
            committedHookRan.get(),
            "COMMITTED"
    ));
}
```

#### ③ 编程式默认安全契约与钩子隔离原理

- **默认全异常回滚**：`SeataTransactionOptions` 默认 `rollbackFor = {Exception.class}` 与 `LockStrategyMode.PESSIMISTIC`，杜绝原生默认仅回滚 `RuntimeException` 导致受检异常漏回滚；未显式指定的超时与锁重试参数自动回退至 `ateng.cloud.seata.tx/lock`；
- **事务外 Fail-Fast 与 `REQUIRES_NEW` 钩子隔离**：在非全局事务中调用 `SeataTransactionHookSupport.afterCommit/afterRollback/afterCompletion` 直接快速失败报错，避免静默丢失提交后事件；当嵌套执行 `Propagation.REQUIRES_NEW` 时，外层钩子会被自动快照分离并在内层独立事务结束后无损恢复，彻底规避原生 `TransactionHookManager.clear()` 误清外层回调的隐患。

---

### 3.3 二阶段失败统一治理 (`AtengSeataFailureHandler` & `SeataFailureListener`)

#### ① 专属 YAML 配置片段

```yaml
ateng:
  cloud:
    seata:
      enabled: true
      metrics:
        enabled: true
      health:
        enabled: true
        failure-warning-threshold: 1 # 累计二阶段失败达到阈值触发健康降级预警
```

#### ② 实战 Java 示例代码

以下代码 `1:1` 提取自 `sample-cloud-seata` 场景工程 [`SampleSeataFailureAlertListener.java`](../ateng-cloud-samples/sample-cloud-seata/src/main/java/io/github/atengk/cloud/sample/seata/service/SampleSeataFailureAlertListener.java)，只需声明为 Spring Bean，即可在全局事务开启、二阶段提交或回滚失败时自动收到脱敏结构化回调：

```java
@Component
public class SampleSeataFailureAlertListener implements SeataFailureListener {

    private static final Logger log = LoggerFactory.getLogger(SampleSeataFailureAlertListener.class);

    private final List<SeataTransactionFailureEvent> capturedEvents = new CopyOnWriteArrayList<>();

    @Override
    public void onFailure(SeataTransactionFailureEvent event) {
        capturedEvents.add(event);
        log.error("捕获 Seata 阶段性协调失败: stage=[{}], xid=[{}], globalStatus=[{}], message=[{}]",
                event.getStage(), event.getXid(), event.getGlobalStatus(), event.getErrorMessage(), event.getCause());
    }
}
```

#### ③ Bean 命名契约与隔离机制

- **严格遵循 Seata 2.5.0 `@DependsOn` 契约**：`AtengSeataFailureHandler` 以原生约定 Bean 名称 `failureHandler` 注册，并通过懒加载 `Supplier` 获取 `SeataMetricsManager` 与业务 `SeataFailureListener` 列表，消除 `GlobalTransactionScanner` 启动期循环依赖；
- **单监听器故障隔离**：框架逐一派发事件并独立捕获单个监听器异常，确保不会破坏 Seata 原生二阶段失败收尾与其余监听器执行。

---

## 4. 动态多数据源协同、假切源守卫与多租户排除

### 4.1 动态多数据源无损代理、XA 强一致与假切源守卫

#### ① 专属 YAML 配置片段

```yaml
ateng:
  cloud:
    seata:
      dynamic-datasource:
        enabled: true                               # 开启 Baomidou dynamic-datasource 协同增强
        mode: AT                                    # 代理模式：AT 或 XA
        auto-proxy: true                            # 启动期巡检并对未代理物理池执行无损就地包装
        guard-enabled: true                         # 开启统一假切源安全守卫与 @DS 前置校验切面
        fail-on-false-switch: true                  # 单连接假切源抛出 5105 阻断（false 降级 WARN）
        fail-on-proxy-error: true                   # 代理包装异常快速失败，杜绝静默裸奔无代理
        exclude-routing-from-seata-auto-proxy: true # 将动态路由数据源加入 seata.excludes-for-auto-proxying 防双层代理
```

#### ② 实战 Java 示例代码

以下代码 `1:1` 提取自 [`SeataDatasourceGuardService.java`](../ateng-cloud-samples/sample-cloud-seata/src/main/java/io/github/atengk/cloud/sample/seata/service/SeataDatasourceGuardService.java) 与 [`SampleSeataHardeningIntegrationTest.java`](../ateng-cloud-samples/sample-cloud-seata/src/test/java/io/github/atengk/cloud/sample/seata/SampleSeataHardeningIntegrationTest.java)：

**声明式 `@DS` 假切源防卫编排 (`SeataDatasourceGuardService.java`)**：

```java
@Service
public class SeataDatasourceGuardService {

    private final SeataSlaveDatasourceService slaveDatasourceService;

    public SeataDatasourceGuardService(SeataSlaveDatasourceService slaveDatasourceService) {
        this.slaveDatasourceService = slaveDatasourceService;
    }

    /**
     * 在开启 Seata 全局分布式事务（绑定 XID）的上下文中执行 @DS("slave") 跨库合法切换
     */
    @Transactional(rollbackFor = Exception.class)
    public DatasourceGuardVO executeSwitchInGlobalTx(String xid) {
        String effectiveXid = StringUtils.hasText(xid)
                ? xid
                : "127.0.0.1:8091:ds-guard-global-" + System.currentTimeMillis();
        boolean manuallyBound = false;
        if (!RootContext.inGlobalTransaction()) {
            RootContext.bind(effectiveXid);
            manuallyBound = true;
        }
        DynamicDataSourceContextHolder.push("master");
        try {
            String targetDs = slaveDatasourceService.executeOnSlave();
            return new DatasourceGuardVO(
                    "master",
                    targetDs,
                    RootContext.getXID(),
                    true,
                    "活跃全局分布式事务 XID 已激活，SeataDynamicDatasourceGuardAspect 合法放行 @DS(\"slave\") 跨库切源"
            );
        } finally {
            DynamicDataSourceContextHolder.clear();
            if (manuallyBound && RootContext.inGlobalTransaction()) {
                RootContext.unbind();
            }
        }
    }
}
```

**跨物理库动态多数据源无损代理协调与 AT/XA 两阶段提交回滚 (`SampleSeataHardeningIntegrationTest.java`)**：

```java
SeataProperties props = new SeataProperties();
props.getTx().setAutoInitUndoLog(true);
new UndoLogTableInitializer(routingDs, props, "undo_log").initializeTables();

// 无损就地包装各物理池为 SeataDataSourceProxy（不关闭正在服役的底层 Hikari 连接池）
SeataDynamicDataSourceCoordinator coordinator = new SeataDynamicDataSourceCoordinator(props);
coordinator.ensureDataSourcesProxied("crossDbRoutingDs", routingDs);

// XA 强一致模式切换仅需指定 mode = "XA"
SeataProperties xaProps = new SeataProperties();
xaProps.getDynamicDatasource().setMode("XA");
SeataDynamicDataSourceCoordinator xaCoordinator = new SeataDynamicDataSourceCoordinator(xaProps);
xaCoordinator.ensureDataSourcesProxied("xaRoutingDs", xaRouting);
```

#### ③ 关键防坑机制

- **杜绝双层代理冲突**：`AtengSeataEnvironmentPostProcessor` 与 `SeataAutoProxyExcludePostProcessor` 自动将 `DynamicRoutingDataSource` / `AtengDynamicRoutingDataSource` 加入 `seata.excludes-for-auto-proxying`，确保仅由物理连接池承担 Seata 代理；
- **无损就地替换防关池**：`SeataDynamicDataSourceCoordinator` 直接更新 `routingDs.getDataSources()` 与 `routingDs.getGroupDataSources()` 中的代理引用，彻底规避直接调用 `routingDs.addDataSource()` 覆写已有键时 Baomidou 误关闭底层活跃 `HikariDataSource` 的严重故障；
- **统一假切源守卫**：`SeataAwareDynamicDatasourceGuard` 继承并统一接管 `ateng-boot-datasource` 的 `DynamicDatasourceGuard`，消除两套守卫同时生效时的误杀；`SeataDynamicDatasourceGuardAspect`（`Ordered.HIGHEST_PRECEDENCE`）支持 `DsProcessor` `#SpEL` 动态键解析，并严格校验“活跃全局事务 / `@DSTransactional` / `REQUIRES_NEW` / 同源”四重放行通道，其余单连接假切源默认抛出 `5105`。

---

### 4.2 MyBatis-Plus 多租户内部表 SPI 零侵入排除

#### ① 专属 YAML 配置片段

```yaml
ateng:
  cloud:
    seata:
      tcc:
        table-name: tcc_fence_log # 自动同步至 SeataTenantIgnoreTableProvider 与租户兜底包装器
```

#### ② 实战 Java 示例代码

以下代码 `1:1` 提取自 [`SampleSeataTenantIntegrationTest.java`](../ateng-cloud-samples/sample-cloud-seata/src/test/java/io/github/atengk/cloud/sample/seata/SampleSeataTenantIntegrationTest.java)，演示 MyBatis-Plus 行级多租户插件对业务表自动拼接 `tenant_id` 同时 100% 放行 Seata 内部系统表（含自定义防卫表与大小写/引号方言）：

```java
SeataTenantLineHandlerWrapper wrapper = new SeataTenantLineHandlerWrapper(userHandler, CUSTOM_FENCE_TABLE);
TenantLineInnerInterceptor tenantInterceptor = new TenantLineInnerInterceptor(wrapper);

// 1. 业务表查询：自动追加 WHERE tenant_id = 'tenant_company_001'
String rewrittenOrderSql = tenantInterceptor.parserSingle("SELECT * FROM order_tbl WHERE id = 1", null);

// 2. 默认 undo_log 与自定义 TCC 防卫表查询：自动放行，严禁追加租户条件
String rewrittenUndoSql = tenantInterceptor.parserSingle(
        "SELECT * FROM undo_log WHERE xid = '127.0.0.1:8091:1001'", null);
String rewrittenCustomSql = tenantInterceptor.parserSingle(
        "SELECT * FROM sample_custom_tcc_fence WHERE xid = '127.0.0.1:8091:1002' AND branch_id = 99", null);
```

#### ③ 零侵入协同机制

- **优先走 `ateng-boot-core` 官方 SPI**：`SeataTenantIgnoreTableProvider` 实现 `TenantIgnoreTableProvider`，自动注册 `undo_log`（及自定义 `seata.client.undo.log-table`）与 `tcc.table-name` 排除清单，完整保留 `ateng-boot-mybatis-plus` `DefaultTenantLineHandler` 内部高速缓存路径；
- **自定义租户处理器兜底**：对于未继承 `DefaultTenantLineHandler` 的业务自定义 `TenantLineHandler`，`SeataTenantLineHandlerPostProcessor` 自动织入 `SeataTenantLineHandlerWrapper`，剥离反引号/双引号并忽略大小写精准放行系统表，防止租户过滤条件破坏回滚与防悬挂 SQL。

---

## 5. TCC 模式：声明式 `@LocalTCC` 协同与事务级 TCC Fence 屏障

### 5.1 声明式 `@LocalTCC(useTCCFence = true)` 原生无缝协同

#### ① 专属 YAML 配置片段

```yaml
ateng:
  cloud:
    seata:
      tcc:
        fence-enabled: true
        table-name: tcc_fence_log
        context-json-parser-type: jackson   # 自动桥接至 seata.tcc.context-json-parser-type，规避 Boot 3 缺 fastjson 1.x
        disable-native-clean-task: true     # 自动桥接 seata.tcc.fence.clean-period=PT0S，由分级清理器唯一接管
```

#### ② 实战 Java 示例代码

以下代码 `1:1` 提取自 [`DeclarativeTccAccountAction.java`](../ateng-cloud-samples/sample-cloud-seata/src/main/java/io/github/atengk/cloud/sample/seata/service/DeclarativeTccAccountAction.java) 与 [`DeclarativeTccAccountActionImpl.java`](../ateng-cloud-samples/sample-cloud-seata/src/main/java/io/github/atengk/cloud/sample/seata/service/DeclarativeTccAccountActionImpl.java)：

**声明式 TCC 契约接口 (`DeclarativeTccAccountAction.java`)**：

```java
@LocalTCC
public interface DeclarativeTccAccountAction {

    @TwoPhaseBusinessAction(
            name = "sampleDeclarativeTccDebit",
            commitMethod = "commit",
            rollbackMethod = "rollback",
            useTCCFence = true
    )
    boolean prepareDebit(
            BusinessActionContext actionContext,
            @BusinessActionContextParameter(paramName = "userId") String userId,
            @BusinessActionContextParameter(paramName = "money") int money
    );

    boolean commit(BusinessActionContext actionContext);

    boolean rollback(BusinessActionContext actionContext);
}
```

**声明式 TCC 实现 (`DeclarativeTccAccountActionImpl.java`)**：

```java
@Service
public class DeclarativeTccAccountActionImpl implements DeclarativeTccAccountAction {

    private final JdbcTemplate jdbcTemplate;

    public DeclarativeTccAccountActionImpl(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    @Override
    @Transactional(rollbackFor = Exception.class)
    public boolean prepareDebit(
            BusinessActionContext actionContext,
            @BusinessActionContextParameter(paramName = "userId") String userId,
            @BusinessActionContextParameter(paramName = "money") int money) {
        int updated = jdbcTemplate.update(
                "UPDATE account_tbl SET money = money - ? WHERE user_id = ? AND money >= ?",
                money, userId, money
        );
        BusinessAssert.isTrue(updated > 0, "声明式 TCC 余额不足: %s", userId);
        return true;
    }

    @Override
    @Transactional(rollbackFor = Exception.class)
    public boolean commit(BusinessActionContext actionContext) {
        return true;
    }

    @Override
    @Transactional(rollbackFor = Exception.class)
    public boolean rollback(BusinessActionContext actionContext) {
        if (actionContext == null) {
            return true;
        }
        String userId = (String) actionContext.getActionContext("userId");
        Object moneyObj = actionContext.getActionContext("money");
        Integer money = moneyObj instanceof Number num ? num.intValue() : null;
        if (userId != null && money != null) {
            jdbcTemplate.update("UPDATE account_tbl SET money = money + ? WHERE user_id = ?", money, userId);
        }
        return true;
    }
}
```

#### ③ 原生协同要点与多数据源独立指定

- **CGLIB 代理参数标注提示**：当 `@LocalTCC` 实现类同时叠加 `@Transactional` 等 CGLIB 代理时，推荐在实现类方法参数上同步保留 `@BusinessActionContextParameter`，确保二阶段 Confirm/Cancel 能准确反序列化上下文参数；
- **独立 TCC Fence 数据源约定**：多数据源场景下只需注册名为 `seataSpringFenceDataSource` / `seataSpringFenceTransactionManager` 的 Bean，框架自动优先绑定至原生 `SpringFenceConfig`，同时同步自定义表名至 `CommonFenceStoreDataBaseDAO`。

---

### 5.2 编程式 `SeataTccFenceTemplate`、事务级防卫屏障与分级清理

#### ① 专属 YAML 配置片段

```yaml
ateng:
  cloud:
    seata:
      tcc:
        fence-enabled: true
        clean-enabled: true
        clean-period: 1d
        log-ttl: 3d
        clean-batch-size: 500
        suspended-retention-multiplier: 3
        auto-init-table: false
        table-name: tcc_fence_log
```

#### ② 实战 Java 示例代码

以下代码 `1:1` 提取自 [`AccountService.java`](../ateng-cloud-samples/sample-cloud-seata/src/main/java/io/github/atengk/cloud/sample/seata/service/AccountService.java) 与 [`SeataTccFenceController.java`](../ateng-cloud-samples/sample-cloud-seata/src/main/java/io/github/atengk/cloud/sample/seata/controller/SeataTccFenceController.java)：

```java
@Service
public class AccountService implements TwoPhaseAction {

    private final JdbcTemplate jdbcTemplate;
    private final SeataTccFenceTemplate tccFenceTemplate;

    public AccountService(JdbcTemplate jdbcTemplate, SeataTccFenceTemplate tccFenceTemplate) {
        this.jdbcTemplate = jdbcTemplate;
        this.tccFenceTemplate = tccFenceTemplate;
    }

    public boolean prepareDebitTcc(BusinessActionContext actionContext, String userId, int money) throws Throwable {
        return tccFenceTemplate.executePrepare(actionContext, "AccountDebitTcc", () -> {
            int updated = jdbcTemplate.update(
                    "UPDATE account_tbl SET money = money - ? WHERE user_id = ? AND money >= ?",
                    money, userId, money
            );
            BusinessAssert.isTrue(updated > 0, "TCC 余额不足: %s", userId);
            return true;
        });
    }

    @Override
    public boolean commit(BusinessActionContext actionContext) {
        try {
            return tccFenceTemplate.executeCommit(actionContext, () -> true);
        } catch (Throwable t) {
            return false;
        }
    }

    @Override
    public boolean rollback(BusinessActionContext actionContext) {
        try {
            return tccFenceTemplate.executeRollback(actionContext, () -> {
                String userId = (String) actionContext.getActionContext("userId");
                Object moneyObj = actionContext.getActionContext("money");
                Integer money = moneyObj instanceof Number ? ((Number) moneyObj).intValue() : null;
                if (userId != null && money != null) {
                    jdbcTemplate.update("UPDATE account_tbl SET money = money + ? WHERE user_id = ?", money, userId);
                }
                return true;
            });
        } catch (Throwable t) {
            return false;
        }
    }
}
```

**触发分级清理 (`SeataTccFenceController.java`)**：

```java
@PostMapping("/clean")
public Result<TccFenceCleanResult> cleanExpiredFenceLogs() {
    log.info("触发 TCC 防卫日志分级生命周期清理");
    return Result.success(cleanScheduler.clean());
}
```

#### ③ 事务级防卫状态机、AT 劫持隔离与分级清理

```mermaid
flowchart TD
    subgraph TryPhase["一阶段 Try 防线 (本地事务 + 唯一主键防重)"]
        TryReq["收到一阶段 Try 请求"] --> CheckSuspended{"检查是否命中\nSUSPENDED 悬挂标记?"}
        CheckSuspended -- 是 --> ThrowHanging["刚性阻断: 抛出 TccFenceHangingException (5110)"]
        CheckSuspended -- 否 --> InsertTried["切换 BranchType.TCC 原子写入 TRIED(1)"]
        InsertTried --> ExecTryBiz["执行业务 Try (返回 false 或异常触发本地原子回滚)"]
    end

    subgraph CancelPhase["二阶段 Cancel 防线 (本地事务 + FOR UPDATE 行锁)"]
        CancelReq["收到二阶段 Cancel 请求"] --> LockCancel["SELECT ... FOR UPDATE 锁行校验"]
        LockCancel -- 记录不存在 --> InsertSuspended["空回滚防卫: 写入 SUSPENDED(4) 并静默放行"]
        LockCancel -- status=TRIED --> UpdateRollbacked["CAS 更新为 ROLLBACKED(3) 后执行业务补偿"]
        LockCancel -- status=ROLLBACKED --> IdempotentCancel["幂等防卫: 直接放行 (5112)"]
    end

    subgraph ConfirmPhase["二阶段 Confirm 防线 (本地事务 + FOR UPDATE 行锁)"]
        ConfirmReq["收到二阶段 Confirm 请求"] --> LockConfirm["SELECT ... FOR UPDATE 锁行校验"]
        LockConfirm -- status=TRIED --> UpdateCommitted["CAS 更新为 COMMITTED(2) 后执行业务确认"]
        LockConfirm -- status=COMMITTED --> IdempotentConfirm["幂等防卫: 直接放行 (5112)"]
    end
```

- **事务原子性与悲观行锁**：JDBC 仓储下自动包裹本地 `TransactionTemplate` 并执行 `SELECT ... FOR UPDATE` + 回调前 CAS 更新，业务回调返回 `false` 或抛异常时同步回滚防卫状态与业务数据；无事务管理器时退化为 256 分段 `ReentrantLock` 并发保护与 Try 失败补偿；
- **AT 劫持隔离**：执行防卫 SQL 前自动将分支类型切至 `BranchType.TCC` 并解绑 `GlobalLockFlag`，`finally` 还原，避免 AT 全局事务下为 `tcc_fence_log` 生成冗余 `undo_log`；
- **多方言严格主键冲突识别**：精准识别 MySQL/MariaDB（`1062`）、PostgreSQL/H2（`23505`）、Oracle（`1`）、SQL Server（`2627`/`2601`）与 DM8（`-6602`）主键冲突；
- **唯一分级清理权威**：默认停用 Seata 原生粗清理任务，统一由 `TccFenceLogCleanScheduler` 按“终态 `logTtl`（3d）+ 悬挂态 `3x`（9d）+ `TRIED` 永不删除”双阶段键集分批清理。

---

## 6. 高并发全局锁 (`@GlobalLock` & `SeataGlobalLockTemplate`)

### 6.1 声明式与编程式退避重试防脏读

#### ① 专属 YAML 配置片段

```yaml
ateng:
  cloud:
    seata:
      lock:
        retry-interval: 50ms # 自动桥接至 seata.client.rm.lock.retry-interval
        retry-times: 30      # 自动桥接至 seata.client.rm.lock.retry-times（上限约 1.5s）
```

#### ② 实战 Java 示例代码

以下代码 `1:1` 提取自 [`StorageService.java`](../ateng-cloud-samples/sample-cloud-seata/src/main/java/io/github/atengk/cloud/sample/seata/service/StorageService.java)：

```java
/**
 * 声明式 @GlobalLock 轻量全局锁防脏读（配合 SELECT ... FOR UPDATE 向 TC 校验全局锁）
 */
@GlobalLock
@Transactional(rollbackFor = Exception.class)
public boolean checkAndLockStockDeclarative(String commodityCode, int count) {
    log.info("声明式 @GlobalLock 校验商品库存: [{}]", commodityCode);
    Integer stock = jdbcTemplate.queryForObject(
            "SELECT count FROM storage_tbl WHERE commodity_code = ? FOR UPDATE",
            Integer.class,
            commodityCode
    );
    return (stock != null ? stock : 0) >= count;
}

/**
 * 编程式 SeataGlobalLockTemplate 校验并扣减商品库存（启用锁冲突退避重试）
 */
public boolean updateStockProgrammatic(String commodityCode, int count) throws Throwable {
    return globalLockTemplate.executeWithRetry(() -> {
        log.info("编程式 GlobalLock 模板带退避重试校验并扣减商品库存: [{}] 扣减 [{}]", commodityCode, count);
        int current = getStock(commodityCode);
        BusinessAssert.isTrue(current >= count, "库存不足: %s", commodityCode);
        jdbcTemplate.update("UPDATE storage_tbl SET count = count - ? WHERE commodity_code = ?", count, commodityCode);
        return true;
    });
}
```

#### ③ 切面顺序与性能优势

- **内侧回退保障**：`SeataGlobalLockAspect` 默认顺序为 `Ordered.HIGHEST_PRECEDENCE + 2000`（位于原生切面内侧），确保 `ateng.cloud.seata.lock.*` 默认参数不会被外层原生切面覆盖；
- **无 `undo_log` 轻锁校验**：配合 `SELECT ... FOR UPDATE` 仅向 TC 校验全局行锁冲突，不写入 `undo_log` 镜像；冲突超限后精准转译为 `5102 (SEATA_LOCK_CONFLICT)` 并释放本地数据库连接。

---

## 7. 全链路多协议上下文透传与容灾防卫

### 7.1 多协议 HTTP / RPC 对称透传与标头防卫

#### ① 专属 YAML 配置片段

```yaml
ateng:
  cloud:
    seata:
      propagation:
        enabled: true              # 接管跨进程透传并自动关闭 Seata 原生无所有权 HTTP 拦截器
        propagate-branch-type: true # 同步透传 TX_BRANCH_TYPE (AT/TCC/XA/SAGA)
        max-xid-length: 128        # 拒绝超长、CRLF 与伪 "null" 畸形 XID 标头
        rest-template-enabled: true
        rest-client-enabled: true
        web-client-enabled: true
```

#### ② 实战 Java 示例代码与多协议协同拓扑

以下代码 `1:1` 提取自 [`SampleSeataFeignMdcIntegrationTest.java`](../ateng-cloud-samples/sample-cloud-seata/src/test/java/io/github/atengk/cloud/sample/seata/SampleSeataFeignMdcIntegrationTest.java) 与 [`SampleSeataHardeningIntegrationTest.java`](../ateng-cloud-samples/sample-cloud-seata/src/test/java/io/github/atengk/cloud/sample/seata/SampleSeataHardeningIntegrationTest.java)，演示 OpenFeign、`RestTemplate`/`RestClient` 出站自动注入 `TX_XID` 与 `TX_BRANCH_TYPE`：

```java
// 1. OpenFeign 出站透明注入 TX_XID 请求头
RootContext.bind(TEST_XID);
RequestTemplate template = new RequestTemplate();
feignContextInterceptor.apply(template);

// 2. RestTemplate / Spring 6 RestClient 出站同步注入 TX_XID 与 TX_BRANCH_TYPE
RootContext.bind("127.0.0.1:8091:http-client-01");
RootContext.bindBranchType(BranchType.TCC);
MockClientHttpRequest request = new MockClientHttpRequest(HttpMethod.POST, URI.create("http://inventory-service/deduct"));
httpRequestInterceptor.intercept(request, new byte[0], (req, body) ->
        new MockClientHttpResponse("ok".getBytes(StandardCharsets.UTF_8), HttpStatus.OK));
```

```mermaid
sequenceDiagram
    autonumber
    participant Caller as 上游发起方 (TM)
    participant Outbound as 出站拦截器 (Feign / Dubbo / RestClient / RestTemplate / WebClient)
    participant Inbound as 入站治理 (SeataWebHandlerInterceptor / SeataDubboFilter)
    participant Callee as 下游分支服务 (RM)

    Caller->>Outbound: 发起跨进程调用 (持有 XID + BranchType)
    Note over Outbound: 注入 TX_XID 与 TX_BRANCH_TYPE<br/>Dubbo 消费端出口 finally 对称清理 ClientAttachment
    Outbound->>Inbound: 跨进程传输标头 / Attachment
    Note over Inbound: SeataContextPropagationSupport 合法性校验<br/>记录所有权快照 -> 绑定 RootContext 与 MDC xid
    Inbound->>Callee: 执行本地分支 SQL / TCC
    Callee-->>Inbound: 返回结果或异常
    Note over Inbound: finally 按所有权快照对称还原 RootContext、BranchType 与 MDC
    Inbound-->>Caller: 返回响应
```

#### ③ 对称清理与自适应幂等边界

- **六端协同全覆盖**：透明覆盖 OpenFeign（`SeataFeignContextInterceptor`）、Servlet WebMVC（`SeataWebHandlerInterceptor`）、Dubbo 3.3（`SeataDubboFilter` 在 `invoke()` 的 `finally` 中对称还原调用线程 `ClientAttachment`，杜绝异常与跨线程泄漏）、Spring `RestTemplate` / Spring 6 `RestClient`（`SeataClientHttpRequestInterceptor`）与可选响应式 `WebClient`（`SeataWebClientExchangeFilterFunction`）；
- **所有权快照与自适应幂等**：仅解绑由当前入站拦截器绑定的上下文，若外层网关/拦截器已先期绑定相同 XID 则静默复用且出口绝不误解绑；Dubbo 自动识别 `injvm` 内存调用短路放行；
- **畸形标头防卫**：统一通过 `SeataContextPropagationSupport` 校验入站 `TX_XID`（兼容 `TX_XID`/`TX-XID`/`tx_xid`），拒绝包含换行符、控制字符、超长或字面量 `"null"` 的脏标头。

---

### 7.2 受管异步线程池五维快照穿透与 Sentinel 降级回滚防卫

#### ① 专属 YAML 配置片段

```yaml
ateng:
  cloud:
    seata:
      enabled: true # 自动挂载 SeataAsyncContextSnapshotProvider (五维快照) 与 SeataFallbackDefense
```

#### ② 实战 Java 示例代码

以下代码 `1:1` 提取自 [`SeataAsyncPropagationController.java`](../ateng-cloud-samples/sample-cloud-seata/src/main/java/io/github/atengk/cloud/sample/seata/controller/SeataAsyncPropagationController.java) 与 [`OrderService.java`](../ateng-cloud-samples/sample-cloud-seata/src/main/java/io/github/atengk/cloud/sample/seata/service/OrderService.java)：

**受管异步线程池五维快照穿透 (`SeataAsyncPropagationController.java`)**：

```java
CompletableFuture<AsyncXidPropagationVO> future = AsyncUtil.supply(() -> {
    String workerXid = RootContext.getXID();
    String workerMdcXid = MDC.get(SeataConstants.MDC_KEY_XID);
    boolean propagated = Objects.equals(masterXid, workerXid) && Objects.equals(masterXid, workerMdcXid);
    return new AsyncXidPropagationVO(
            masterXid,
            Thread.currentThread().getName(),
            workerXid,
            workerMdcXid,
            propagated
    );
});
```

**活跃事务下 Sentinel 降级强制回滚防卫 (`OrderService.java`)**：

```java
try {
    if (downstreamAction != null) {
        downstreamAction.run();
    }
} catch (Throwable cause) {
    // 活跃全局事务下强制抛出 5104 (SEATA_DEGRADE_BLOCKED) 阻断假提交；无事务普通调用静默放行
    SeataFallbackDefense.failOnActiveTransaction("下游外部账户扣费服务", cause);
    log.info("无分布式全局事务，下游调用平滑降级执行");
}
```

#### ③ 五维快照与降级阻断边界

- **五维快照 LIFO 还原**：`SeataAsyncContextSnapshotProvider` 完整捕获并恢复 `XID`、`explicitBranchType`、`globalLockRequired`、`globalLockConfig` 与 `MDC xid` 五维状态，子线程退出时按 LIFO 顺序彻底还原，避免线程池复用串行污染；
- **防假提交资损红线**：在活跃全局事务中发生下游 Sentinel 降级时，调用 `SeataFallbackDefense.failOnActiveTransaction` 强制抛出 `5104` 并上报阻断指标，避免 Mock 兜底返回值诱骗 TC 误提交。

---

## 8. 生产可观测体系：低基数指标、无阻塞 K8s 探针与只读全景诊断

### 8.1 Micrometer 指标、K8s 健康探针与 `/actuator/atengSeata` 诊断端点

#### ① 专属 YAML 配置片段

```yaml
management:
  endpoints:
    web:
      exposure:
        include: health,info,atengSeata
  endpoint:
    health:
      show-details: always

ateng:
  cloud:
    seata:
      metrics:
        enabled: true              # 低基数 Micrometer 指标（无依赖时自动纯内存退化）
      health:
        enabled: true              # 纯内存无阻塞 K8s 健康探针
        down-on-degraded: false    # 降级预警保持 UP + degraded=true，防止 K8s 误杀摘流雪崩
        failure-warning-threshold: 1
      endpoint:
        enabled: true              # 开启 /actuator/atengSeata 只读全景诊断端点
        hyphenated-path: false     # 可选开启后通过原生 PathMapper 映射为 /actuator/ateng-seata
        recent-event-history-size: 50
```

#### ② 实战 Java 示例代码

以下代码 `1:1` 提取自 [`SeataProgrammaticAndObservabilityController.java`](../ateng-cloud-samples/sample-cloud-seata/src/main/java/io/github/atengk/cloud/sample/seata/controller/SeataProgrammaticAndObservabilityController.java)：

```java
@GetMapping("/panorama")
public Result<SeataPanoramaReport> panorama() {
    return Result.success(panoramaEndpoint.panorama());
}
```

#### ③ 低基数指标清单与安全防线

| Micrometer 指标名 | 类型 | 低基数 Tag | 语义说明 |
| :--- | :--- | :--- | :--- |
| `ateng.cloud.seata.tx.total` | `Counter` | `outcome` (`committed`/`rollbacked`/`timeout`/`failed`) | 全局事务执行总次数 |
| `ateng.cloud.seata.tx.duration` | `Timer` | `outcome` | 全局事务执行耗时分布 |
| `ateng.cloud.seata.tx.slow.total` | `Counter` | 无 | 超过 `slow-threshold` 的慢全局事务次数 |
| `ateng.cloud.seata.tx.failure.total` | `Counter` | `stage` (`begin`/`commit`/`rollback`/`rollbacking`) | TM 阶段性失败次数 |
| `ateng.cloud.seata.tcc.fence.total` | `Counter` | `phase`, `outcome` | TCC 屏障裁决次数（正常/空回滚/悬挂/幂等/失败） |
| `ateng.cloud.seata.tcc.clean.deleted` | `Counter` | `category` (`terminal`/`suspended`) | TCC 分级清理物理删除行数 |
| `ateng.cloud.seata.lock.total` | `Counter` | `outcome` (`acquired`/`conflict`/`retry`/`failed`) | 全局锁申请与冲突重试次数 |
| `ateng.cloud.seata.fallback.blocked.total` | `Counter` | 无 | 活跃全局事务阻断 Sentinel 降级次数（`5104`） |
| `ateng.cloud.seata.datasource.false_switch.total` | `Counter` | `action` (`blocked`/`warned`) | 单连接本地事务假切源检测次数（`5105`） |

- **纯内存无阻塞健康探针**：`AtengSeataHealthIndicator` 不发起任何 TCP/RPC 探测且绝不触发 Netty 客户端懒初始化，零延迟响应 K8s Liveness/Readiness 探针；
- **全量脱敏只读诊断**：`SeataPanoramaEndpoint` 仅提供 `@ReadOperation`，经 `SeataMaskingUtil` 自动剔除 JDBC URL 中的查询凭据与密码片段，输出配置快照、已注册 AT/XA/TCC 资源、无锁计数器和有界最近故障事件环。

---

## 9. 生产环境避坑与高可用调优指南

### 9.1 严守 `degrade-check=false` 与 `auto-init-*=false` 生产铁律

- **避坑要点**：开启 `seata.client.tm.degrade-check=true` 会在 TC 短暂抖动时跳过分布式协调直接落库，酿成无法逆转的单边脏写；在生产开启自动建表（`auto-init-undo-log` / `tcc.auto-init-table`）会触发低权限账号 DDL 异常。
- **调优建议**：生产环境务必保持 `allow-degrade-check: false`、`auto-init-undo-log: false`、`tcc.auto-init-table: false`，由 DBA 变更工单提前建好 `undo_log` 与 `tcc_fence_log` 索引。

### 9.2 动态多数据源切换顺序与 XA 强一致边界

- **避坑要点**：① 在 `@Transactional` 本地事务绑定单物理连接后内部再 `@DS` 切库会静默失效写偏主库；② Seata `DataSourceProxyXA` 初始化时会改写全局默认分支类型为 `XA`，切忌在同一应用内无规划混用未隔离的默认分支类型。
- **调优建议**：始终保持 `dynamic-datasource.guard-enabled=true`、`fail-on-false-switch=true`、`fail-on-proxy-error=true` 与 `exclude-routing-from-seata-auto-proxy=true`；跨库强一致需通过 `@GlobalTransactional` 编排或合理划分独立本地事务分支。

### 9.3 热点库存行锁竞争与声明式 `@LocalTCC` 代理注意

- **避坑要点**：① 热点商品高频读取若误用 `@GlobalTransactional` 会放大 `undo_log` 与全局锁竞争；② `@LocalTCC` 实现类叠加 `@Transactional` 时若未在实现方法参数保留 `@BusinessActionContextParameter`，CGLIB 代理可能导致 Cancel 阶段上下文参数为空。
- **调优建议**：纯防脏读校验改用 `@GlobalLock` + `SELECT ... FOR UPDATE`，写竞争走 `SeataGlobalLockTemplate#executeWithRetry`（`50ms * 30` 约 `1.5s` Fail-Fast）；声明式 `@LocalTCC` 保持 `tcc.context-json-parser-type: jackson` 与 `tcc.disable-native-clean-task: true`。

### 9.4 活跃事务内降级防卫与受管并发

- **避坑要点**：① 下游 Sentinel Fallback 吞掉异常返回假数据会诱骗 TC 提交脏事务；② 事务内使用 `new Thread()` 或裸用 `Executors` 会丢失 XID、BranchType 与 MDC `xid`。
- **调优建议**：① 降级回调统一调用 `SeataFallbackDefense.failOnActiveTransaction` 抛出 `5104`；② 异步任务统一通过 `ateng-boot-core` 的 `AsyncUtil` 或受管线程池提交，自动享受五维事务上下文快照穿透与 `finally` 清理。

---

## 10. 完整 YAML 配置属性清单与标准 DDL (全量速查附录)

### 10.1 全量生产配置模板 (`application.yml`)

```yaml
server:
  port: 8088

spring:
  application:
    name: sample-cloud-seata
  config:
    import:
      - optional:classpath:application-local.yml

management:
  endpoints:
    web:
      exposure:
        include: health,info,atengSeata
  endpoint:
    health:
      show-details: always

# ateng-cloud-seata 生产级全量配置清单
ateng:
  cloud:
    seata:
      enabled: true

      tx:
        default-timeout: 30s
        slow-threshold: 10s
        allow-degrade-check: false
        auto-init-undo-log: false
        sync-native-properties: true

      lock:
        retry-interval: 50ms
        retry-times: 30

      tcc:
        fence-enabled: true
        clean-enabled: true
        clean-period: 1d
        log-ttl: 3d
        clean-batch-size: 500
        suspended-retention-multiplier: 3
        auto-init-table: false
        table-name: tcc_fence_log
        context-json-parser-type: jackson
        disable-native-clean-task: true

      dynamic-datasource:
        enabled: true
        mode: AT
        auto-proxy: true
        guard-enabled: true
        fail-on-false-switch: true
        fail-on-proxy-error: true
        exclude-routing-from-seata-auto-proxy: true

      propagation:
        enabled: true
        propagate-branch-type: true
        max-xid-length: 128
        rest-template-enabled: true
        rest-client-enabled: true
        web-client-enabled: true

      metrics:
        enabled: true

      health:
        enabled: true
        down-on-degraded: false
        failure-warning-threshold: 1

      endpoint:
        enabled: true
        hyphenated-path: false
        recent-event-history-size: 50

# 原生 Apache Seata 2.5.0 客户端配置（未显式声明的调优项由 AtengSeataEnvironmentPostProcessor 自动低优先级桥接）
seata:
  enabled: true
  application-id: sample-cloud-seata
  tx-service-group: default_tx_group
  service:
    vgroup-mapping:
      default_tx_group: default
    grouplist:
      default: 127.0.0.1:8091
```

---

### 10.2 生产数据库初始化表结构 (DDL)

```sql
-- Seata TCC Fence 防卫日志表（拦截空回滚、业务悬挂与幂等放行）
CREATE TABLE IF NOT EXISTS `tcc_fence_log` (
    `xid` VARCHAR(128) NOT NULL COMMENT '全局事务唯一标识 XID',
    `branch_id` BIGINT NOT NULL COMMENT '分支事务唯一标识 branchId',
    `action_name` VARCHAR(64) NOT NULL COMMENT 'TCC 两阶段业务动作名称',
    `status` INT NOT NULL COMMENT '防卫状态: 1-TRIED, 2-COMMITTED, 3-ROLLBACKED, 4-SUSPENDED',
    `gmt_create` DATETIME(3) NOT NULL COMMENT '创建时间',
    `gmt_modified` DATETIME(3) NOT NULL COMMENT '最后更新时间',
    PRIMARY KEY (`xid`, `branch_id`),
    KEY `idx_tcc_fence_gmt_modified` (`gmt_modified`),
    KEY `idx_tcc_fence_status` (`status`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT='Seata TCC 防悬挂与幂等业务防卫日志表';

-- Seata AT 模式 undo_log 回滚日志表（两阶段自动反向补偿）
CREATE TABLE IF NOT EXISTS `undo_log` (
    `id` BIGINT NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    `branch_id` BIGINT NOT NULL COMMENT '分支事务 ID',
    `xid` VARCHAR(128) NOT NULL COMMENT '全局事务 XID',
    `context` VARCHAR(128) NOT NULL COMMENT '上下文信息',
    `rollback_info` LONGBLOB NOT NULL COMMENT '回滚快照信息',
    `log_status` INT NOT NULL COMMENT '回滚状态: 0-正常状态, 1-防重放状态',
    `log_created` DATETIME(6) NOT NULL COMMENT '创建时间',
    `log_modified` DATETIME(6) NOT NULL COMMENT '修改时间',
    PRIMARY KEY (`id`),
    UNIQUE KEY `ux_undo_log` (`xid`, `branch_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT='Seata AT 模式分布式事务回滚日志表';
```

---

## 11. Sample-First 全真回归验证索引

本模块所有 Java 示例代码、YAML 配置片段与数据库 DDL，**100% 逆向提取自场景样例工程 [sample-cloud-seata](../ateng-cloud-samples/sample-cloud-seata) 真实源码与实测用例**，受 `14` 大端到端集成测试套件（离线自洽 + `local` 真实 MariaDB & Apache Seata 2.5.0 TC 双模实测）守护：

### 11.1 核心集成测试套件全景矩阵

| 场景测试套件类 | 覆盖技术防线与核心强断言 |
| :--- | :--- |
| **[SampleSeataHardeningIntegrationTest](../ateng-cloud-samples/sample-cloud-seata/src/test/java/io/github/atengk/cloud/sample/seata/SampleSeataHardeningIntegrationTest.java)** | 双模端到端加固验证：`/actuator/health` 与 `/actuator/atengSeata` 脱敏输出；`local` 模式真实 Seata 2.5.0 TC 下 `@GlobalTransactional` AT 提交与 `undo_log` 补偿回滚、跨双物理库动态多数据源 AT、强一致 XA 两阶段、`SeataTransactionTemplate` + 提交/回滚钩子、声明式 `@LocalTCC(useTCCFence = true)` 闭环、跨线程 `GlobalLock` 锁冲突 `5102` |
| **[SampleSeataPurchaseOrderControllerTest](../ateng-cloud-samples/sample-cloud-seata/src/test/java/io/github/atengk/cloud/sample/seata/SampleSeataPurchaseOrderControllerTest.java)** | 采购提单 Controller 端点 MockMvc 验证；AT 正向提交、反向回滚、余额不足与 JSR-303 参数校验 Fail-Fast |
| **[SampleSeataTccFenceControllerTest](../ateng-cloud-samples/sample-cloud-seata/src/test/java/io/github/atengk/cloud/sample/seata/SampleSeataTccFenceControllerTest.java)** | TCC Controller 7 大端点 MockMvc 验证；空回滚插入 `SUSPENDED`、业务悬挂抛出 `5110`、幂等放行 `5112` 与分级清理端点闭合 |
| **[SampleSeataLockAndFallbackControllerTest](../ateng-cloud-samples/sample-cloud-seata/src/test/java/io/github/atengk/cloud/sample/seata/SampleSeataLockAndFallbackControllerTest.java)** | 声明式/编程式全局锁与降级防卫 Controller MockMvc 验证；活跃事务下 `5104` 强制阻断与无事务平滑降级 |
| **[SampleSeataGovernanceControllerTest](../ateng-cloud-samples/sample-cloud-seata/src/test/java/io/github/atengk/cloud/sample/seata/SampleSeataGovernanceControllerTest.java)** | 受管异步线程池 XID/MDC 黄金穿透、活跃全局事务 `@DS` 切源放行与单连接本地事务假切源 `5105` 拦截 |
| **[SampleSeataDistributedTransactionIntegrationTest](../ateng-cloud-samples/sample-cloud-seata/src/test/java/io/github/atengk/cloud/sample/seata/SampleSeataDistributedTransactionIntegrationTest.java)** | 订单、库存、账户三节点原子提交与业务/库存异常回滚验证 |
| **[SampleSeataGlobalLockIntegrationTest](../ateng-cloud-samples/sample-cloud-seata/src/test/java/io/github/atengk/cloud/sample/seata/SampleSeataGlobalLockIntegrationTest.java)** | `@GlobalLock` 声明式与编程式高并发防脏读与线程上下文零泄漏验证 |
| **[SampleSeataTccFenceIntegrationTest](../ateng-cloud-samples/sample-cloud-seata/src/test/java/io/github/atengk/cloud/sample/seata/SampleSeataTccFenceIntegrationTest.java)** | TCC 两阶段提交/回滚、空回滚防卫、防业务悬挂与二阶段幂等去重底座自验 |
| **[SampleSeataFeignMdcIntegrationTest](../ateng-cloud-samples/sample-cloud-seata/src/test/java/io/github/atengk/cloud/sample/seata/SampleSeataFeignMdcIntegrationTest.java)** | Feign 客户端透明注入 `TX_XID` 与 Web 入站绑定、MDC `xid` 联动及出口对称释放 |
| **[SampleSeataDubboRpcIntegrationTest](../ateng-cloud-samples/sample-cloud-seata/src/test/java/io/github/atengk/cloud/sample/seata/SampleSeataDubboRpcIntegrationTest.java)** | Dubbo 消费端注入与出口清理、服务端绑定、自适应幂等防卫与 `injvm` 短路放行 |
| **[SampleSeataTccFenceCleanIntegrationTest](../ateng-cloud-samples/sample-cloud-seata/src/test/java/io/github/atengk/cloud/sample/seata/SampleSeataTccFenceCleanIntegrationTest.java)** | 分级生命周期批量物理清理（终态按 `logTtl`、悬挂按 `3x`、`TRIED` 永不删除与单批次上限校验） |
| **[SampleSeataTenantIntegrationTest](../ateng-cloud-samples/sample-cloud-seata/src/test/java/io/github/atengk/cloud/sample/seata/SampleSeataTenantIntegrationTest.java)** | MyBatis-Plus 多租户 SPI 与装饰器放行内部表及真实 SQL 重写验证 |
| **[SampleSeataSentinelFallbackIntegrationTest](../ateng-cloud-samples/sample-cloud-seata/src/test/java/io/github/atengk/cloud/sample/seata/SampleSeataSentinelFallbackIntegrationTest.java)** | 活跃全局事务下下游降级强制抛出 `5104` 原子回滚与无事务平滑降级对比验证 |
| **[SampleSeataDualModeConfigIntegrationTest](../ateng-cloud-samples/sample-cloud-seata/src/test/java/io/github/atengk/cloud/sample/seata/SampleSeataDualModeConfigIntegrationTest.java)** | 离线桩 `@Profile("!local")` 切换、配置绑定与 `JdbcTccFenceRepository` 自动装配验证 |

---

### 11.2 离线与双模回归门禁命令

```bash
# 阶梯一（日常自验）：ateng-cloud-seata 模块单元测试 (35 个测试类，191 个单测 100% PASS)
mvn test -pl ateng-cloud-seata -am -T 1C -nsu -B

# 阶梯二（提交前准出）：核心模块、场景工程 (14 个测试类，53 个集成用例) 与全家桶冒烟测试三模块联动验证
mvn test -pl ateng-cloud-seata,ateng-cloud-samples/sample-cloud-seata,ateng-cloud-samples/sample-cloud-smoke-test -am -T 1C -nsu -B

# Local 真实集群双模验证（需配置 application-local.yml 并连接 MySQL/MariaDB 与 Seata 2.5.0 TC）
mvn test -pl ateng-cloud-seata,ateng-cloud-samples/sample-cloud-seata -am -D"spring.profiles.active=local" -nsu -B
```
