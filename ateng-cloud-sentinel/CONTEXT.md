# Sentinel Context

流量防卫、熔断降级与高可用容灾治理限界上下文，负责微服务入站 Web 流量限流、上游 WebMVC 拦截器缺陷修复、RESTful 资源归一化清洗、可信代理来源防伪造与基数防爆、Web/`@SentinelResource`/OpenFeign/编程式/HTTP 客户端全入口对称异常豁免、OpenFeign 受管降级与 Seata 活跃事务防卫、Nacos 5 大规则全家桶受管动态持久化（含本地快照与 Dashboard 双向回写），以及低基数指标、无阻塞健康探针与全景自省诊断。

## Language

**Managed Fallback Factory**:
基于 `AtengFallbackFactory<T>` 实现的受管 Feign 降级工厂。自动识别并剥壳透传 `DecodeException` 内嵌或下游直抛的受管 `BusinessException`，将客户端流控或熔断异常精准映射为对应阻断错误码并联动阻断计数器，其余底层网络异常转译为保留因果链的降级异常；同时对集合、字典与可选容器提供空安全兜底并开放柔性保底钩子。
_Avoid_: 降级实现类, Feign回调桩, 熔断兜底对象

**Exception Trace Bridge**:
在全局异常处理器消化业务未受检异常前，自动将非豁免的系统故障异常桥接注入当前 Sentinel 资源上下文的异常追踪机制，解决因全局异常切面吞噬异常导致 Web 接口异常比例与异常数熔断静默失效的机制。
_Avoid_: 异常埋点器, 手动Tracer调用, 报错拦截器

**Resource Tree Explosion Defense**:
优先在当前请求路径匹配时提取非通配的 Spring MVC 路由模板、剥离查询串/片段与矩阵参数、折叠多余斜杠并归一化尾部斜杠，再按配置白名单与内置/自定义正则收敛动态 ID（数字、UUID、Hex 哈希与业务单号），防止带可变参数的 RESTful URL 导致 Sentinel 内部资源监控树发生无界内存膨胀与 OOM 隐患。
_Avoid_: 路径格式化, URL替换, 资源过滤

**Multi-Dimensional Origin Resolution**:
按可选自定义来源请求头列表（`origin-headers`，如 `X-App-Key` 及可选前缀与清洗截断策略）、调用方服务标头、网关来源标头、可选多租户上下文及客户端真实 IP 优先级依次回溯解析请求来源的多维调用溯源机制，支撑开放应用级、服务级、网关级与租户级精细化黑白名单授权及流控。
_Avoid_: 来源提取器, Header解析器, IP获取工具

**Trusted Origin Cardinality Guard**:
基于 `CidrMatcher` 可信代理网段白名单与自右向左跳数剥离提取权威客户端 IP（封堵左侧 `X-Forwarded-For` 欺诈）、对全渠道来源执行字符清洗与最大长度截断，并通过有界来源基数上限（`max-distinct-origins`）将超限高基数来源归并至固定溢出桶（`__overflow__`），防止 Sentinel `ClusterNode.originCountMap` 无界膨胀与锁风暴的纵深溯源防线。
_Avoid_: IP限流器, 来源白名单缓存, XFF截取工具

**Symmetric Trace Exemption**:
跨 WebMVC（`SentinelExceptionTraceAdvice`）、`@SentinelResource`（`AtengSentinelResourceAspect`）、OpenFeign（`AtengSentinelFeignBuilder` / `AtengSentinelInvocationHandler`）、编程式门面（`AtengSentinelTemplate`）与出站 HTTP 客户端（`AtengSentinelHttpRequestInterceptor`）共享的统一异常追踪豁免契约（`SentinelTracePolicy`）：默认恒定豁免 `BlockException` 与 `SentinelResultCode`，豁免常规 `BusinessException`（保留包裹下游 5xx/408/429 或网络故障 `FeignException` 的异常计入熔断）、非 408/429 的客户端 4xx 错误、客户端主动断连异常（`ClientAbortException`/`Broken pipe`）及自定义豁免列表，消除多入口熔断统计口径割裂。
_Avoid_: 异常过滤列表, 报错白名单, 切面忽略配置

**Block Dual-Alignment Contract**:
当入站 Web、切面注解或出站 Feign/HTTP 客户端请求触发流量防卫阻断时，同时返回物理 HTTP 状态码（HTTP 429 Too Many Requests / HTTP 503 Service Unavailable / HTTP 403 Forbidden，含可选退避响应头）与强类型统一响应体 `Result<Void>` 的双重对齐响应契约，并支持通过 `BlockCodeMode`（`SENTINEL_CODE` 4201~4205 或 `HTTP_STATUS` 429/503/403）与网关统一响应口径。
_Avoid_: 拦截报错, 限流提示, 降级错误输出

**Aspect Escape Defense**:
通过全局异常增强切面捕获标注 `@SentinelResource` 的方法在未指定 `blockHandler` 时逃逸的 `BlockException`（含动态代理与反射包装异常）以及携带阻断错误码的受管降级异常，杜绝未捕获阻断转化为系统 500 报警的防御机制。
_Avoid_: 注解异常处理, AOP报错捕获, 切面补丁

**Transactional Fallback Guard**:
在 `AtengFallbackFactory` 柔性降级返回前执行的零硬依赖 Seata 活跃分布式事务防卫机制（`SeataTransactionGuard`）。按类名反射弱探测 Seata 1.x/2.x `RootContext.getXID()`，在存在活跃全局事务且子类试图返回柔性假数据或空容器时，优先委托 `SeataFallbackDefense` 抛出 `5104`（无 Seata 模块时退回保留因果链的 `4202`）强制驱动外层全局事务回滚，并通过 `allowSoftFallbackInGlobalTransaction()` 钩子显式放行弱依赖只读查询。
_Avoid_: 事务降级拦截, XID检查器, 降级回滚补丁

**Full-Spectrum Nacos Rule Bridge**:
通过统一命名契约 `${prefix}-{type}.json` 与四级连接参数自适应继承，按需自动注册与动态监听 Flow、Degrade、ParamFlow、System、Authority 5 种规则数据源的开箱即用持久化治理机制。
_Avoid_: 规则配置同步, Nacos规则推送, 动态规则监听

**Managed Nacos Rule Engine**:
基于 `ManagedNacosRuleDataSource`、`SentinelRuleValidator`、`SentinelLocalSnapshotStore` 与 `NacosWritableRuleDataSource` 构成的受管规则引擎：跨 5 类规则复用容器 `NacosConfigManager` 或单一共享 `ConfigService` 与受管守护执行器、零明文凭据日志、对齐 Sentinel 1.8.8 的 5 类规则全量语义校验（封堵 `SystemRule` 全量失效缺陷）、空推送防误清空守卫（`allow-empty-rules=false`）、基于 `FileUtil` 的纯 JSON 原子本地 Failover 快照冷启动回放，以及按需开启的 Sentinel Dashboard 5 规则双向回写 Nacos 与 SHA-256 防回环（Anti-Echo）。
_Avoid_: 自定义Nacos监听器, 规则本地缓存, 控制台写回工具

**Rule Fail-Safe Invariant**:
当 Nacos 推送的规则报文发生 JSON 语法错误、违反 5 类规则语义约束（如空资源名、负数阈值、`SystemRule` 越界 CPU 或全未设置）或在非空运行态推送空数组清空时，拒绝更新规则属性、记录脱敏容错拦截快照并严格保留最后已知有效规则（Last Known Good Rules），杜绝脏配置将运行中有效规则清空或覆盖引发流量击穿的容错防线。
_Avoid_: 规则清空, 空列表容错, 格式报错降级

**Sentinel Telemetry & Capacity Probe**:
由字节码物理类隔离的低基数 Micrometer 指标管理器（`SentinelMetricsManager`，`ateng.sentinel.*` 严格枚举 Tag + `LongAdder` 无锁兜底）、熔断器跃迁观察器（`SentinelCircuitBreakerObserver` + `SentinelCircuitBreakerStateChangeEvent`）、纯内存无阻塞 K8s 健康探针（`AtengSentinelHealthIndicator`，监控 `Constants.ON` 与资源/上下文/来源容量水位）及停机生命周期治理（`AtengSentinelLifecycleManager`）组成的可观测防线。
_Avoid_: 监控埋点工具, 指标收集器, 心跳探活器

**Sentinel Panorama Diagnostics**:
通过暴露受管 Actuator 监控端点 `/actuator/sentinel-panorama`（由原生 `PathMapper` 受控映射），实时输出动态 `UP`/`DEGRADED`/`DISABLED` 状态、微服务内存中 5 大规则快照、资源/上下文/来源容量水位、实时活跃熔断器列表、精确的已启用 Nacos 数据源实时订阅健康与容错拦截计数、路径清洗与溯源配置，以及 `LongAdder` 计数与有界环形阻断事件历史的运维自省可观测机制。
_Avoid_: 规则查看器, 控制台诊断, 状态打印接口
