# ateng-cloud-sentinel 微服务流量防卫与受管熔断降级底座

面向生产级微服务的高可用流量防卫、弹性熔断降级、受管规则引擎与全链路可观测底座（基于 Spring Cloud Alibaba Sentinel 2023 + Nacos）。

提供**“启动期配置 Fail-Fast 强校验 + WebMVC 上游缺陷修复与阻断双重对齐 + RESTful 路径防爆与可信来源基数守卫 + 五入口对称异常豁免 + Feign 受管降级与 Seata 活跃事务防卫 + 编程式同步/异步门面与 HTTP 客户端保护 + 共享单连接受管 Nacos 5 规则引擎（全量语义校验、防误清空、本地快照与 Dashboard 双向回写）+ 低基数 Micrometer 指标、纯内存无阻塞 K8s 健康探针与全景自省端点”**端到端生产闭环。

> [!TIP]
> **端到端交互样例与双模验证沙箱**：完整 Controller 契约、一键体验 cURL 与离线/`local` 真机联调指引见 [`sample-cloud-sentinel/README.md`](../ateng-cloud-samples/sample-cloud-sentinel/README.md)；架构演进决策见 [ADR-0007](../docs/adr/0007-sentinel-traffic-defense-and-managed-fallback-architecture.md)，领域术语词典见 [`CONTEXT.md`](./CONTEXT.md)。

---

## 0. 特性与公共 API 全景速查矩阵

> 所有公共核心类、接口、配置属性、错误码与指标均在此唯一对齐源码并全量曝光，保障零遗漏。

### 0.1 核心类与扩展点 SPI 清单

| 包路径 (`io.github.atengk.cloud.sentinel.*`) | 类 / 接口 / 注解名称 | 核心职责与拓展点定位 |
| :--- | :--- | :--- |
| `.autoconfigure` | `AtengSentinelAutoConfiguration` | 分层类隔离自动装配（Core / Servlet WebMVC / WebMVC Advices / AspectJ / OpenFeign / HTTP Client / Micrometer），兼容纯 Dubbo/MQ 非 Web 容器 |
| `.autoconfigure` | `AtengSentinelNacosRuleAutoConfiguration` | 受管 Nacos 5 大规则引擎自动装配，支持智能复用容器 `NacosConfigManager` 与指标观察联动 |
| `.autoconfigure` | `AtengSentinelActuatorAutoConfiguration` | Actuator 专属自动装配：注册 `/actuator/sentinel-panorama`、原生连字符 `PathMapper` 与纯内存无阻塞 `AtengSentinelHealthIndicator` |
| `.env` | `AtengSentinelEnvironmentPostProcessor` | 环境后置处理器：自动探测 OpenFeign 以最低优先级激活 `feign.sentinel.enabled=true`（严格尊重总开关） |
| `.properties` | `AtengSentinelProperties` | 强类型根配置属性（`ateng.cloud.sentinel.*`），含 13 组嵌套强类型配置 POJO |
| `.properties` | `AtengSentinelNacosRuleProperties` | Nacos 规则引擎强类型配置（`ateng.cloud.sentinel.nacos-rules.*`），含四级上下文继承、超时、防误清空、双向回写与 `LocalSnapshotProperties` |
| `.properties` | `AtengSentinelPropertiesValidator` | 启动期零依赖 Fail-Fast 强校验与高风险配置结构化 `WARN` 巡检器 |
| `.interceptor` | `AtengSentinelWebInterceptor` | 修复版 Spring WebMVC 拦截器：修复 Sentinel 1.8.8 `webmvc_v6x` 遗漏 `httpMethodSpecify` 与 `context-path` 击穿 `excludePatterns` 缺陷，兜底 `/**` 与上下文清理 |
| `.handler` | `AtengBlockExceptionHandler` | Spring MVC `BlockExceptionHandler` 默认实现：429/503/403 对齐、`Result<Void>`、`X-Sentinel-Block-Rule` 与 `Retry-After` 响应头输出 |
| `.cleaner` | `AtengUrlCleaner` | 宿主中立 `UrlCleaner` 实现：剥离查询串/片段/矩阵参数、折叠多余斜杠、提取 MVC 模板、支持数字/UUID/24&32 位 Hex/自定义正则与 Ant 白名单旁路 |
| `.parser` | `AtengRequestOriginParser` / `OriginCardinalityStats` | 可信代理 CIDR + 自右向左跳数防伪造 IP 提取、全渠道字符清洗截断、多维来源解析与有界来源基数防 OOM 守卫（Servlet 隔离统计接口 `OriginCardinalityStats`） |
| `.policy` | `SentinelTracePolicy` | 跨 WebMVC、`@SentinelResource`、OpenFeign、编程式门面与 HTTP 客户端五入口共享的对称异常豁免判定器 |
| `.aspect` | `AtengSentinelResourceAspect` | 增强型 `@SentinelResource` 切面：默认对称豁免普通 `BusinessException` 并同步跳过 `fallback` 原样透传，保留显式 `exceptionsToTrace` 语义 |
| `.advice` | `SentinelBlockExceptionAdvice` | `@RestControllerAdvice` + `HandlerExceptionResolver`（`HIGHEST_PRECEDENCE + 100`）：捕获逃逸 `BlockException`、反射/代理包装异常与出站受管 `BusinessException(SentinelResultCode)`（带源头防重守卫） |
| `.advice` | `SentinelExceptionTraceAdvice` | `HandlerExceptionResolver`（`HIGHEST_PRECEDENCE + 50`）：委托 `SentinelTracePolicy` 单次请求幂等桥接 `Tracer.trace(ex)`，豁免 `BlockException`、客户端 4xx、断连与普通业务异常 |
| `.feign` | `AtengSentinelFeignBuilder` / `AtengSentinelInvocationHandler` | 增强型 OpenFeign Sentinel 构建器：兼容 `AtengFeignInvocationHandlerFactory` 与 `BaseBuilder.enrich()`，接入 `SentinelTracePolicy` 且线程安全缓存元数据 |
| `.fallback` | `AtengFallbackFactory<T>` / `SeataTransactionGuard` / `SentinelBlockTracked` | 受管 Feign 降级代理基类 + 零硬依赖 Seata 1.x/2.x 活跃全局事务柔性降级防卫器 + 源头防重计数标记接口 |
| `.template` | `AtengSentinelTemplate` | 受管编程式门面：封装同步、热点参数、`EntryType`/`origin`、`CompletableFuture` `SphU.asyncEntry` 单次确定性退出与对称豁免 |
| `.context` | `SentinelAsyncContextSnapshotProvider` | `ateng-boot-core` `AsyncContextSnapshotProvider` SPI 实现：跨线程池安全重建独立 Sentinel `(contextName, origin)` 上下文并确定性还原 |
| `.http` | `AtengSentinelHttpRequestInterceptor` | Spring `RestClient`/`RestTemplate` 出站流量保护拦截器：复用 `AtengUrlCleaner`、`SentinelTracePolicy` 与受管 `BusinessException` 阻断转译 |
| `.datasource` | `SentinelNacosRuleSubscriber` / `ManagedNacosRuleDataSource` / `NacosWritableRuleDataSource` | 受管 Nacos 5 规则引擎：共享单 `ConfigService` 与守护执行器、零明文日志、SHA-256 Anti-Echo 防回环、空推送防误清空与可选 Dashboard 双向回写 |
| `.datasource` | `SentinelRuleValidator` / `SentinelLocalSnapshotStore` / `NacosDataSourceFactory` / `DefaultNacosDataSourceFactory` | 5 类规则全量语义校验器（封堵 `SystemRule` 全量瘫痪缺陷）、复用 `FileUtil` 的原子磁盘 Failover 快照存储与可扩展数据源 SPI |
| `.metrics` | `SentinelMetricsManager` / `SentinelSlotMetricsCallback` | 字节码物理类隔离低基数 Micrometer 指标管理器（`ateng.sentinel.*`）+ `LongAdder` 无锁兜底 + `StatisticSlotCallbackRegistry` 对称挂卸 |
| `.event` | `SentinelCircuitBreakerObserver` / `SentinelCircuitBreakerStateChangeEvent` / `SentinelBlockEvent` | 全局熔断器状态跃迁监听与实时活跃态追踪，发布 Spring 熔断事件与可选阻断审计事件 |
| `.health` | `AtengSentinelHealthIndicator` | 继承并接管原生阻塞探针的纯内存无阻塞 K8s 健康检查器（检查 `Constants.ON`、容量水位、Nacos 健康态与活跃熔断数） |
| `.endpoint` | `SentinelBlockCounter` / `SentinelPanoramaEndpoint` / `SentinelPanoramaReport` | `LongAdder` + 32 条环形阻断历史计数器与 `/actuator/sentinel-panorama` 五维动态状态（`UP`/`DEGRADED`/`DISABLED`）自省端点 |
| `.lifecycle` | `AtengSentinelLifecycleManager` | JVM 停机阶段幂等优雅关闭 `CommandCenter` 端口与全局执行器（零实例引用泄漏） |
| `.code` / `.util` | `SentinelResultCode` / `SentinelServletUtil` / `SentinelMaskingUtil` | `4201~4205` 强类型错误码枚举、可信代理 IP 与阻断工具类、CRLF 防注入与凭据脱敏工具类 |

### 0.2 配置属性与默认值全景字典

#### 0.2.1 核心防卫配置 (`ateng.cloud.sentinel.*`)

| 属性路径 | 类型 | 默认值 | 核心语义说明 |
| :--- | :--- | :--- | :--- |
| `ateng.cloud.sentinel.enabled` | `boolean` | `true` | 全局总开关：是否启用 Sentinel 流量防卫增强底座 |
| `ateng.cloud.sentinel.block-handler.enabled` | `boolean` | `true` | 是否启用统一 WebMVC 阻断异常处理器 `AtengBlockExceptionHandler` |
| `ateng.cloud.sentinel.block-handler.http-status-align` | `boolean` | `true` | 是否物理对齐 HTTP 状态码（429/503/403；`false` 返回 200） |
| `ateng.cloud.sentinel.block-handler.code-mode` | `BlockCodeMode` | `SENTINEL_CODE` | `Result.code` 口径：`SENTINEL_CODE`（`4201~4205`）或 `HTTP_STATUS`（`429/503/403`） |
| `ateng.cloud.sentinel.block-handler.retry-after` | `Duration` | `PT0S` (`0s`) | 限流/熔断附带的 `Retry-After` 退避时长（`HTTP_STATUS` 模式 429 未显式配置时默认 `1s`；兼容别名 `retry-after-seconds`） |
| `ateng.cloud.sentinel.web-interceptor.enabled` | `boolean` | `true` | 是否将原生 `SentinelWebInterceptor` 无感升级为修复版 `AtengSentinelWebInterceptor` |
| `ateng.cloud.sentinel.web-interceptor.fix-http-method-specify` | `boolean` | `true` | 是否修复 Sentinel 1.8.8 `webmvc_v6x` 遗漏 `httpMethodSpecify` 方法前缀缺陷 |
| `ateng.cloud.sentinel.web-interceptor.fix-context-path-exclude` | `boolean` | `true` | 是否修复配置 `context-path` 时白名单路径被拼接为伪资源击穿放行的缺陷 |
| `ateng.cloud.sentinel.url-clean.enabled` | `boolean` | `true` | 是否启用 RESTful 动态 URL 路径归一化防内存膨胀清洗器 |
| `ateng.cloud.sentinel.url-clean.number-replacement` | `String` | `"{id}"` | 纯数字路径段替换占位符 |
| `ateng.cloud.sentinel.url-clean.uuid-replacement` | `String` | `"{uuid}"` | 36 位标准带连字符 UUID 路径段替换占位符 |
| `ateng.cloud.sentinel.url-clean.hex-replacement` | `String` | `"{id}"` | 24 位或 32 位纯十六进制路径段替换占位符 |
| `ateng.cloud.sentinel.url-clean.custom-patterns` | `List<CustomPattern>` | `[]` | 自定义预编译正则清洗规则列表（每项含 `pattern` 与默认 `"{custom}"` 的 `replacement`） |
| `ateng.cloud.sentinel.url-clean.exclude-patterns` | `List<String>` | 6 项探针/文档白名单 | Ant 风格免检白名单（默认 `/actuator/**`、`/v3/api-docs/**`、`/swagger-ui/**`、`/doc.html`、`/webjars/**`、`/favicon.ico`） |
| `ateng.cloud.sentinel.origin-parser.enabled` | `boolean` | `true` | 是否启用多维可信来源解析器 `AtengRequestOriginParser` |
| `ateng.cloud.sentinel.origin-parser.origin-header` | `String` | `"X-Origin-Service"` | 第一优先级服务来源头（兼容旧键别名 `header-name`） |
| `ateng.cloud.sentinel.origin-parser.gateway-header` | `String` | `"X-Gateway-Caller"` | 第二优先级网关调用来源头 |
| `ateng.cloud.sentinel.origin-parser.default-origin` | `String` | `"default"` | 全部分支缺失时的兜底默认来源 |
| `ateng.cloud.sentinel.origin-parser.enable-client-ip-fallback` | `boolean` | `true` | 请求头缺失时是否回退提取权威客户端 IP 作为来源 |
| `ateng.cloud.sentinel.origin-parser.trusted-proxy-cidrs` | `List<String>` | `[]` | 可信反向代理网段/IP 白名单（支持 CIDR 如 `10.0.0.0/8`）；非空时仅放行白名单对端并自右向左剥离可信跳 |
| `ateng.cloud.sentinel.origin-parser.trusted-proxy-count` | `int` | `1` | 未配 CIDR 白名单时的可信代理跳数（自右向左剥离代理头；`0` 表示仅采信 `remoteAddr`） |
| `ateng.cloud.sentinel.origin-parser.enable-tenant-fallback` | `boolean` | `false` | 是否启用 `TenantContextHolder` 多租户上下文回退 |
| `ateng.cloud.sentinel.origin-parser.tenant-prefix` | `String` | `"tenant:"` | 多租户回退拼接前缀 |
| `ateng.cloud.sentinel.origin-parser.origin-headers` | `List<String>` | `[]` | 自定义外部来源请求头有序列表（如 `["X-App-Key"]`） |
| `ateng.cloud.sentinel.origin-parser.origin-headers-order` | `OriginHeadersOrder` | `BEFORE_INTERNAL` | 自定义头顺位：`BEFORE_INTERNAL` 或 `AFTER_INTERNAL` |
| `ateng.cloud.sentinel.origin-parser.origin-header-prefix` | `String` | `""` | 自定义头提取值统一前缀 |
| `ateng.cloud.sentinel.origin-parser.origin-header-prefixes` | `Map<String, String>` | `{}` | 按请求头名称（不区分大小写）定制前缀映射，优先于统一前缀 |
| `ateng.cloud.sentinel.origin-parser.origin-max-length` | `int` | `128` | 全渠道来源清洗截断最大长度上限（正整数） |
| `ateng.cloud.sentinel.origin-parser.max-distinct-origins` | `int` | `256` | 来源基数上限防 OOM 守卫（`0` 表示不限制） |
| `ateng.cloud.sentinel.origin-parser.overflow-origin` | `String` | `"__overflow__"` | 超过 `max-distinct-origins` 上限后归并使用的固定溢出桶标识 |
| `ateng.cloud.sentinel.block-advice.enabled` | `boolean` | `true` | 是否启用 `@SentinelResource` 切面逃逸与受管降级异常全局兜底 |
| `ateng.cloud.sentinel.block-advice.http-status-align` | `boolean` | `true` | 切面兜底是否对齐 HTTP 429/503/403 状态码 |
| `ateng.cloud.sentinel.block-advice.code-mode` | `BlockCodeMode` | `SENTINEL_CODE` | 切面兜底响应体 `Result.code` 口径模式 |
| `ateng.cloud.sentinel.block-advice.retry-after` | `Duration` | `PT0S` (`0s`) | 切面兜底响应附带的 `Retry-After` 退避时长 |
| `ateng.cloud.sentinel.trace.enabled` | `boolean` | `true` | 是否启用 WebMVC 异常熔断自动追踪桥接 `SentinelExceptionTraceAdvice` |
| `ateng.cloud.sentinel.trace.trace-business-exception` | `boolean` | `false` | 是否将常规 `BusinessException` 计入异常熔断统计（下游 5xx/408/429 包装异常始终计入、`SentinelResultCode` 始终豁免） |
| `ateng.cloud.sentinel.trace.trace-client-error` | `boolean` | `false` | 是否将客户端 4xx 异常（不含 408/429）计入异常熔断统计 |
| `ateng.cloud.sentinel.trace.trace-client-abort` | `boolean` | `false` | 是否将客户端主动断连（`ClientAbortException`/`Broken pipe`）计入异常熔断统计 |
| `ateng.cloud.sentinel.trace.aspect-enabled` | `boolean` | `true` | 是否启用增强型 `@SentinelResource` 切面 `AtengSentinelResourceAspect` |
| `ateng.cloud.sentinel.trace.feign-enabled` | `boolean` | `true` | 是否启用增强型 OpenFeign 构建器 `AtengSentinelFeignBuilder` |
| `ateng.cloud.sentinel.trace.ignore-exceptions` | `List<Class<? extends Throwable>>` | `[]` | 自定义豁免不计入熔断统计的异常类（含子类）列表 |
| `ateng.cloud.sentinel.fallback.seata-defense-enabled` | `boolean` | `true` | 是否在 `AtengFallbackFactory` 柔性降级返回前默认开启零依赖 Seata 活跃事务防卫 |
| `ateng.cloud.sentinel.http-client.enabled` | `boolean` | `true` | 是否注册受管 `AtengSentinelHttpRequestInterceptor` Bean |
| `ateng.cloud.sentinel.http-client.auto-register` | `boolean` | `false` | 是否自动注册 `RestClientCustomizer` / `RestTemplateCustomizer` 挂载至全局客户端构建器（按需 Opt-in） |
| `ateng.cloud.sentinel.http-client.http-method-specify` | `boolean` | `true` | 出站 HTTP 资源名是否包含 HTTP 方法前缀（如 `GET:http://host/orders/{id}`） |
| `ateng.cloud.sentinel.http-client.include-query-string` | `boolean` | `false` | 出站 HTTP 资源名是否保留查询参数（默认关闭防高基数） |
| `ateng.cloud.sentinel.metrics.enabled` | `boolean` | `true` | 是否启用字节码类隔离低基数指标管理器 `SentinelMetricsManager` |
| `ateng.cloud.sentinel.metrics.slot-callback-enabled` | `boolean` | `true` | 是否向 `StatisticSlotCallbackRegistry` 注册低基数全局通过/阻断/异常统计回调 |
| `ateng.cloud.sentinel.health.enabled` | `boolean` | `true` | 是否启用纯内存无阻塞 `AtengSentinelHealthIndicator` 接管原生阻塞探针 |
| `ateng.cloud.sentinel.health.down-on-degraded` | `boolean` | `false` | 出现降级告警时是否将健康状态标为 `DOWN`（默认 `false` 保活 `UP + degraded=true` 防 K8s 探针雪崩） |
| `ateng.cloud.sentinel.health.resource-capacity-warning-ratio` | `double` | `0.80` | 资源槽链容量预警比例（相对 `Constants.MAX_SLOT_CHAIN_SIZE=6000`，范围 `(0, 1]`） |
| `ateng.cloud.sentinel.health.context-capacity-warning-ratio` | `double` | `0.80` | 调用上下文容量预警比例（相对 `Constants.MAX_CONTEXT_NAME_SIZE=2000`，范围 `(0, 1]`） |
| `ateng.cloud.sentinel.health.origin-capacity-warning-ratio` | `double` | `0.80` | 已追踪来源容量预警比例（相对 `max-distinct-origins`，范围 `(0, 1]`） |
| `ateng.cloud.sentinel.events.circuit-breaker-enabled` | `boolean` | `true` | 是否监听熔断器状态跃迁并发布 Spring `SentinelCircuitBreakerStateChangeEvent` |
| `ateng.cloud.sentinel.events.block-event-enabled` | `boolean` | `false` | 是否在每次阻断时发布 Spring `SentinelBlockEvent`（高 QPS 限流洪峰下按需开启） |
| `ateng.cloud.sentinel.endpoint.enabled` | `boolean` | `true` | 是否暴露 `/actuator/sentinel-panorama` 五维全景自省端点 |
| `ateng.cloud.sentinel.endpoint.hyphenated-path` | `boolean` | `true` | 是否通过原生 Actuator `PathMapper` 将 `sentinelPanorama` 映射为 `sentinel-panorama`（尊重用户显式 `path-mapping`） |
| `ateng.cloud.sentinel.endpoint.block-history-size` | `int` | `32` | 近期阻断事件有界环形历史队列容量（`0` 表示仅保留 `lastBlockEvent`） |
| `ateng.cloud.sentinel.lifecycle.graceful-command-center-shutdown` | `boolean` | `true` | 是否在 JVM 停机阶段幂等优雅关闭 `CommandCenter` 端口与工作线程池 |
| `ateng.cloud.sentinel.lifecycle.cleanup-static-callbacks-on-close` | `boolean` | `true` | 是否在 Spring 容器销毁时对称注销本上下文注册的全局静态回调 |

#### 0.2.2 受管 Nacos 动态规则引擎配置 (`ateng.cloud.sentinel.nacos-rules.*`)

| 属性路径 | 类型 | 默认值 | 核心语义说明 |
| :--- | :--- | :--- | :--- |
| `ateng.cloud.sentinel.nacos-rules.enabled` | `boolean` | `false` | 是否开启受管 Nacos 5 大规则引擎（默认关闭保障离线单测自洽） |
| `ateng.cloud.sentinel.nacos-rules.server-addr` | `String` | `null` | Nacos 地址；留空按 `config` $\rightarrow$ `discovery` $\rightarrow$ `spring.cloud.nacos` $\rightarrow$ `127.0.0.1:8848` 四级继承 |
| `ateng.cloud.sentinel.nacos-rules.namespace` | `String` | `null` | Nacos 命名空间 ID；留空按四级环境上下文自动继承 |
| `ateng.cloud.sentinel.nacos-rules.group-id` | `String` | `"SENTINEL_GROUP"` | Sentinel 规则所属 Nacos 分组 ID（不能为空白） |
| `ateng.cloud.sentinel.nacos-rules.data-id-prefix` | `String` | `${spring.application.name}` | 规则配置 DataId 前缀（均为空时最终兜底为 `"sentinel"`） |
| `ateng.cloud.sentinel.nacos-rules.username` / `password` | `String` | `null` | Nacos 鉴权账号密码；留空自动继承，日志与诊断端点恒定脱敏 |
| `ateng.cloud.sentinel.nacos-rules.context-path` | `String` | `null` | Nacos 服务端上下文路径；留空自动继承 |
| `ateng.cloud.sentinel.nacos-rules.access-key` / `secret-key` | `String` | `null` | 云上 MSE/ACM 凭据；留空自动继承，日志与诊断端点恒定脱敏 |
| `ateng.cloud.sentinel.nacos-rules.read-timeout` | `Duration` | `3s` | Nacos 初始拉取读超时（必须为正数且不超过 `Integer.MAX_VALUE` ms） |
| `ateng.cloud.sentinel.nacos-rules.reuse-spring-nacos-config-service` | `boolean` | `true` | 连接参数与容器既有 `NacosConfigManager` 一致时是否直接复用其 `ConfigService` |
| `ateng.cloud.sentinel.nacos-rules.allow-empty-rules` | `boolean` | `false` | 已加载非空运行规则时是否允许推送空白/`[]` 清空全部规则（默认 `false` 防误清空击穿） |
| `ateng.cloud.sentinel.nacos-rules.writable-enabled` | `boolean` | `false` | 是否开启 Sentinel Dashboard 5 大规则修改自动持久化回写 Nacos（Opt-in） |
| `ateng.cloud.sentinel.nacos-rules.writable-allow-empty-rules` | `Boolean` | `null`（继承 `allow-empty-rules`） | Dashboard 回写 Nacos 时是否允许写入空列表 |
| `ateng.cloud.sentinel.nacos-rules.local-snapshot.enabled` | `boolean` | `true` | 是否开启本地磁盘 Failover 纯 JSON 原子快照与冷启动回放 |
| `ateng.cloud.sentinel.nacos-rules.local-snapshot.directory` | `String` | `""` | 本地快照目录（留空默认宿主应用临时目录 `ateng-sentinel-snapshots/<app>`） |
| `ateng.cloud.sentinel.nacos-rules.flow.enabled` / `data-id-suffix` | `boolean` / `String` | `true` / `"-flow.json"` | 流控规则开关与 DataId 后缀 |
| `ateng.cloud.sentinel.nacos-rules.degrade.enabled` / `data-id-suffix` | `boolean` / `String` | `true` / `"-degrade.json"` | 熔断降级规则开关与 DataId 后缀 |
| `ateng.cloud.sentinel.nacos-rules.param-flow.enabled` / `data-id-suffix` | `boolean` / `String` | `true` / `"-param-flow.json"` | 热点参数规则开关与 DataId 后缀 |
| `ateng.cloud.sentinel.nacos-rules.system.enabled` / `data-id-suffix` | `boolean` / `String` | `true` / `"-system.json"` | 系统自适应保护规则开关与 DataId 后缀 |
| `ateng.cloud.sentinel.nacos-rules.authority.enabled` / `data-id-suffix` | `boolean` / `String` | `true` / `"-authority.json"` | 来源授权（黑白名单）规则开关与 DataId 后缀 |

#### 0.2.3 Sentinel 强类型业务错误码 (`SentinelResultCode`) 与低基数指标 (`ateng.sentinel.*`)

| 枚举名 | 业务码 (`SENTINEL_CODE`) | 对齐 HTTP 状态码 | `X-Sentinel-Block-Rule` 头 | 默认提示信息 |
| :--- | :--- | :--- | :--- | :--- |
| `FLOW_LIMIT` | `4201` | `429 Too Many Requests` | `FLOW` | `"服务流量过载，触发限流保护"` |
| `DEGRADE` | `4202` | `503 Service Unavailable` | `DEGRADE` | `"服务暂时不可用，触发降级熔断"` |
| `PARAM_FLOW_LIMIT` | `4203` | `429 Too Many Requests` | `PARAM_FLOW` | `"热点参数访问频繁，触发限流保护"` |
| `SYSTEM_BLOCK` | `4204` | `429 Too Many Requests` | `SYSTEM` | `"系统负载过高，触发保护机制"` |
| `AUTHORITY_BLOCK` | `4205` | `429`（`HTTP_STATUS` 模式下 `403`） | `AUTHORITY` | `"访问源未授权，已被规则拦截"` |

低基数 Micrometer 指标清单（零 `resource` / `origin` 动态标签，彻底防范 Prometheus TSDB 基数爆炸）：

| 指标名称 | 类型 | 严格枚举 Tags | 核心监控含义 |
| :--- | :--- | :--- | :--- |
| `ateng.sentinel.requests.total` | `Counter` | `outcome` (`pass`/`blocked`/`exception`), `entry_type` (`in`/`out`) | 全量受保护资源通过、阻断与非阻断异常计数 |
| `ateng.sentinel.blocks.total` | `Counter` | `block_type` (`flow`/`degrade`/`param_flow`/`system`/`authority`/`other`) | 按规则类型拆分的阻断计数 |
| `ateng.sentinel.circuit_breaker.transitions.total` | `Counter` | `from`, `to` (`closed`/`open`/`half_open`) | 熔断器状态跃迁累计次数 |
| `ateng.sentinel.nacos.failsafe.total` | `Counter` | `rule_type` (`flow`/`degrade`/`param_flow`/`system`/`authority`/`other`) | Nacos 规则 Fail-Safe 与防误清空拦截次数 |
| `ateng.sentinel.capacity.resources` / `.ratio` | `Gauge` | 无 | 当前资源槽链数量（上限 `6000`）与占用率 |
| `ateng.sentinel.capacity.contexts` / `.ratio` | `Gauge` | 无 | 当前调用上下文数量（上限 `2000`）与占用率 |
| `ateng.sentinel.capacity.origins` / `ateng.sentinel.origin.overflow.total` | `Gauge` | 无 | 已追踪来源基数与溢出桶归并总次数 |
| `ateng.sentinel.circuit_breaker.open.count` / `.half_open.count` | `Gauge` | 无 | 实时处于 `OPEN` 与 `HALF_OPEN` 的熔断器数量 |
| `ateng.sentinel.nacos.subscriptions.healthy` | `Gauge` | 无 | 当前健康的受管 Nacos 规则订阅数 |
| `ateng.sentinel.rules.active` | `Gauge` | `rule_type` (`flow`/`degrade`/`param_flow`/`system`/`authority`) | 当前内存各类型生效规则条数 |

---

## 1. 模块定位与 Maven 坐标

`ateng-cloud-sentinel` 是 `ateng-cloud` 微服务治理套件的流量防卫与熔断降级底座，依托 `ateng-boot-bom` 原语（`Result<T>`、`BusinessException`、`CidrMatcher`、`FileUtil`、`TenantContextHolder`、`AsyncContextSnapshotProvider`），严格与 WebFlux 网关（`ateng-cloud-gateway`）物理隔离，同时通过严格分层类隔离无缝适配标准 Servlet 微服务与纯 Dubbo/MQ 非 Web 容器。

在目标微服务模块的 `pom.xml` 中直接引入坐标（版本由父 POM / `ateng-cloud-bom` 统一纳管）：

```xml
<dependency>
    <groupId>io.github.atengk</groupId>
    <artifactId>ateng-cloud-sentinel</artifactId>
</dependency>
```

> [!NOTE]
> **可选生态依赖与类隔离说明**：`spring-webmvc`、`spring-cloud-starter-openfeign`、`spring-boot-starter-actuator`、`micrometer-core` 与 `nacos-client` 在本模块中均严格条件装配。在纯 Dubbo/MQ 无 `jakarta.servlet-api` 宿主中，核心层（`AtengSentinelTemplate`、`SentinelTracePolicy`、`AtengUrlCleaner`、`SentinelMetricsManager`、`ManagedNacosRuleDataSource`）依然 100% 稳定运行，零 `NoClassDefFoundError`。

---

## 2. 核心架构与微服务防御不变量

```mermaid
flowchart TD
    Req["HTTP 入站 / @SentinelResource / OpenFeign / Template / RestClient"] --> WebFix["AtengSentinelWebInterceptor (修复 httpMethodSpecify 与 context-path 白名单)"]
    WebFix --> Origin["AtengRequestOriginParser (CidrMatcher 防伪造 + 256 基数溢出桶)"]
    WebFix --> UrlClean["AtengUrlCleaner (矩阵/查询剥离 -> Exclude -> MVC模板 -> Regex/UUID/Hex/Num)"]
    UrlClean -->|"命中白名单"| PassClean["返回空串直接旁路监控树"]
    UrlClean -->|"归一化资源名"| SlotChain["Sentinel SlotChain & StatisticSlotCallback"]

    SlotChain -->|"触发阻断"| BlockEntry["AtengBlockExceptionHandler / SentinelBlockExceptionAdvice"]
    SlotChain -->|"非阻断异常"| TracePolicy["SentinelTracePolicy 五入口对称豁免 (豁免 4xx/断连/普通 Biz)"]
    TracePolicy -->|"系统故障或下游 5xx/408/429"| Tracer["Tracer.trace 触发熔断器跃迁"]
    TracePolicy -->|"普通 BusinessException"| BizPass["原样透传不污染熔断器"]

    FeignCall["OpenFeign (AtengSentinelFeignBuilder)"] -->|"阻断 / 超时 / 5xx"| Fallback["AtengFallbackFactory 动态代理"]
    Fallback -->|"柔性返回前"| SeataGuard["SeataTransactionGuard (活跃 XID 强制阻断回滚)"]
    Fallback -->|"受管异常 + SentinelBlockTracked"| BlockEntry

    Nacos["Nacos 5 类规则中心"] -->|"共享单 ConfigService"| Engine["ManagedNacosRuleDataSource (5 规则全量校验 + 防误清空 + Anti-Echo)"]
    Engine -->|"校验通过"| RuleMem["刷新 RuleManager + 原子落盘本地 Failover 快照"]
    Engine -->|"校验失败或空数组误推"| LastGood["保留 Last-Known-Good + failSafeCount++"]
    Dash["Sentinel Dashboard"] -->|"Opt-in WritableDataSource"| Engine

    SlotChain -.-> Metrics["SentinelMetricsManager (字节码类隔离 ateng.sentinel.*)"]
    Tracer -.-> CbObs["SentinelCircuitBreakerObserver (OPEN/HALF_OPEN 事件)"]
    Metrics --> Probe["AtengSentinelHealthIndicator (纯内存零阻塞) & /actuator/sentinel-panorama"]
    CbObs --> Probe
    RuleMem --> Probe
```

六大核心微服务防御不变量：

1. **HTTP + Result 双重对齐与退避头契约**：阻断响应统一输出 `Result.fail(4201~4205, msg)`（或 `HTTP_STATUS` 模式下 `429/503/403`）、物理状态码、`X-Sentinel-Block-Rule` 与 `Retry-After` 头，并在响应已提交（`response.isCommitted()`）时安全跳过防次生异常。
2. **五入口对称异常豁免不变量**：WebMVC、`@SentinelResource`、OpenFeign、`AtengSentinelTemplate` 与 `AtengSentinelHttpRequestInterceptor` 共同复用 `SentinelTracePolicy`——恒定豁免 `BlockException`/`SentinelResultCode`、常规 `BusinessException`（但精准识别并保留 `AtengFeignErrorDecoder` 包装的下游 `5xx`/`408`/`429`/网络 `FeignException` 计入熔断）、非 408/429 的 4xx 与客户端断连异常，杜绝“业务校验失败引发全链路误熔断”。
3. **可信代理防伪造与来源基数封顶不变量**：依托 `CidrMatcher` + 自右向左跳数剥离提取权威客户端 IP 封堵左侧 XFF 欺诈，对全渠道来源清洗截断并设立 `max-distinct-origins=256` 溢出桶，根治 Sentinel `originCountMap` OOM 与锁风暴。
4. **活跃分布式事务防假提交不变量**：`AtengFallbackFactory` 在柔性降级返回假数据或空容器前自动经 `SeataTransactionGuard` 检测活跃 Seata `XID`，强制阻断回滚并开放 `allowSoftFallbackInGlobalTransaction()` 显式放行弱依赖只读查询。
5. **受管 Nacos 规则引擎防暴毙与容灾不变量**：单共享 `ConfigService` + 零明文凭据日志 + 5 规则全量语义校验（封堵 `SystemRule` 上游瘫痪缺陷）+ 空推送防误清空 + `FileUtil` 原子本地快照冷启回放 + 可选 Dashboard 双向回写与 SHA-256 Anti-Echo 防回环。
6. **纯内存无阻塞可观测与低基数不变量**：`AtengSentinelHealthIndicator` 与 `/actuator/sentinel-panorama` 100% 零网络 I/O 毫秒响应；Micrometer 指标通过内部类字节码隔离且严禁动态 `resource`/`origin` 标签；JVM 停机优雅释放 `CommandCenter` 与全局静态回调。

---

## 3. 入站流量防卫、WebMVC 上游修复、路径防爆与可信溯源

### 3.1 WebMVC 入站流控与 HTTP/JSON 双重对齐

#### 1) 场景配置 (`application.yml`)

```yaml
ateng:
  cloud:
    sentinel:
      enabled: true
      block-handler:
        enabled: true
        http-status-align: true
        code-mode: SENTINEL_CODE # 默认 4201~4205；设为 HTTP_STATUS 对齐网关输出 429/503/403
        retry-after: 5s
```

#### 2) 业务代码（逆向提取自 `sample-cloud-sentinel`）

```java
@RestController
@RequestMapping("/sample/cloud/sentinel/seckill")
public class SentinelSecKillFlowController {

    @PostMapping("/order")
    public Result<SecKillResultVO> createOrder(@Valid @RequestBody SecKillOrderDTO orderDTO) {
        SecKillResultVO result = new SecKillResultVO(
                "SK-" + System.currentTimeMillis() + "-" + orderDTO.getProductId(),
                orderDTO.getUserId(),
                orderDTO.getProductId(),
                orderDTO.getCount(),
                "SUCCESS",
                LocalDateTime.now()
        );
        return Result.success(result);
    }
}
```

#### 3) 核心机制与防线解析

触发入站流控时，`AtengBlockExceptionHandler` 同步递增 `LongAdder` 无锁阻断计数并写入 32 条环形阻断历史（含脱敏消息、`traceId`、`origin` 与可信客户端 IP），返回 HTTP `429 Too Many Requests`、`X-Sentinel-Block-Rule: FLOW`、`Retry-After: 5` 与标准 `Result<Void>` JSON。`code-mode: HTTP_STATUS` 模式下与网关 `GatewayGlobalExceptionHandler` 完全统一口径，且 429 场景未显式配置 `retry-after` 时默认输出 `Retry-After: 1`。

---

### 3.2 WebMVC 拦截器上游缺陷修复 (`httpMethodSpecify` 与 `context-path` 白名单)

#### 1) 场景配置 (`application.yml`)

```yaml
server:
  servlet:
    context-path: /shop

spring:
  cloud:
    sentinel:
      http-method-specify: true
      web-context-unify: false

ateng:
  cloud:
    sentinel:
      web-interceptor:
        enabled: true
        fix-http-method-specify: true
        fix-context-path-exclude: true
```

#### 2) 业务代码（零代码侵入，原生 `SentinelWebInterceptor` 自动无感升级）

```java
// 同路径不同 HTTP 动词在开启 spring.cloud.sentinel.http-method-specify=true 后
// 自动生成独立资源 "GET:/shop/orders/{id}" 与 "POST:/shop/orders/{id}"，支持按读写分离独立限流
@GetMapping("/orders/{id}")
public Result<SecurityOrderVO> getOrder(@PathVariable("id") Long id) { ... }

@PostMapping("/orders/{id}")
public Result<SecurityOrderVO> updateOrder(@PathVariable("id") Long id) { ... }
```

#### 3) 核心机制与防线解析

Sentinel 1.8.8 `webmvc_v6x` 原生 `SentinelWebInterceptor` 存在两处严重线上缺陷：① 遗漏拼接 `httpMethodSpecify` 导致 `GET` 与 `POST` 同路径混用同一规则；② 配置 `context-path` 时，即使 `UrlCleaner` 返回 `""` 放行白名单路径，原生代码仍会拼接 `contextPath` 生成伪资源 `/shop` 击穿白名单。底座通过 `BeanPostProcessor` 自动将原生 `SentinelWebInterceptor` 升级为 `AtengSentinelWebInterceptor`（用户自定义子类自动让位），一并按路径段边界判重避免 `/api` 误判 `/api-v2/orders`，兜底 `/**` 通配路由，并在 `preHandle` 异常路径确保 `ContextUtil.exit()` 零泄漏。

---

### 3.3 RESTful 动态路径防爆与 Ant 白名单免检旁路

#### 1) 场景配置 (`application.yml`)

```yaml
ateng:
  cloud:
    sentinel:
      url-clean:
        enabled: true
        number-replacement: "{id}"
        uuid-replacement: "{uuid}"
        hex-replacement: "{id}"
        custom-patterns:
          - pattern: "/ORD-[A-Z0-9-]+(?=/|$)"
            replacement: "/{orderNo}"
        exclude-patterns:
          - "/actuator/**"
          - "/v3/api-docs/**"
          - "/sample/cloud/sentinel/security/public/**"
```

#### 2) 业务代码（逆向提取自 `sample-cloud-sentinel`）

```java
@RestController
@RequestMapping("/sample/cloud/sentinel/security")
public class SentinelSecurityAuthorityController {

    @GetMapping("/orders/{id}")
    public Result<SecurityOrderVO> getOrderById(@PathVariable("id") Long id) {
        return Result.success(new SecurityOrderVO(
                id, "ORD-SEC-" + id, new BigDecimal("299.00"),
                "/sample/cloud/sentinel/security/orders/{id}"));
    }

    @GetMapping("/public/ping")
    public Result<String> publicPing() {
        return Result.success("public-pong");
    }
}
```

#### 3) 核心机制与防线解析

`AtengUrlCleaner` 依次执行**“查询串/片段剥离 $\rightarrow$ 矩阵参数（`;jsessionid=`）剔除 $\rightarrow$ 多余斜杠折叠与尾部斜杠归一化 $\rightarrow$ Ant 白名单旁路（返回 `""`）$\rightarrow$ 类隔离 Spring MVC 路由模板提取（过滤 `/*` 与 `/**` 并二次校验白名单）$\rightarrow$ 预编译 `custom-patterns` $\rightarrow$ UUID $\rightarrow$ 24/32 位 Hex $\rightarrow$ 纯数字段收敛”**，彻底消除 RESTful 动态参数导致的 Sentinel 6000 资源槽链溢出与 JVM OOM；启动期由 `AtengSentinelPropertiesValidator` 预编译校验全部 `custom-patterns` 并拦截非法正则或越界捕获组引用。

---

### 3.4 可信代理防伪造与来源基数 OOM 守卫 (`Trusted Origin Cardinality Guard`)

#### 1) 场景配置 (`application.yml`)

```yaml
ateng:
  cloud:
    sentinel:
      origin-parser:
        enabled: true
        origin-headers:
          - "X-App-Key"
        origin-headers-order: BEFORE_INTERNAL
        origin-header-prefix: "app:"
        origin-header-prefixes: {}
        origin-max-length: 128
        origin-header: "X-Origin-Service"
        gateway-header: "X-Gateway-Caller"
        default-origin: "gateway"
        enable-client-ip-fallback: true
        trusted-proxy-cidrs:
          - "10.0.0.0/8"
          - "127.0.0.1"
        trusted-proxy-count: 1
        max-distinct-origins: 256
        overflow-origin: "__overflow__"
        enable-tenant-fallback: false
        tenant-prefix: "tenant:"
```

#### 2) 业务代码（逆向提取自 `sample-cloud-sentinel`）

```java
@GetMapping("/admin/dashboard")
public Result<String> adminDashboard() {
    return Result.success("admin-dashboard-access-granted");
}
```

#### 3) 核心机制与防线解析

- **防左侧 XFF 欺诈**：当配置 `trusted-proxy-cidrs` 时，依托 `ateng-boot-core` `CidrMatcher` 校验物理对端 `remoteAddr`，未命中可信代理白名单则直接忽略 `X-Forwarded-For`/`X-Real-IP` 返回 `remoteAddr`；命中后自右向左剥离所有可信代理跳；未配 CIDR 时按 `trusted-proxy-count`（默认 `1`）自右向左提取真实客户端 IP，并执行严格 IPv4/IPv6 字面量合法性校验。
- **全渠道清洗与基数封顶防 OOM**：所有来源渠道统一剔除非白名单字符并按 `origin-max-length` 截断；当已追踪来源集合达到 `max-distinct-origins`（默认 `256`）上限时，后续高基数新来源统一归并至固定溢出桶 `__overflow__`，杜绝恶意客户端伪造随机标头撑爆 Sentinel `ClusterNode.originCountMap`。

---

## 4. 五入口对称异常豁免、OpenFeign 弹性熔断与 Seata 事务防卫

### 4.1 统一 `SentinelTracePolicy` 五入口对称异常豁免

#### 1) 场景配置 (`application.yml`)

```yaml
ateng:
  cloud:
    sentinel:
      trace:
        enabled: true
        trace-business-exception: false
        trace-client-error: false
        trace-client-abort: false
        aspect-enabled: true
        feign-enabled: true
        ignore-exceptions:
          - java.lang.IllegalArgumentException
```

#### 2) 业务代码（逆向提取自 `sample-cloud-sentinel`）

```java
// 1. WebMVC 入口：抛出普通 BusinessException 自动豁免不触发熔断；抛出系统故障异常自动桥接 Tracer.trace
@GetMapping("/circuit-breaker")
public Result<String> circuitBreaker(
        @RequestParam(name = "fail", defaultValue = "false") boolean fail,
        @RequestParam(name = "businessFail", defaultValue = "false") boolean businessFail) {
    if (businessFail) {
        throw new BusinessException(10001, "Simulated ordinary business exception");
    }
    if (fail) {
        throw new IllegalStateException("Simulated system exception for degrade circuit breaker");
    }
    return Result.success("circuit-breaker-pass");
}

// 2. @SentinelResource 切面入口：普通 BusinessException 对称豁免，既不计入熔断也跳过 fallback 原样透传
@GetMapping("/aspect/business-error")
@SentinelResource(value = "sample-aspect-biz-exempt", fallback = "aspectFallback")
public Result<String> aspectBusinessError(
        @RequestParam(defaultValue = "false") boolean bizError,
        @RequestParam(defaultValue = "false") boolean sysError) {
    if (bizError) {
        throw new BusinessException(10002, "优惠券已过期");
    }
    if (sysError) {
        throw new IllegalStateException("核心服务内部异常");
    }
    return Result.success("aspect-ok");
}
```

#### 3) 核心机制与防线解析

`SentinelTracePolicy` 为 WebMVC、`@SentinelResource`、OpenFeign、`AtengSentinelTemplate` 与 `AtengSentinelHttpRequestInterceptor` 提供统一异常判定口径：
- 恒定豁免 Sentinel `BlockException` 与携带 `SentinelResultCode` 的阻断异常；
- 默认豁免普通 `BusinessException`（含反射/代理/`DecodeException`/`CompletionException` 包装），同时精准识别 `AtengFeignErrorDecoder` 将下游 HTTP `5xx`/`408`/`429` 或网络层 `FeignException` 包装在 `BusinessException` 内的场景并**照常计入熔断统计**；
- 默认豁免非 `408`/`429` 的客户端 4xx 校验/协议错误及客户端主动断连（`ClientAbortException`/`AsyncRequestNotUsableException`/`EOFException`/`Broken pipe`）；
- `AtengSentinelResourceAspect` 在 `exceptionsToTrace` 保持默认 `{Throwable.class}` 时自动豁免普通业务异常且跳过 `fallback`，同时完整尊重开发者显式收窄 `exceptionsToTrace` 或 `exceptionsToIgnore` 的定制声明。

---

### 4.2 OpenFeign 零侵入熔断激活与 `AtengSentinelFeignBuilder` 组合兼容

#### 1) 场景配置 (`application.yml`)

```yaml
# 存在 OpenFeign 且 ateng.cloud.sentinel.enabled=true 时由 EnvironmentPostProcessor 自动激活
feign:
  sentinel:
    enabled: true
  client:
    config:
      default:
        connectTimeout: 2000
        readTimeout: 1000
```

#### 2) 业务代码（逆向提取自 `sample-cloud-sentinel`）

```java
@FeignClient(
        name = "remote-payment-client",
        url = "${sentinel.payment.url:http://localhost:8080}",
        fallbackFactory = PaymentFallbackFactory.class
)
public interface RemotePaymentClient {

    @PostMapping("/sample/cloud/sentinel/provider/payment/pay")
    Result<PaymentResultVO> payOrder(
            @RequestBody PaymentPayDTO payDTO,
            @RequestParam(name = "simulateTimeout", defaultValue = "false") boolean simulateTimeout,
            @RequestParam(name = "simulateError", defaultValue = "false") boolean simulateError);

    @GetMapping("/sample/cloud/sentinel/provider/payment/status/{payNo}")
    Result<PaymentResultVO> queryPaymentStatus(
            @PathVariable("payNo") String payNo,
            @RequestParam(name = "simulateFail", defaultValue = "false") boolean simulateFail);
}
```

#### 3) 核心机制与防线解析

`AtengSentinelFeignBuilder` 在 `SentinelFeignAutoConfiguration` 之前通过 `@ConditionalOnMissingBean` 接管原型 `Feign.Builder`：
- 彻底根治原生 `SentinelFeign.Builder#invocationHandlerFactory` 抛 `UnsupportedOperationException` 的痛点，与 `ateng-cloud-feign` 的 `AtengFeignInvocationHandlerFactory` 及各类 `Capability`（Micrometer/Metrics）零冲突组合；
- 将 `SentinelContractHolder.METADATA_MAP` 升级为并发安全 `ConcurrentHashMap` 镜像缓存；
- 在 `AtengSentinelInvocationHandler` 中先于网络异常转译执行 `SentinelTracePolicy` 判定，确保下游 200 业务码与 400/404 不误触发 Feign 熔断，而 `408`/`429`/`5xx`/网络超时精准触发熔断。

---

### 4.3 `AtengFallbackFactory` 受管降级与 Seata 活跃分布式事务防卫

#### 1) 场景配置 (`application.yml`)

```yaml
ateng:
  cloud:
    sentinel:
      fallback:
        seata-defense-enabled: true
      block-advice:
        enabled: true
        http-status-align: true
```

#### 2) 业务代码（逆向提取自 `sample-cloud-sentinel`）

```java
@Component
public class PaymentFallbackFactory extends AtengFallbackFactory<RemotePaymentClient> {

    @Override
    protected Object handleFallback(Method method, Object[] args, Throwable cause) throws Throwable {
        // 读接口返回柔性保底数据（若外层存在活跃 Seata 全局事务 XID，SeataTransactionGuard 自动拦截并强制回滚）
        if ("queryPaymentStatus".equals(method.getName())) {
            String payNo = (args != null && args.length > 0 && args[0] != null) ? args[0].toString() : "UNKNOWN";
            return Result.success(PaymentResultVO.fallback(payNo, "第三方支付查询熔断降级，返回柔性保底数据"));
        }
        // 写接口委托父类默认严格降级：普通 BusinessException 原样透传，BlockException 映射 4201~4205，其余转 4202 DEGRADE
        return super.handleFallback(method, args, cause);
    }
}
```

若某只读弱依赖（如商品推荐）确认可在全局事务内返回柔性降级值，可在子类覆写 `allowSoftFallbackInGlobalTransaction()`（或带 `Method` 重载）返回 `true` 显式放行。

#### 3) 核心机制与防线解析

`AtengFallbackFactory<T>` 具备六重受管分派防线：① 放行 `Object` 基类与接口 `default` 方法；② 剥壳原样透传下游普通 `BusinessException`；③ 精准映射 `BlockException` 为 `4201~4205` 并通过 `SentinelBlockTracked` 与切面防重计数；④ 网络超时转译为保留因果链的 `4202 DEGRADE`；⑤ **活跃 Seata 事务防卫**：子类试图返回柔性假数据或 `null` 时，通过零硬依赖反射探测 Seata 1.x/2.x `RootContext.getXID()`，存在活跃 `XID` 则优先委托 `SeataFallbackDefense` 输出 `5104`（无 Seata 模块时退回保留因果链的 `4202`）强制回滚，杜绝全局事务假提交；⑥ 非事务场景对 `List`/`Set`/`Map`/`Optional`/基本类型空返回执行空安全兜底。

---

### 4.4 `@SentinelResource` 切面逃逸兜底与热点参数流控

#### 1) 场景配置 (`application.yml`)

```yaml
ateng:
  cloud:
    sentinel:
      block-advice:
        enabled: true
        http-status-align: true
        code-mode: SENTINEL_CODE
        retry-after: 3s
```

#### 2) 业务代码（逆向提取自 `sample-cloud-sentinel`）

```java
@GetMapping("/product/{productId}")
@SentinelResource(value = "seckill-product-hotspot")
public Result<SecKillProductVO> getProductDetail(@PathVariable("productId") Long productId) {
    return Result.success(new SecKillProductVO(
            productId, "秒杀专享热销商品-" + productId, new BigDecimal("99.00"), 500, "AVAILABLE"));
}

@GetMapping("/vip-channel")
@SentinelResource(value = "seckill-vip-channel")
public Result<String> vipChannel() {
    return Result.success("vip-pass");
}
```

#### 3) 核心机制与防线解析

推荐在常规接口上**省略 `blockHandler`**，当 `@SentinelResource` 或热点参数规则触发 `ParamFlowException`/`FlowException` 逃逸（含动态代理 `UndeclaredThrowableException` 与反射 `InvocationTargetException` 包装）时，由高优先级 `SentinelBlockExceptionAdvice`（`HIGHEST_PRECEDENCE + 100`）统一解包、跳过普通业务异常、基于 `SentinelBlockTracked` 防重计数并对齐返回 HTTP `429`/`503` 与 `Result<Void>`。

---

## 5. 编程式门面、异步上下文透传与 HTTP 客户端保护

### 5.1 `AtengSentinelTemplate` 编程式同步/热点/`CompletableFuture` 异步保护

#### 1) 场景配置 (`application.yml`)

无需额外配置（核心层自动注册 `AtengSentinelTemplate`，在非 Servlet 容器同样可用）。

#### 2) 业务代码（逆向提取自 `sample-cloud-sentinel`）

```java
@RestController
@RequestMapping("/sample/cloud/sentinel/governance")
public class SentinelGovernanceController {

    private final AtengSentinelTemplate sentinelTemplate;

    @GetMapping("/programmatic/sync")
    public Result<String> programmaticSync(
            @RequestParam(defaultValue = "false") boolean bizError,
            @RequestParam(defaultValue = "false") boolean sysError) {
        String data = sentinelTemplate.execute("sample-programmatic-sync", () -> {
            if (bizError) {
                throw new BusinessException(10001, "库存不足，业务校验失败");
            }
            if (sysError) {
                throw new IllegalStateException("模拟下游基础设施故障");
            }
            return "programmatic-sync-ok";
        });
        return Result.success(data);
    }

    @GetMapping("/programmatic/async")
    public Result<String> programmaticAsync(@RequestParam(defaultValue = "false") boolean failAsync) {
        CompletableFuture<String> future = sentinelTemplate.executeAsync("sample-programmatic-async", () -> {
            if (failAsync) {
                return CompletableFuture.failedFuture(new IllegalStateException("模拟异步任务执行异常"));
            }
            return CompletableFuture.completedFuture("programmatic-async-ok");
        });
        return Result.success(future.join());
    }
}
```

#### 3) 核心机制与防线解析

`AtengSentinelTemplate` 面向消息消费、定时任务与复杂异步编排场景提供零样板入口：`execute`/`executeVoid`/`executeWithParams` 严格保证 `finally` 退出 `Entry` 与临时 `Context`；`executeAsync` 依托原生 `SphU.asyncEntry` 并在 `whenComplete` 及同步抛错路径经 `AtomicBoolean` 严格单次退出，彻底杜绝异步并发线程计数泄漏；触发阻断时自动记账并抛出带 `SentinelBlockTracked` 的受管 `BusinessException`，同时接入 `SentinelTracePolicy` 豁免普通业务异常。

---

### 5.2 `SentinelAsyncContextSnapshotProvider` 跨线程上下文安全重建

#### 1) 场景配置 (`application.yml`)

通过 `META-INF/services/io.github.atengk.boot.core.context.AsyncContextSnapshotProvider` 自动接入 `ateng-boot-core` 受管线程池与 `ContextCopyingTaskDecorator`，零额外配置开箱生效。

#### 2) 业务代码（自动随 `ateng-boot-core` 异步线程池透传）

```java
// 在 Web 请求线程内已由 AtengRequestOriginParser 解析出 origin（如 "app:partner-01"）后，
// 提交至 ateng-boot-core 受管线程池（或 AsyncContext.wrap）的异步任务会自动重建带相同 (contextName, origin) 的独立 Sentinel Context，
// 使子线程内的授权规则（AuthorityRule）与来源限流规则 100% 生效并在任务结束后确定性清理。
```

#### 3) 核心机制与防线解析

Sentinel 原生 `Context` 包含非线程安全的可变 `curEntry` 链，严禁跨线程直接引用父线程 `Context` 对象。`SentinelAsyncContextSnapshotProvider` 仅在父线程捕获不可变快照 `(contextName, origin)`，在子线程调用 `ContextUtil.enter(contextName, origin)` 构造独立上下文并在出口 `restore` 阶段精确恢复或执行 `ContextUtil.exit()`（CallerRuns 同步退化场景完整保护调用线程原有上下文不串扰）。

---

### 5.3 `AtengSentinelHttpRequestInterceptor` 保护 Spring `RestClient` / `RestTemplate`

#### 1) 场景配置 (`application.yml`)

```yaml
ateng:
  cloud:
    sentinel:
      http-client:
        enabled: true
        auto-register: false      # 默认按需手动挂载；设为 true 自动通过 Customizer 注入全局 RestClient/RestTemplate
        http-method-specify: true # 资源名格式：GET:http://order-service/api/orders/{id}
        include-query-string: false
```

#### 2) 业务代码（逆向提取自 `sample-cloud-sentinel`）

```java
@GetMapping("/http-client/call/{id}")
public Result<String> callOrderViaRestClient(@PathVariable String id) {
    AtengSentinelHttpRequestInterceptor interceptor = httpInterceptorProvider.getIfAvailable();
    RestClient.Builder builder = RestClient.builder();
    if (interceptor != null) {
        builder.requestInterceptor(interceptor);
    }
    String body = builder.build()
            .get()
            .uri("http://order-service/api/orders/{id}?token=secret", id)
            .retrieve()
            .body(String.class);
    return Result.success(body);
}
```

#### 3) 核心机制与防线解析

拦截器构造出站资源名时强制剔除 URL `userInfo`（防止 `user:pass@host` 凭据泄露进 Sentinel 资源树与日志）与查询参数，复用 `AtengUrlCleaner` 将 `/api/orders/7788` 收敛为 `/api/orders/{id}`（命中 `exclude-patterns` 直接旁路放行）；对非抛异常返回的 `408`/`429`/`5xx` 响应同样主动计入 `Tracer.traceEntry`，被阻断时抛出携带 `SentinelBlockTracked` 的受管 `BusinessException`，由 Web 切面直接对齐 429/503 响应。

---

## 6. 受管 Nacos 5 规则引擎、本地快照与 Dashboard 双向回写

### 6.1 四级配置继承、共享单连接与约定订阅拓扑

#### 1) 场景配置 (`application.yml`)

```yaml
ateng:
  cloud:
    sentinel:
      nacos-rules:
        enabled: true
        group-id: SENTINEL_GROUP
        data-id-prefix: sample-cloud-sentinel
        read-timeout: 3s
        reuse-spring-nacos-config-service: true
        # server-addr / namespace / username / password / context-path / access-key / secret-key
        # 留空时按 config -> discovery -> spring.cloud.nacos -> 默认值 127.0.0.1:8848 四级自动继承
```

#### 2) 业务代码（零业务侵入，自动按 5 类后缀订阅并共享单连接）

启用后按 `${prefix}-{type}.json` 订阅全部 5 大规则（可按子项开关单独启停或自定义后缀）：
- `${prefix}-flow.json`（`FlowRule`）
- `${prefix}-degrade.json`（`DegradeRule`）
- `${prefix}-param-flow.json`（`ParamFlowRule`）
- `${prefix}-system.json`（`SystemRule`）
- `${prefix}-authority.json`（`AuthorityRule`）

#### 3) 核心机制与防线解析

`DefaultNacosDataSourceFactory` 彻底替代会为 5 规则创建 5 套 gRPC 连接与 5 个线程池且打印明文密码的上游 `NacosDataSource`：当解析后的连接参数与 Spring 容器内既有 `NacosConfigManager` 完全一致时直接复用其 `ConfigService`，否则创建由工厂统一托管释放的单一共享 `ConfigService` 与单一 `CustomizableThreadFactory` 有界守护执行器，所有日志与错误摘要均经 `SentinelMaskingUtil` 彻底脱敏。

---

### 6.2 5 大规则全量语义校验与空推送防误清空守卫

#### 1) 场景配置 (`application.yml` 与 5 类规则 JSON)

```yaml
ateng:
  cloud:
    sentinel:
      nacos-rules:
        enabled: true
        allow-empty-rules: false # 生产强烈保持 false：已加载非空规则时拒绝空白或 [] 误清空
```

标准规则 JSON 结构示例：

```json
[
  {
    "resource": "/sample/cloud/sentinel/seckill/order",
    "limitApp": "default",
    "grade": 1,
    "count": 20,
    "strategy": 0,
    "controlBehavior": 0
  }
]
```

#### 2) 业务代码（底座 `SentinelRuleValidator` 与 `RuleListConverter` 自动拦截）

任意规则推送到达 `ManagedNacosRuleDataSource` 回调线程时，均在受保护 `try/catch` 内依次经过 JSON 语法解析、空规则防误清空守卫与 5 类规则全量语义校验；任意单条规则非法即整批拒绝，保留内存中全部 Last-Known-Good 有效规则并递增 `failSafeCount` 与 Micrometer `ateng.sentinel.nacos.failsafe.total` 指标，绝不杀死回调工作线程。

#### 3) 核心机制与防线解析

`SentinelRuleValidator` 严格对齐 Sentinel 1.8.8 底层边界，逐条拦截：
- **`SystemRule`（封堵上游全量瘫痪缺陷）**：Sentinel 1.8.8 `SystemRuleManager` 遍历遇单条 `highestCpuUsage > 1.0` 或全字段为 `-1` 时会置 `checkSystemStatus=false` 导致全量系统保护静默失效；校验器前置强制要求至少配置一项有效阈值且 `highestCpuUsage ∈ [0.0, 1.0]`、各阈值非负有限；
- **`FlowRule`**：检查 `resource` 非空、`count >= 0`、`RELATE`/`CHAIN` 必须配置 `refResource`、`WARM_UP` 要求 `warmUpPeriodSec > 0`、`RATE_LIMITER` 要求 `maxQueueingTimeMs > 0`；
- **`DegradeRule`**：检查 `timeWindow > 0`、`minRequestAmount > 0`、`statIntervalMs > 0`、异常比例与慢调用比例严格落于 `[0.0, 1.0]`；
- **`ParamFlowRule`**：检查 `paramIdx >= 0`、`durationInSec > 0` 及每个 `paramFlowItemList` 项非空且阈值合法；
- **`AuthorityRule`**：检查 `resource` 与 `limitApp` 均非空白且 `strategy ∈ {0, 1}`。

---

### 6.3 本地 Failover 磁盘快照冷启动回放与可选 Dashboard 双向回写

#### 1) 场景配置 (`application.yml`)

```yaml
ateng:
  cloud:
    sentinel:
      nacos-rules:
        enabled: true
        writable-enabled: false # 按需设为 true 注册 5 类 Dashboard WritableDataSource 双向回写 Nacos
        writable-allow-empty-rules: false
        local-snapshot:
          enabled: true
          directory: "" # 留空默认落盘至宿主应用临时目录 ateng-sentinel-snapshots/<app>
```

#### 2) 业务代码（自定义 SPI 扩展示例）

若需接入企业 KMS 凭据解密或私有配置中心，可直接注册自定义 `NacosDataSourceFactory` Bean 覆盖默认工厂：

```java
@Configuration
public class CustomSentinelDataSourceConfiguration {

    @Bean
    public NacosDataSourceFactory customNacosDataSourceFactory() {
        return (properties, groupId, dataId, converter) -> {
            // 接入 KMS 解密或灰度后缀路由后构造自定义数据源
            return new DefaultNacosDataSourceFactory().createDataSource(properties, groupId, dataId, converter);
        };
    }
}
```

#### 3) 核心机制与防线解析

- **原子本地快照容灾**：`SentinelLocalSnapshotStore` 复用 `ateng-boot-core` `FileUtil`（`cleanPath`/`cleanFilename`/`resolveSafePath`/`writeStringAtomically`）将校验通过的非空纯规则 JSON 原子落盘（零凭据）；当节点冷启动遭遇 Nacos 不可达或超时时自动回放本地 Last-Known-Good 快照并标记 `usingLocalSnapshot=true`。
- **Dashboard 双向回写与 Anti-Echo**：开启 `writable-enabled=true` 后自动向 `WritableDataSourceRegistry` 与 `ModifyParamFlowRulesCommandHandler` 注册 5 类 `NacosWritableRuleDataSource`（`ReentrantLock` 串行校验 + 格式化 JSON 发布），回写成功后同步更新关联 `ManagedNacosRuleDataSource` 的 SHA-256 哈希、本地快照与非空标记，彻底消除 Nacos 回推震荡与首次回写后的空推送绕过边界；容器销毁时对称注销全部已注册回写器与监听器。

---

## 7. 低基数指标、无阻塞 K8s 探针、全景自省与停机治理

### 7.1 低基数 Micrometer 指标与熔断跃迁/阻断审计事件

#### 1) 场景配置 (`application.yml`)

```yaml
ateng:
  cloud:
    sentinel:
      metrics:
        enabled: true
        slot-callback-enabled: true
      events:
        circuit-breaker-enabled: true # 熔断状态 CLOSED/OPEN/HALF_OPEN 跃迁发布 Spring 事件
        block-event-enabled: false    # 限流阻断审计事件默认关闭，按需开启
```

#### 2) 业务代码（监听熔断状态跃迁与读取遥测摘要，逆向提取自 `sample-cloud-sentinel`）

```java
@Component
public class SentinelAlertListener {

    @EventListener
    public void onCircuitBreakerChange(SentinelCircuitBreakerStateChangeEvent event) {
        // 接入钉钉/飞书告警：event.getResource(), event.getPrevState() -> event.getNewState()
    }
}
```

```java
// Controller 暴露内存遥测、活跃熔断器与来源基数水位摘要
@GetMapping("/telemetry")
public Result<GovernanceSummaryVO> telemetrySummary() {
    OriginCardinalityStats originStats = originStatsProvider.getIfAvailable();
    SentinelCircuitBreakerObserver cb = circuitBreakerObserverProvider.getIfAvailable();
    SentinelMetricsManager metrics = metricsManagerProvider.getIfAvailable();
    return Result.success(new GovernanceSummaryVO(
            originStats != null ? originStats.getTrackedOriginCount() : 0,
            originStats != null ? originStats.getOverflowCount() : 0L,
            cb != null ? cb.getOpenCount() : 0,
            cb != null ? cb.getHalfOpenCount() : 0,
            metrics != null && metrics.isMicrometerBound(),
            metrics != null ? metrics.snapshotCounters() : Collections.emptyMap()
    ));
}
```

#### 3) 核心机制与防线解析

`SentinelMetricsManager` 采用静态内部类 `MicrometerBridge` 实现字节码级物理类隔离，缺失 `micrometer-core` 时零 `NoClassDefFoundError` 自动降级为 `LongAdder` 无锁内存快照；所有写入包裹异常旁路隔离，严禁反向击穿业务请求。`SentinelCircuitBreakerObserver` 通过带实例唯一 Key 的 `EventObserverRegistry` 注册监听器，精准维护实时 `OPEN`/`HALF_OPEN` 集合，并在容器销毁时对称移除。

---

### 7.2 纯内存无阻塞 K8s 健康探针 (`AtengSentinelHealthIndicator`)

#### 1) 场景配置 (`application.yml`)

```yaml
management:
  endpoint:
    health:
      show-details: always

ateng:
  cloud:
    sentinel:
      health:
        enabled: true
        down-on-degraded: false # 默认保活 UP + degraded=true + warnings，防止 Dashboard/Nacos 瞬断触发 K8s 误摘流雪崩
        resource-capacity-warning-ratio: 0.80
        context-capacity-warning-ratio: 0.80
        origin-capacity-warning-ratio: 0.80
```

#### 2) 业务代码（零侵入接管 `/actuator/health` 中 `components.sentinel`）

访问 `GET /actuator/health` 即可获得毫秒级非阻塞体检详情：

```json
{
  "status": "UP",
  "components": {
    "sentinel": {
      "status": "UP",
      "details": {
        "sentinelSwitchOn": true,
        "degraded": false,
        "nonBlocking": true,
        "capacity": {
          "resources": 8,
          "maxResources": 6000,
          "resourceRatio": 0.0013,
          "contexts": 1,
          "maxContexts": 2000,
          "contextRatio": 0.0005,
          "trackedOrigins": 2,
          "maxDistinctOrigins": 256,
          "originOverflows": 0
        },
        "rules": { "flow": 0, "degrade": 0, "paramFlow": 0, "system": 0, "authority": 0 },
        "circuitBreakers": { "openCount": 0, "halfOpenCount": 0 },
        "nacosRules": { "enabled": false }
      }
    }
  }
}
```

#### 3) 核心机制与防线解析

Spring Cloud Alibaba 原生 `SentinelHealthIndicator` 在每次 `/actuator/health` 探测时同步触发 Dashboard 网络心跳与远端 Nacos `loadConfig()` RPC，一旦控制台抖动极易引发 K8s Readiness/Liveness 探针大面积摘除健康 Pod。`AtengSentinelHealthIndicator` 继承并以 `@ConditionalOnMissingBean(SentinelHealthIndicator.class)` 自动接管原生探针，100% 纯内存零网络 I/O 检查五大维度，并在 `degraded=true` 时默认保持 `UP`（输出 `warnings` 列表），兼顾可观测预警与集群高可用。

---

### 7.3 `/actuator/sentinel-panorama` 五维全景自省与停机治理

#### 1) 场景配置 (`application.yml`)

```yaml
management:
  endpoints:
    web:
      exposure:
        include: "health,sentinelPanorama"

ateng:
  cloud:
    sentinel:
      endpoint:
        enabled: true
        hyphenated-path: true  # 原生 PathMapper 映射 sentinel-panorama，且严格尊重用户显式 path-mapping
        block-history-size: 32
      lifecycle:
        graceful-command-center-shutdown: true
        cleanup-static-callbacks-on-close: true
```

#### 2) 业务代码与响应契约（`GET /actuator/sentinel-panorama`）

```json
{
  "status": "UP",
  "appName": "sample-cloud-sentinel",
  "sentinelVersion": "1.8.8",
  "timestamp": 1763000000000,
  "sentinelSwitchOn": true,
  "capacity": {
    "resourceCount": 8,
    "maxResourceCount": 6000,
    "resourceUsageRatio": 0.0013,
    "contextCount": 1,
    "maxContextCount": 2000,
    "contextUsageRatio": 0.0005,
    "trackedOriginCount": 2,
    "maxDistinctOrigins": 256,
    "originOverflowCount": 0
  },
  "circuitBreakers": {
    "openCount": 0,
    "halfOpenCount": 0,
    "activeBreakers": []
  },
  "traceConfig": {
    "enabled": true,
    "traceBusinessException": false,
    "traceClientError": false,
    "traceClientAbort": false,
    "aspectEnabled": true,
    "feignEnabled": true,
    "ignoreExceptionCount": 0
  },
  "telemetryCounters": {
    "passTotal": 12,
    "blockedTotal": 1,
    "exceptionTotal": 0,
    "circuitBreakerTransitionTotal": 0,
    "nacosFailSafeTotal": 0,
    "originOverflowTotal": 0
  },
  "warnings": [],
  "nacosRules": {
    "enabled": false,
    "subscribed": false,
    "allSubscriptionsHealthy": true,
    "usingLocalSnapshot": false,
    "writableEnabled": false,
    "allowEmptyRules": false,
    "failSafeCount": 0
  },
  "blockMetrics": {
    "blockedTotal": 1,
    "totalBlocked": 1,
    "flowCount": 1,
    "recentBlockEvents": []
  }
}
```

#### 3) 核心机制与防线解析

- **动态健康态计算**：端点根据 `Constants.ON`、容量预警阈值、Nacos 订阅健康与 Fail-Safe 计数动态计算 `UP` / `DEGRADED` / `DISABLED` 并汇总 `warnings`；全部 Nacos 凭据恒定脱敏为 `"******"`。
- **启动期 Fail-Fast 与优雅停机**：`AtengSentinelPropertiesValidator` 在容器初始化期直接拦截非法 `retry-after`/CIDR/正则/`read-timeout`/预警比例配置；`AtengSentinelLifecycleManager` 在 JVM 停机阶段幂等优雅关闭 `CommandCenter` 监听端口（如 `8719`），并由各回调 Bean 在 `destroy()` 对称注销 `StatisticSlotCallbackRegistry`、`EventObserverRegistry` 与 `WritableDataSource`。

---

## 8. 生产环境避坑与高可用调优指南

1. **生产务必配置 `trusted-proxy-cidrs`**：在反向代理（Nginx/SLB/Ingress/Gateway）后部署微服务时，显式将内网网段或网关出口 CIDR 填入 `origin-parser.trusted-proxy-cidrs`（如 `10.0.0.0/8`），彻底封堵公网伪造 `X-Forwarded-For` 绕过来源黑名单的风险。
2. **慎改 `nacos-rules.allow-empty-rules` 与 `writable-enabled`**：生产环境强烈建议维持 `allow-empty-rules: false`，防止运维误删 Nacos 配置或发布空数组 `[]` 瞬间击穿线上全部限流/熔断防线；如需清零某规则，建议显式提高阈值或仅在变更窗口受控放开。
3. **全局事务内弱依赖显式放行**：当 `@GlobalTransactional` 链路中调用非关键只读接口（如商品标签推荐）并希望熔断后返回空列表而非回滚主事务时，请在对应的 `AtengFallbackFactory` 子类中精准覆写 `allowSoftFallbackInGlobalTransaction(Method)` 放行指定方法，切勿全局关闭 `fallback.seata-defense-enabled`。
4. **避免在 `@SentinelResource` 上堆砌样板 `blockHandler`**：常规只需标准 `429`/`503` + `Result<Void>` 响应的方法直接省略 `blockHandler`，交由 `SentinelBlockExceptionAdvice` 全局统一对齐响应并自动防重计数；普通 `BusinessException` 默认已对称豁免，无需重复声明 `exceptionsToIgnore`。
5. **谨慎覆写 `url-clean.exclude-patterns` 与编写 `custom-patterns`**：YAML 覆盖列表会替换默认值，请保留 `"/actuator/**"` 等健康探针路径；自定义正则严禁使用存在回溯爆炸（ReDoS）风险的嵌套量词。
6. **高并发限流洪峰保持 `events.block-event-enabled: false`**：开启同步阻断事件会在万级 QPS 限流洪峰下放大 Spring 事件派发开销；日常监控优先消费低基数 Prometheus 指标 `ateng.sentinel.blocks.total` 与 `/actuator/sentinel-panorama` 的 32 条环形历史。

---

## 9. 完整 YAML 配置属性清单 (全量速查附录)

```yaml
management:
  endpoints:
    web:
      exposure:
        include: "health,sentinelPanorama"
  endpoint:
    health:
      show-details: always

spring:
  cloud:
    sentinel:
      eager: true
      http-method-specify: false
      web-context-unify: true
      transport:
        port: 8719
        dashboard: YOUR_SENTINEL_DASHBOARD:8080

ateng:
  cloud:
    sentinel:
      enabled: true
      block-handler:
        enabled: true
        http-status-align: true
        code-mode: SENTINEL_CODE
        retry-after: 0s
      web-interceptor:
        enabled: true
        fix-http-method-specify: true
        fix-context-path-exclude: true
      url-clean:
        enabled: true
        number-replacement: "{id}"
        uuid-replacement: "{uuid}"
        hex-replacement: "{id}"
        custom-patterns: []
        exclude-patterns:
          - "/actuator/**"
          - "/v3/api-docs/**"
          - "/swagger-ui/**"
          - "/doc.html"
          - "/webjars/**"
          - "/favicon.ico"
      origin-parser:
        enabled: true
        origin-headers: []
        origin-headers-order: BEFORE_INTERNAL
        origin-header-prefix: ""
        origin-header-prefixes: {}
        origin-max-length: 128
        origin-header: "X-Origin-Service"
        gateway-header: "X-Gateway-Caller"
        default-origin: "default"
        enable-client-ip-fallback: true
        trusted-proxy-cidrs: []
        trusted-proxy-count: 1
        max-distinct-origins: 256
        overflow-origin: "__overflow__"
        enable-tenant-fallback: false
        tenant-prefix: "tenant:"
      block-advice:
        enabled: true
        http-status-align: true
        code-mode: SENTINEL_CODE
        retry-after: 0s
      trace:
        enabled: true
        trace-business-exception: false
        trace-client-error: false
        trace-client-abort: false
        aspect-enabled: true
        feign-enabled: true
        ignore-exceptions: []
      fallback:
        seata-defense-enabled: true
      http-client:
        enabled: true
        auto-register: false
        http-method-specify: true
        include-query-string: false
      metrics:
        enabled: true
        slot-callback-enabled: true
      health:
        enabled: true
        down-on-degraded: false
        resource-capacity-warning-ratio: 0.80
        context-capacity-warning-ratio: 0.80
        origin-capacity-warning-ratio: 0.80
      events:
        circuit-breaker-enabled: true
        block-event-enabled: false
      endpoint:
        enabled: true
        hyphenated-path: true
        block-history-size: 32
      lifecycle:
        graceful-command-center-shutdown: true
        cleanup-static-callbacks-on-close: true
      nacos-rules:
        enabled: false
        server-addr: ${NACOS_SERVER_ADDR:127.0.0.1:8848}
        namespace: ${NACOS_NAMESPACE:}
        group-id: SENTINEL_GROUP
        data-id-prefix: ${spring.application.name}
        username: ${NACOS_USERNAME:}
        password: ${NACOS_PASSWORD:}
        context-path: ${NACOS_CONTEXT_PATH:}
        access-key: ${NACOS_ACCESS_KEY:}
        secret-key: ${NACOS_SECRET_KEY:}
        read-timeout: 3s
        reuse-spring-nacos-config-service: true
        allow-empty-rules: false
        writable-enabled: false
        writable-allow-empty-rules: false
        local-snapshot:
          enabled: true
          directory: ""
        flow:
          enabled: true
          data-id-suffix: "-flow.json"
        degrade:
          enabled: true
          data-id-suffix: "-degrade.json"
        param-flow:
          enabled: true
          data-id-suffix: "-param-flow.json"
        system:
          enabled: true
          data-id-suffix: "-system.json"
        authority:
          enabled: true
          data-id-suffix: "-authority.json"
```

---

## 10. 双模实测验证索引

本模块严格遵守“离线 100% Mock/内存桩自洽 + 可选本地 `local` 真实环境双模联调”验证标准：

- **Starter 核心单元测试矩阵 (`ateng-cloud-sentinel/src/test/java`)**：涵盖分层类隔离自动装配（含无 `HttpServletRequest`/无 `HttpStatus`/无 `MeterRegistry` `FilteredClassLoader` 验证与 `PathMapper` 开关）、启动期配置强校验（`AtengSentinelPropertiesValidatorTest`）、凭据脱敏与防日志注入（`SentinelMaskingUtilTest`）、五入口对称异常豁免（`SentinelTracePolicyTest`）、WebMVC 拦截器修复与真实 `MockMvc` 切片验证（`AtengSentinelWebInterceptorTest`）、`@SentinelResource` 切面（`AtengSentinelResourceAspectTest`）、OpenFeign 构建器与 Seata 事务防卫（`AtengSentinelFeignAndSeataTest`）、编程式同步/异步门面与异步上下文透传（`AtengSentinelTemplateAndAsyncContextTest`）、`RestClient`/`RestTemplate` 出站保护（`AtengSentinelHttpRequestInterceptorTest`）、受管 Nacos 5 规则引擎（`ManagedNacosRuleEngineTest`）、低基数指标/无阻塞探针/熔断事件/停机治理（`SentinelObservabilityAndHealthTest`）及全部原有核心套件。
- **1:1 端到端沙箱与 `local` 真机联调 (`ateng-cloud-samples/sample-cloud-sentinel/src/test/java`)**：覆盖秒杀/热点/切面兜底、OpenFeign 混合降级、路径清洗与防伪造溯源、Nacos 规则动态热刷新、`SentinelHardeningEndToEndTest`（编程式/切面豁免/真实 `RestClient`/Seata 防卫/Micrometer/无阻塞探针/全景端点）及 `SampleSentinelLocalMiddlewareDualModeIntegrationTest`（`local` 真机 Nacos 5 规则热推、Fail-Safe、防误清空、本地快照冷启回放与 Sentinel Dashboard 双向回写）。详见 [`sample-cloud-sentinel/README.md`](../ateng-cloud-samples/sample-cloud-sentinel/README.md)。
- **本地阶梯二准出回归命令**：

```bash
mvn test -pl ateng-cloud-sentinel,ateng-cloud-samples/sample-cloud-sentinel,ateng-cloud-samples/sample-cloud-smoke-test -am -T 1C -nsu -B
```
