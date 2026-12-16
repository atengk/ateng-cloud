# Dubbo Context

高性能 RPC 通信与微服务治理上下文，负责微服务间 Triple / TCP 协议通信、全链路四维上下文透传、双模契约校验、防重试雪崩与过载保护治理。

## Language

**Triple Protocol**:
基于 HTTP/2 协议栈与 gRPC 规范的 Dubbo 3 现代高性能通信协议。
_Avoid_: gRPC协议, HTTP2 RPC, Dubbo3新协议

**4D Context Filter**:
在 Dubbo RPC 调用出入栈时自动完成四维上下文快照与流量染色标记（含可选 `LocaleContextHolder` / `Accept-Language` 语种上下文）双向穿透与可靠清理的 SPI 过滤器。
_Avoid_: 上下文拦截器, 隐式传参过滤器, RpcContext透传器

**Same-Token RPC Guard**:
在 Dubbo 传输边界协同 Sa-Token 校验内部受信凭证并拦截非法直连流量的零信任防线（支持 `injvm` 豁免与 `exclude-interfaces` 通配白名单）。
_Avoid_: 内网Token拦截器, RPC鉴权过滤器, Dubbo安全拦截

**Causal Exception Filter**:
阻断 Dubbo 原生对未受检异常的抹平行为，白名单透传受管业务异常并递归校验完整 `cause`/`suppressed` 异常链（默认剥离非安全包前缀的第三方 `cause` 并在消息附加 `[cause=<SimpleName>]` 防反序列化崩溃），同时将远端/MDC `traceId` 回填至异常对象并与契约断言链路对齐的守护过滤器。
_Avoid_: Dubbo异常包装器, 异常转换器, 错误捕获过滤器

**Dual-Mode RPC Contract**:
同时兼容返回原生业务 POJO 与返回显式 `Result<T>` 的双模契约机制；自动断言业务状态并在代理拆箱前防卫基本类型与空壳 `Result<T>` 返回值，彻底消除消费端裸 NPE。
_Avoid_: 强契约封装, 结果自动解包, RPC统一返回

**Retry Storm Defense**:
在微服务 RPC 基线中默认彻底关闭写操作重试（retries=0），严禁读超时引发全链路雪崩的高可用生产防护纪律。
_Avoid_: 容错重试, 失败重试机制, 弹性调用轮询

**Overload Protection**:
在 Dubbo Provider 线程池打满时，实施关键现场记录并将底层拒绝异常转译为语义化限流业务异常的防护机制。
_Avoid_: 线程池限流, 降级拦截, 拒绝策略包装

**Application-Level Discovery**:
以微服务应用名为唯一注册发现单元，彻底消除 Nacos 实例与配置推送膨胀的现代服务注册机制。
_Avoid_: 接口级注册, Dubbo2服务发现, 细粒度注册

**Tag Router Gray Fallback**:
自动将 `X-Traffic-Tag` 转化为 Dubbo 标签路由，并在灰度实例不可用时自动降级至基线实例的弹性灰度治理。
_Avoid_: 标签路由过滤器, 灰度路由拦截器, 金丝雀降级机制

**RPC Validation Guard**:
在 RPC 接口方法入参边界对单体 Bean 与集合/Map/数组容器执行递归级联 JSR-303 Fail-Fast 格式校验，并格式化容器索引/键路径后转译为框架标准受管参数异常的防卫组件。
_Avoid_: 参数校验切面, Dubbo参数拦截器, JSR校验器

**Slow Call Detection**:
基于 Dubbo Filter 在 Unary RPC 调用完成时精准计时的主动可观测性防线；自动豁免 `injvm` 本地短路调用与 `Stream Passthrough` 流式通信，耗时达到阈值时输出含全维字段的 `WARN` 日志并累加 Micrometer `dubbo.rpc.slow.calls` 指标。
_Avoid_: 慢查询拦截器, 超时日志切面, Dubbo 延迟告警器

**Stream Passthrough**:
对 Triple 原生流式调用（`StreamObserver`）执行上下文预注入且不触碰单体业务解包的流式传输机制。
_Avoid_: 流式解包, Stream拦截, 数据流转译

**Seata XID RPC Propagation**:
在 Dubbo RPC 跨进程通信中通过条件探测透明穿透并清理 Seata 全局事务 ID (TX_XID) 的防线。
_Avoid_: Dubbo事务拦截器, SeataFilter, XID透传器

**Dynamic Serialization Allowlist**:
支持通过配置属性动态声明并合并业务数据传输对象包路径的 Dubbo 3 反序列化安全检查机制。
_Avoid_: 序列化黑白名单, 自动信任包, Fastjson2类白名单

**Client Native Mock Fallback**:
在 Dubbo 消费端遵循原生同包契约，当下游服务宕机或不可达时自动触发 `*Mock` 保底实现的弹性容灾机制。
_Avoid_: 兜底拦截器, 降级切面, 客户端容错代理

**Hermetic Module Test Suite**:
在脱离物理注册中心与外部网络环境下，使用纯内存桩对 Starter 自动装配、过滤器链与异常转译进行全分支防御性验证的单测矩阵。
_Avoid_: 集成测试套件, Dubbo单测, 本地测试用例

**Trade Billing Center**:
面向分布式高并发交易场景，基于 Triple 协议提供单笔结算、双模强契约断言及 Server Stream 实时分批对账推送的核心微服务领域模型。
_Avoid_: 交易服务, 计费服务, 结算模块

**Dual-Controller Consumer Architecture**:
将微服务接入层按职责正交拆分为高频业务消费（Trade）与生产治理容灾（Governance）两大独立控制器的领域分层架构。
_Avoid_: 混合控制器, 胖控制器, 演示接口集合
