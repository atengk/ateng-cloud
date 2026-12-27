# 流量染色、泳道隔离与金丝雀灰度路由架构设计

## Context

在现代分布式微服务集群中，高可用发布（金丝雀发布、灰度测试、多特性分支并行演进）是保障生产业务平稳迭代的核心底座。然而，微服务全链路灰度治理在实际工程落地中普遍面临以下深层次痛点：

1. **南北向与东西向灰度断层与泳道泄漏 (Lane Leakage)**：
   网关通常能够基于 HTTP Header 将请求调度至微服务 A 的灰度节点；但微服务 A 随后通过 Feign 或 Spring Cloud LoadBalancer 调用微服务 B 时，底层选择器未感知流量标签，导致请求在第一跳即跌落至基线稳定实例，全链路灰度验证彻底断裂失效；
2. **规则模型缺失与 SpEL 远程执行隐患 (Rule Safety & Zero-RCE)**：
   缺少全域统一、纳秒级判定的轻量谓词规则引擎。若盲目引入 SpEL 或 Groovy 动态脚本引擎，极易在高并发网关及 RPC 核心链路上引发严重的 CPU 飙升与远程代码执行（RCE）安全漏洞；
3. **百分比切流横跳与状态震荡 (Session Oscillation)**：
   传统百分比抽样常采用纯随机数算法，导致同一终端用户在刷新页面或多步业务流程中，请求在灰度与基线实例之间反复横跳，引发数据版本冲突与体验劣化；
4. **跨跳泳道穿透缺失 (Lane Discontinuity)**：
   在长调用链路（$A \to B \to C \to D$）中，若中间服务 B 未发版（仅有基线实例），传统方案一旦发生降级就会永久抹除灰度标，导致下游已发布灰度版本的服务 C 无法接收灰度流量；
5. **容灾降级与金融级强隔离难以兼顾 (Resilience vs Strict Isolation)**：
   互联网场景要求灰度节点全部下线或故障时平滑降级回退基线以保障“零 503”，而金融交易场景则要求严禁跨泳道数据脏写、未命中灰度直接阻断（Fail-Fast）。

## Decision

确立 `ateng-cloud-traffic` 作为微服务全域流量治理、泳道隔离与灰度调度的核心底座：

1. **全域独立 Starter 定位、启动期防呆与统一实例身份 (Universal Starter & Fail-Fast Boot)**：
   - 独立孵化 `ateng-cloud-traffic`，统管微服务全链路流量染色模型、泳道状态与灰度调度策略；核心规则模型与上下文仅依赖 `ateng-boot-core`，天然兼容 WebFlux 响应式网关与 Servlet 阻塞式业务微服务；
   - 提供 `ateng.cloud.traffic.tag` 统一实例身份配置与零依赖 `AtengTrafficPropertiesValidator` 启动期强校验器：对非法配置（非法 `header-name` / `param-name`、`cache-ttl <= 0`、非法 `trusted-proxy-cidrs` / 负 `trusted-proxy-count`、`reject-http-status` 越界、非法 `max-content-size`、非正指标基数上限、非法本地静态规则 `4213`）立即 Fail-Fast 阻断启动，对高危组合（如未配白名单却开启 `REJECT`、全局 `strict-lane=true` 等）输出结构化 `[ATENG-TRAFFIC-DIAG]` 诊断告警。
2. **三元组流量上下文、异步/响应式桥接与防污染清理 (Traffic Triad & Symmetric Lifecycle)**：
   - 构建 `TrafficContextHolder`，基于 `TransmittableThreadLocal` 统一维护流量三元组（`Traffic Triad`）：`X-Traffic-Tag`（`tag`）、`X-Traffic-Lane`（`laneName`）与 `X-Traffic-Rule`（`matchedRule`），同步双写至 SLF4J MDC，读路径零写副作用（修复只读回填导致 TTL 残留隐患），并提供 `captureSnapshot` / `restoreSnapshot` / `openScope`（`AutoCloseable`）对称原语；
   - 接入 `ateng-boot-core` 的 `AsyncContextSnapshotProvider`（支持前序快照捕获还原与同实例去重）及 Micrometer `context-propagation` `TrafficContextThreadLocalAccessor`（可选依赖，零侵入融入 Reactor 3.5+ / Spring 6.1+ 自动上下文传播）；
   - 入站 Servlet 过滤器在 `finally` 块中无条件幂等清理 `TrafficContextHolder` 与三元组 MDC，彻底杜绝容器工作线程复用污染；并在配置开启 `response-echo`（支持全量或 `debug-header-name` 按需触发）时向响应头回显三元组以便联调排障。
3. **前置协议剥离 + 可路由健康防线的复合负载均衡责任链 (Routable-Health Three-Tier Chain)**：
   - 在 Spring Cloud LoadBalancer 责任链中确立五级严格时序：
     `DiscoveryClient` ➔ `Caching(3s)` ➔ `NonHttpDubboServiceInstanceListSupplier`（可选协议剥离防线）➔ `TrafficRoutableHealthServiceInstanceListSupplier`（可路由健康防线）➔ `TrafficTagServiceInstanceListSupplier`（业务灰度版本隔离）➔ `ZonePreferenceServiceInstanceListSupplier`（机房亲和）➔ `NacosWarmupLoadBalancer`（平滑预热加权轮询）；
   - `TrafficRoutableHealthServiceInstanceListSupplier` 在灰度过滤之前提前剔除 `nacos.healthy=false`、`nacos.weight <= 0 / NaN / Infinite`、`nacos.enabled=false` / `enabled=false` 僵尸节点以及重试排除实例（`ATTR_RETRY_EXCLUDED_INSTANCES`），彻底杜绝僵尸灰度节点骗过空池检测引发请求黑洞或逃逸严格隔离；
   - `TrafficTagServiceInstanceListSupplier` 采用 `Flux.deferContextual` 按「显式 `RequestData` 标头（最高优）➔ `lane-continuity` 下 Reactor `ContextView`（`TrafficContext.class` / `ateng.gateway.trafficTag`）➔ `TrafficContextHolder` / MDC」解析有效标签，配合拦截器首位插入确保显式出站覆盖即时生效；
   - 父上下文通过 `static BeanPostProcessor` 校准全局 `LoadBalancerCacheProperties.ttl` 至 `ateng.cloud.traffic.cache-ttl`（默认 `3s`，仅当用户未显式配置 `spring.cloud.loadbalancer.cache.ttl` 时生效），且 `AtengTrafficEnvironmentPostProcessor` 在 `ateng.cloud.traffic.enabled=false` 时完全让位。
4. **零 SpEL 16 谓词规则引擎、万分位高精度与正交实验盐值 (16-Operator Engine & Basis-Point Sticky Hash)**：
   - 强类型 `TrafficRule` 与 `TrafficCondition` 支持 8 种字段源（`HEADER`、`QUERY`、`COOKIE`、`PATH`、`METHOD`、`USER_ID`、`TENANT_ID`、`IP`）与 16 种无 SpEL 原生谓词（`EXACT`、`NOT_EXACT`、`IN`、`NOT_IN`、`PREFIX`、`NOT_PREFIX`、`SUFFIX`、`NOT_SUFFIX`、`CONTAINS`、`NOT_CONTAINS`、`REGEX`、`CIDR`、`NOT_CIDR`、`ANT_PATH`、`EXISTS`、`NOT_EXISTS`）；`CIDR` 复用 `ateng-boot-core` `CidrMatcher` 纯字节零 DNS 匹配，`REGEX` 内建嵌套量词静态 ReDoS 防卫、4096 字符输入长度熔断及 `ReentrantLock` 守护的 256 容量 LRU 缓存；
   - 规则模型原生支持 `laneName`、`applyServices`（按应用名精准限定作用域）、`[validFrom, validTo)` 生效时间窗（兼容零模块 Jackson ISO-8601 字符串与 Epoch 毫秒时间戳）、`percentageDecimal`（万分位 `0.00 ~ 100.00`，`0.01%` 放量精度）与 `hashSalt`（正交实验盐值）；
   - 百分比抽样基于 32 位 `MurmurHash3` 扩展至 **10,000 万分位基点空间（`0 ~ 9999`）**，通过 `bucket = basisPoint / 100` 与既有 100 桶（`0 ~ 99`）保持单调兼容；评估优先级严格遵循 `percentageRange ➔ percentageDecimal ➔ percentage`，100% 放行时缺失 `hashKey` 仍命中以防漏放；热路径采用预排序只读规则列表免去每次请求排序分配。
5. **受管 Nacos 动态规则引擎、语义防暴毙与本地 Failover 快照 (Managed Nacos Rule Engine)**：
   - 构建「Nacos 应用专属规则 `${spring.application.name}-traffic-rules.json` ➔ Nacos 全局通用规则 `traffic-rules.json` ➔ 本地 YAML 静态保底规则 `ateng.cloud.traffic.rules`」三级规则体系，完整支持 `OVERWRITE` 与 `MERGE` 以及 `prefer-app-rule=false`（全局优先于应用）的对称排序；
   - `NacosTrafficRuleListener` 遵循「先注册监听器再初始拉取防竞态、同 DataId 物理去重、销毁标志与 `ReentrantLock` 串行更新防虚拟线程 Pinning、`DataSize max-content-size`（默认 `1MB`）与 `FAIL_ON_TRAILING_TOKENS` 防畸形报文、SHA-256 指纹防回声、`TrafficRuleValidator`（`4213`）全量语义校验 Fail-Safe 保留 LKG 快照、`ignore-blank-config` 防空白误清与 `allow-empty-rules` 控制显式 `[]` 下线、反射监听 Nacos `CONNECTED` 重连事件自动补偿拉取」工业级闭环；
   - 配套 `TrafficLocalSnapshotStore`（复用 `FileUtil` 路径清洗与原子写盘）将校验通过的纯 JSON 快照原子持久化至本地磁盘，在冷启动 Nacos 不可达时自动回放保障业务可用性，并在远端显式清空（`[]`）时同步落盘 `[]` 防止重启后旧快照复活。
6. **零信任入口防伪、可信代理 IP 守卫与纵深白名单闭环 (Zero-Trust Inbound & Trusted Proxy Guard)**：
   - 提供三级入口通道门控（`allow-inbound-tag` / `allow-header-tag` / `allow-query-tag`）与 `allowed-tags` 忽略大小写白名单及严格标签格式校验（`^[A-Za-z0-9._-]{1,64}$`，禁 `"null"` 与控制字符）；对未授权或非法标头执行 `STRIP`（Servlet 通过轻量请求包装器对下游隐藏伪造标头并呈现权威三元组，WebFlux 通过 `mutate()` 对称清洗与覆写）或 `REJECT`（返回 `4212` 及可配物理 HTTP 状态码 `200`/`400`/`403`）；所有入站日志均经 CRLF 清洗截断防日志注入；
   - 真实客户端 IP 解析默认 Fail-Closed（`trusted-proxy-count=0` 且 `trusted-proxy-cidrs=[]` 仅采信物理 `remoteAddr`），支持按 CIDR 白名单（复用 `CidrMatcher`）或受控代理跳数解析并剥离端口与 IPv6 scope；身份回退默认关闭 `allow-query-identity-fallback=false` 防御 URL 拼接越权蹭灰度。
7. **跨栈与跨协议全链路协同（Servlet/WebFlux/Gateway 桥接/Dubbo/响应式 `@TrafficTag`）**：
   - **Servlet 与 `WebClient` 解耦**：`AtengTrafficWebClientAutoConfiguration` 按 `@ConditionalOnClass(WebClient.class)` 独立挂载 `TrafficExchangeFilterFunction`（插入首位），使标准 Servlet 微服务内部使用 `WebClient` 时同样无缝透传三元组；`RestTemplate` / `RestClient` 拦截器同样插入首位并按 `TrafficContext` 透传三元组且不覆盖显式有效标头；
   - **Gateway 无侵入桥接**：`AtengTrafficGatewayBridgeAutoConfiguration`（`@AutoConfigureBefore(AtengGatewayAutoConfiguration)`）在检测到 `ateng-cloud-gateway` 共存时自动注册 `TrafficGatewayTagResolverBridge`，复用网关已验真的身份/IP/规范路径属性直接将 `ateng-cloud-traffic` 动态规则引擎无缝接入边缘网关，零修改网关源码；
   - **Dubbo 跨协议协同**：`ateng-cloud-dubbo` 的 Provider 标签对齐 `ateng.cloud.traffic.tag` 兜底链、Cluster/Consumer 过滤器的 `tag.force` 与 `ateng.cloud.traffic.strict-lane` / `strict-lane-services` / `strict-lane-tags` / `fallback-to-default=false` 实时联动，入站附件同步执行基线别名归一与格式清洗；
   - **声明式 `@TrafficTag` 全栈增强**：支持 `lane` 属性、基线别名临时清标（如 `@TrafficTag("baseline")`），并在返回 `Mono` / `Flux` 时经类隔离桥接自动执行 `.contextWrite(...)` 绑定响应式上下文，严守零 SpEL 防 RCE 红线。
8. **字节码隔离低基数监控、纯内存无阻塞 K8s 探针与升级版诊断沙箱 (Observability & Health)**：
   - `TrafficMetricsManager` 将全部 `io.micrometer.*` 引用隔离至静态内部类 `MicrometerBridge`（缺失 Micrometer 时零 `NoClassDefFoundError` 且全部上报 `Throwable` 旁路）；白名单异常维度强制归并至 `__unauthorized__`，`service`（默认 128）与 `tag`（默认 64）超限时归并至 `__overflow__` 并记录溢出水位；覆盖 `gray_hit`、`baseline_hit`、`fallback`、`fallback_denied`、`strict_blocked`、`whitelist_stripped`、`whitelist_rejected`、`rule_matched`、`nacos_failsafe` 全状态；
   - `AtengTrafficActuatorAutoConfiguration` 独立隔离 Actuator 依赖，提供纯内存零网络 I/O 的双栈健康探针（`AtengTrafficHealthIndicator` / `AtengTrafficReactiveHealthIndicator`），默认 `down-on-degraded=false` 保持 `UP` 并透出 `degraded=true` 与详尽诊断详情，防 K8s 探针雪崩；
   - `/actuator/traffic` 只读端点新增本机 `instanceTag`、Nacos 指纹/Fail-Safe/快照状态、低基数水位及 `include-rule-details` 脱敏门禁；`POST /actuator/traffic/simulate` 严密隔离管理员线程上下文（`fallbackToThreadContext=false`），完整模拟「Header ➔ Query ➔ Rule ➔ Whitelist ➔ 路由强隔离预测」，输出 `resolvedSource`、`effectiveTag`、`hashBasisPoint`、`ruleTraces` 与 `routingPrediction`（受 `simulate-enabled` 门禁管控）。

## Consequences

- 彻底攻克微服务东西向 HTTP（`RestTemplate`/`RestClient`/`WebClient`/OpenFeign）、响应式网关与 Dubbo RPC 全链路的灰度断流、僵尸节点黑洞与跨协议语义割裂问题；
- 从入站代理头防伪、白名单防高基数 OOM、规则 ReDoS/语义 Fail-Safe 校验到本地磁盘 Failover 快照，全面补齐生产级零信任安全与高可用容灾闭环；
- 万分位高精度切流与正交实验盐值支撑大流量精细化放量与多实验并行无干扰；
- 低基数 Micrometer 指标、纯内存无阻塞 K8s 探针与全管线模拟沙箱让生产观测与发布前演练具备工业级可维护性；
- 单元测试与 Sample 集成测试默认 100% 离线自洽，并支持 `-Dspring.profiles.active=local` 一键切换真实 Nacos Config/Naming 集群闭环联调。
