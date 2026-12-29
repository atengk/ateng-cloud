# ateng-cloud-gateway 响应式微服务 API 网关治理 Starter

> 面向企业级高可用微服务架构的 Spring Cloud 纯响应式 API 网关基础设施 Starter，单向锁定消费 `ateng-boot-bom`，基于 Spring WebFlux 与 Netty 事件循环无锁驱动构建（100% 物理隔离 Servlet 阻塞栈）。
> 开箱提供两阶段 15 层正交边缘安全与治理管道（9 层路由前 `WebFilter` + 6 层路由后 `GlobalFilter`）、启动期 15 组配置原生 Fail-Fast 强校验、现代 OWASP 安全默认态（OpenAPI 默认 `DISABLED`、`X-XSS-Protection: 0`、HTTPS 条件 HSTS 与指纹头擦除）、Sa-Token 零信任集中鉴权与 RFC 6455 WS 短票据原子换票、统一 `STANDARD_V2` 8 行多算法（`HMAC_SHA256`/`RSA`/`SM2`）双向签验与单调堆 $O(1)$ / Redis 分布式防重放、`RSA_AES_GCM`/`SM2_SM4_GCM` `STRICT` AAD + HKDF 边缘混合加解密与 `Encrypt-then-Sign` 协同、动态路径级响应式 CORS 来源校验 SPI、Netty 2MB 载荷硬防爆与连接池/优雅停机基线、同 ID 权威遮蔽 Nacos 双轨动态路由、写/5xx 禁重试与死节点避让纪律、可路由健康前置复合灰度链、全维度低基数 Micrometer 指标及 `/actuator/health` + `/actuator/atengGateway` 六维无阻塞全景诊断能力。

---

## 0. 特性与公共 API 全景速查矩阵 (100% 覆盖)

### 0.1 核心自动装配、过滤器优先级与架构组件全景表

下表按 **入站过滤器执行顺序（由小到大）+ 核心治理组件** 完整收录 `ateng-cloud-gateway` 全量公开基础设施构件与准确优先级数值：

| 类 / 接口 | 类型 | 执行优先级 (`Order`) | 核心职责与设计说明 | 默认装配条件 |
| :--- | :--- | :--- | :--- | :--- |
| `AtengGatewayAutoConfiguration` | 自动装配入口 | 根配置容器 | 网关基础设施总装配入口，串联启动期强校验、指标绑定、父容器 3s LB 缓存 TTL 对齐及安全/路由/限流/加签基础设施 | `@ConditionalOnWebApplication(REACTIVE)` & `enabled=true` |
| `AtengGatewayPropertiesValidator` | 启动期强校验器 | `InitializingBean` | 零外部依赖原生校验全量 15 组网关配置边界（容量/超时/CIDR/头名碰撞/CORS 互斥/BASIC 凭据）并输出生产隐患告警 | `enabled=true` 自动执行 |
| `AtengGatewaySaTokenRedisAutoConfiguration` | Sa-Token Redis 装配 | `@AutoConfigureBefore(AtengGatewayAutoConfiguration)` | 按 `StringRedisTemplate` > `ReactiveStringRedisTemplate` 自动装配分布式 `SaTokenDao`，支持 `SET XX KEEPTTL` / 毫秒级 `PTTL` 与 Cluster 安全 `SCAN` | `security.enabled=true`、`sa-token-enabled=true`、`sa-token-redis-dao-enabled=true` |
| `AtengGatewayActuatorAutoConfiguration` | 观测与探针装配 | `@AutoConfiguration(afterName=AtengGatewayAutoConfiguration, beforeName=WebEndpointAutoConfiguration)` | 注册六维只读 `GatewayPanoramaEndpoint`（默认 `/actuator/atengGateway`）、响应式健康指示器 `GatewayHealthIndicator`（`/actuator/health` `atengGateway` 组件）及可选短横线 `PathMapper` | `enabled=true` & 存在 Actuator 依赖 |
| `AtengGatewaySignRedisAutoConfiguration` | Redis 防重放装配 | `@AutoConfigureBefore(AtengGatewayAutoConfiguration)` | 当类路径存在 `ReactiveStringRedisTemplate` 时优先注册带超时护栏的分布式 `RedisReactiveGatewayNonceValidator` | `sign.enabled=true` & 存在 `ReactiveStringRedisTemplate` |
| `AtengGatewayWsTicketRedisAutoConfiguration` | Redis WS 短票据装配 | `@AutoConfigureBefore(AtengGatewayAutoConfiguration)` | 隔离可选 Redis 依赖，按 `ReactiveStringRedisTemplate` &gt; `StringRedisTemplate` 优先装配 Lua `GET + DEL` 原子短票据核销器 | `security.enabled=true` & `sa-token-enabled=true` & 存在 `RedisOperations` |
| `AtengGatewayCryptoAutoConfiguration` | 混合加解密装配 | `@AutoConfigureAfter(AtengGatewayAutoConfiguration)` | 注册 `RSA_AES_GCM`/`SM2_SM4_GCM` 引擎、多应用/多版本密钥提供者与 `GatewayCryptoFilter` | `crypto.enabled=true`（默认关闭） |
| `AtengGatewayEnvironmentPostProcessor` | 环境后置处理器 | `LOWEST_PRECEDENCE` | 注入 `loadbalancer.cache.ttl=3s`、`zone` 映射、Nacos 负载解耦标记、Reactor Netty 连接池空闲驱逐、优雅停机基线及 `websocket.*` 代理参数 | `META-INF/spring.factories` 自动加载 |
| `GatewayGlobalExceptionHandler` | 全局异常处理器 | `@Order(-2)` (`-2`) | 将 `NotFoundException`/429/504 置于通用 `ResponseStatusException` 之前屏蔽内部服务名，覆盖 Sa-Token 扩展/Sentinel/Resilience4j/DNS，带 64 层+环检测与原生 `globalcors` 兜底 | `@ConditionalOnMissingBean` |
| `GatewaySecurityHeadersFilter` | 阶段 1 `WebFilter` | `ORDER_SECURITY_HEADERS` (`HIGHEST_PRECEDENCE` = `-2147483648`) | 注入现代 OWASP 安全头（`X-XSS-Protection: 0`、HTTPS 条件 HSTS、可选 CSP/COOP/CORP）、擦除 `Server`/`X-Powered-By`、CORS 去重与 `Expose-Headers` 合并、SSE 防缓冲头补全 | `security-headers.enabled=true`（默认开启） |
| `GatewayTraceFilter` | 阶段 1 `WebFilter` | `ORDER_TRACE` (`HIGHEST_PRECEDENCE + 1` = `-2147483647`) | 类隔离协同 Micrometer `Tracer` 当前 Span，严格校验入站 `X-Trace-Id` 与 4 段 W3C `traceparent`（剥离非法 `traceparent`），绑定 Reactor Context 并在 `beforeCommit` 单值归一 | `security.trace-enabled=true`（默认开启） |
| `GatewayAccessLogFilter` | 阶段 1 `WebFilter` | `ORDER_ACCESS_LOG` (`HIGHEST_PRECEDENCE + 2` = `-2147483646`) | 升阶前沿 `WebFilter` 全量捕获 2xx/400/401/403/404/429/5xx/cancel/WS 握手，单调时钟统计耗时、防 CRLF 注入、脱敏截断 Query 并联动 `GatewayMetricsManager` | `access-log.enabled=true`（默认关闭） |
| `GatewayPathValidationFilter` | 阶段 1 `WebFilter` | `ORDER_PATH_VALIDATION` (`HIGHEST_PRECEDENCE + 3` = `-2147483645`) | 依托 `GatewayPathNormalizer` 执行 RFC 3986 单层规范化并阻断 `..`、`/./`、反斜杠、矩阵参数 `;`、多层编码 `%25xx` 与空字节（400），产出共享 `ATTR_NORMALIZED_PATH` | `security.path-validation-enabled=true`（默认开启） |
| `GatewayClientIpFilter` | 阶段 1 `WebFilter` | `ORDER_CLIENT_IP` (`HIGHEST_PRECEDENCE + 4` = `-2147483644`) | 优先按 `trusted-proxy-cidrs` 校验物理代理身份并自右向左剥离代理跳（回退 `trusted-proxy-count`），写入 `ATTR_CLIENT_IP`、`X-Real-IP` 并默认清洗覆写 `X-Forwarded-For` | `security.client-ip-enabled=true`（默认开启） |
| `GatewayIpFilter` | 阶段 1 `WebFilter` | `ORDER_IP_FILTER` (`HIGHEST_PRECEDENCE + 5` = `-2147483643`) | 优先走非阻塞 `ReactiveIpFilterProvider` SPI（有界超时 + Fail-Closed 503），兼容同步 `IpFilterProvider`（卸载 `boundedElastic`）执行 IPv4/IPv6 与 CIDR 黑白名单 403 拦截 | `security.ip-filter-enabled=true`（默认开启） |
| `GatewayHeaderSanitizeFilter` | 阶段 1 `WebFilter` | `ORDER_HEADER_SANITIZE` (`HIGHEST_PRECEDENCE + 6` = `-2147483642`) | 物理剥离公网伪造的 `X-User-Id`、`X-Tenant-Id`、`Same-Token`、`TX_XID`、`X-Traffic-*`、`X-Gateway-Caller` 及签名受信透传头，并按开关重注可信 `X-Gateway-Caller` | `security.header-sanitize-enabled=true`（默认开启） |
| `GatewayDynamicCorsWebFilter` | 阶段 1 `WebFilter` | `ORDER_DYNAMIC_CORS` (`HIGHEST_PRECEDENCE + 7` = `-2147483641`) | 动态路径级 CORS 预检短路（`200 OK`，兼容非凭证 `*, Authorization`）、无 `Origin` 补 `Vary: Origin`、可信反代同源判定、多 `Origin` 与非法 `tchar` 拒止，全空退让 `globalcors` | `cors.enabled=true` 且存在 Provider 或 `cors.rules` 时激活 |
| `OpenApiGuardFilter` | 阶段 1 `WebFilter` | `ORDER_OPENAPI_GUARD` (`HIGHEST_PRECEDENCE + 8` = `-2147483640`) | 精确守卫 `/docs`、`/docs/**`、`/v3/api-docs/**` 与 Swagger 资源；**默认 `DISABLED` 404 零暴露**，支持 `BASIC`（常量时间比对）、`SA_TOKEN`、`PUBLIC` | `openapi.enabled=true`（默认开启） |
| `GatewaySignGuardFilter` | 阶段 2 `GlobalFilter` | `ORDER_SIGN_GUARD` (`-101`) | 有界 `DataBufferUtils.join` 防 Chunked OOM、先验签后消费 Nonce、分离式时间窗、`LEGACY`/`STANDARD`/`STANDARD_V2`、`DELETE` 带体摘要、主备双密钥轮转与 `expireAt`、出站回签与 `Accept-Encoding: identity` | `sign.enabled=true`（默认关闭） |
| `SaTokenGatewayFilter` | 阶段 2 `GlobalFilter` | `ORDER_SA_TOKEN` (`-100`) | 反应式集中鉴权（多账号 `login-type-mappings`、RFC 6455 四要素 WS 短票据原子换票、子协议 Bearer 剥离、纯匿名通道隔离），`boundedElastic` 阻塞卸载、`Same-Token` 短时缓存与三头签发 | `security.sa-token-enabled=true`（默认开启） |
| `GatewayCryptoFilter` | 阶段 2 `GlobalFilter` | `ORDER_CRYPTO` (`-95`) | `RSA_AES_GCM`/`SM2_SM4_GCM` 混合加解密、`NONE`/`STANDARD`/`STRICT` AAD、HKDF 双向派生、默认禁客户端算法覆写、响应侧真实 `Content-Type` Fail-Closed、剥离 `ETag` 与 `Accept-Encoding: identity` | `crypto.enabled=true`（默认关闭） |
| `GatewayTenantFilter` | 阶段 2 `GlobalFilter` | `ORDER_TENANT` (`-90`) | 鉴权优先锁定会话/签名/WS 票据 `tenantId`；超管切换在 `platform-tenant-ids` 为空时默认 Fail-Closed 且给 `GatewayTenantSwitchValidator` 绑定超时；匿名路径级白名单强制单值格式校验 | `tenant.enabled=true`（默认开启） |
| `GatewayTrafficTagFilter` | 阶段 2 `GlobalFilter` | `ORDER_TRAFFIC_TAG` (`-80`) | 依托 `TrafficTagResolver` 决议全链路灰度标签（受控于 `allow-inbound-tag`、`allowed-tags` 与 `STRIP`/`REJECT` 策略），写入下游 Header 与 Reactor Context | `traffic.enabled=true`（默认开启） |
| `GatewayRateLimitResponseFilter` | 阶段 2 `GlobalFilter` | `ORDER_RATE_LIMIT_RESPONSE` (`-20`) | 精准转译网关自身 429 与空键 403 为标准 `Result` JSON（释放原 `DataBuffer`、清理残余加密/压缩/ETag 头并写 `Retry-After`）；已路由下游 429 原样透传 | `rate-limiter.enabled=true`（默认开启） |
| `AtengRetryGatewayFilterFactory` | 路由过滤器工厂 | `AtengRetry=<retries>` | 写请求及 5xx/读超时严格零重试；尊重 `retries=0` 与原有 `routeId`/`backoff`，仅 GET/HEAD 建连异常（含 `NoRouteToHostException`）重试 1 次并记录失败实例避让 | `@ConditionalOnMissingBean` |
| `GatewayRouteRefreshListener` | 路由热更监听器 | `Ordered.LOWEST_PRECEDENCE` | 监听主配置 `spring.cloud.gateway.routes` 与 `default-filters` 变更，`ReentrantLock` 深拷贝快照防误清空并广播 `RefreshRoutesEvent` | `dynamic-route.enabled=true`（默认开启） |
| `NacosRouteDefinitionRepository` | 动态路由仓库 | `RouteDefinitionRepository` | 先注册监听器再拉初值，带 `allow-empty-routes=false`、`max-content-size`、`FAIL_ON_TRAILING_TOKENS`、断线重连自愈与 `save`/`delete` 持久化失败回滚 | 存在 `NacosConfigManager` 时自动装配 |
| `ShadowAwarePropertiesRouteDefinitionLocator` | 静态路由遮蔽定位器 | 替换 `PropertiesRouteDefinitionLocator` | 当 Nacos 动态路由快照包含同名 `routeId` 时确定性屏蔽主 YAML 同名路由，删除后自动恢复主配置兜底 | 存在 `NacosConfigManager` 与 `GatewayProperties` 时装配 |
| `GatewayRouteValidator` | 静态校验工具 | 路由校验前哨 | 校验路由数上限、ID 唯一性、URI 协议白名单与非空 Host、谓词/过滤器工厂存在性及原始 `Retry` 风险守卫 | 工具类直接调用 |
| `GrayLoadBalancerClientConfiguration` | 负载均衡配置 | Client 子上下文 | 装配复合责任链：`DiscoveryClient` → `[Caching(尊重 cache.enabled)]` → `NonHttpDubbo` → `RoutableHealth` → `Gray` → `ZonePreference` → `NacosWarmupLoadBalancer` | `@LoadBalancerClients(defaultConfiguration)` |
| `RoutableHealthServiceInstanceListSupplier` | 可路由健康前置器 | 负载供应器 | 前置于 `Gray` 剔除 `nacos.healthy=false`/`nacos.weight<=0` 僵尸节点，并读取 `ATTR_RETRY_EXCLUDED_INSTANCES` 避让建连失败死节点 | 默认嵌套于复合责任链 |
| `GrayServiceInstanceListSupplier` | 灰度实例选择器 | 负载供应器 | 按 `X-Traffic-Tag` 匹配 Nacos `metadata.tag`（将 `none` 视为基线并 trim 清洗）；灰度全下线按 `fallback-to-default=true` 平滑回退基线 | 默认嵌套于复合责任链 |
| `GatewayMetricsManager` | 可观测指标管理器 | 类隔离核心 Bean | 零强依赖 Micrometer 导出低基数请求/耗时/慢请求/安全/鉴权/签名/加密/限流/路由/异常指标，并维护无锁 `LongAdder` 快照 | `enabled=true` 自动装配 |
| `GatewayHealthIndicator` | 响应式健康指示器 | `ReactiveHealthIndicator` | `/actuator/health` 暴露 `atengGateway` 纯内存无锁组件，动态路由降级默认保活 `UP + degraded=true`（可切换 `DOWN`） | 存在 Actuator 且 `health.enabled=true` |
| `GatewayPanoramaEndpoint` | Actuator 端点 | `@Endpoint(id = "atengGateway")` | 无锁内存快照聚合输出六维只读报告（`dynamicRoute`、`grayLoadBalancer`、`edgeSecurity`、`signGuard`、`cryptoGuard`、`observability`），严守零密钥/明文路径泄密红线 | 存在 Actuator 且 `endpoint.enabled=true` |
| `GatewayPanoramaReport` | 强类型报告 Record | 诊断数据模型 | 封装六维诊断不可变 Record 快照（敏感清单仅输出计数，异常信息经 CRLF 清洗与截断） | 强类型不可变 Record |
| `GatewayConstants` | 常量基线类 | 全局常量 | 定义全部安全/签名/加密标头、Exchange 属性键（含 `ATTR_NORMALIZED_PATH`/`ATTR_RETRY_EXCLUDED_INSTANCES`）与两阶段 `ORDER_*` 常量 | 静态常量引用 |

---

### 0.2 核心公共 API 与扩展 SPI 速查表

| 类 / 接口 | 方法 / 构造签名 | 返回类型 | 功能说明与生产语义 | 默认实现 / 保底行为 |
| :--- | :--- | :--- | :--- | :--- |
| `ReactiveIpFilterProvider` | `isAllowed(exchange, clientIp)` | `Mono<Boolean>` | 响应式非阻塞 IP 动态访问控制 SPI（优先级高于同步 `IpFilterProvider`，绑定超时与 Fail-Closed 503） | 可选 Bean，未注册时回退 `IpFilterProvider` |
| `IpFilterProvider` | `getBlacklist()` / `getWhitelist()` / `isAllowed(clientIp)` | `List<String>` / `boolean` | 同步 IP/CIDR 黑白名单规则提供者（自定义实现自动卸载至 `boundedElastic` 并尊重覆写的 `isAllowed`） | `PropertiesIpFilterProvider`（纯内存快速路径） |
| `GatewayApiSigner` | `supports(algorithm)` / `sign(...)` / `verify(...)` | `boolean` / `String` | 多算法签名/验签策略 SPI，统一抽象 `HMAC_SHA256`、`RSA` 与国密 `SM2` | 内置 `HmacSha256GatewaySigner`、`RsaGatewaySigner`、`Sm2GatewaySigner` |
| `GatewaySignKeyProvider` | `getApp(appId, alg)` / `getVerifyKey(...)` / `getSignKey(...)` | `Mono<GatewaySignApp>` / `Mono<String>` | 非阻塞按应用与算法解析开放应用主体（含启停/IP白名单/路径/租户）及签验密钥 | `PropertiesGatewaySignKeyProvider`（支持 `apps.<appId>.*` 与旧版 SPI 适配） |
| `GatewaySignContextPropagator` | `resolveTrustedHeaders(exchange, app)` | `Mono<Map<String, String>>` | 验签通过后动态解析需透传给下游微服务的受信请求头扩展钩子（先洗后注） | 可选 Bean，未注册时按配置透传应用与租户头 |
| `ReactiveGatewayNonceValidator` | `validateAndStore(appId, nonce, ttl)` | `Mono<Boolean>` | 响应式防重放校验 SPI，按 `appId` 维度原子防重放 | Redis `SET NX EX` > 旧版适配 > 有界内存窗口 |
| `SignSecretProvider` | `getSecret(appId)` | `String` | 旧版同步签名密钥提供者兼容扩展点（已自动卸载至弹性线程池桥接） | `InMemorySignSecretProvider`（支持运行时 `registerSecret`） |
| `GatewayNonceValidator` | `validateAndStore(nonce, ttl)` | `boolean` | 旧版同步 Nonce 校验器兼容扩展点（已自动适配 `boundedElastic`） | `InMemoryGatewayNonceValidator(int maxCapacity)` |
| `GatewayCryptoKeyProvider` | `getDecryptPrivateKey(appId, keyId, alg)` / `getEncryptPublicKey(...)` | `Mono<String>` | 非阻塞多版本加密/解密密钥提供者 SPI，支持密钥轮转与禁用版本 400 阻断 | `PropertiesGatewayCryptoKeyProvider`（读取 `keys.<keyId>.*` 与顶层兜底） |
| `GatewayApiCipher` | `encrypt(...)` / `decrypt(...)` / `unwrapSessionKey(...)` / `decryptWithSessionKey(...)` / `encryptWithSessionKey(...)` | `GatewayCipherResult` / `byte[]` | 混合加解密算法执行引擎 SPI（支持 `CLIENT_PUBLIC_KEY` 与 `REQUEST_SESSION_KEY`） | 内置纯 JDK 17 `RsaAesGcmGatewayCipher` 与 `Sm2Sm4GcmGatewayCipher` |
| `TrafficTagResolver` | `resolveTag(exchange)` | `String` | 从请求上下文动态决议全链路灰度染色标签 | `DefaultTrafficTagResolver`（Header `X-Traffic-Tag` 优先，Query 兜底） |
| `GatewayTenantSwitchValidator` | `validate(exchange, targetTenantId, sessionTenantId, userId)` | `Mono<Boolean>` | 平台超级管理员通过 `X-Tenant-Id` 切换目标租户时的响应式扩展校验 SPI | 可选 Bean，未注册时仅执行非空与安全字符集格式防卫 |
| `IpKeyResolver` | `resolve(exchange)` | `Mono<String>` | 按真实客户端 IP 解析分布式限流键（`@Primary`） | 兜底 `"127.0.0.1"` |
| `UserKeyResolver` | `resolve(exchange)` | `Mono<String>` | 按登录态 `X-User-Id` / 会话 ID 解析限流键 | 未登录平滑降级为 `"anonymous:" + clientIp` |
| `ApiKeyResolver` | `resolve(exchange)` / `normalizePathForRateLimit(path)` / `sanitizeRateLimitKey(raw, maxLen)` | `Mono<String>` / `String` | 按 RESTful `:id` 归一化路径与真实 IP 解析限流键，清洗 `{}` 防 Redis Cluster 槽倾斜并折叠超长键 | 默认 `normalize-api-path=true`, `max-key-length=128` |
| `HeaderKeyResolver` | `resolve(exchange)` | `Mono<String>` | 优先复用已验签受信 `ATTR_SIGN_APP_ID`，否则按可配置请求头（默认 `X-App-Key`）或 `Header + ":" + Path` 限流 | 缺省头安全回退客户端真实 IP |
| `ClientIpResolver` | `resolveClientIp(request, trustedProxyCount, trustedProxyCidrs)` | `String` | 优先按 `trusted-proxy-cidrs` 鉴权物理对端并自右向左剥离代理跳，回退 `trustedProxyCount` | 兜底物理对端 IP 或 `"127.0.0.1"` |
| `GatewayPathNormalizer` | `normalizeOrThrow(rawPath)` / `resolveNormalizedPath(exchange)` / `sanitizeForLog(val, maxLen)` | `String` | RFC 3986 单层路径规范化（防编码/矩阵参数/单点段绕过）与日志 CRLF 防注入清洗 | 异常返回 HTTP 400 或单行安全截断文本 |
| `GatewaySignCanonicalUtil` | `buildStandardRequestCanonicalString(...)` / `buildStandardV2RequestCanonicalString(...)` | `String` | 构造 V1（6 行）与 V2（8 行含 `appId` + RFC 3986 Query）入站及 3 行出站待签串，与 `ateng-boot-web` 字节级对齐 | 工具类直接调用 |
| `GatewayCryptoContext` | `buildRequestAadBytes()` / `buildResponseAadBytes()` / `deriveDirectionalKey(...)` | `byte[]` | 支持 `NONE`/`STANDARD`/`STRICT`（`v2:<len>:<val>;`）AAD 构造与 HKDF-SHA256 / HKDF-SM3 双向子密钥派生 | 不可变上下文 Record |
| `RoutableHealthServiceInstanceListSupplier` | `filterRoutable(instances, excluded)` / `isRoutableHealthy(instance)` | `List<ServiceInstance>` / `boolean` | 前置于 `Gray` 剔除 `nacos.healthy=false`/`nacos.weight<=0` 僵尸节点并避让重试已失败死节点 | 默认嵌套于复合责任链 |
| `GatewayMetricsManager` | `recordRequest(...)` / `recordSecurityBlocked(...)` / `snapshotCounters()` | `void` / `Map<String, Long>` | 类隔离导出低基数 Micrometer 指标并维护无锁 `LongAdder` 治理计数快照 | 缺失 Micrometer 时平滑降级内存计数 |
| `GatewayHealthIndicator` | `health()` | `Mono<Health>` | 纯内存无锁响应式健康探针（`/actuator/health` `atengGateway` 组件），路由降级默认 `UP + degraded=true` | `health.enabled=true` 自动装配 |
| `AtengGatewayPropertiesValidator` | `validate(properties, environment)` | `void` | 启动期全量 15 组网关配置 Fail-Fast 强校验，零外部校验库依赖 | `enabled=true` 自动触发 |
| `IpMatcher` | `match(pattern, ip)` / `matchesAny(ip, patterns)` | `boolean` | 高性能单 IP 与 IPv4/IPv6 CIDR 网段掩码匹配 | 非法 IP 格式静默返回 `false` |
| `GatewayQuerySanitizer` | `sanitize(rawQuery, customMaskKeys)` | `String` | Query 参数敏感键掩码脱敏与 256 字符防撑爆截断 | 畸形编码降级输出 `"[malformed-query]"`，空值返回 `"-"` |
| `GatewayResponseUtils` | `writeJsonError(exchange, objectMapper, status, code, msg)` | `Mono<Void>` | 输出 HTTP 状态码与 `Result` 码一致的标准 JSON 错误响应并剥离失效分块/压缩头 | 序列化异常自动兜底精简 JSON |
| `GatewayRouteValidator` | `validateRouteDefinitions(routes)` | `void` | 对路由集合执行 ID 唯一、URI 合法与谓词/过滤器非空防卫校验 | 校验失败抛出 `IllegalArgumentException` |
| `GatewayRouteRefreshListener` | `refreshRoutesFromEnvironment(changedKeys)` | `boolean` | 增量热绑 `spring.cloud.gateway.routes` 并广播 `RefreshRoutesEvent` | 无需刷新返回 `true`，非法配置回退旧快照返回 `false` |
| `NacosRouteDefinitionRepository` | `getRouteDefinitions()` / `save(route)` / `delete(routeId)` | `Flux<RouteDefinition>` / `Mono<Void>` | 流式读取当前生效路由定义，支持内存原子覆盖与异常回退快照 | 离线 Nacos 未启用时安全返回空 `Flux` |
| `GatewayPanoramaEndpoint` | `report()` | `GatewayPanoramaReport` | 读取微秒级内存无锁快照，输出网关五维全景健康与安全脱敏诊断 | 全无网络阻塞，规则列表与密钥版本仅返回计数 |
| `SaTokenGatewayFilter` | `getOrCreateStpLogic(loginType)` | `StpLogic` | 获取或 `ReentrantLock` 无 Pinning 懒加载注册多账号 `StpLogic` | 默认返回 `StpUtil.stpLogic`，非默认使用 `<tokenName>-<loginType>` |
| `GatewaySaTokenRedisDao` | `setObject(key, obj, timeout)` / `getObject(key)` | `void` / `Object` | 同步 `StringRedisTemplate` 支撑的零自定义前缀纯 JSON `SaTokenDao` 读写，实现网关与下游微服务会话/Same-Token 跨进程互通 | 遵循 `SaTokenDao.NEVER_EXPIRE`（`-1`）持久化语义 |
| `ReactiveGatewaySaTokenRedisDao` | `setObject(key, obj, timeout)` / `getObject(key)` | `void` / `Object` | 仅存在 `ReactiveStringRedisTemplate` 时的响应式桥接 `SaTokenDao`，内置可控超时上限 | 受 `sa-token-redis-timeout` 限制 |
| `ReactiveGatewayWsTicketResolver` | `resolveAndConsume(exchange, ticket, loginType)` | `Mono<GatewayWsTicketPrincipal>` | WebSocket 握手一次性短票据原子读取、销毁与多格式身份解包扩展点 | 按自定义 Bean &gt; 响应式 Redis Lua &gt; 同步 Redis 弹性 Lua &gt; `SaTokenDao` 64 分段锁自动降级 |
| `ReactiveCorsOriginProvider` | `resolve(exchange)` | `Mono<GatewayCorsPolicy>` | 响应式动态路径级 CORS 来源解析扩展点 SPI（按 `@Order` 串联，首个非空策略生效） | `PropertiesReactiveCorsOriginProvider`（按 `cors.rules` 兜底）或全空退让 `globalcors` |
| `GatewayCorsPolicy` | `allowOrigin(...)` / `allowOrigins(...)` / `publicReadOnly(...)` / `deny()` / `normalizeOrigin(raw, customSchemes)` / `isForbiddenScheme(...)` / `isValidSchemeSyntax(...)` / `getPermanentlyForbiddenSchemes()` | `GatewayCorsPolicy` / `String` / `boolean` / `Set<String>` | 三态不可变动态 CORS 策略与 RFC 6454 Origin 规范化工具（硬拦截 `*` 与 `allowCredentials=true` 并存；支持 Opt-in 自定义安全协议并内置 23 项永久危险协议黑名单） | 静态语义工厂与 `Builder` 构建 |
| `PropertiesReactiveCorsOriginProvider` | `resolve(exchange)` | `Mono<GatewayCorsPolicy>` | 基于 `ateng.cloud.gateway.cors.rules` 的低优先级兜底解析器，按最具体 AntPath 优先仲裁 | 无有效规则时静默返回 `Mono.empty()` |

---

### 0.3 全量配置属性速查表 (`ateng.cloud.gateway.*`)

以下属性全部绑定自 `AtengGatewayProperties` 及其嵌套属性类，键值与 defaults 与源码严格逐字对齐：

| 配置项 | 类型 | 默认值 | 详细业务说明 |
| :--- | :--- | :--- | :--- |
| `ateng.cloud.gateway.enabled` | `boolean` | `true` | 是否全局激活 `ateng-cloud-gateway` 基础设施底座 |
| `ateng.cloud.gateway.max-in-memory-size` | `DataSize` | `2MB` | Netty WebFlux 编解码器堆外直接内存请求体硬限制（超限直断 HTTP 413） |
| `ateng.cloud.gateway.connect-timeout` | `Duration` | `3s` | 网关转发下游微服务的 Netty 默认 TCP 建连超时阈值 |
| `ateng.cloud.gateway.response-timeout` | `Duration` | `10s` | 网关等待下游微服务响应的默认读取超时阈值 |
| `ateng.cloud.gateway.graceful-shutdown-enabled` | `boolean` | `true` | 是否自动注入 `server.shutdown=graceful` 优雅停机基线 |
| `ateng.cloud.gateway.shutdown-timeout` | `Duration` | `30s` | 优雅停机排空飞行请求的最大等待窗口（映射到 `spring.lifecycle.timeout-per-shutdown-phase`） |
| `ateng.cloud.gateway.http-client-pool.max-idle-time` | `Duration` | `20s` | Reactor Netty HTTP 连接池连接最大空闲存活时间（低于常规服务端 60s Keep-Alive，防半开连接引发 502） |
| `ateng.cloud.gateway.http-client-pool.max-life-time` | `Duration` | `60s` | Reactor Netty HTTP 连接池连接最大生命周期（促发滚动发布场景平滑轮换） |
| `ateng.cloud.gateway.http-client-pool.eviction-interval` | `Duration` | `10s` | Reactor Netty HTTP 连接池后台空闲/过期驱逐巡检周期 |
| `ateng.cloud.gateway.http-client-pool.acquire-timeout` | `Duration` | `5s` | 从连接池获取连接的最大等待超时上限 |
| `ateng.cloud.gateway.websocket.max-frame-payload-length` | `DataSize` | `512KB` | WebSocket 代理客户端与升级握手允许的单帧最大载荷长度（须 `&gt; 0` 且 `&lt;= 2GB`） |
| `ateng.cloud.gateway.websocket.proxy-ping` | `boolean` | `true` | 是否向对端透传 WebSocket `Ping` 保活控制帧 |
| `ateng.cloud.gateway.security.enabled` | `boolean` | `true` | 是否启用边缘安全防卫与鉴权子装配模块总开关 |
| `ateng.cloud.gateway.security.path-validation-enabled` | `boolean` | `true` | 是否启用 URI 规范化与目录穿越防卫过滤器 |
| `ateng.cloud.gateway.security.header-sanitize-enabled` | `boolean` | `true` | 是否启用入站敏感与内部受信标头物理剥离过滤器 |
| `ateng.cloud.gateway.security.sanitize-headers` | `List<String>` | `CORE_SANITIZE_HEADERS`（含 `X-User-Id`、`X-Tenant-Id`、`Same-Token`、`TX_XID`、`X-Traffic-*`、`X-Origin-Service`、`X-Gateway-Caller`、`X-Sign-App-Id` 等 16 项） | 入站强制剥离的敏感内部标头清单（运行时恒与不可覆盖的核心必洗集合合并） |
| `ateng.cloud.gateway.security.extra-sanitize-headers` | `List<String>` | `[]` | 增量追加的入站需剥离敏感标头清单（推荐优先使用本字段扩展，免覆盖默认核心列表） |
| `ateng.cloud.gateway.security.inject-gateway-caller` | `boolean` | `true` | 边缘清洗完成后是否向下游注入权威调用源标头 `X-Gateway-Caller`（供下游 Sentinel 溯源授权闭环） |
| `ateng.cloud.gateway.security.client-ip-enabled` | `boolean` | `true` | 是否启用真实公网客户端 IP 倒推解析过滤器 |
| `ateng.cloud.gateway.security.trusted-proxy-count` | `int` | `1` | 网关前置可信反向代理层数（未配置 `trusted-proxy-cidrs` 时生效） |
| `ateng.cloud.gateway.security.trusted-proxy-cidrs` | `List<String>` | `[]` | 可信反向代理物理 IP / CIDR 网段白名单（非空时优先鉴权对端代理并自右向左剥离可信代理跳，非白名单对端彻底忽略 XFF） |
| `ateng.cloud.gateway.security.sanitize-forwarded-for` | `boolean` | `true` | 解析出权威真实 IP 后是否同步单值覆写下游 `X-Forwarded-For`，防伪造 XFF 穿透污染下游 |
| `ateng.cloud.gateway.security.ip-filter-enabled` | `boolean` | `true` | 是否启用 IP 黑白名单边缘拦截过滤器 |
| `ateng.cloud.gateway.security.ip-filter-timeout` | `Duration` | `3s` | 响应式或自定义同步 IP 访问控制 SPI 单次判定的超时上限 |
| `ateng.cloud.gateway.security.ip-filter-fail-closed` | `boolean` | `true` | IP 访问控制 SPI 异常或超时时是否执行 Fail-Closed 返回 503（`false` 时告警放行） |
| `ateng.cloud.gateway.security.ip-blacklist` | `List<String>` | `[]` | 封禁的客户端 IP 或 CIDR 子网列表 |
| `ateng.cloud.gateway.security.ip-whitelist` | `List<String>` | `[]` | 允许放行的客户端 IP 或 CIDR 子网列表（非空时切换为白名单模式） |
| `ateng.cloud.gateway.security.trace-enabled` | `boolean` | `true` | 是否启用无锁响应式 `X-Trace-Id` 链路追踪生成与透传过滤器 |
| `ateng.cloud.gateway.security.sa-token-enabled` | `boolean` | `true` | 是否启用基于 Sa-Token 的网关层反应式集中身份鉴权 |
| `ateng.cloud.gateway.security.same-token-enabled` | `boolean` | `true` | 是否向通过网关的下游请求动态签署注入 `Same-Token` 内部同源凭据 |
| `ateng.cloud.gateway.security.same-token-fail-closed` | `boolean` | `true` | 签发或刷新 `Same-Token` 发生底层 Redis/存储异常时是否严格 Fail-Closed 返回 503 |
| `ateng.cloud.gateway.security.same-token-cache-ttl` | `Duration` | `10s` | 网关侧 `Same-Token` 进程内短时本地缓存 TTL（消除高并发 Redis 热点 RTT；设为 `0` 禁用缓存） |
| `ateng.cloud.gateway.security.include-default-system-whitelist` | `boolean` | `true` | 是否启用内置安全系统白名单（默认仅放行 `/actuator/health/**`、文档入口与 `/favicon.ico`，不再放行全量 `/actuator/**`） |
| `ateng.cloud.gateway.security.default-system-whitelist` | `List<String>` | `DEFAULT_SAFE_SYSTEM_WHITELIST` | 可定制的系统级基础白名单路径列表 |
| `ateng.cloud.gateway.security.exclude-paths` | `List<String>` | `[]` | 网关集中鉴权白名单路径列表（支持 AntPath，命中时允许匿名访问，但携带有效令牌仍提取会话身份） |
| `ateng.cloud.gateway.security.anonymous-only-paths` | `List<String>` | `[]` | 纯匿名通道 AntPath 路径列表（匹配优先级高于 `exclude-paths`，免登录放行且强制跳过主会话与租户身份提取，忽略顺带 Cookie/Token，仅按开关签发 `Same-Token`） |
| `ateng.cloud.gateway.security.default-login-type` | `String` | `login` | 未命中多账号路由映射时回退使用的默认 Sa-Token 账号体系标识 |
| `ateng.cloud.gateway.security.login-type-mappings` | `Map<String, List<String>>` | `{}` | 多账号体系路由映射（Key 为 `loginType`，Value 为 AntPath 模式列表，最具体模式优先仲裁） |
| `ateng.cloud.gateway.security.composite-login-id-enabled` | `boolean` | `true` | 缺少 `login_user` 会话载荷时是否受控按分隔符解包 `{tenantId}{delimiter}{userId}` 复合主键 |
| `ateng.cloud.gateway.security.composite-login-id-delimiter` | `String` | `_` | 复合 `loginId` 解包分隔符（若租户/用户标识含下划线可定制为 `:` 等无歧义字符） |
| `ateng.cloud.gateway.security.sa-token-redis-dao-enabled` | `boolean` | `true` | 是否自动装配分布式 Redis 版 `SaTokenDao`（存在 `StringRedisTemplate` 或 `ReactiveStringRedisTemplate` 时启用） |
| `ateng.cloud.gateway.security.sa-token-redis-timeout` | `Duration` | `3s` | 异步卸载执行 Sa-Token 鉴权/会话查询及响应式 Redis 操作的单次超时上限 |
| `ateng.cloud.gateway.security.strip-subprotocol-bearer` | `boolean` | `false` | 是否在 RFC 6455 WebSocket 握手阶段剥离 `Sec-WebSocket-Protocol` 中的 Bearer 令牌（Opt-in） |
| `ateng.cloud.gateway.security.ws-ticket.enabled` | `boolean` | `false` | 是否启用 WebSocket 握手期 URL Query 一次性短票据原子消费与身份还原（Opt-in） |
| `ateng.cloud.gateway.security.ws-ticket.param-names` | `List<String>` | `["ticket", "ws_ticket", "wsTicket"]` | 按顺序匹配提取握手短票据的 Query 参数名列表（同步纳入审计日志自动脱敏） |
| `ateng.cloud.gateway.security.ws-ticket.strip-query-param` | `boolean` | `true` | 短票据核销成功后是否从转发下游 URI 中物理剥离命中的票据参数 |
| `ateng.cloud.gateway.security.ws-ticket.redis-key-prefix` | `String` | `null` | 自定义 WS 短票据存储键前缀；为空时自动派生为 `&lt;saTokenName&gt;:temp-token:` |
| `ateng.cloud.gateway.security.ws-ticket.include-paths` | `List<String>` | `[]` | 允许使用 WS 短票据换票的 AntPath 白名单（为空时对所有合法 WS 握手生效） |
| `ateng.cloud.gateway.security.ws-ticket.allowed-origins` | `List<String>` | `[]` | WS 短票据握手防 CSWSH 跨站劫持允许的浏览器 `Origin` 白名单（核销前先行校验，非法直接 403 且不烧毁合法票据） |
| `ateng.cloud.gateway.security.ws-ticket.allow-untyped-ticket-on-non-default-login-type` | `boolean` | `false` | 是否允许不含 `loginType` 的纯字符串短票据在非默认账号体系（如 `admin`）WS 路径核销（默认 `false` 防跨体系越权） |
| `ateng.cloud.gateway.security-headers.enabled` | `boolean` | `true` | 是否启用 OWASP 等保三级安全响应头注入、CORS 去重与 `Access-Control-Expose-Headers` 合并 |
| `ateng.cloud.gateway.security-headers.content-type-options` | `String` | `nosniff` | 防 MIME 类型嗅探 `X-Content-Type-Options` 标头值 |
| `ateng.cloud.gateway.security-headers.frame-options` | `String` | `SAMEORIGIN` | 防点击劫持 `X-Frame-Options` 标头值 |
| `ateng.cloud.gateway.security-headers.xss-protection` | `String` | `0` | 现代 OWASP 基线 `X-XSS-Protection` 标头值（禁用废弃易触发侧信道的 XSS Auditor） |
| `ateng.cloud.gateway.security-headers.hsts` | `String` | `max-age=31536000; includeSubDomains` | 强制安全传输 `Strict-Transport-Security` 标头值 |
| `ateng.cloud.gateway.security-headers.hsts-https-only` | `boolean` | `true` | 遵循 RFC 6797 §7.2 仅在 HTTPS 安全连接（或可信反代 `X-Forwarded-Proto: https`）下发 HSTS |
| `ateng.cloud.gateway.security-headers.referrer-policy` | `String` | `strict-origin-when-cross-origin` | 来源跳转策略 `Referrer-Policy` 标头值 |
| `ateng.cloud.gateway.security-headers.content-security-policy` / `permissions-policy` | `String` | `null` | 可选现代内容安全策略 `Content-Security-Policy` 与浏览器权限策略 `Permissions-Policy` |
| `ateng.cloud.gateway.security-headers.cross-origin-opener-policy` / `cross-origin-resource-policy` / `cross-origin-embedder-policy` | `String` | `null` | 可选现代跨源隔离响应头（`COOP`/`CORP`/`COEP`） |
| `ateng.cloud.gateway.security-headers.remove-server-header` / `remove-powered-by-header` | `boolean` | `true` / `true` | 出站主动擦除 `Server` 与 `X-Powered-By` 服务端技术栈指纹头 |
| `ateng.cloud.gateway.security-headers.sse-anti-buffering-enabled` | `boolean` | `true` | 是否为 `text/event-stream` 流式响应自动补全 `X-Accel-Buffering: no` 与 `Cache-Control: no-cache, no-transform`（不覆盖下游显式设置） |
| `ateng.cloud.gateway.dynamic-route.enabled` | `boolean` | `true` | 是否启用 Nacos 与主配置双轨动态路由热更监听 |
| `ateng.cloud.gateway.dynamic-route.data-id` | `String` | `gateway-routes.json` | 独立动态路由配置在 Nacos 中的 Data ID |
| `ateng.cloud.gateway.dynamic-route.group` | `String` | `DEFAULT_GROUP` | 独立动态路由配置在 Nacos 中的配置分组 Group |
| `ateng.cloud.gateway.dynamic-route.timeout` | `Duration` | `5s` | 启动期从 Nacos 拉取初始动态路由定义的超时时限 |
| `ateng.cloud.gateway.dynamic-route.allow-empty-routes` | `boolean` | `false` | 是否允许推送空数组 `[]` 清空已生效路由表（默认 `false` 防止运维误操作清空全网路由） |
| `ateng.cloud.gateway.dynamic-route.max-content-size` | `DataSize` | `2MB` | 单次 Nacos 动态路由 JSON 报文最大允许体积上限 |
| `ateng.cloud.gateway.dynamic-route.max-route-count` | `int` | `1000` | 单次动态路由表允许的最大路由条数上限 |
| `ateng.cloud.gateway.dynamic-route.allowed-uri-schemes` | `List<String>` | `["lb", "http", "https", "ws", "wss", "forward", "no"]` | 动态路由目标 URI 允许的协议 Scheme 白名单（阻断 `file`/`gopher`/`ldap` 等 SSRF 协议） |
| `ateng.cloud.gateway.dynamic-route.validate-factory-names` | `boolean` | `true` | 是否在动态路由刷新前校验声明的 Predicate / Filter 工厂在当前容器中真实存在 |
| `ateng.cloud.gateway.dynamic-route.reject-raw-retry-filter` | `boolean` | `false` | 是否直接拒收使用原生 `Retry` 过滤器的动态路由（默认 `false` 记录高危 WARN；设为 `true` 强制改用 `AtengRetry`） |
| `ateng.cloud.gateway.traffic.enabled` | `boolean` | `true` | 是否启用全链路流量染色标签解析与金丝雀灰度路由 |
| `ateng.cloud.gateway.traffic.fallback-to-default` | `boolean` | `true` | 灰度实例全部下线时是否自动平滑降级调度至基线默认实例 |
| `ateng.cloud.gateway.traffic.cache-ttl` | `Duration` | `3s` | 客户端负载均衡实例列表本地缓存 TTL（父容器 BPP 自动对齐，尊重显式 `spring.cloud.loadbalancer.cache.ttl`） |
| `ateng.cloud.gateway.traffic.zone` | `String` | `null` | 当前网关节点所属机房/可用区标识（非空时映射为 `spring.cloud.loadbalancer.zone` 实现同机房亲和） |
| `ateng.cloud.gateway.traffic.allow-inbound-tag` | `boolean` | `true` | 是否允许从公网请求头/Query 读取入站染色标签（设为 `false` 仅允许内部 SPI 染色） |
| `ateng.cloud.gateway.traffic.allowed-tags` | `List<String>` | `[]` | 允许放行的染色标签白名单（为空时不限白名单，仅执行安全字符集校验） |
| `ateng.cloud.gateway.traffic.invalid-tag-policy` | `GatewayTrafficInvalidTagPolicy` | `STRIP` | 非法或未命中白名单标签的处理策略：`STRIP`（静默剥离走基线）或 `REJECT`（返回 400） |
| `ateng.cloud.gateway.tenant.enabled` | `boolean` | `true` | 是否启用多租户入站解析与防越权跨越隔离过滤器 |
| `ateng.cloud.gateway.tenant.allow-header` | `boolean` | `false` | 未登录开放/白名单请求是否允许读取入站 `X-Tenant-Id`（默认严格禁止，已登录态始终以令牌内 `tenantId` 为准） |
| `ateng.cloud.gateway.tenant.allow-header-paths` | `List<String>` | `[]` | 仅对指定 Ant 路径白名单的未登录流量受控放行入站 `X-Tenant-Id`，与 `allow-header` 取并集且仅在 `tenant.enabled=true` 时联动免剥离；命中后强制校验格式与多值冲突 |
| `ateng.cloud.gateway.tenant.header-name` | `String` | `X-Tenant-Id` | 向下游微服务传递多租户标识的 HTTP 标头名称 |
| `ateng.cloud.gateway.tenant.allow-super-admin-switch` | `boolean` | `false` | 是否允许平台超级管理员通过请求头受控临时切换目标租户上下文（默认严格关闭） |
| `ateng.cloud.gateway.tenant.platform-tenant-ids` | `List<String>` | `[]` | 允许执行跨租户切换的平台租户白名单（非空时须同时命中平台租户与超管身份） |
| `ateng.cloud.gateway.tenant.fail-closed-when-platform-tenants-empty` | `boolean` | `true` | 当开启超管切租户但 `platform-tenant-ids` 为空且未注册自定义 `GatewayTenantSwitchValidator` 时默认 Fail-Closed 拒绝切换 |
| `ateng.cloud.gateway.tenant.switch-validate-timeout` | `Duration` | `3s` | 调用自定义响应式 `GatewayTenantSwitchValidator` SPI 的单次超时上限 |
| `ateng.cloud.gateway.tenant.super-admin-roles` | `List<String>` | `["super_admin"]` | 判定为超级管理员的专属角色编码列表（收口移除宽泛 `admin` 降低误提权风险） |
| `ateng.cloud.gateway.tenant.super-admin-permissions` | `List<String>` | `["*", "*:*:*"]` | 判定为超级管理员的通配权限编码列表 |
| `ateng.cloud.gateway.sign.enabled` | `boolean` | `false` | 是否启用开放接口数字签名与防重放守卫 |
| `ateng.cloud.gateway.sign.canonical-mode` | `GatewaySignCanonicalMode` | `LEGACY` | 待签串规范协议模式：`LEGACY`、`STANDARD`（6 行）或 `STANDARD_V2`（8 行含 `appId` + RFC 3986 Query，与 `ateng-boot-web` 字节级对齐） |
| `ateng.cloud.gateway.sign.algorithm` | `GatewaySignAlgorithm` | `HMAC_SHA256` | 数字签名与验签算法套件：`HMAC_SHA256`、`RSA` 或国密 `SM2` |
| `ateng.cloud.gateway.sign.sign-response` | `boolean` | `false` | 是否对出站正常响应计算 SHA-256 摘要并回写 `X-Signature`/`X-Timestamp`/`X-Nonce`（转发前自动协商 `Accept-Encoding: identity`） |
| `ateng.cloud.gateway.sign.sign-error-response` | `boolean` | `false` | 开启出站加签时，是否同时对 HTTP 状态码 `>= 400` 的错误响应执行加签 |
| `ateng.cloud.gateway.sign.app-id` | `String` | `null` | 缺省应用标识（默认 `null`，未传 `X-App-Id` 直接返回 401；配置后当 `allow-default-app-id-fallback=true` 时缺头回退该值） |
| `ateng.cloud.gateway.sign.allow-default-app-id-fallback` | `boolean` | `true` | 缺失应用标识头时是否允许回退至默认 `app-id`（严格模式设为 `false` 强制返回 401） |
| `ateng.cloud.gateway.sign.body-enabled` | `boolean` | `false` | `LEGACY` 模式下是否对写请求及带体 `DELETE` 计算 SHA-256 摘要（`STANDARD`/`STANDARD_V2` 模式默认自动计算） |
| `ateng.cloud.gateway.sign.max-body-size` | `DataSize` | `2MB` | 允许有界缓存并计算 SHA-256 摘要加签的最大请求/响应体容量（含无 `Content-Length` Chunked 流防护） |
| `ateng.cloud.gateway.sign.timestamp-threshold` | `Duration` | `5m` | 请求 `X-Timestamp` 允许的最大过去时间偏差窗口 |
| `ateng.cloud.gateway.sign.future-timestamp-skew` | `Duration` | `30s` | 请求 `X-Timestamp` 允许的最大未来时钟超前容忍窗口（防长期预签攻击） |
| `ateng.cloud.gateway.sign.nonce-max-capacity` | `int` | `100000` | 单调时钟最小堆内存 Nonce 防重放校验器最大容量上限（满载 $O(1)$ 执行 `Fail-Closed` 拒绝，防 OOM） |
| `ateng.cloud.gateway.sign.nonce-prefix` | `String` | `ateng:gateway:sign:nonce:` | 分布式 Redis Nonce 防重放缓存键前缀（按 `<prefix><appId>:<nonce>` 安全编码隔离存储） |
| `ateng.cloud.gateway.sign.nonce-redis-timeout` | `Duration` | `3s` | 分布式 Redis Nonce 校验单次调用超时上限 |
| `ateng.cloud.gateway.sign.nonce-fail-open` | `boolean` | `false` | Redis 存储异常或超时时是否降级放行；默认 `false` 严格 `Fail-Closed` 阻断返回 HTTP 503 |
| `ateng.cloud.gateway.sign.async-verify-enabled` | `boolean` | `true` | 是否在 Netty EventLoop 上将高耗时 RSA/SM2 验签与回签卸载至 `boundedElastic` 线程池 |
| `ateng.cloud.gateway.sign.secret-key` / `public-key` / `private-key` | `String` | `null` | 通用签名对称密钥 / 验签公钥 / 出站加签私钥（兼容算法专属键缺失兜底） |
| `ateng.cloud.gateway.sign.rsa-public-key` / `rsa-private-key` / `sm2-public-key` / `sm2-private-key` | `String` | `null` | RSA 与国密 SM2 算法专属入站验签公钥与出站加签私钥 |
| `ateng.cloud.gateway.sign.apps.<appId>.*` | `Map<String, SignAppProperties>` | `{}` | 多应用独立映射（支持主/备双密钥平滑轮转 `secondary-secret-key`/`secondary-rsa-public-key`/`secondary-sm2-public-key`、有效期 `expire-at`、`enabled`、`tenant-id`、`ip-whitelist`、`allowed-paths` 与 `trusted-headers`） |
| `ateng.cloud.gateway.sign.header-app-id` / `header-timestamp` / `header-nonce` / `header-signature` | `String` | `X-App-Id` / `X-Timestamp` / `X-Nonce` / `X-Signature` | 签名协议四个 HTTP 标头自定义名称 |
| `ateng.cloud.gateway.sign.include-paths` | `List<String>` | `[]` | 需强制执行签名校验的路径匹配规则（支持 AntPath；为空则匹配除排除项外的全部请求） |
| `ateng.cloud.gateway.sign.exclude-paths` | `List<String>` | `[]` | 签名校验排除放行路径列表（支持 AntPath） |
| `ateng.cloud.gateway.sign.trusted-app-id-header` | `String` | `null` | 验签通过后向下游透传受信任应用标识的请求头名称（禁止与 `header-app-id` 同名） |
| `ateng.cloud.gateway.sign.trusted-tenant-id-header` | `String` | `X-Tenant-Id` | 验签通过后向下游透传应用归属租户标识的请求头名称（同步锁定 `ATTR_TENANT_LOCKED=true`） |
| `ateng.cloud.gateway.sign.trusted-headers` | `List<String>` | `[]` | 需在边缘先剥离清洗、验签通过后再由上下文钩子受控注入的额外下游受信标头名列表 |
| `ateng.cloud.gateway.crypto.enabled` | `boolean` | `false` | 是否启用边缘 API 混合加解密全局过滤器（`ORDER_CRYPTO = -95`，默认关闭零侵入） |
| `ateng.cloud.gateway.crypto.algorithm` | `GatewayCryptoAlgorithm` | `RSA_AES_GCM` | 默认混合加解密算法套件：`RSA_AES_GCM` 或国密 `SM2_SM4_GCM` |
| `ateng.cloud.gateway.crypto.allow-client-algorithm-override` | `boolean` | `false` | 是否允许客户端通过 `X-Encrypt-Alg` 请求头覆写服务端配置的算法套件（默认 `false` 防算法降级） |
| `ateng.cloud.gateway.crypto.response-key-mode` | `GatewayCryptoResponseKeyMode` | `CLIENT_PUBLIC_KEY` | 出站响应加密密钥模式：`CLIENT_PUBLIC_KEY` 或 `REQUEST_SESSION_KEY`（SPA 会话密钥握手） |
| `ateng.cloud.gateway.crypto.app-id` | `String` | `default` | 缺失 `X-App-Id` 时用于构造 AAD 与密钥查询的缺省应用标识 |
| `ateng.cloud.gateway.crypto.active-key-id` | `String` | `v1` | 当前默认激活密钥版本号（响应头与未指定 `X-Key-Id` 时回退使用） |
| `ateng.cloud.gateway.crypto.max-body-size` | `DataSize` | `2MB` | 单次加解密请求体与响应体最大允许内存容量阈值（超限返回 HTTP 413） |
| `ateng.cloud.gateway.crypto.aad-mode` | `GatewayCryptoAadMode` | `NONE` | AEAD 关联认证数据绑定模式：`NONE`、`STANDARD`（`appId\|keyId\|algorithm`）或 `STRICT`（`v2:<len>:<val>;` 定长前缀绑定方向/方法/路径/应用/版本/算法） |
| `ateng.cloud.gateway.crypto.bind-aad` | `boolean` | `false` | 兼容旧开关（置 `true` 且 `aad-mode=NONE` 时自动映射为 `STANDARD`） |
| `ateng.cloud.gateway.crypto.hkdf-direction-key-enabled` | `boolean` | `false` | `REQUEST_SESSION_KEY` 模式下是否启用 HKDF-SHA256 / HKDF-SM3 派生独立请求/响应方向子密钥 |
| `ateng.cloud.gateway.crypto.decrypt-enabled` / `encrypt-enabled` | `boolean` | `true` / `true` | 入站解密与出站加密独立方向开关 |
| `ateng.cloud.gateway.crypto.required` | `boolean` | `true` | 是否强制要求入站报文携带有效加密载荷与信封标头（`false` 时半残加密头仍强制 400） |
| `ateng.cloud.gateway.crypto.encrypt-error` | `boolean` | `false` | 是否对 HTTP 状态码 `>= 400` 的异常响应执行加密（默认明文返回便于诊断） |
| `ateng.cloud.gateway.crypto.encrypt-empty-response` | `boolean` | `true` | 是否对空体可加密响应执行加密信封封装（置 `false` 兼容旧版空体直通） |
| `ateng.cloud.gateway.crypto.strip-crypto-headers` | `boolean` | `true` | 入站处理完成后是否剥离 `X-Encrypt-Key`/`X-Encrypt-Iv`/`X-Key-Id`/`X-Encrypt-Alg` 再透传下游（保留 `X-App-Id`） |
| `ateng.cloud.gateway.crypto.async-crypto-enabled` | `boolean` | `true` | 是否在 Netty EventLoop 上将 RSA/SM2 与软国密加解密 CPU 运算卸载至 `boundedElastic` |
| `ateng.cloud.gateway.crypto.include-paths` / `exclude-paths` | `List<String>` | `[]` / `[]` | 加解密生效路径与排除路径列表（支持 AntPath） |
| `ateng.cloud.gateway.crypto.decrypt-include-paths` / `encrypt-include-paths` | `List<String>` | `[]` / `[]` | 细粒度拆分仅需入站解密或仅需出站加密的路径匹配列表 |
| `ateng.cloud.gateway.crypto.server-private-key` / `client-public-key` / `rsa-*` / `sm2-*` | `String` | `null` | 顶层默认服务端解密私钥与客户端加密公钥（未配置 `apps`/`keys` 时生效） |
| `ateng.cloud.gateway.crypto.keys.<keyId>.*` | `Map<String, CryptoKeyVersionProperties>` | `{}` | 全局多版本密钥轮转字典（单版本内 `enabled` 默认 `true`） |
| `ateng.cloud.gateway.crypto.apps.<appId>.*` | `Map<String, CryptoAppProperties>` | `{}` | 多应用强隔离密钥域（支持单应用 `enabled`、`active-key-id` 与独立 `keys.<keyId>.*`，杜绝跨应用串钥） |
| `ateng.cloud.gateway.crypto.header-app-id` / `header-encrypt-key` / `header-encrypt-iv` / `header-key-id` / `header-encrypt-alg` | `String` | `X-App-Id` / `X-Encrypt-Key` / `X-Encrypt-Iv` / `X-Key-Id` / `X-Encrypt-Alg` | 边缘加解密五个 HTTP 信封标头自定义名称 |
| `ateng.cloud.gateway.rate-limiter.enabled` | `boolean` | `true` | 是否启用分布式多维限流 `KeyResolver` 与 429/空键 403 响应统一转译过滤器 |
| `ateng.cloud.gateway.rate-limiter.header-name` | `String` | `X-App-Key` | `headerKeyResolver` 优先读取的 HTTP 请求头名称 |
| `ateng.cloud.gateway.rate-limiter.header-fallback-names` | `List<String>` | `[]` | 主请求头缺失时的备选候选请求头列表 |
| `ateng.cloud.gateway.rate-limiter.header-include-path` | `boolean` | `false` | 请求头限流键是否追加归一化请求路径（`false`: 仅 `Header`；`true`: `Header + ":" + Path`） |
| `ateng.cloud.gateway.rate-limiter.header-fallback-to-ip` | `boolean` | `true` | 缺失有效请求头时是否安全降级至客户端真实 IP 限流键 |
| `ateng.cloud.gateway.rate-limiter.normalize-api-path` | `boolean` | `true` | `apiKeyResolver` 是否自动将纯数字/UUID/长 Hex 动态路径段归一化为 `:id` 防 Redis 键爆炸 |
| `ateng.cloud.gateway.rate-limiter.max-key-length` | `int` | `128` | 限流键最大允许长度（超长按前缀 + SHA-256 自动折叠，最小值 `16`） |
| `ateng.cloud.gateway.rate-limiter.retry-after` | `Duration` | `1s` | 网关触发 HTTP 429 限流时自动写入的 `Retry-After` 等待时长（须至少 1s） |
| `ateng.cloud.gateway.openapi.enabled` | `boolean` | `true` | 是否启用 OpenAPI / Swagger 文档入口重写与四模安全守卫 |
| `ateng.cloud.gateway.openapi.path` | `String` | `/docs` | 聚合接口文档统一友好入口路径（访问时重定向至 `target-path`） |
| `ateng.cloud.gateway.openapi.target-path` | `String` | `/swagger-ui.html` | 文档入口重定向的目标 UI 地址 |
| `ateng.cloud.gateway.openapi.guard-mode` | `GuardMode` | `DISABLED` | 文档安全模式：**默认 `DISABLED`（生产零暴露 404 关闭）**，按需可切 `BASIC`、`SA_TOKEN`、`PUBLIC` |
| `ateng.cloud.gateway.openapi.login-type` | `String` | `null` | `SA_TOKEN` 守卫模式下绑定的账号体系标识（为空时按路径映射或回退 `default-login-type`） |
| `ateng.cloud.gateway.openapi.strip-basic-authorization-header` | `boolean` | `true` | `BASIC` 认证通过后是否物理剥离 `Authorization: Basic ...` 防凭据泄露至下游 |
| `ateng.cloud.gateway.openapi.required-role` | `String` | `null` | `SA_TOKEN` 模式下要求持有的角色编码 |
| `ateng.cloud.gateway.openapi.required-permission` | `String` | `null` | `SA_TOKEN` 模式下要求持有的权限编码 |
| `ateng.cloud.gateway.openapi.basic-auth.username` / `password` | `String` | `null` / `null` | `BASIC` 模式 HTTP Basic 认证用户名与密码（`guard-mode=BASIC` 时启动期强校验必填，严禁内置弱默认密码） |
| `ateng.cloud.gateway.access-log.enabled` | `boolean` | `false` | 是否启用无阻塞响应式 `[ACCESS]` 访问审计与慢请求告警 |
| `ateng.cloud.gateway.access-log.slow-threshold` | `Duration` | `3s` | 触发 WARN 级慢请求日志打印的耗时阈值 |
| `ateng.cloud.gateway.access-log.exclude-paths` | `List<String>` | `["/actuator/**", "/favicon.ico"]` | 跳过访问审计日志记录的 Ant 风格路径列表 |
| `ateng.cloud.gateway.access-log.include-query` | `boolean` | `false` | 是否在访问日志中打印 URL Query 参数（自动触发脱敏与截断护栏） |
| `ateng.cloud.gateway.access-log.max-query-length` | `int` | `256` | 访问审计中 Query 字符串最大保留长度（超长保护代理对安全截断并追加 `...(truncated)`） |
| `ateng.cloud.gateway.access-log.include-user-agent` | `boolean` | `false` | 是否在访问日志中附加经 CRLF 清洗与 128 字符截断的 `User-Agent` 摘要 |
| `ateng.cloud.gateway.access-log.mask-keys` | `List<String>` | `[]` | 除内置敏感词、复合词根与自动收集的 Sa-Token / WS 票据参数名外额外追加的 Query 脱敏参数名列表 |
| `ateng.cloud.gateway.metrics.enabled` | `boolean` | `true` | 是否向类路径中的 Micrometer `MeterRegistry` 注册低基数网关观测指标 |
| `ateng.cloud.gateway.health.enabled` | `boolean` | `true` | 是否注册响应式 `GatewayHealthIndicator`（`/actuator/health` 暴露 `atengGateway` 组件） |
| `ateng.cloud.gateway.health.down-on-route-degraded` | `boolean` | `false` | 动态路由刷新失败但旧快照仍保活时是否上报 `DOWN`（默认 `false` 保持 `UP + degraded=true` 防 K8s 误摘除） |
| `ateng.cloud.gateway.endpoint.enabled` | `boolean` | `true` | 是否注册网关六维全景运维诊断 Actuator 端点 (`GatewayPanoramaEndpoint`) |
| `ateng.cloud.gateway.endpoint.hyphenated-path` | `boolean` | `false` | 是否通过 Actuator 原生 `PathMapper` 将 `/actuator/atengGateway` 重映射为 `/actuator/ateng-gateway` |
| `ateng.cloud.gateway.cors.enabled` | `boolean` | `true` | 是否启用动态路径级 CORS 来源校验 `WebFilter`（仅在存在自定义 Provider 或 `rules` 时激活） |
| `ateng.cloud.gateway.cors.fail-closed-on-error` | `boolean` | `true` | 动态 CORS 解析器异常或超时时是否 Fail-Closed 阻断（`true` 返 `503`；`false` 告警退让，绝不放通 `*`） |
| `ateng.cloud.gateway.cors.resolve-timeout` | `Duration` | `3s` | 单次响应式 CORS 策略解析的最大等待超时上限 |
| `ateng.cloud.gateway.cors.default-max-age` | `Duration` | `1h` | 预检响应缓存默认时长（当策略未单独指定 `max-age` 时生效） |
| `ateng.cloud.gateway.cors.allowed-custom-schemes` | `List<String>` | `[]` | 允许放行的非 `http`/`https` 自定义安全 Origin 协议名列表（Opt-in 顶层全局上限，填纯 RFC 3986 协议名如 `tauri`、`capacitor`、`app`；23 项永久危险协议黑名单不可绕过） |
| `ateng.cloud.gateway.cors.rules` | `List<CorsRuleProperties>` | `[]` | 低优先级兜底声明式动态路径 CORS 规则列表（支持 `path-patterns`、`public-read-only`、`allowed-origins`、`allowed-methods`、`allowed-headers`、`exposed-headers`、`allow-credentials`、`max-age`） |

---

## 1. 模块定位与 Maven 坐标

`ateng-cloud-gateway` 是 `ateng-cloud` 分布式微服务套件中的南北向统一公网流量接入网关构件，依赖版本由 `ateng-cloud-bom` 统一锁定，下游网关工程引入时无需声明 `<version>`：

```xml
<!-- 核心必选：WebFlux 响应式 API 网关治理底座 -->
<dependency>
    <groupId>io.github.atengk</groupId>
    <artifactId>ateng-cloud-gateway</artifactId>
</dependency>

<!-- 按需可选：Nacos 动态路由与服务发现 -->
<dependency>
    <groupId>io.github.atengk</groupId>
    <artifactId>ateng-cloud-nacos</artifactId>
</dependency>

<!-- 按需可选：Redis 分布式令牌桶限流支持 -->
<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-data-redis-reactive</artifactId>
</dependency>

<!-- 按需可选：/actuator/atengGateway 全景只读诊断端点 -->
<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-actuator</artifactId>
</dependency>
```

> [!CAUTION]
> **网关响应式物理隔离红线（ADR-0006）**：`ateng-cloud-gateway` 基于 Spring WebFlux 与 Netty 事件循环驱动，**100% 严禁引入 `ateng-boot-web`、`spring-boot-starter-web` 或任何阻塞式 Servlet / Tomcat 依赖**；若引入阻塞驱动或阻塞调用，将会占满 Netty EventLoop 导致整网假死或自动装配失效。

---

## 2. 核心架构与设计不变量

面对公网恶意伪造内部标头、高并发大报文击穿 Netty 堆外内存、写请求重试引发重复落库雪崩、滚动发布路由缓存滞后、开放接口重放篡改以及传输报文防窃听等生产级痛点，`ateng-cloud-gateway` 在请求全生命周期中确立以下七项刚性不变量与全链路处理拓扑：

1. **零信任入站清洗与 `Same-Token` 闭环**：入站最前端无条件剥离伪造内部标头，集中完成 Sa-Token 鉴权后由网关重注权威身份并签发 `Same-Token`；下游微服务默认强校验 `Same-Token`，彻底阻断绕过网关的内网直连流量。
2. **2MB 内存护栏与 S3 预签名旁路**：全局锁定 `max-in-memory-size: 2MB`（同步约束加签与加解密 Body 缓存上限），超限直断 HTTP 413；大文件严禁流经网关中转，统一通过 `ateng-boot-storage` 签发 S3 预签名 URL 直传。
3. **写操作与 5xx 绝对禁重试防雪崩**：`AtengRetryGatewayFilterFactory` 强制清空 `statuses` 与 `series`（移除 Spring Cloud Gateway 默认的 `SERVER_ERROR` 重试），写入请求及已建立连接返回 5xx/读超时一律零重试，仅允许 `GET`/`HEAD` 在 `ConnectException`/`ConnectTimeoutException` 时弹性重试 1 次。
4. **响应式分布式与有界内存 `Fail-Closed` 防重放**：支持 Redis 分布式原子 `SET NX EX` 与有界内存窗口（`nonce-max-capacity=100000`）双模式；Redis 异常（默认 `nonce-fail-open=false`）或内存满载均严格 `Fail-Closed` 阻断，严禁无界增长 OOM 或静默放水。
5. **物理 Encrypt-then-Sign 与混合加解密密钥安全闭环**：`GatewaySignGuardFilter (-101)` 与 `GatewayCryptoFilter (-95)` 严格串联为“入站先验密文签名后解密、出站先加密后回签”秩序；支持 `RSA_AES_GCM`、`SM2_SM4_GCM`、AAD 防替换、多版本密钥轮转及 SPA `REQUEST_SESSION_KEY` 会话密钥握手，并在请求终结 `doFinally` 中强制清零临时会话密钥。
6. **确定性堆外内存回收（Deterministic Buffer Release）**：无论是 Body 验签/解密提前熔断，还是 `GatewayRateLimitResponseFilter` 拦截 429 改写响应，均显式消费并释放底层 Netty `DataBuffer`，防止池化直接内存泄漏。
7. **双轨路由防 Pinning 并发模型**：`GatewayRouteRefreshListener` 与 `NacosRouteDefinitionRepository` 使用 `ReentrantLock` 守护快照原子替换，并将持久化 IO 卸载至 `Schedulers.boundedElastic()`，兼容 JDK 21+ 虚拟线程运行时。

```mermaid
flowchart TD
    Client["公网客户端 / OpenAPI / SPA / WS 调用方"] --> NettyCodec["Netty WebFlux 接收层 (2MB 护栏 / 连接池空闲驱逐 / 超限 413)"]
    NettyCodec --> W0["WebFilter +0: GatewaySecurityHeadersFilter (OWASP 现代头 / HTTPS HSTS / 擦除指纹 / CORS 去重)"]
    W0 --> W1["WebFilter +1: GatewayTraceFilter (OTel Span 协同 / 严格 W3C traceparent / 单值归一)"]
    W1 --> W2["WebFilter +2: GatewayAccessLogFilter (全量 4xx/5xx/cancel 审计 / 脱敏截断 / Metrics)"]
    W2 --> W3["WebFilter +3: GatewayPathValidationFilter (RFC 3986 规范化 / 防穿越与多层编码 400)"]
    W3 --> W4["WebFilter +4: GatewayClientIpFilter (可信 CIDR 代理鉴权 / XFF 单值清洗)"]
    W4 --> W5["WebFilter +5: GatewayIpFilter (Reactive/Sync IP-CIDR 黑白名单 403/503)"]
    W5 --> W6["WebFilter +6: GatewayHeaderSanitizeFilter (剥离伪造内部受信标头 / 重注 X-Gateway-Caller)"]
    W6 --> W7["WebFilter +7: GatewayDynamicCorsWebFilter (动态路径 CORS 预检 200 / 拒止 403/503)"]
    W7 --> W8["WebFilter +8: OpenApiGuardFilter (/docs 默认 DISABLED 404 / BASIC / SA_TOKEN)"]

    W8 --> RouteMatch["Spring Cloud Gateway 路由匹配 (Nacos 同 ID 遮蔽主 YAML)"]
    RouteMatch --> SignGuard{"GlobalFilter -101: GatewaySignGuardFilter (sign.enabled=true?)"}
    SignGuard -- "验签失败/超时/重放 -> 401; 应用禁用过期 -> 403; Redis 故障 -> 503" --> FailSign["Fail-Closed Result JSON"]
    SignGuard -- "密文验签通过 (先验后消 Nonce) 或跳过" --> SaToken["GlobalFilter -100: SaTokenGatewayFilter (多账号鉴权 / RFC 6455 WS 换票 / Same-Token)"]

    SaToken --> CryptoGuard{"GlobalFilter -95: GatewayCryptoFilter (crypto.enabled=true?)"}
    CryptoGuard -- "密钥/AAD/算法降级/半残头 -> 400; 超限 -> 413" --> FailCrypto["Fail-Closed Result JSON"]
    CryptoGuard -- "解密完成 (STRICT AAD + HKDF + identity) 或流式/WS 放行" --> Tenant["GlobalFilter -90: GatewayTenantFilter (鉴权/签名锁定租户 / 受控超管切换)"]

    Tenant --> TrafficTag["GlobalFilter -80: GatewayTrafficTagFilter (白名单 STRIP/REJECT + Reactor Context)"]
    TrafficTag --> RateLimit["GlobalFilter -20: GatewayRateLimitResponseFilter (网关 429/空键 403 转译)"]

    RateLimit --> LBChain["复合负载均衡链 (Discovery -> Caching 3s -> NonHttpDubbo -> RoutableHealth -> Gray -> Zone -> NacosWarmup)"]
    LBChain --> RetryGuard{"AtengRetryGatewayFilterFactory: GET/HEAD 建连异常?"}
    RetryGuard -- "是 (记录失败实例避让)" --> RetryOnce["跨节点受控重试 1 次"]
    RetryGuard -- "否 (写操作 / 5xx / 读超时 / retries=0)" --> ForwardDownstream["路由转发至下游微服务"]
    RetryOnce --> ForwardDownstream

    ForwardDownstream -. "异常信号 (NotFound 脱敏 / 401 / 403 / 502 / 503 / Sentinel / Resilience4j)" .-> GlobalEx["GatewayGlobalExceptionHandler (-2): 状态对齐 Result JSON + globalcors 兜底"]
```

---

## 3. 边缘安全防卫与零信任身份鉴权

### 3.1 Sa-Token 集中鉴权、`Same-Token` 防穿透与多租户安全入站解析

**① 本节专属 YAML 配置 (`application.yml`)**：

```yaml
ateng:
  cloud:
    gateway:
      security:
        enabled: true
        sa-token-enabled: true
        same-token-enabled: true # 鉴权及白名单路由出站自动签发 Same-Token
        sa-token-redis-dao-enabled: true # 自动装配跨进程 Redis SaTokenDao（需引入 spring-boot-starter-data-redis[-reactive]）
        sa-token-redis-timeout: 3s # 响应式 ReactiveGatewaySaTokenRedisDao 回退调用超时上限
        default-login-type: login # 未命中 login-type-mappings 时的默认账号体系
        composite-login-id-enabled: true # 缺少 login_user 时受控解包 {tenantId}_{userId} 复合主键
        login-type-mappings:
          admin:
            - "/api/admin/**"
          member:
            - "/api/app/**"
        exclude-paths:
          - "/api/auth/login"
          - "/api/auth/inspect-context"
          - "/api/auth/logout"
          - "/api/admin/login"
          - "/api/admin/public/**"
          - "/api/app/login"
        anonymous-only-paths:
          - "/api/auth/anonymous-screen"
          - "/api/open/**"
      tenant:
        enabled: true
        allow-header: false # 默认严格禁止未登录请求透传外部 X-Tenant-Id
        allow-header-paths: [] # 可按需配置 Ant 路径白名单（如 ["/app/**"]）仅对消费端匿名流量受控放行
        header-name: X-Tenant-Id
        allow-super-admin-switch: false # 默认关闭；开启后仅平台超级管理员经校验可切换目标租户
        platform-tenant-ids: [] # 非空时须同时命中超管角色与平台租户白名单（如 ["0"]）
        super-admin-roles: ["admin", "super_admin"]
        super-admin-permissions: ["*", "*:*:*"]

sa-token:
  token-name: satoken
  timeout: 86400
  same-token:
    # 生产环境统一通过环境变量或配置中心注入强密钥
    project-key: ${SA_SAME_TOKEN_KEY:YOUR_SAME_TOKEN_PROJECT_KEY}
```

**② 真实 Sample 场景 Java 代码（摘自 `sample-cloud-gateway` `GatewayAuthController` 与 `GatewayMultiAccountAuthController`）**：

```java
@RestController
@RequestMapping("/sample/cloud/gateway/auth")
public class GatewayMultiAccountAuthController {

    @GetMapping("/admin/login")
    public Mono<Result<AuthTokenVO>> adminLogin(
            @RequestParam(defaultValue = "1001") String userId,
            @RequestParam(defaultValue = "000000") String tenantId,
            @RequestParam(required = false) String runAsUserId,
            @RequestParam(required = false) String roles,
            ServerWebExchange exchange) {
        return Mono.fromCallable(() -> SaReactorSyncHolder.setContext(exchange, () -> {
            StpLogic adminLogic = SaTokenGatewayFilter.getOrCreateStpLogic("admin");
            adminLogic.login(tenantId + "_" + userId);

            Map<String, Object> loginUserPayload = new LinkedHashMap<>();
            loginUserPayload.put("userId", userId);
            loginUserPayload.put("tenantId", tenantId);
            loginUserPayload.put("userType", "admin");
            if (StringUtils.hasText(roles)) {
                loginUserPayload.put("roles", Arrays.stream(roles.split(",")).map(String::trim).toList());
            }

            SaSession session = adminLogic.getSession();
            session.set("login_user", JsonUtil.toJsonString(loginUserPayload));
            if (StringUtils.hasText(runAsUserId)) {
                session.set("switch_target_user_id", runAsUserId.trim());
            }

            SaTokenInfo tokenInfo = adminLogic.getTokenInfo();
            return Result.success(new AuthTokenVO(
                    tokenInfo.getTokenName(), tokenInfo.getTokenValue(),
                    userId, tenantId, tokenInfo.getTokenTimeout()
            ));
        }));
    }
}
```

```java
@RestController
@RequestMapping("/sample/cloud/gateway/auth")
public class GatewayAuthController {

    @GetMapping("/login")
    public Mono<Result<AuthTokenVO>> login(
            @RequestParam(defaultValue = "10001") String userId,
            @RequestParam(defaultValue = "tenant-888") String tenantId,
            ServerWebExchange exchange) {
        return Mono.fromCallable(() -> SaReactorSyncHolder.setContext(exchange, () -> {
            StpUtil.login(userId);
            StpUtil.getSession().set("tenantId", tenantId);
            StpUtil.getTokenSession().set("tenantId", tenantId);
            SaTokenInfo tokenInfo = StpUtil.getTokenInfo();
            AuthTokenVO tokenVO = new AuthTokenVO(
                    tokenInfo.getTokenName(),
                    tokenInfo.getTokenValue(),
                    userId,
                    tenantId,
                    tokenInfo.getTokenTimeout()
            );
            return Result.success(tokenVO);
        }));
    }

    @GetMapping("/user-info")
    public Mono<Result<UserInfoVO>> userInfo(ServerWebExchange exchange) {
        return Mono.fromCallable(() -> SaReactorSyncHolder.setContext(exchange, () -> {
            String userId = StpUtil.getLoginIdAsString();
            String tenantId = (String) StpUtil.getTokenSession().get("tenantId");
            return Result.success(new UserInfoVO(userId, tenantId, "ACTIVE"));
        }));
    }

    @GetMapping("/inspect-context")
    public Mono<Result<GatewaySecurityContextVO>> inspectContext(ServerHttpRequest request) {
        Map<String, String> headerMap = new HashMap<>();
        request.getHeaders().forEach((name, values) -> {
            if (values != null && !values.isEmpty()) {
                headerMap.put(name.toLowerCase(), values.get(0));
            }
        });
        GatewaySecurityContextVO contextVO = new GatewaySecurityContextVO(
                headerMap.get(GatewayConstants.X_TRACE_ID.toLowerCase()),
                headerMap.get(GatewayConstants.X_USER_ID.toLowerCase()),
                headerMap.get(GatewayConstants.X_TENANT_ID.toLowerCase()),
                headerMap.get(GatewayConstants.SAME_TOKEN.toLowerCase()),
                headerMap.get(GatewayConstants.X_TRAFFIC_TAG.toLowerCase()),
                headerMap.get("x-client-ip"),
                headerMap
        );
        return Mono.just(Result.success(contextVO));
    }

    @PostMapping("/logout")
    public Mono<Result<String>> logout(ServerWebExchange exchange) {
        return Mono.fromCallable(() -> SaReactorSyncHolder.setContext(exchange, () -> {
            if (StpUtil.isLogin()) {
                StpUtil.logout();
            }
            return Result.success("logout-success");
        }));
    }
}
```

**③ 核心机制与微服务边界防御说明**：

- **零信任内网闭环与多账号隔离**：`SaTokenGatewayFilter`（Order `-100`）先基于 `login-type-mappings`（采用 `AntPathMatcher.getPatternComparator` 最具体模式优先仲裁，未命中回退 `default-login-type`）确定目标账号体系并解析 `StpLogic`（优先复用 `SaManager` 已注册实例，未注册时使用 `ReentrantLock` 无 Pinning 懒加载注册 `<tokenName>-<loginType>`），跨账号凭据严格 401 零回退；校验通过后出站重注纯净 `X-User-Id` 并调用 `SaSameUtil.getToken()` 同步签发 `Same-Token`、`SAME_TOKEN` 与 `SA-SAME-TOKEN`（兼容 `ateng-boot-satoken` 原生 `@CheckSameToken`）；下游微服务强制开启 `sa-token.same-token.check=true`，未携带有效同源凭据的内网直连流量立即 Fail-Closed 401 阻断。
- **`LoginUser` 协议兼容与复合主键解包**：全兼容读取 Account Session 与 TokenSession 中的 `login_user` JSON 载荷（经 `ateng-boot-core` `JsonUtil` 解析）、`switch_target_user_id` 模拟态、`"tenantId"` 直接键值与 JWT `extra`；当缺少 `login_user` 且 `composite-login-id-enabled=true` 时受控按首个 `_` 解包 `{tenantId}_{userId}`，避免复合串原样透传下游；命中普通白名单路径（`exclude-paths`）亦同步解析目标 `loginType` 并按需提取已登录身份；命中纯匿名通道（`anonymous-only-paths`）则优先短路并强制跳过主会话提取（即使客户端顺带携带有效 Cookie/Token 亦不注入 `X-User-Id`/会话 `X-Tenant-Id`），同时保留上游签名过滤器写入的伙伴租户并正常签发 `Same-Token`。
- **SaReactorSyncHolder 响应桥接**：WebFlux 控制器内同步调用 `StpUtil` / `StpLogic` 时，必须使用 `SaReactorSyncHolder.setContext(exchange, ...)` 包裹并在单步回调结束时自动清理，防止跨请求 ThreadLocal 脏读。
- **多租户防越权、路径级匿名放行与超管受控切换不变量**：`GatewayTenantFilter`（Order `-90`）默认强制以已认证令牌会话绑定的 `tenantId` 覆盖一切外部入站租户头；面向未登录消费端多租户场景，可将 `allow-header` 保持 `false` 并仅配置 `allow-header-paths`（与 `allow-header` 取并集，基于 `rawPath` + 默认区分大小写 `AntPathMatcher` 匹配），`GatewayHeaderSanitizeFilter` 在 `tenant.enabled=true` 时联动免剥离命中路径的租户头，随后由 `GatewayTenantFilter` 对匿名放行流量执行严格防卫（纯空白剥离、控制字符/多值冲突/非法格式/超 64 位直接返回 `400 BusinessException`，同值重复与合法值清洗后单值双写 `ATTR_TENANT_ID` 与出站请求头），已登录流量与非命中路径绝对不受影响；仅当显式开启 `allow-super-admin-switch=true` 时，`GatewayHeaderSanitizeFilter` 先行暂存并物理剥离入站 `X-Tenant-Id`，鉴权确认平台租户白名单（`platform-tenant-ids`）与超管角色/权限后，由 `GatewayTenantFilter` 校验安全字符集格式与可选响应式 `GatewayTenantSwitchValidator` SPI 放行切换（普通用户与匿名流量仍 100% 锁死，若下游微服务亦挂载了 `ateng-boot-satoken` 拦截器，须同步开启 `sa-token.tenant.allow-super-admin-switch=true` 防止二次覆写）。

---

### 3.2 边缘标头清洗、可信代理倒推 IP、IP 黑白名单与路径穿越防卫

**① 本节专属 YAML 配置 (`application.yml`)**：

```yaml
ateng:
  cloud:
    gateway:
      security:
        path-validation-enabled: true
        header-sanitize-enabled: true
        # 默认同时物理剥离 X-User-Id / X-Tenant-Id / X-Ignore-Tenant / Same-Token / SA-SAME-TOKEN / TX_XID / X-Traffic-*
        client-ip-enabled: true
        trusted-proxy-count: 1 # 网关前仅部署 1 层 Nginx/SLB 时设为 1
        ip-filter-enabled: true
        ip-blacklist:
          - "192.168.100.1"
          - "10.99.0.0/16"
```

**② 真实 Sample 场景 Java 代码（摘自 `sample-cloud-gateway` `GatewaySecurityGuardController`）**：

```java
@RestController
@RequestMapping("/sample/cloud/gateway/security")
public class GatewaySecurityGuardController {

    @GetMapping("/ip-guard")
    public Mono<Result<PerimeterSecurityVO>> ipGuard(ServerHttpRequest request) {
        String clientIp = request.getHeaders().getFirst("X-Real-IP");
        return Mono.just(Result.success(new PerimeterSecurityVO(
                clientIp,
                request.getPath().value(),
                "IP_ALLOWED",
                Collections.emptyMap()
        )));
    }

    @GetMapping("/path-guard")
    public Mono<Result<PerimeterSecurityVO>> pathGuard(ServerHttpRequest request) {
        return Mono.just(Result.success(new PerimeterSecurityVO(
                null,
                request.getPath().value(),
                "PATH_NORMALIZED",
                Collections.emptyMap()
        )));
    }

    @GetMapping("/inspect-edge-headers")
    public Mono<Result<Map<String, String>>> inspectEdgeHeaders(ServerHttpRequest request) {
        Map<String, String> headerMap = new HashMap<>();
        request.getHeaders().forEach((name, values) -> {
            if (values != null && !values.isEmpty()) {
                headerMap.put(name.toLowerCase(), values.get(0));
            }
        });
        return Mono.just(Result.success(headerMap));
    }
}
```

**③ 核心机制与微服务边界防御说明**：

- **路径穿越 Fail-Fast 阻断**：`GatewayPathValidationFilter`（`WebFilter` 层 `HIGHEST_PRECEDENCE + 3`）通过 `GatewayPathNormalizer` 执行 RFC 3986 单层规范化并自动折叠 `///api///path` 为 `/api/path`，一旦发现 `..`、单点段 `/./`、反斜杠、矩阵参数 `;`、多层编码 `%25xx`、`%2e`/`%2f` 或 `\0` 空字节立即以 HTTP 400 Bad Request 拦截，并将规范结果写入共享属性 `ATTR_NORMALIZED_PATH`。
- **入站 `X-Trace-Id` 安全契约对齐与出站严格单值归一**：`GatewayTraceFilter` 对入站 `X-Trace-Id` 与 W3C `traceparent` 执行与下游微服务 `ateng-boot-web` `TraceFilter` 严格对齐的合法性校验（长度 `<= 64`、安全字符集 `[a-zA-Z0-9\-_.:]`），拦截超长、空白及 CRLF/头注入等非法值并自动重生成 32 位 UUID 覆写下游请求头；同时在响应提交前（`beforeCommit`）执行 `headers.set("X-Trace-Id", traceId)` 无条件单值覆盖，彻底根除网关与下游链路号断链以及双向回写导致的逗号叠加重复值（锚定单测 `GatewayTraceFilterTest` 与 `SampleGatewayHttpBoundaryE2EIntegrationTest`）。
- **右向左可信跳数防 IP 欺诈**：恶意客户端常在请求头伪造 `X-Forwarded-For: 1.1.1.1`，经过 1 层可信 SLB 后变为 `1.1.1.1, 203.0.113.195`；`ClientIpResolver` 按 `trusted-proxy-count=1` 从右向左跳过代理节点精准提取真实的 `203.0.113.195`，供限流、日志审计与 `IpFilterProvider` 使用。

---

### 3.3 载荷 2MB 硬防爆、OWASP 安全响应头强化与多算法统一规范签防重放

**① 本节专属 YAML 配置 (`application.yml`)**：

```yaml
ateng:
  cloud:
    gateway:
      max-in-memory-size: 2MB # 全局 WebFlux Codec 堆外直接内存请求体硬限制
      sign:
        enabled: true
        canonical-mode: STANDARD # 可选 LEGACY（兼容）| STANDARD（6行请求+3行响应规范串）
        algorithm: RSA # 可选 HMAC_SHA256 | RSA | SM2
        sign-response: true # 出站响应自动计算摘要并回写 X-Signature/X-Timestamp/X-Nonce
        sign-error-response: false # 默认不对 >=400 错误响应加签
        max-body-size: 2MB
        timestamp-threshold: 5m
        nonce-prefix: "ateng:gateway:sign:nonce:"
        nonce-fail-open: false # Redis 异常时严格 Fail-Closed 返回 503
        rsa-private-key: ${GATEWAY_SIGN_RSA_PRIVATE_KEY:YOUR_RSA_SIGN_PRIVATE_KEY}
        apps:
          rsa-merchant:
            rsa-public-key: ${PARTNER_RSA_PUBLIC_KEY:YOUR_PARTNER_RSA_PUBLIC_KEY}
        include-paths:
          - "/api/open/**"
      security-headers:
        enabled: true
        content-type-options: nosniff
        frame-options: SAMEORIGIN
        xss-protection: "0" # 现代 OWASP 安全基线
        hsts: "max-age=31536000; includeSubDomains"
        hsts-https-only: true # 仅 HTTPS 或可信反代 X-Forwarded-Proto: https 下发
        remove-server-header: true
        remove-powered-by-header: true
        referrer-policy: strict-origin-when-cross-origin
        sse-anti-buffering-enabled: true
```

**② 真实 Sample 场景 Java 代码（摘自 `sample-cloud-gateway` `GatewaySecurityGuardController` 与 `SampleGatewayStandardSignIntegrationTest`）**：

```java
// 1. 开放平台统一规范签与 2MB 载荷防爆控制器
@PostMapping("/open/merchant/sync-order")
public Mono<Result<OpenApiOrderSyncVO>> syncMerchantOrder(
        @RequestBody(required = false) Mono<OpenApiOrderSyncDTO> bodyMono) {
    if (bodyMono == null) {
        return Mono.just(Result.success(new OpenApiOrderSyncVO(
                "SYNC-EMPTY", "EMPTY", "EMPTY_BODY", System.currentTimeMillis(), true)));
    }
    return bodyMono
            .map(dto -> {
                String orderId = dto.getOrderId() != null ? dto.getOrderId() : UUID.randomUUID().toString();
                return Result.success(new OpenApiOrderSyncVO(
                        "SYNC-" + orderId,
                        orderId,
                        "SYNCED",
                        System.currentTimeMillis(),
                        true
                ));
            })
            .defaultIfEmpty(Result.success(new OpenApiOrderSyncVO(
                    "SYNC-EMPTY", "EMPTY", "EMPTY_BODY", System.currentTimeMillis(), true)));
}
```

```java
// 2. STANDARD 模式客户端 6 行请求加签与 3 行出站响应验签实测片段
String canonical = "POST\n/api/open/merchant/sync-order\n" + ts + "\n" + nonce + "\n\n" + DigestUtil.sha256Hex(body);
String sig = RsaUtil.signSha256Base64(canonical, clientPrivateKey);

EntityExchangeResult<byte[]> result = webTestClient.post()
        .uri("/api/open/merchant/sync-order")
        .header(GatewayConstants.X_APP_ID, "rsa-merchant")
        .header(GatewayConstants.X_TIMESTAMP, ts)
        .header(GatewayConstants.X_NONCE, nonce)
        .header(GatewayConstants.X_SIGNATURE, sig)
        .contentType(MediaType.APPLICATION_JSON)
        .bodyValue(body)
        .exchange()
        .expectStatus().isOk()
        .expectHeader().exists(GatewayConstants.X_SIGNATURE)
        .expectBody()
        .returnResult();

// 校验网关回写 3 行响应规范串签名 (respTs + "\n" + respNonce + "\n" + sha256(respBody))
String respBody = new String(result.getResponseBody(), StandardCharsets.UTF_8);
String respCanonical = respTs + "\n" + respNonce + "\n" + DigestUtil.sha256Hex(respBody);
assertTrue(RsaUtil.verifySha256Base64(respCanonical, respSig, serverPublicKey));
```

**③ 核心机制与微服务边界防御说明**：

- **双模规范待签串与多算法 SPI**：`LEGACY` 保持既往 `appId=...&nonce=...&timestamp=...` 查询参数拼接兼容；`STANDARD` 与 `ateng-boot-web` 对齐（HTTP Method + URI + Timestamp + Nonce + Sorted Query + Body SHA-256），且非二进制/流式写请求默认自动计算 Body 摘要；`GatewayApiSigner` 原生覆盖 `HMAC_SHA256`、`RSA`（`SHA256withRSA`）与国密 `SM2`，`GatewaySignKeyProvider` 支持多应用 `apps.<appId>.*` 独立配置与响应式扩展。
- **严防回退、401/403 分级拒止与先洗后注透传**：支持 `allow-default-app-id-fallback=false` 强制阻断漏传应用标识头（401）及四头自定义；对应用禁用（`enabled=false`）、IP 不在白名单（`ip-whitelist`）或接口未授权（`allowed-paths`）规范输出 JSON `403`，与缺凭证/验签失败的 `401` 精确区分；验签通过后可结合 `GatewayHeaderSanitizeFilter` 先洗后注透传应用标识、归属租户及自定义 `GatewaySignContextPropagator` 受信头。
- **四级响应式 Nonce 防重放链**：按“用户自定义 `ReactiveGatewayNonceValidator` > 用户自定义旧版同步 `GatewayNonceValidator`（经 `boundedElastic` 适配器） > `ReactiveStringRedisTemplate`（`SET <prefix><appId>:<nonce> EX 2*ttl NX`） > 有界内存窗口（默认 `100,000` 上限满载拒绝）”递降生效；Redis 异常在默认 `nonce-fail-open=false` 下直接 Fail-Closed 抛出 HTTP 503。
- **2MB 载荷防爆与大文件直传**：入站或出站超出 `2MB` 限制均立即释放 `DataBuffer` 并返回 HTTP 413；大文件严禁流经网关中转，统一由前端申请 `ateng-boot-storage` 预签名 URL 直传对象存储；出站响应回签自动跳过 `HEAD`、`1xx`、`204 No Content`、`304 Not Modified` 及流式/二进制响应，完整保留 `ETag` 等条件缓存头。

---

### 3.4 边缘 API 混合加解密防窃听与物理 Encrypt-then-Sign 协同

**① 本节专属 YAML 配置 (`application.yml`)**：

```yaml
ateng:
  cloud:
    gateway:
      sign:
        enabled: true
        canonical-mode: STANDARD
        algorithm: RSA
        sign-response: true
        rsa-private-key: ${GATEWAY_SIGN_RSA_PRIVATE_KEY:YOUR_RSA_SIGN_PRIVATE_KEY}
        apps:
          partner-crypto:
            rsa-public-key: ${PARTNER_RSA_PUBLIC_KEY:YOUR_PARTNER_RSA_PUBLIC_KEY}
        include-paths:
          - "/api/crypto/**"
      crypto:
        enabled: true
        algorithm: SM2_SM4_GCM # 支持 RSA_AES_GCM | SM2_SM4_GCM
        response-key-mode: CLIENT_PUBLIC_KEY # 浏览器 SPA 无静态私钥场景可设为 REQUEST_SESSION_KEY
        active-key-id: v1
        bind-aad: true # 将 appId|keyId|algorithm 绑定进 AEAD 关联认证数据防替换
        strip-crypto-headers: true # 入站解密后剥离加密信封标头，保留 X-App-Id
        include-paths:
          - "/api/crypto/**"
        keys:
          v1:
            enabled: true
            sm2-server-private-key: ${GATEWAY_CRYPTO_SM2_PRIV_V1:YOUR_SM2_SERVER_PRIVATE_KEY}
            sm2-client-public-key: ${GATEWAY_CRYPTO_SM2_PUB_V1:YOUR_SM2_CLIENT_PUBLIC_KEY}
          v2:
            enabled: false # 受损或过期版本一键禁用，触发 HTTP 400 Fail-Closed
```

**② 真实 Sample 场景 Java 代码（摘自 `sample-cloud-gateway` `GatewayCryptoController` 与 `SampleGatewayCryptoIntegrationTest`）**：

```java
// 1. 下游响应式控制器无感知接收明文 DTO 并透传业务视图（验证加密头已剥离且 X-App-Id 保留）
@RestController
@RequestMapping("/sample/cloud/gateway/crypto")
public class GatewayCryptoController {

    @PostMapping("/checkout")
    public Mono<Result<SecureCheckoutVO>> checkout(
            @RequestBody Mono<SecureCheckoutDTO> bodyMono,
            ServerHttpRequest request) {
        String appId = request.getHeaders().getFirst(GatewayConstants.X_APP_ID);
        boolean encryptHeaderVisible = request.getHeaders().containsKey(GatewayConstants.X_ENCRYPT_KEY)
                || request.getHeaders().containsKey(GatewayConstants.X_ENCRYPT_IV);
        return bodyMono.map(dto -> Result.success(new SecureCheckoutVO(
                dto.getOrderNo(),
                dto.getAmountCents(),
                appId,
                encryptHeaderVisible,
                "CHECKOUT_ACCEPTED"
        )));
    }

    @GetMapping("/spa/profile")
    public Mono<Result<SpaProfileVO>> spaProfile() {
        return Mono.just(Result.success(new SpaProfileVO(
                "Ateng-Architect",
                "138****8888",
                "SPA_SESSION_CRYPTO"
        )));
    }

    @GetMapping(value = "/stream/events", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<ServerSentEvent<String>> streamEvents() {
        return Flux.just(
                ServerSentEvent.<String>builder().id("1").data("crypto-sse-bypass-1").build(),
                ServerSentEvent.<String>builder().id("2").data("crypto-sse-bypass-2").build()
        );
    }
}
```

```java
// 2. 国密 SM2_SM4_GCM + bind-aad=true + Encrypt-then-Sign 联调实测片段（对应上述 YAML 配置）
byte[] aadV1 = "partner-crypto|v1|SM2_SM4_GCM".getBytes(StandardCharsets.UTF_8);
GatewayCipherResult encV1 = sm2Cipher.encrypt(
        plainReq.getBytes(StandardCharsets.UTF_8), serverCryptoV1PublicKey, aadV1);
String cipherJsonBody = objectMapper.writeValueAsString(
        new GatewayEncryptedPayload(Base64.getEncoder().encodeToString(encV1.cipherBytes())));

String reqCanonical = "POST\n/api/crypto/checkout\n" + ts + "\n" + nonce + "\n\n" + DigestUtil.sha256Hex(cipherJsonBody);
String reqSig = RsaUtil.signSha256Base64(reqCanonical, clientSignPrivateKey);

EntityExchangeResult<byte[]> etsResult = webTestClient.post()
        .uri("/api/crypto/checkout")
        .header(GatewayConstants.X_APP_ID, "partner-crypto")
        .header(GatewayConstants.X_TIMESTAMP, ts)
        .header(GatewayConstants.X_NONCE, nonce)
        .header(GatewayConstants.X_SIGNATURE, reqSig)
        .header(GatewayConstants.X_ENCRYPT_KEY, encV1.encryptedKey())
        .header(GatewayConstants.X_ENCRYPT_IV, encV1.iv())
        .header(GatewayConstants.X_KEY_ID, "v1")
        .header(GatewayConstants.X_ENCRYPT_ALG, "SM2_SM4_GCM")
        .contentType(MediaType.APPLICATION_JSON)
        .bodyValue(cipherJsonBody)
        .exchange()
        .expectStatus().isOk()
        .expectHeader().exists(GatewayConstants.X_SIGNATURE)
        .expectHeader().exists(GatewayConstants.X_ENCRYPT_KEY)
        .expectBody()
        .returnResult();
```

```java
// 3. SPA 无静态私钥模式独立配置示例（algorithm=RSA_AES_GCM, response-key-mode=REQUEST_SESSION_KEY, bind-aad=false）
byte[] sessionKey = CryptoUtil.generateKey(256);
String wrappedKey = Base64.getEncoder().encodeToString(RsaUtil.encryptOaep(sessionKey, serverRsaPublicKey));

EntityExchangeResult<byte[]> result = webTestClient.get()
        .uri("/api/crypto/spa/profile")
        .header(GatewayConstants.X_ENCRYPT_KEY, wrappedKey)
        .exchange()
        .expectStatus().isOk()
        .expectHeader().doesNotExist(GatewayConstants.X_ENCRYPT_KEY) // 严禁回传请求会话密钥信封
        .expectHeader().exists(GatewayConstants.X_ENCRYPT_IV)
        .expectBody()
        .returnResult();

GatewayEncryptedPayload outPayload = objectMapper.readValue(result.getResponseBody(), GatewayEncryptedPayload.class);
String iv = result.getResponseHeaders().getFirst(GatewayConstants.X_ENCRYPT_IV);
byte[] plainBytes = CryptoUtil.decryptGcm(Base64.getDecoder().decode(outPayload.getCipherText()), sessionKey, Base64.getDecoder().decode(iv));
```

**③ 核心机制与微服务边界防御说明**：

- **物理 Encrypt-then-Sign 不可变秩序**：`GatewaySignGuardFilter (-101)` 严格包裹内层 `GatewayCryptoFilter (-95)`，二者完全独立读取各自体流（`CryptoFilter` 不写入也不依赖 `CACHED_REQUEST_BODY_ATTR`）。入站请求若密文体或任意 `X-*` 标头被篡改，外层立即返回 HTTP 401 短路拦截，密文根本不会触达内层解密引擎；出站响应先由内层加密成 `{"cipherText":"..."}` 并写入 `X-Encrypt-*` 标头，再由外层对密文摘要回签 `X-Signature`。
- **双套件混合密码与零静态私钥 SPA 握手**：默认依托 `ateng-boot-core` 纯 JDK 17 密码原语提供 `RSA_AES_GCM`（RSA-OAEP-SHA256 + AES-256-GCM）与国密 `SM2_SM4_GCM`（SM2 + SM4-128-GCM），无需引入 BouncyCastle。针对前端 SPA 无法托管长期静态私钥场景，`REQUEST_SESSION_KEY` 支持携带 `X-Encrypt-Key` 的 `GET`/空体握手请求（缺少即按 `required=true` Fail-Closed 400 拦截），服务端解封复用同一会话密钥配合全新随机 12B IV 加密响应，并在 `doFinally` 钩子中通过 `Arrays.fill` 物理擦除密钥明文。
- **CORS 自动化暴露与流式旁路隔离**：`GatewaySecurityHeadersFilter` 在跨域生效时自动检测已写出的签名/加密响应头并大小写去重合并进 `Access-Control-Expose-Headers`，确保浏览器可直接读取 `X-Signature` 与 `X-Encrypt-*`；针对 `multipart/*`、`application/octet-stream`、`text/event-stream`（SSE）、安全非脚本栅格图像（`image/png`、`image/jpeg`、`image/gif`、`image/webp`、`image/bmp`，严格拒绝 `image/*` 与 `image/svg+xml`）以及常见办公文档（`application/vnd.openxmlformats-officedocument.*`、`application/vnd.ms-excel`、`application/msword`）、归档（`application/zip`、`application/x-zip-compressed`）与 `application/pdf` 媒体类型，即便未携带 `Content-Disposition: attachment` 响应头（如 `inline` 预览），入站验签/解密与出站加签/加密均自动零缓冲直通放行，严禁整包缓冲阻塞或损坏字节流。

---

### 3.5 响应式动态路径级 CORS 来源校验与开放协议通道治理

**① 本节专属 YAML 配置 (`application.yml`)**：

```yaml
ateng:
  cloud:
    gateway:
      security:
        # 开放协议入口统一收口纯匿名通道，禁止混入操作员 Cookie/Token 主会话身份
        anonymous-only-paths:
          - "/.well-known/**"
          - "/oauth2/**"
      sign:
        enabled: true
        exclude-paths:
          - "/oauth2/**"
          - "/.well-known/**"
      crypto:
        enabled: true
        exclude-paths:
          - "/oauth2/**"
          - "/.well-known/**"
      cors:
        enabled: true
        fail-closed-on-error: true
        resolve-timeout: 3s
        default-max-age: 1h
        # Opt-in 顶层自定义 Origin 协议白名单（默认空集合保持 100% Fail-Closed，如需放行桌面/混合壳可按需声明如 [tauri, capacitor]）
        allowed-custom-schemes: []
        # 低优先级声明式兜底规则：一行适配 OIDC /.well-known/* 公开只读无凭证放行
        rules:
          - path-patterns:
              - "/.well-known/**"
            public-read-only: true
```

**② 面向实战的业务 Java 示例（动态 OAuth2 客户端白名单 SPI，摘自 `SampleGatewayDynamicCorsAndProtocolIntegrationTest`）**：

```java
@Bean
@Order(1)
public ReactiveCorsOriginProvider oauth2DynamicCorsProvider() {
    return exchange -> {
        String path = exchange.getRequest().getPath().value();
        if (path.startsWith("/oauth2/")) {
            // 实际生产可在此注入响应式 Redis/客户端注册仓库执行 O(1) 异步来源点查
            return Mono.just(GatewayCorsPolicy.builder()
                    .allowedOrigin("https://oauth-partner.example.com")
                    .allowedMethods(List.of("GET", "POST", "OPTIONS"))
                    .allowedHeaders(List.of("Authorization", "Content-Type"))
                    .exposedHeaders(List.of("X-Custom-OAuth"))
                    .allowCredentials(true)
                    .build());
        }
        // 不接管其余路径，平滑退让给低优先级 YAML rules 或现网 globalcors
        return Mono.empty();
    };
}
```

**③ 核心机制与微服务边界防御说明**：

- **WebFilter 高优先级拦截与三态决策**：`GatewayDynamicCorsWebFilter` 挂载于 `ORDER_DYNAMIC_CORS`（紧随 `GatewaySecurityHeadersFilter` 之后、`RoutePredicateHandlerMapping` 与全部 `GlobalFilter` 之前），对合法 `OPTIONS` 预检直接短路返回 `HTTP 200 OK`（`Content-Length: 0`），彻底免于撞击鉴权、验签或加解密链。Provider 返回 `Mono.empty()` 时退让后续 Provider 或 `globalcors`；返回 `GatewayCorsPolicy.deny()` 或空白名单时在边缘直接 Fail-Closed `HTTP 403`，绝不回落 `globalcors`；SPI 异常或超限在 `fail-closed-on-error=true` 时返回标准 JSON `HTTP 503`。
- **RFC 6454 规范化、Opt-in 自定义协议白名单与永久危险黑名单**：`GatewayCorsPolicy` 在构造层与 `beforeCommit` 双重拦截 `*` 与 `allowCredentials=true` 并存；公开只读策略（`public-read-only: true`）限定仅放行 `GET`/`HEAD` 且在 `beforeCommit` 强制剥离下游意外写入的 `Access-Control-Allow-Credentials`；默认拒绝 `Origin: null`、非 `http`/`https` 协议及 CRLF/空白畸形源，支持通过顶层 `allowed-custom-schemes`（作为网关级安全上限，与 `ateng-boot-web` 零绕过双重 Fail-Closed 对称）与 `GatewayCorsPolicy.Builder#allowedCustomSchemes(...)` 显式放行 `tauri`、`capacitor`、`app` 等合法层级协议（自定义协议保留显式 `:80`/`:443` 端口、反代 `X-Forwarded-Proto` 同源判定强制仅限 `http`/`https`），内置不可绕过的 23 项永久危险协议黑名单（`javascript`、`data`、`file`、`blob`、`vbscript`、`about`、`mailto`、`filesystem`、`view-source`、`jar`、`ftp`、`ftps`、`ws`、`wss`、`tel`、`sms`、`urn`、`jndi`、`ldap`、`ldaps`、`rmi`、`gopher`、`dict`），并在启动期由 `AtengGatewayPropertiesValidator` 强校验阻断误配、运行期/热更态静默过滤兜底；同时对 `Vary` 与 `Access-Control-Expose-Headers` 执行大小写去重增量合并。
- **开放协议排除与防会话污染**：OAuth 2.0 / OIDC 等标准协议路径建议仅配置在 `security.anonymous-only-paths`（避免与 `exclude-paths` 冗余重叠），确保即便第三方浏览器请求顺带携带后台操作员 Cookie，网关也只按开关签发 `Same-Token` 而绝不泄漏 `X-User-Id`/`X-Tenant-Id`；若网关开启全局 `sign`/`crypto`，须将 `/oauth2/**` 与 `/.well-known/**` 配入对应 `exclude-paths`，确保 `application/x-www-form-urlencoded` 表单参数、`Authorization: Basic` 与 RFC 6749 `400` 错误载荷原样透传；运行期可通过 `/actuator/atengGateway` 核查 `protocolBoundaryWarnings`（零路径明文泄密）。

---

## 4. 现代动态路由热重载与全链路金丝雀灰度调度

### 4.1 Nacos 双轨动态路由热更、语义防卫与快照兜底

**① 本节专属 YAML 配置 (`application.yml`)**：

```yaml
spring:
  cloud:
    gateway:
      routes:
        - id: order-dispatch
          uri: forward:/sample/cloud/gateway/route/order-dispatch
          predicates:
            - Path=/api/order/dispatch
        - id: route-definitions
          uri: forward:/sample/cloud/gateway/route/definitions
          predicates:
            - Path=/api/route/definitions

ateng:
  cloud:
    gateway:
      dynamic-route:
        enabled: true
        data-id: gateway-routes.json
        group: DEFAULT_GROUP
        timeout: 5s # 初始拉取 Nacos 动态路由定义超时默认值
```

**② 真实 Sample 场景 Java 代码（摘自 `sample-cloud-gateway` `GatewayRouteTrafficController`）**：

```java
@RestController
@RequestMapping("/sample/cloud/gateway/route")
public class GatewayRouteTrafficController {

    private final RouteDefinitionLocator routeDefinitionLocator;
    private final ApplicationEventPublisher applicationEventPublisher;

    public GatewayRouteTrafficController(RouteDefinitionLocator routeDefinitionLocator,
                                         ApplicationEventPublisher applicationEventPublisher) {
        this.routeDefinitionLocator = routeDefinitionLocator;
        this.applicationEventPublisher = applicationEventPublisher;
    }

    @GetMapping("/definitions")
    public Mono<Result<List<RouteDefinitionVO>>> definitions() {
        return routeDefinitionLocator.getRouteDefinitions()
                .map(def -> new RouteDefinitionVO(
                        def.getId(),
                        def.getUri() != null ? def.getUri().toString() : "-",
                        def.getPredicates().stream().map(Object::toString).toList(),
                        def.getFilters().stream().map(Object::toString).toList(),
                        def.getOrder()
                ))
                .collectList()
                .map(Result::success);
    }

    @PostMapping("/refresh")
    public Mono<Result<RouteRefreshResultVO>> refresh() {
        applicationEventPublisher.publishEvent(new RefreshRoutesEvent(this));
        return routeDefinitionLocator.getRouteDefinitions()
                .count()
                .map(count -> Result.success(new RouteRefreshResultVO(
                        "SUCCESS",
                        count.intValue(),
                        "HEALTHY",
                        "动态路由刷新事件广播完成，内存路由表已无感原子重构"
                )));
    }
}
```

**③ 核心机制与微服务边界防御说明**：

- **双轨协同与碰撞仲裁**：**Track A**（`NacosRouteDefinitionRepository` 监听独立 `gateway-routes.json`）与 **Track B**（`GatewayRouteRefreshListener` 监听主配置 `spring.cloud.gateway.routes` 环境变更事件）双轨并行。发生同名 `routeId` 冲突时，独立动态路由权威覆盖主配置；删除动态条目后自动平滑回落主配置基线。
- **防 Pinning 并发安全与快照容错**：路由刷新临界区全部使用 `ReentrantLock` 同步（`finally` 中校验 `isHeldByCurrentThread()` 解锁），并将 Nacos 反向持久化调度至 `Schedulers.boundedElastic()`，既杜绝 JDK 21+ 虚拟线程 Carrier Pinning，又绝不阻塞 Netty EventLoop；新路由先经 `GatewayRouteValidator` 校验，格式异常时坚决保留上一份合法快照（Last-Known Good Snapshot）。

---

### 4.2 流量染色 SPI、复合负载均衡责任链与金丝雀无损降级

**① 本节专属 YAML 配置 (`application.yml`)**：

```yaml
ateng:
  cloud:
    gateway:
      traffic:
        enabled: true
        fallback-to-default: true # 灰度实例全下线时平滑回退至基线默认实例
        cache-ttl: 3s             # 收敛至 3s 敏捷感知实例上下线
        zone: zone-beijing-az1    # 当前网关可用区标识（自动联动 LoadBalancer 同机房亲和）
```

**② 真实 Sample 场景 Java 代码（摘自 `sample-cloud-gateway` `GatewayRouteTrafficController` 与 `SampleGatewayCustomTrafficTagResolverTest`）**：

```java
// 1. 下游控制器提取权威灰度染色标签并反馈调度结果
@GetMapping("/order-dispatch")
public Mono<Result<OrderRouteDispatchVO>> orderDispatch(
        @RequestParam(defaultValue = "ORDER-20261103001") String orderId,
        ServerHttpRequest request) {
    String tag = request.getHeaders().getFirst(GatewayConstants.X_TRAFFIC_TAG);
    if (!StringUtils.hasText(tag)) {
        tag = request.getQueryParams().getFirst(GatewayConstants.QUERY_TRAFFIC_TAG);
    }
    if (!StringUtils.hasText(tag)) {
        tag = "baseline";
    }
    String traceId = request.getHeaders().getFirst(GatewayConstants.X_TRACE_ID);
    String clientIp = request.getHeaders().getFirst(GatewayConstants.X_REAL_IP);
    if (!StringUtils.hasText(clientIp)) {
        clientIp = request.getRemoteAddress() != null
                ? request.getRemoteAddress().getAddress().getHostAddress() : "127.0.0.1";
    }
    boolean isCanary = tag.contains("canary") || tag.contains("v2") || tag.contains("vip");
    String status = isCanary ? "DISPATCHED_TO_CANARY" : "DISPATCHED_TO_BASELINE";

    return Mono.just(Result.success(new OrderRouteDispatchVO(
            orderId, "order-service", tag, "zone-beijing-az1", traceId, clientIp, status, false)));
}

// 2. 通过 TrafficTagResolver SPI 定制企业级灰度标签决议逻辑（高优先级安全重注入）
@Bean
public TrafficTagResolver customTrafficTagResolver() {
    return exchange -> {
        String userTier = exchange.getRequest().getHeaders().getFirst("X-User-Tier");
        if ("VIP".equalsIgnoreCase(userTier)) {
            return "vip-lane";
        }
        // 未命中决议策略返回 null，网关自动剥离伪造 X-Traffic-Tag 标头防止渗透
        return null;
    };
}
```

**③ 核心机制与微服务边界防御说明**：

- **协议剥离与业务隔离优先（Protocol Guard -> Gray First）**：`GrayLoadBalancerClientConfiguration` 严格按 `DiscoveryClient` → `Caching(3s)` → `NonHttpDubboServiceInstanceListSupplier`（按 `context.getClassLoader()` 动态探测并经静态 `Helper` 隔离可选 `ateng-cloud-nacos` 依赖，缺失时零异常安全直通降级） → `GrayServiceInstanceListSupplier`（按 `X-Traffic-Tag` 过滤 Nacos `metadata.tag`） → `ZonePreferenceServiceInstanceListSupplier`（同可用区优选） → `NacosWarmupLoadBalancer`（冷启动预热 + SWRR 加权 + 过载自降权）嵌套。在全灰度 HTTP 实例与未染色纯 Dubbo 应用级实例共存场景下，前置剥离层先剔除纯 Dubbo 节点，杜绝 `GrayServiceInstanceListSupplier` 将其误选为基线实例（可通过 `ateng.cloud.nacos.loadbalancer.exclude-non-http-dubbo-instances=false` 兼容关闭）。
- **权威防渗透染色**：当自定义 `TrafficTagResolver` 返回非空标签时，网关强制覆写下游 `X-Traffic-Tag`；返回空值时立即剥离外部客户端携带的任何伪造 `X-Traffic-Tag` 标头，保证只有受信路由规则才能进入金丝雀泳道。

---

## 5. 微服务弹性容灾、确定性 429 限流转译与全局异常治理

### 5.1 防雪崩重试纪律（读建连失败重试 1 次，写操作与 5xx 严禁重试）

**① 本节专属 YAML 配置 (`application.yml`)**：

```yaml
spring:
  cloud:
    gateway:
      routes:
        - id: resilience-query-inventory
          uri: forward:/sample/cloud/gateway/resilience/query-inventory
          predicates:
            - Path=/api/resilience/query-inventory
          filters:
            - AtengRetry=1
        - id: resilience-create-order
          uri: forward:/sample/cloud/gateway/resilience/create-order
          predicates:
            - Path=/api/resilience/create-order
          filters:
            - AtengRetry=1
```

**② 真实 Sample 场景 Java 代码（摘自 `sample-cloud-gateway` `GatewayResilienceController`）**：

```java
@GetMapping("/query-inventory")
public Mono<Result<InventoryStockVO>> queryInventory(
        @RequestParam(value = "skuCode", defaultValue = "SKU-IPHONE-16") String skuCode) throws Exception {
    int count = getRetryCounter.incrementAndGet();
    if (count == 1) {
        throw new ConnectException("模拟底层库存服务网络建连超时或连接拒绝");
    }
    return Mono.just(Result.success(new InventoryStockVO(skuCode, 99, count, "SUCCESS_AFTER_RETRY")));
}

@PostMapping("/create-order")
public Mono<Result<RetryStatVO>> createOrder() throws Exception {
    postRetryCounter.incrementAndGet();
    throw new ConnectException("模拟非幂等订单创建底层建连失败，严格禁止重试防雪崩");
}

@GetMapping("/downstream-503")
public Mono<ResponseEntity<Result<RetryStatVO>>> downstream503() {
    int count = serverErrorCounter.incrementAndGet();
    return Mono.just(ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
            .body(Result.fail(HttpStatus.SERVICE_UNAVAILABLE.value(), "模拟下游服务过载返回 503 (attempt=" + count + ")")));
}
```

**③ 核心机制与微服务边界防御说明**：

- **显式清空默认 5xx 重试（Retry Storm Defense）**：Spring Cloud Gateway 原生 `RetryGatewayFilterFactory.RetryConfig` 会默认重试 `Series.SERVER_ERROR`（5xx）。`AtengRetryGatewayFilterFactory` 显式调用 `setStatuses()` 与 `setSeries()` 清空全部状态码和状态系列重试触发器，仅保留 `ConnectException` 与 `ConnectTimeoutException` 作为重试异常白名单。
- **读写绝对隔离**：`POST`/`PUT`/`PATCH`/`DELETE` 等写请求一律强制绑定零重试分支（即使路由误配 `AtengRetry=3` 也严格仅执行 1 次）；`GET`/`HEAD` 即使重试上限配大于 1 也硬钳位最多额外重试 1 次（总调用 <= 2 次），且下游已建立连接并返回 500/502/503/504 时坚决零重试。

---

### 5.2 分布式多维令牌桶限流与 429 `DataBuffer` 确定性释放转译

**① 本节专属 YAML 配置 (`application.yml`)**：

```yaml
ateng:
  cloud:
    gateway:
      rate-limiter:
        enabled: true # 开启 IpKeyResolver / UserKeyResolver / ApiKeyResolver / HeaderKeyResolver 与 429 响应统一转译
        header-name: X-App-Key # headerKeyResolver 默认提取的开放应用请求头
        header-include-path: false # 设为 true 时按 Header + ":" + Path 细分接口桶
        header-fallback-to-ip: true # 缺失请求头时安全回退至客户端真实 IP
```

**② 真实 Sample 场景 Java 代码（摘自 `sample-cloud-gateway` `GatewayResilienceController`）**：

```java
@GetMapping("/seckill-spike")
public Mono<Void> seckillSpike(ServerHttpResponse response) {
    response.setStatusCode(HttpStatus.TOO_MANY_REQUESTS);
    return response.setComplete();
}
```

**③ 核心机制与微服务边界防御说明**：

- **多维限流键解析**：结合 Spring Cloud Gateway 内置 `RequestRateLimiter`，可直接指定 `key-resolver: "#{@ipKeyResolver}"`、`#{@userKeyResolver}`、`#{@apiKeyResolver}` 或按请求头限流的 `#{@headerKeyResolver}`（默认读取 `X-App-Key`，缺失时安全回退真实 IP，不破坏主默认 `@Primary ipKeyResolver`）。
- **429 `DataBuffer` 确定性释放防泄漏**：当网关自身限流触发 HTTP 429（`setComplete()` 或前置路由拒绝）时，`GatewayRateLimitResponseFilter`（Order `-20`）通过 `ServerHttpResponseDecorator` 先释放可能遗留的池化 Netty `DataBuffer`（`refCnt() -> 0`），显式移除残留 `Content-Encoding`/`Transfer-Encoding` 并回填精确 `Content-Length`，再输出标准 JSON `{"code":429,"msg":"当前访问过于频繁，请稍后重试","traceId":"..."}` 与 `Retry-After: 1` 标头；若为已路由至下游微服务返回的业务 429，则原样透传保留其状态码、压缩响应头与业务载荷。

---

### 5.3 滚动重启 502 转译与统一状态对齐全局异常处理

**① 本节专属 YAML 配置 (`application.yml`)**：

```yaml
ateng:
  cloud:
    gateway:
      connect-timeout: 3s
      response-timeout: 10s
```

**② 真实 Sample 场景 Java 代码（摘自 `sample-cloud-gateway` `GatewayResilienceController`）**：

```java
@GetMapping("/simulate-node-restart")
public Mono<Result<Void>> simulateNodeRestart(
        @RequestParam(value = "type", defaultValue = "premature") String type) {
    if ("closed".equalsIgnoreCase(type)) {
        return Mono.error(new java.nio.channels.ClosedChannelException());
    }
    return Mono.error(reactor.netty.http.client.PrematureCloseException.TEST_EXCEPTION);
}

@GetMapping("/business-error")
public Mono<Result<Void>> businessError() {
    throw new BusinessException(1001, "业务断言异常触发");
}

@GetMapping("/server-error")
public Mono<Result<Void>> serverError() {
    throw new RuntimeException("底层未知数据库异常，禁止泄漏堆栈");
}
```

**③ 核心机制与微服务边界防御说明**：

- **HTTP 状态码与 `Result.code` 双重一致**：`GatewayGlobalExceptionHandler`（`@Order(-2)`）将下游滚发中断（`PrematureCloseException` / `ClosedChannelException`）精确转译为 HTTP 502 Bad Gateway；将建连失败转译为 503、读取超时转译为 504、2MB 载荷超限转译为 413、未知异常统一脱敏返回 HTTP 500 `"网关系统内部繁忙，请稍后重试"` 且严禁泄漏任何堆栈。
- **Sentinel 无缝自适应协同**：通过 `ClassUtils.isPresent` 按需识别 Sentinel `BlockException` 子类，分别转译为 429（流控/热点/系统，自动附加 `Retry-After: 1`）、503（熔断降级）与 403（授权拦截），不引入任何冗余硬依赖。

---

## 6. 原生响应式流式直通与多模 OpenAPI 文档守卫

### 6.1 SSE / WebSocket 零缓冲直通与四模 OpenAPI 接口文档守卫

**① 本节专属 YAML 配置 (`application.yml`)**：

```yaml
ateng:
  cloud:
    gateway:
      openapi:
        enabled: true
        path: /docs
        target-path: /swagger-ui.html
        guard-mode: BASIC # 可选 DISABLED | BASIC | SA_TOKEN | PUBLIC（生产严禁 PUBLIC）
        basic-auth:
          username: ${OPENAPI_BASIC_USER:admin}
          password: ${OPENAPI_BASIC_PASSWORD:YOUR_BASIC_PASSWORD}
```

**② 真实 Sample 场景 Java 代码（摘自 `sample-cloud-gateway` `GatewayResilienceController`）**：

```java
@GetMapping(value = "/order-events", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
public Flux<ServerSentEvent<String>> orderEvents() {
    return Flux.range(0, 3)
            .delayElements(Duration.ofMillis(20))
            .map(seq -> ServerSentEvent.<String>builder()
                    .id(String.valueOf(seq))
                    .event("order-track")
                    .data("chunk-" + seq)
                    .build());
}
```

**③ 核心机制与微服务边界防御说明**：

- **零中间缓冲流式穿透与反代防缓冲头自动补全**：WebFlux 与 Netty 原生支持 `GET`/`POST` `text/event-stream`（SSE）与 `ws://`/`wss://` 长连接双向透传；`GatewaySecurityHeadersFilter` 在 `sse-anti-buffering-enabled=true`（默认开启）下检测到 `Content-Type` 兼容 `text/event-stream` 时，自动补全 `X-Accel-Buffering: no` 与 `Cache-Control: no-cache, no-transform`（不覆盖下游已显式配置的值），防止前置 Nginx/Ingress/SLB 输出缓冲导致前端长时卡顿。
- **文档路径与身份认证解耦**：`/docs/**`、`/v3/api-docs/**` 与 Swagger UI 资源已从 Sa-Token 鉴权链剥离，完全交由 `OpenApiGuardFilter` 依据环境策略独立执行 `DISABLED`（生产一键 404 关停）、`BASIC`（标准 HTTP 401 质询挑战）、`SA_TOKEN`（管理员角色/权限校验）或 `PUBLIC`（仅限本地/内网开发环境）守护。

---

### 6.2 WebSocket 握手全链路安全加固与大帧传输治理

**① 本节专属 YAML 配置 (`application.yml`)**：

```yaml
ateng:
  cloud:
    gateway:
      websocket:
        max-frame-payload-length: 512KB # 解决大屏快照初始帧 64KB 截断痛点
        proxy-ping: true
      security:
        strip-subprotocol-bearer: true # Opt-in：清理 Sec-WebSocket-Protocol 中的 Bearer 令牌
        ws-ticket:
          enabled: true # Opt-in：开启握手 Query 一次性短票据原子消费与身份还原
          param-names:
            - ticket
            - ws_ticket
            - wsTicket
          strip-query-param: true # 核销成功后仅剥离票据参数，保留其余业务 Query
          redis-key-prefix: "" # 留空按 <saTokenName>:temp-token: 互通 TempTokenHelper
```

**② 真实 Sample 场景验证片段（摘自 `sample-cloud-gateway` `SampleGatewayWebSocketIntegrationTest`）**：

```java
String largePayload = "W".repeat(200 * 1024);

String echoed = HttpClient.create()
        .responseTimeout(Duration.ofSeconds(10))
        .headers(h -> h.add(GatewayConstants.X_TENANT_ID, "tenant-hacked-target"))
        .websocket(WebsocketClientSpec.builder()
                .maxFramePayloadLength(1024 * 1024)
                .protocols("bearer, eyJjwt.secret.token, realtime.v1")
                .build())
        .uri("ws://127.0.0.1:" + gatewayPort + "/ws/echo?ticket=ws-tk-e2e-1&room=screen-a")
        .handle((inbound, outbound) -> outbound.sendString(Mono.just(largePayload))
                .then()
                .thenMany(inbound.aggregateFrames(1024 * 1024).receive().asString().take(1)))
        .blockFirst(Duration.ofSeconds(10));
```

**③ 核心机制与微服务边界防御说明**：

- **日志防泄密与动态键感知**：`GatewayQuerySanitizer` 内置密码、令牌、`satoken`、`ticket`、`ws_ticket`、`wsticket` 等 16 类默认敏感键；`GatewayAccessLogFilter` 启动时自动收集 `sa-token.token-name`、`<tokenName>-<loginType>` 多账号令牌名及 `security.ws-ticket.param-names` 同步脱敏，避免握手短票据与令牌明文落盘。
- **短票据原子消费、跨体系隔离与租户锁定**：遵循 `anonymous-only-paths` 最高匿名隔离优先级；开启 `ws-ticket.enabled` 后，`GET + Upgrade: websocket` 请求只要携带任一票据参数即按四阶 `ReactiveGatewayWsTicketResolver` 原子 `GET + DEL` 消费（Redis 故障 Fail-Closed HTTP 503，票据失效/重放/跨 `loginType` 严格 HTTP 401，即使命中白名单亦不回退匿名放行），核销成功后注入 `X-User-Id`、`X-Tenant-Id`、`Same-Token` 并标记 `ATTR_TENANT_LOCKED` 锁定票据工作租户，仅剥离命中的票据 Query 参数。
- **子协议清洗、Crypto 严格绕行与大帧护栏**：开启 `strip-subprotocol-bearer` 时兼容 `Bearer <tok>`、`Bearer.<tok>` 及 `bearer, <tok>, realtime.v1` 多格式清洗并保留业务 RFC 6455 子协议协商；`GatewayCryptoFilter` 仅在 `HttpMethod.GET` 且 `Upgrade: websocket`（含 `isExplicitStreamingAccept`）时跳过加解密与强制信封校验，阻断非 `GET` 伪造 `Upgrade` 绕过；`AtengGatewayEnvironmentPostProcessor` 默认将 WebSocket 单帧限制提升至 `512KB` 并校验 `(0, 2GB]` 边界。

---

## 7. 响应式可观测性、审计脱敏与全景诊断端点

### 7.1 无阻塞访问审计脱敏与 `/actuator/atengGateway` 全景只读诊断

**① 本节专属 YAML 配置 (`application.yml`)**：

```yaml
management:
  endpoints:
    web:
      exposure:
        include: health,info,atengGateway

ateng:
  cloud:
    gateway:
      access-log:
        enabled: true
        slow-threshold: 3s
        include-query: true
        mask-keys:
          - customSecret
```

**② 真实 Sample 场景集成校验与诊断报告形态（摘自 `SampleGatewayEcosystemIntegrationTest`）**：

```java
@Test
@DisplayName("测试网关全景诊断端点默认仅在 /actuator/atengGateway 暴露（默认关闭短横线路径 /actuator/ateng-gateway）")
void testGatewayPanoramaEndpointReturns200AndStructuredReport() {
    webTestClient.get()
            .uri("/actuator/atengGateway")
            .exchange()
            .expectStatus().isOk()
            .expectBody()
            .jsonPath("$.status").isEqualTo("UP")
            .jsonPath("$.gatewayId").isEqualTo("sample-cloud-gateway")
            .jsonPath("$.dynamicRoute.totalRouteCount").isNumber()
            .jsonPath("$.dynamicRoute.mainConfigRoute.snapshotHealthy").isEqualTo(true)
            .jsonPath("$.grayLoadBalancer.enabled").isEqualTo(true)
            .jsonPath("$.edgeSecurity.enabled").isEqualTo(true)
            .jsonPath("$.edgeSecurity.ipBlacklistCount").isEqualTo(2)
            .jsonPath("$.edgeSecurity.ipBlacklist").doesNotExist()
            .jsonPath("$.signGuard.enabled").isEqualTo(true)
            .jsonPath("$.signGuard.bodyEnabled").isEqualTo(true)
            .jsonPath("$.cryptoGuard.enabled").isEqualTo(false);
}
```

诊断端点实时输出 JSON 结构示例（节选，对应上述默认 `sample-cloud-gateway` 运行态）：

```json
{
  "status": "UP",
  "gatewayId": "sample-cloud-gateway",
  "dynamicRoute": {
    "enabled": true,
    "dualTrackEnabled": true,
    "totalRouteCount": 31,
    "mainConfigRoute": { "snapshotHealthy": true, "lastRefreshSuccess": true }
  },
  "grayLoadBalancer": { "enabled": true, "fallbackToDefault": true, "cacheTtl": "3s" },
  "edgeSecurity": { "enabled": true, "ipBlacklistCount": 2, "ipWhitelistCount": 0, "defaultLoginType": "login", "loginTypeMappingCount": 2, "wsTicketEnabled": false, "stripSubprotocolBearer": false, "wsMaxFramePayloadBytes": 524288, "excludePathsCount": 19, "anonymousOnlyPathsCount": 5, "overlappingExcludeAndAnonymousCount": 0, "dynamicCorsEnabled": false, "dynamicCorsProviderCount": 0, "protocolBoundaryWarnings": [] },
  "signGuard": { "enabled": true, "bodyEnabled": true, "timestampThreshold": "5m", "canonicalMode": "LEGACY", "algorithm": "HMAC_SHA256", "signResponse": false, "reactiveNonceMode": "IN_MEMORY" },
  "cryptoGuard": { "enabled": false, "algorithm": "RSA_AES_GCM", "responseKeyMode": "CLIENT_PUBLIC_KEY", "activeKeyId": "v1", "keyVersionCount": 0, "bindAad": false, "required": true },
  "observability": { "metricsEnabled": true, "meterRegistryBound": true, "governanceCounters": { "totalRequests": 12, "securityBlocked": 0, "rateLimited": 0 } }
}
```

> **健康检查联动**：同时提供纯内存无锁的 `GatewayHealthIndicator`（`/actuator/health` 暴露 `atengGateway` 组件）。当动态路由刷新失败但 Last-Known Good 快照仍兜底服务时，默认上报 `UP` + `degraded=true`（防止 K8s Readiness 探针误摘除全部健康实例）；如需强报警可配置 `ateng.cloud.gateway.health.down-on-route-degraded=true` 切为 `DOWN`。

**③ 核心机制与微服务边界防御说明**：

- **安全脱敏与旁路隔离**：`GatewayQuerySanitizer` 内置密码/令牌/`satoken`/`ticket` 等 16 类敏感字段识别，并协同 `GatewayAccessLogFilter` 自动叠加全局及多账号 Sa-Token 令牌名、`ws-ticket.param-names` 与 `mask-keys` 统一掩码为 `***`，超长 Query 在 `256` 字符截断并追加 `...(truncated)`，遇到畸形编码降级输出 `[malformed-query]` 绝不抛错影响主业务流。
- **Actuator 原生收敛、可控映射与防泄密红线**：`GatewayPanoramaEndpoint` 完全收敛于 `AtengGatewayActuatorAutoConfiguration` 管理的 Spring Boot Actuator 原生端点体系（严格服从 `management.server.port` 与 `management.endpoints.web.exposure.include`，严禁主业务端口旁路），默认暴露 `/actuator/atengGateway`；仅当显式开启 `ateng.cloud.gateway.endpoint.hyphenated-path=true`（且未手工配置 `management.endpoints.web.path-mapping`）时通过 `PathMapper` 映射至 `/actuator/ateng-gateway`。全链路读取内存无锁快照且绝对隐藏 CIDR 明文、内部路径清单与任何非对称/对称密钥内容（密钥版本字典仅返回 `keyVersionCount` 数量）。

---

## 8. 生产环境避坑与高可用调优指南

| 常见故障 / 痛点现象 | 根因分析 | 生产级解决与调优策略 |
| :--- | :--- | :--- |
| 启动报错 `Spring MVC found on classpath` 或网关线程挂起 | 网关工程误引入 `ateng-boot-web` 或在 WebFilter/Controller 中执行阻塞 JDBC/HTTP 调用 | 立即移除一切 Servlet 阻塞依赖，保持网关工程仅依赖 `ateng-cloud-gateway` 与纯响应式驱动 |
| 下游微服务拦截返回 401 `"Same-Token 无效"` | 公网流量绕过网关直连内网，或网关 `sa-token.same-token.project-key` 与下游不一致 | 统一经网关入口接入，确保集群与网关共用同一高强度 `project-key` 环境变量并核对 `sa-token-enabled=true` |
| 配置 `AtengRetry=3` 后发现 `POST` 建连超时或下游返回 `503` 未触发重试 | `AtengRetryGatewayFilterFactory` 强制落实防雪崩铁律：写操作及已建连 HTTP 5xx/读超时均严格零重试 | 严禁尝试绕开写操作禁重试防线；如确需保障写幂等性，应通过前端幂等 Token + 业务唯一键兜底而非网关重试 |
| 开放接口报 401 `"缺少签名 AppId 标头"` 或 Redis 抖动时返回 HTTP 503 | 默认 `sign.app-id=null` 强校验请求头；且分布式模式下 `nonce-fail-open=false` 执行 Redis 故障 `Fail-Closed` | 多租户接入强制传 `X-App-Id`（单应用可设 `sign.app-id`）；检查 Redis 连通性，仅非高敏场景可按需调整 `nonce-fail-open: true` |
| 突发大流量下开放接口返回 401 提示重放且日志出现 `Fail-Closed 拒绝` | 未引入 Redis 时单节点内存 Nonce 超过 `nonce-max-capacity`（默认 `100,000`） | 生产多实例务必引入 `spring-boot-starter-data-redis-reactive` 自动激活 `RedisReactiveGatewayNonceValidator`，或按 QPS × 2 倍窗口评估内存容量 |
| 加密接口返回 HTTP 400（提示密钥版本未知/禁用、GCM 校验失败或 SPA 缺握手头） | 请求 `X-Key-Id` 对应 `keys.<keyId>.enabled=false`、客户端 AAD 拼接与 `appId\|keyId\|algorithm` 不匹配，或 `REQUEST_SESSION_KEY` 模式无体 `GET` 遗漏 `X-Encrypt-Key` | 核对启用态 `keyId` 与双端 AAD 开关一致；SPA 端对所有受保护接口（含 `GET`）统一附带 `X-Encrypt-Key` 请求头 |
| 浏览器跨域请求后前端 JS 读取不到 `X-Signature` 或 `X-Encrypt-*` 响应头 | 跨域响应未将自定义签名与加解密响应头加入 `Access-Control-Expose-Headers` | 保持 `ateng.cloud.gateway.security-headers.enabled=true` 并确保配置有效 CORS 来源，`GatewaySecurityHeadersFilter` 将在 `beforeCommit` 阶段自动合并暴露实际已写出的安全标头 |
| 滚动发布下游微服务时网关仍持续数秒报错连接拒绝 | 原生 Spring Cloud LoadBalancer 默认实例缓存 TTL 长达 35 秒 | 保持默认注入的 `ateng.cloud.gateway.traffic.cache-ttl: 3s` 并协同下游 `ateng-cloud-nacos` 优雅摘流停机时序 |
| 网关转发 `lb://<service>` 偶发命中 50051 端口或报 `404` / 协议异常 | 下游微服务同时使用相同应用名注册了 HTTP 实例与 Dubbo Triple 应用级实例（`register-mode=instance`） | 引入 `ateng-cloud-nacos` 并保持默认 `ateng.cloud.nacos.loadbalancer.exclude-non-http-dubbo-instances=true`，网关将在 `Gray` 层前自动剔除纯 Dubbo 实例 |
| 修改 `gateway-routes.json` 后路由未生效或依然走旧路由 | 新推送 JSON 存在语法错误、重复 `routeId` 或非法 URI，`GatewayRouteValidator` 触发快照兜底保护 | 查看网关 `ERROR` 日志定位校验失败项并修正 JSON，修正推送前内存将继续安全维持上一份 Last-Known Good Snapshot |
| 大文件上传请求或大报文加解密被熔断返回 HTTP 413 | 触发全局 `max-in-memory-size: 2MB`（或 `sign`/`crypto.max-body-size`）Netty 堆外内存硬护栏 | **严禁放宽网关内存限制做文件中转**，文件上传与下载统一走 `ateng-boot-storage` S3 预签名 URL 直传，流式通知切换为 SSE/二进制以触发直通绕过 |
| 生产环境公网可直接打开 `/docs` 或 `/swagger-ui.html` | 上线显式配置了 `ateng.cloud.gateway.openapi.guard-mode=PUBLIC` | 生产环境保持默认安全态 `guard-mode: DISABLED`（一键 404 关闭）或切换为 `SA_TOKEN` / 强口令 `BASIC` 认证 |
| WebSocket 推送大屏首帧时连接异常断开（超 `65536` 字节） | Spring Cloud Gateway / Reactor Netty 默认单帧上限仅为 `64KB` | 使用默认 `512KB` 或按业务快照体积上调 `ateng.cloud.gateway.websocket.max-frame-payload-length: 1MB`，同时确保下游服务端与客户端同步放大帧上限 |
| 开启 `crypto.enabled=true` 后 WS 握手报 400 或端侧子协议承载 JWT 透传上游 | 非规范客户端使用 `POST` 发起升级被拦截，或未开启 `ws-ticket` / `strip-subprotocol-bearer` | 确保客户端严格使用 `GET` + `Upgrade: websocket`；按需开启 `security.ws-ticket.enabled=true` 与 `security.strip-subprotocol-bearer=true` |

---

## 9. 完整 YAML 配置属性清单（全量生产模板）

在 Nacos 配置中心或网关主工程 `application.yml` 中按需裁剪下述全量配置模板：

```yaml
server:
  port: 9000

spring:
  application:
    name: ateng-gateway
  main:
    web-application-type: reactive
  config:
    import:
      - "optional:nacos:ateng-gateway.yml?group=DEFAULT_GROUP"
  cloud:
    gateway:
      routes:
        - id: order-service-route
          uri: lb://order-service
          predicates:
            - Path=/api/order/**
          filters:
            - AtengRetry=1
    loadbalancer:
      cache:
        ttl: 3s

ateng:
  cloud:
    gateway:
      enabled: true
      max-in-memory-size: 2MB
      connect-timeout: 3s
      response-timeout: 10s
      graceful-shutdown-enabled: true
      shutdown-timeout: 30s
      http-client-pool:
        max-idle-time: 20s
        max-life-time: 60s
        eviction-interval: 10s
        acquire-timeout: 5s
      websocket:
        max-frame-payload-length: 512KB
        proxy-ping: true
      security:
        enabled: true
        path-validation-enabled: true
        header-sanitize-enabled: true
        extra-sanitize-headers: []
        inject-gateway-caller: true
        client-ip-enabled: true
        trusted-proxy-count: 1
        trusted-proxy-cidrs: []
        sanitize-forwarded-for: true
        ip-filter-enabled: true
        ip-filter-timeout: 3s
        ip-filter-fail-closed: true
        ip-blacklist:
          - "192.168.100.1"
          - "10.99.0.0/16"
        ip-whitelist: []
        trace-enabled: true
        sa-token-enabled: true
        same-token-enabled: true
        same-token-fail-closed: true
        same-token-cache-ttl: 10s
        include-default-system-whitelist: true
        sa-token-redis-dao-enabled: true
        sa-token-redis-timeout: 3s
        default-login-type: login
        composite-login-id-enabled: true
        login-type-mappings:
          admin:
            - "/api/admin/**"
          member:
            - "/api/app/**"
        exclude-paths:
          - "/api/auth/login"
        anonymous-only-paths:
          - "/api/open/**"
        strip-subprotocol-bearer: false
        ws-ticket:
          enabled: false
          param-names:
            - ticket
            - ws_ticket
            - wsTicket
          strip-query-param: true
          redis-key-prefix: ""
      security-headers:
        enabled: true
        content-type-options: nosniff
        frame-options: SAMEORIGIN
        xss-protection: "0"
        hsts: "max-age=31536000; includeSubDomains"
        hsts-https-only: true
        remove-server-header: true
        remove-powered-by-header: true
        referrer-policy: strict-origin-when-cross-origin
        sse-anti-buffering-enabled: true
      dynamic-route:
        enabled: true
        data-id: gateway-routes.json
        group: DEFAULT_GROUP
        timeout: 5s
        allow-empty-routes: false
        max-content-size: 2MB
        max-route-count: 1000
        validate-factory-names: true
        reject-raw-retry-filter: false
      traffic:
        enabled: true
        fallback-to-default: true
        cache-ttl: 3s
        zone: zone-beijing-az1
        allow-inbound-tag: true
        allowed-tags: []
        invalid-tag-policy: STRIP
      tenant:
        enabled: true
        allow-header: false
        allow-header-paths: []
        header-name: X-Tenant-Id
        allow-super-admin-switch: false
        platform-tenant-ids: []
        fail-closed-when-platform-tenants-empty: true
        switch-validate-timeout: 3s
        super-admin-roles: ["super_admin"]
        super-admin-permissions: ["*", "*:*:*"]
      sign:
        enabled: true
        canonical-mode: STANDARD_V2
        algorithm: RSA
        sign-response: true
        sign-error-response: false
        app-id:
        allow-default-app-id-fallback: true
        body-enabled: true
        max-body-size: 2MB
        timestamp-threshold: 5m
        future-timestamp-skew: 30s
        nonce-max-capacity: 100000
        nonce-prefix: "ateng:gateway:sign:nonce:"
        nonce-redis-timeout: 3s
        nonce-fail-open: false
        async-verify-enabled: true
        secret-key: ${GATEWAY_SIGN_SECRET:YOUR_HMAC_SIGN_SECRET}
        rsa-public-key: ${GATEWAY_SIGN_RSA_PUBLIC_KEY:YOUR_RSA_VERIFY_PUBLIC_KEY}
        rsa-private-key: ${GATEWAY_SIGN_RSA_PRIVATE_KEY:YOUR_RSA_SIGN_PRIVATE_KEY}
        sm2-public-key: ${GATEWAY_SIGN_SM2_PUBLIC_KEY:YOUR_SM2_VERIFY_PUBLIC_KEY}
        sm2-private-key: ${GATEWAY_SIGN_SM2_PRIVATE_KEY:YOUR_SM2_SIGN_PRIVATE_KEY}
        apps:
          partner-01:
            enabled: true
            tenant-id: tenant-partner-01
            ip-whitelist:
              - "203.0.113.0/24"
            allowed-paths:
              - "/api/open/**"
            rsa-public-key: ${PARTNER_01_RSA_PUBLIC_KEY:YOUR_PARTNER_RSA_PUBLIC_KEY}
        header-app-id: X-App-Id
        header-timestamp: X-Timestamp
        header-nonce: X-Nonce
        header-signature: X-Signature
        include-paths:
          - "/api/open/**"
          - "/api/crypto/**"
        exclude-paths: []
        trusted-app-id-header: X-Sign-App-Id
        trusted-tenant-id-header: X-Tenant-Id
        trusted-headers: []
      crypto:
        enabled: true
        algorithm: SM2_SM4_GCM
        allow-client-algorithm-override: false
        response-key-mode: CLIENT_PUBLIC_KEY
        app-id: default
        active-key-id: v1
        max-body-size: 2MB
        aad-mode: STRICT
        bind-aad: false
        hkdf-direction-key-enabled: false
        decrypt-enabled: true
        encrypt-enabled: true
        required: true
        encrypt-error: false
        encrypt-empty-response: true
        strip-crypto-headers: true
        async-crypto-enabled: true
        include-paths:
          - "/api/crypto/**"
        exclude-paths: []
        decrypt-include-paths: []
        encrypt-include-paths: []
        rsa-server-private-key: ${GATEWAY_CRYPTO_RSA_PRIVATE_KEY:YOUR_RSA_SERVER_PRIVATE_KEY}
        rsa-client-public-key: ${GATEWAY_CRYPTO_RSA_PUBLIC_KEY:YOUR_RSA_CLIENT_PUBLIC_KEY}
        keys:
          v1:
            enabled: true
            sm2-server-private-key: ${GATEWAY_CRYPTO_SM2_PRIV_V1:YOUR_SM2_SERVER_PRIVATE_KEY}
            sm2-client-public-key: ${GATEWAY_CRYPTO_SM2_PUB_V1:YOUR_SM2_CLIENT_PUBLIC_KEY}
          v2:
            enabled: false
            sm2-server-private-key: ${GATEWAY_CRYPTO_SM2_PRIV_V2:YOUR_SM2_SERVER_PRIVATE_KEY}
            sm2-client-public-key: ${GATEWAY_CRYPTO_SM2_PUB_V2:YOUR_SM2_CLIENT_PUBLIC_KEY}
        header-app-id: X-App-Id
        header-encrypt-key: X-Encrypt-Key
        header-encrypt-iv: X-Encrypt-Iv
        header-key-id: X-Key-Id
        header-encrypt-alg: X-Encrypt-Alg
      rate-limiter:
        enabled: true
        header-name: X-App-Key
        header-fallback-names: []
        header-include-path: false
        header-fallback-to-ip: true
        normalize-api-path: true
        max-key-length: 128
        retry-after: 1s
      openapi:
        enabled: true
        path: /docs
        target-path: /swagger-ui.html
        guard-mode: DISABLED
        login-type:
        strip-basic-authorization-header: true
        required-role:
        required-permission:
        basic-auth:
          username: ${OPENAPI_BASIC_USER:admin}
          password: ${OPENAPI_BASIC_PASSWORD:YOUR_BASIC_PASSWORD}
      access-log:
        enabled: true
        slow-threshold: 3s
        exclude-paths:
          - "/actuator/**"
          - "/favicon.ico"
        include-query: true
        max-query-length: 256
        include-user-agent: false
        mask-keys:
          - customSecret
          - cvv
      metrics:
        enabled: true
      health:
        enabled: true
        down-on-route-degraded: false
      endpoint:
        enabled: true
        hyphenated-path: false
      cors:
        enabled: true
        fail-closed-on-error: true
        resolve-timeout: 3s
        default-max-age: 1h
        allowed-custom-schemes: []
        rules:
          - path-patterns:
              - "/.well-known/**"
            public-read-only: true

sa-token:
  token-name: satoken
  timeout: 86400
  same-token:
    project-key: ${SA_SAME_TOKEN_KEY:YOUR_SAME_TOKEN_PROJECT_KEY}

management:
  endpoints:
    web:
      exposure:
        include: health,info,atengGateway
```

---

> 配套场景体验工程、双模运行指南与 1:1 可运行 cURL 验证清单请参阅：[sample-cloud-gateway README](../ateng-cloud-samples/sample-cloud-gateway/README.md)。
