# sample-cloud-gateway 响应式微服务 API 网关体验工程

> 专注于演示与自验 `ateng-cloud-gateway` 核心微服务网关特性（两阶段 15 层安全与治理管道、零信任安全鉴权、统一规范 `STANDARD_V2` 多算法签名防重放、边缘 `STRICT` AAD/HKDF 混合加解密与 `Encrypt-then-Sign`、动态路径级 CORS、同 ID 遮蔽双轨动态路由、可路由健康前置复合灰度链、弹性防雪崩重试、429/403 限流转译及 `/actuator/health` + `/actuator/atengGateway` 六维观测）在纯响应式 WebFlux/Netty 场景下的开箱使用。

---

## 1. 快速启动与服务端口

- **默认 HTTP 端口**：`9000`（`application.yml` 测试默认使用随机端口 `0`，直接运行时可按需指定 `--server.port=9000`）
- **主启动类**：`io.github.atengk.cloud.sample.gateway.SampleGatewayApplication`
- **架构纯洁性**：100% 运行于 Spring WebFlux / Netty 响应式事件循环，**绝对物理隔离 `ateng-boot-web` / Servlet 依赖**
- **启动方式**：

```bash
mvn spring-boot:run -pl ateng-cloud-samples/sample-cloud-gateway -Dspring-boot.run.arguments="--server.port=9000"
```

---

## 2. 运行环境与双模切换

- **默认/CI 模式**：显式配置 `spring.cloud.nacos.discovery.enabled=false` 与 `config.enabled=false`，基于 Spring Cloud Gateway 原生 `forward:/` 内部转发路由与测试内存桩，无需启动外部 Nacos、Redis 或下游微服务集群即可秒级启动运行并跑通全量验证；
- **Local 真实模式**：复制 `src/main/resources/application-local.example.yml` 为 `application-local.yml` 并填入真实 Nacos 地址与认证凭据，通过 `-Dspring-boot.run.profiles=local`（或 `-Dspring.profiles.active=local`）启动与联调（`application-local.yml` 已被 `.gitignore` 忽略）。

---

## 3. 核心 Controller 接口与一键体验

> **说明**：网关作为分布式边缘反向代理层，对外统一暴露 `/api/**` 边缘路由端点；客户端请求经由网关全局过滤器链与路由断言后，在内部通过响应式 `forward:/` 转发至对应微服务领域的底层 Controller 契约。其中 `/api/crypto/**` 加解密网关功能在默认 `application.yml` 中处于 `enabled=false` 零侵入状态，如需手工 `curl` 实测真加解密拦截，请在启动命令追加 `--ateng.cloud.gateway.crypto.enabled=true` 并配置测试公钥/私钥。

| 功能场景 | 承接 Controller 契约 | 网关边缘代理请求方式与路径 | 快速体验 cURL 命令 |
| :--- | :--- | :--- | :--- |
| **集中登录与令牌签发** | `GatewayAuthController#login` | `GET /api/auth/login` | `curl "http://localhost:9000/api/auth/login?userId=10001&tenantId=tenant-888"` |
| **受保护用户信息** | `GatewayAuthController#userInfo` | `GET /api/auth/user-info` | `curl -H "satoken: YOUR_TOKEN" "http://localhost:9000/api/auth/user-info"` |
| **Same-Token 与上下文回显** | `GatewayAuthController#inspectContext` | `GET /api/auth/inspect-context` | `curl -H "satoken: YOUR_TOKEN" "http://localhost:9000/api/auth/inspect-context"` |
| **纯匿名通道防会话穿透** | `GatewayAuthController#anonymousScreen` | `GET /api/auth/anonymous-screen` | `curl -H "Cookie: satoken=YOUR_TOKEN" -H "X-User-Id: forged" "http://localhost:9000/api/auth/anonymous-screen"` |
| **登录会话注销** | `GatewayAuthController#logout` | `POST /api/auth/logout` | `curl -X POST -H "satoken: YOUR_TOKEN" "http://localhost:9000/api/auth/logout"` |
| **管理端多账号登录与模拟** | `GatewayMultiAccountAuthController#adminLogin` | `GET /api/admin/login` | `curl "http://localhost:9000/api/admin/login?userId=1001&tenantId=000000&roles=super_admin"` |
| **管理端受保护看板与切租户** | `GatewayMultiAccountAuthController#adminDashboard` | `GET /api/admin/dashboard` | `curl -H "satoken-admin: YOUR_ADMIN_TOKEN" -H "X-Tenant-Id: tenant-200" "http://localhost:9000/api/admin/dashboard"` |
| **管理端白名单上下文同步** | `GatewayMultiAccountAuthController#adminPublicNotice` | `GET /api/admin/public/notice` | `curl -H "satoken-admin: YOUR_ADMIN_TOKEN" "http://localhost:9000/api/admin/public/notice"` |
| **会员端登录 (TokenSession)** | `GatewayMultiAccountAuthController#memberLogin` | `GET /api/app/login` | `curl "http://localhost:9000/api/app/login?userId=2002&tenantId=tenant-app"` |
| **会员端受保护接口校验** | `GatewayMultiAccountAuthController#memberProfile` | `GET /api/app/profile` | `curl -H "satoken-member: YOUR_MEMBER_TOKEN" "http://localhost:9000/api/app/profile"` |
| **动态路由定义查询** | `GatewayRouteTrafficController#definitions` | `GET /api/route/definitions` | `curl "http://localhost:9000/api/route/definitions"` |
| **动态路由热更刷新** | `GatewayRouteTrafficController#refresh` | `POST /api/route/refresh` | `curl -X POST "http://localhost:9000/api/route/refresh"` |
| **全链路流量染色调度** | `GatewayRouteTrafficController#orderDispatch` | `GET /api/order/dispatch` | `curl -H "X-Traffic-Tag: canary-v2" "http://localhost:9000/api/order/dispatch?orderId=ORD-1001"` |
| **金丝雀全下线平滑降级** | `GatewayRouteTrafficController#canaryFallback` | `GET /api/order/fallback` | `curl "http://localhost:9000/api/order/fallback?orderId=ORD-1002"` |
| **开放平台 HMAC 加签同步** | `GatewaySecurityGuardController#syncMerchantOrder` | `POST /api/open/merchant/sync-order` | `curl -X POST -H "Content-Type: application/json" -H "X-App-Id: sample-app" -H "X-Timestamp: YOUR_TS" -H "X-Nonce: YOUR_NONCE" -H "X-Signature: YOUR_SIG" -d '{"orderId":"ORD-001","merchantId":"MCH-01","amount":199.50,"channel":"ALIPAY"}' "http://localhost:9000/api/open/merchant/sync-order"` |
| **开放平台 GET 签名校验** | `GatewaySecurityGuardController#queryMerchantOrder` | `GET /api/open/merchant/query-order` | `curl -H "X-App-Id: sample-app" -H "X-Timestamp: YOUR_TS" -H "X-Nonce: YOUR_NONCE" -H "X-Signature: YOUR_SIG" "http://localhost:9000/api/open/merchant/query-order?orderId=ORD-001"` |
| **开放平台受信上下文回显** | `GatewaySecurityGuardController#inspectOpenMerchantContext` | `POST /api/open/merchant/inspect-context` | `curl -X POST -H "X-Open-App: open-active" -H "X-Open-Ts: YOUR_TS" -H "X-Open-Nonce: YOUR_NONCE" -H "X-Open-Sig: YOUR_SIG" "http://localhost:9000/api/open/merchant/inspect-context"` |
| **开放平台 304 缓存跳过回签** | `GatewaySecurityGuardController#cacheProbe` | `GET /api/open/merchant/cache-probe` | `curl -i -H "If-None-Match: \"v1-etag\"" -H "X-App-Id: sample-app" -H "X-Timestamp: YOUR_TS" -H "X-Nonce: YOUR_NONCE" -H "X-Signature: YOUR_SIG" "http://localhost:9000/api/open/merchant/cache-probe"` |
| **开放平台 204 空体跳过回签** | `GatewaySecurityGuardController#acknowledgeOrder` | `DELETE /api/open/merchant/ack` | `curl -i -X DELETE -H "X-App-Id: sample-app" -H "X-Timestamp: YOUR_TS" -H "X-Nonce: YOUR_NONCE" -H "X-Signature: YOUR_SIG" "http://localhost:9000/api/open/merchant/ack"` |
| **边缘混合加解密结算接口** | `GatewayCryptoController#checkout` | `POST /api/crypto/checkout` | `curl -X POST -H "Content-Type: application/json" -H "X-App-Id: app-mall" -H "X-Encrypt-Key: YOUR_ENCRYPTED_KEY" -H "X-Encrypt-Iv: YOUR_GCM_IV" -H "X-Key-Id: v1" -H "X-Encrypt-Alg: RSA_AES_GCM" -d '{"cipherText":"YOUR_CIPHERTEXT"}' "http://localhost:9000/api/crypto/checkout"` |
| **SPA 会话密钥 GET 握手加密** | `GatewayCryptoController#spaProfile` | `GET /api/crypto/spa/profile` | `curl -H "X-Encrypt-Key: YOUR_ENCRYPTED_SESSION_KEY" "http://localhost:9000/api/crypto/spa/profile"` |
| **加密路由下 SSE 流式直通** | `GatewayCryptoController#streamEvents` | `GET /api/crypto/stream/events` | `curl -N -H "Accept: text/event-stream" "http://localhost:9000/api/crypto/stream/events"` |
| **POST SSE 请求解密与流式透传** | `GatewayCryptoController#postStreamEvents` | `POST /api/crypto/stream/events` | `curl -N -X POST -H "Content-Type: application/json" -H "Accept: text/event-stream" -d '{"orderNo":"CHAT-1","amountCents":1}' "http://localhost:9000/api/crypto/stream/events"` |
| **内联图片零缓冲直通** | `GatewayCryptoController#previewImage` | `GET /api/crypto/preview/image` | `curl -i "http://localhost:9000/api/crypto/preview/image"` |
| **OIDC 公开只读发现端点** | `GatewayOpenProtocolController#openidConfiguration` | `GET /.well-known/openid-configuration` | `curl -H "Origin: https://any-spa.example.com" "http://localhost:9000/.well-known/openid-configuration"` |
| **OAuth2 令牌与表单直通** | `GatewayOpenProtocolController#issueToken` | `POST /oauth2/token` | `curl -X POST -H "Content-Type: application/x-www-form-urlencoded" -d "grant_type=authorization_code&client_id=spa-client-1&code=demo" "http://localhost:9000/oauth2/token"` |
| **OAuth2 UserInfo 匿名隔离** | `GatewayOpenProtocolController#userinfo` | `GET /oauth2/userinfo` | `curl -H "Authorization: Bearer YOUR_ACCESS_TOKEN" "http://localhost:9000/oauth2/userinfo"` |
| **2MB 载荷硬防爆探测** | `GatewaySecurityGuardController#payloadGuard` | `POST /api/security/payload-guard` | `curl -X POST -H "Content-Type: application/octet-stream" --data-binary "@test.bin" "http://localhost:9000/api/security/payload-guard"` |
| **IP 黑白名单防卫探测** | `GatewaySecurityGuardController#ipGuard` | `GET /api/security/ip-guard` | `curl -H "X-Forwarded-For: 203.0.113.50" "http://localhost:9000/api/security/ip-guard"` |
| **目录穿越与路径规范化** | `GatewaySecurityGuardController#pathGuard` | `GET /api/security/path-guard` | `curl "http://localhost:9000///api///security/path-guard"` |
| **标头剥离与真实 IP 解析** | `GatewaySecurityGuardController#inspectEdgeHeaders` | `GET /api/security/inspect-edge-headers` | `curl -H "X-User-Id: forged-999" -H "X-Forwarded-For: 1.1.1.1, 203.0.113.195" "http://localhost:9000/api/security/inspect-edge-headers"` |
| **读请求建连失败重试 1 次** | `GatewayResilienceController#queryInventory` | `GET /api/resilience/query-inventory` | `curl "http://localhost:9000/api/resilience/query-inventory?skuCode=SKU-IPHONE-16"` |
| **非幂等写请求零重试** | `GatewayResilienceController#createOrder` | `POST /api/resilience/create-order` | `curl -X POST "http://localhost:9000/api/resilience/create-order"` |
| **限流 HTTP 429 契约转译** | `GatewayResilienceController#seckillSpike` | `GET /api/resilience/seckill-spike` | `curl -i "http://localhost:9000/api/resilience/seckill-spike"` |
| **下游滚动重启 502 转译** | `GatewayResilienceController#simulateNodeRestart` | `GET /api/resilience/simulate-node-restart` | `curl "http://localhost:9000/api/resilience/simulate-node-restart?type=premature"` |
| **SSE 流式零缓冲直通** | `GatewayResilienceController#orderEvents` | `GET /api/resilience/order-events` | `curl -N -H "Accept: text/event-stream" "http://localhost:9000/api/resilience/order-events"` |
| **受管业务异常保真透传** | `GatewayResilienceController#businessError` | `GET /api/resilience/business-error` | `curl "http://localhost:9000/api/resilience/business-error"` |
| **系统未知异常脱敏兜底** | `GatewayResilienceController#serverError` | `GET /api/resilience/server-error` | `curl "http://localhost:9000/api/resilience/server-error"` |
| **响应式健康探针联动** | `GatewayHealthIndicator#health` | `GET /actuator/health` | `curl "http://localhost:9000/actuator/health"` |
| **全景健康与六维运维诊断** | `GatewayPanoramaEndpoint#report` | `GET /actuator/atengGateway` | `curl "http://localhost:9000/actuator/atengGateway"` |

---

## 4. 全真自动化回归命令

```bash
# 1. 离线全量回归（零外部中间件依赖）
mvn test -pl ateng-cloud-gateway,ateng-cloud-samples/sample-cloud-gateway -am -T 1C -nsu -B

# 2. Local 真实 Nacos 集群双模联调（需先配置 application-local.yml）
mvn test -pl ateng-cloud-samples/sample-cloud-gateway -Dspring.profiles.active=local -nsu -B
```

- 回归用例涵盖 `SampleGatewayHttpBoundaryE2EIntegrationTest`（真实 Netty 代理 `X-Trace-Id` 严格单值、2MB 边界与异常透传）、`SampleGatewayExceptionIntegrationTest`（短路异常响应单值 `X-Trace-Id` 及错误信封校验）、`SampleGatewayWebSocketIntegrationTest`（RFC 6455 WebSocket 握手短票据原子消费与身份注入、Query 参数与子协议 Bearer 剥离、`GatewayCryptoFilter` 绕行、租户锁定及 `1MB` 大帧配置与 200KB 代理穿透）、`SampleGatewayDynamicCorsAndProtocolIntegrationTest`（动态路径级 CORS 预检/拒止/公开只读剥离凭证、Opt-in `allowed-custom-schemes` 放行桌面壳 `tauri://localhost` 与拦截危险协议、全局加解密与签名排除下 `form-urlencoded` 零污染透传及 `globalcors` 向后兼容）、`SampleGatewayTenantAllowHeaderPathsIntegrationTest`（路径级匿名租户头放行与防跨越隔离）以及 `SampleGatewayLocalMiddlewareDualModeIntegrationTest`（`/actuator/health` `atengGateway` 健康组件与 `/actuator/atengGateway` `observability` 指标快照验证，及 `local` 环境下直连真实 Nacos 服务注册发现、动态路由热更与 `[]` 快照守卫回滚并 `@AfterEach` 零残留清理）。

> 详细原理机制、配置清单与扩展定制，请参阅核心 Starter 文档：[ateng-cloud-gateway README](../../ateng-cloud-gateway/README.md)。
