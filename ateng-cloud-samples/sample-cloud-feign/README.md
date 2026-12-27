# sample-cloud-feign 声明式 HTTP 客户端微服务场景体验工程

> 专注于演示与自验 `ateng-cloud-feign` 核心微服务治理特性在真实分布式场景下的开箱使用（包含真实 Nacos 服务发现与 LoadBalancer 路由、严格信封双模自适应解包、外部客户端零信任防 `Same-Token` 外泄、双向全链路上下文与语种/调用源传播、双层防雪崩重试、载荷有界防爆与 `/actuator/feignClients` 全景只读诊断）。

---

## 1. 快速启动与服务端口

- **默认 HTTP 端口**：`8080`（可在 `src/main/resources/application.yml` 中修改）
- **核心依赖**：`ateng-cloud-feign`、`ateng-cloud-nacos`、`spring-cloud-starter-loadbalancer`、`ateng-boot-web`、`spring-boot-starter-actuator`、`spring-boot-starter-test`
- **启动方式**：

  ```bash
  mvn spring-boot:run -pl ateng-cloud-samples/sample-cloud-feign
  ```

---

## 2. 运行环境与双模切换

- **默认/CI 模式**：内置离线模拟对端（`RemoteProductProviderController`、`RemoteToleranceProviderController`）与 `@Profile("!local")` 内存服务发现桩（默认关闭外部 Nacos 注册与配置强连接），无需启动外部中间件即可秒级跑通全部端到端测试；
- **Local 真实模式**：复制 `src/main/resources/application-local.example.yml` 为同目录下的 `application-local.yml`（已被 `.gitignore` 忽略，严禁提交真实凭据），将 `YOUR_NACOS_SERVER`、`YOUR_NACOS_USERNAME`、`YOUR_NACOS_PASSWORD`、`YOUR_NAMESPACE` 替换为实际环境参数后，激活 `local` 环境即可令无硬编码 URL 的 `DiscoveryProductFeignClient` 直连真实 Nacos 注册中心完成服务注册、LoadBalancer 服务发现路由与优雅下线注销：

  ```bash
  mvn spring-boot:run -pl ateng-cloud-samples/sample-cloud-feign -Dspring-boot.run.profiles=local
  ```

> [!NOTE]
> 本体验工程的 `application.yml` 为缩短自动化测试等待耗时，局部将 `ateng.cloud.feign.retry.period`/`max-period` 设为 `50ms`/`200ms`、将 `ateng.cloud.feign.payload.max-error-body-size` 设为 `64KB`、将 `ateng.cloud.nacos.drain-timeout` 设为 `100ms`；`ateng-cloud-feign` Starter 生产默认基线为 `100ms`/`1s` 与 `1MB`。

---

## 3. 核心 Controller 接口与一键体验

启动服务后，可通过以下三大领域 Controller 与 Actuator 端点直接发起体验（二进制流下载与 Actuator 端点除外，其余接口均返回规范 `Result<T>` 包装）：

| 功能场景 | Controller / 端点 | 请求方式与路径 | 快速体验 cURL 命令 |
| :--- | :--- | :--- | :--- |
| **自适应契约解包 (`AdaptiveUnwrap`)** | `FeignOrderConsumerController` | `GET /sample/cloud/feign/order/product/unwrap/{id}` | `curl -s "http://localhost:8080/sample/cloud/feign/order/product/unwrap/1"` |
| **原生 `Result<T>` 契约透传** | `FeignOrderConsumerController` | `GET /sample/cloud/feign/order/product/raw/{id}` | `curl -s "http://localhost:8080/sample/cloud/feign/order/product/raw/2"` |
| **全局白名单 `exclude-clients` 豁免解包** | `FeignOrderConsumerController` | `GET /sample/cloud/feign/order/product/excluded-unwrap/{id}` | `curl -s "http://localhost:8080/sample/cloud/feign/order/product/excluded-unwrap/1"` |
| **类级注解 `@AdaptiveUnwrap(false)` 豁免** | `FeignOrderConsumerController` | `GET /sample/cloud/feign/order/product/class-excluded/{id}` | `curl -s "http://localhost:8080/sample/cloud/feign/order/product/class-excluded/1"` |
| **方法级注解 `@AdaptiveUnwrap(false)` 豁免** | `FeignOrderConsumerController` | `GET /sample/cloud/feign/order/product/method-excluded/{id}` | `curl -s "http://localhost:8080/sample/cloud/feign/order/product/method-excluded/1"` |
| **注解 `@AdaptiveUnwrap(true)` 覆盖白名单解包** | `FeignOrderConsumerController` | `GET /sample/cloud/feign/order/product/forced-unwrap/{id}` | `curl -s "http://localhost:8080/sample/cloud/feign/order/product/forced-unwrap/1"` |
| **GET 多参数 POJO 自动绑定 (`@SpringQueryMap`)** | `FeignOrderConsumerController` | `GET /sample/cloud/feign/order/product/query` | `curl -s "http://localhost:8080/sample/cloud/feign/order/product/query?keyword=手机&category=数码&minPrice=1000&pageNum=1&pageSize=10"` |
| **二进制流无损下载 (`StreamPassthrough`)** | `FeignOrderConsumerController` | `GET /sample/cloud/feign/order/product/invoice/download` | `curl -s -o invoice.pdf "http://localhost:8080/sample/cloud/feign/order/product/invoice/download"` |
| **Multipart 表单文件与参数混合上传** | `FeignOrderConsumerController` | `POST /sample/cloud/feign/order/product/attachment/upload` | `curl -s -X POST "http://localhost:8080/sample/cloud/feign/order/product/attachment/upload" -F "file=@pom.xml" -F "description=发票凭证附件"` |
| **POST JSON 提交与四维上下文对称还原** | `FeignOrderConsumerController` | `POST /sample/cloud/feign/order/create` | `curl -s -X POST "http://localhost:8080/sample/cloud/feign/order/create" -H "Content-Type: application/json" -H "x-trace-id: trace-demo-100" -H "x-user-id: user-buyer-007" -H "x-tenant-id: tenant-demo-999" -H "X-Traffic-Tag: canary-v2" -d "{\"productId\":100,\"quantity\":2,\"deliveryAddress\":\"北京市海淀区中关村南大街1号\",\"remark\":\"工作日派送\"}"` |
| **原生基本类型 Null Fail-Fast 防卫** | `FeignOrderConsumerController` | `GET /sample/cloud/feign/order/product/primitive-null-guard` | `curl -s "http://localhost:8080/sample/cloud/feign/order/product/primitive-null-guard"` |
| **包装类型 `Long` Null 安全接收** | `FeignOrderConsumerController` | `GET /sample/cloud/feign/order/product/wrapper-null` | `curl -s "http://localhost:8080/sample/cloud/feign/order/product/wrapper-null"` |
| **`void` 返回体契约状态码校验** | `FeignOrderConsumerController` | `POST /sample/cloud/feign/order/product/void-success` | `curl -s -X POST "http://localhost:8080/sample/cloud/feign/order/product/void-success"` |
| **非幂等写接口读超时禁重试防雪崩** | `FeignToleranceController` | `POST /sample/cloud/feign/tolerance/write-timeout` | `curl -s -X POST "http://localhost:8080/sample/cloud/feign/tolerance/write-timeout"` |
| **只读 GET 读超时零重试保护慢服务** | `FeignToleranceController` | `GET /sample/cloud/feign/tolerance/get-timeout` | `curl -s "http://localhost:8080/sample/cloud/feign/tolerance/get-timeout"` |
| **TCP 建连超时 Full Jitter 弹性重试 1 次** | `FeignToleranceController` | `GET /sample/cloud/feign/tolerance/connect-timeout` | `curl -s "http://localhost:8080/sample/cloud/feign/tolerance/connect-timeout"` |
| **单 Client 级独立重试参数覆盖 (`custom-retry-client`)** | `FeignToleranceController` | `GET /sample/cloud/feign/tolerance/custom-retry` | `curl -s "http://localhost:8080/sample/cloud/feign/tolerance/custom-retry"` |
| **单 Client 级超时参数物理隔离 (`isolated-timeout-client`)** | `FeignToleranceController` | `GET /sample/cloud/feign/tolerance/isolated-timeout` | `curl -s "http://localhost:8080/sample/cloud/feign/tolerance/isolated-timeout"` |
| **10MB 响应载荷有界读取熔断 (`Payload Guard`)** | `FeignToleranceController` | `GET /sample/cloud/feign/tolerance/payload-overflow` | `curl -s "http://localhost:8080/sample/cloud/feign/tolerance/payload-overflow"` |
| **下游业务错误码因果解码 (`code=6001`)** | `FeignToleranceController` | `GET /sample/cloud/feign/tolerance/business-error` | `curl -s "http://localhost:8080/sample/cloud/feign/tolerance/business-error"` |
| **下游 HTTP 500 崩溃因果链保留 (`FeignException`)** | `FeignToleranceController` | `GET /sample/cloud/feign/tolerance/http-500` | `curl -s "http://localhost:8080/sample/cloud/feign/tolerance/http-500"` |
| **慢调用主动 WARN 告警探测 (`slow-call-client`)** | `FeignToleranceController` | `GET /sample/cloud/feign/tolerance/slow-call` | `curl -s "http://localhost:8080/sample/cloud/feign/tolerance/slow-call"` |
| **全链路上下文出站传播回显探查** | `FeignToleranceController` | `GET /sample/cloud/feign/tolerance/headers` | `curl -s "http://localhost:8080/sample/cloud/feign/tolerance/headers" -H "x-trace-id: trace-demo-888" -H "X-Traffic-Tag: canary-v1"` |
| **Nacos 服务发现 + LoadBalancer 声明式调用** | `FeignGovernanceController` | `GET /sample/cloud/feign/governance/discovery/product/{id}` | `curl -s "http://localhost:8080/sample/cloud/feign/governance/discovery/product/108"` |
| **服务发现态全维度上下文（含语种与调用源）回显** | `FeignGovernanceController` | `GET /sample/cloud/feign/governance/discovery/context` | `curl -s "http://localhost:8080/sample/cloud/feign/governance/discovery/context" -H "Accept-Language: zh-CN" -H "x-trace-id: trace-disc-1"` |
| **严格信封识别防误杀含数字 `code` 第三方裸 DTO** | `FeignGovernanceController` | `GET /sample/cloud/feign/governance/external/region/{code}` | `curl -s "http://localhost:8080/sample/cloud/feign/governance/external/region/110101"` |
| **`Optional<T>` 与 `dismiss404=true` 安全空值** | `FeignGovernanceController` | `GET /sample/cloud/feign/governance/external/optional/{id}` | `curl -s "http://localhost:8080/sample/cloud/feign/governance/external/optional/404"` |
| **`ResponseEntity<T>` 剥壳保留 HTTP 201 与响应头** | `FeignGovernanceController` | `GET /sample/cloud/feign/governance/external/entity/{id}` | `curl -s "http://localhost:8080/sample/cloud/feign/governance/external/entity/9"` |
| **外部客户端 `propagate-same-token=false` 防泄密验证** | `FeignGovernanceController` | `GET /sample/cloud/feign/governance/external/headers` | `curl -s "http://localhost:8080/sample/cloud/feign/governance/external/headers"` |
| **`LocalDateTime` / `LocalDate` / `IBaseEnum` 统一格式化** | `FeignGovernanceController` | `GET /sample/cloud/feign/governance/codec/search` | `curl -s "http://localhost:8080/sample/cloud/feign/governance/codec/search?keyword=phone"` |
| **HTTP 504 精准映射 `GATEWAY_TIMEOUT (504)`** | `FeignGovernanceController` | `GET /sample/cloud/feign/governance/tolerance/http-504` | `curl -s "http://localhost:8080/sample/cloud/feign/governance/tolerance/http-504"` |
| **默认禁 302 重定向防 `Same-Token` 跨跳泄露** | `FeignGovernanceController` | `GET /sample/cloud/feign/governance/tolerance/redirect-guard` | `curl -s "http://localhost:8080/sample/cloud/feign/governance/tolerance/redirect-guard"` |
| **超大 HTTP 500 错误响应体有界截断防 OOM** | `FeignGovernanceController` | `GET /sample/cloud/feign/governance/tolerance/error-truncation` | `curl -s "http://localhost:8080/sample/cloud/feign/governance/tolerance/error-truncation"` |
| **Feign 全景只读诊断快照（同源 `/actuator/feignClients`）** | `FeignGovernanceController` / Actuator | `GET /sample/cloud/feign/governance/diagnostics` / `GET /actuator/feignClients` | `curl -s "http://localhost:8080/actuator/feignClients"` |

---

## 4. 全真自动化回归命令

默认离线全矩阵（含 Starter 单元对抗、Sample 场景与全家桶冒烟）：

```bash
mvn test -pl ateng-cloud-feign,ateng-cloud-samples/sample-cloud-feign,ateng-cloud-samples/sample-cloud-smoke-test -am -T 1C -nsu -B
```

本地真实 Nacos 服务发现双模联调（需先准备本机忽略文件 `application-local.yml`）：

```bash
mvn test -pl ateng-cloud-samples/sample-cloud-feign -am -Dspring.profiles.active=local -Dtest=DiscoveryAndHardeningFeignTest,OrderConsumerFeignTest,ToleranceFeignTest -DfailIfNoTests=false -nsu -B
```

> 详细原理机制、配置清单与扩展定制，请参阅核心 Starter 文档：[ateng-cloud-feign README](../../ateng-cloud-feign/README.md)。
