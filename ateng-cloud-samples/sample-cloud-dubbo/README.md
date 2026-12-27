# sample-cloud-dubbo 高性能 RPC 微服务场景体验工程

> 专注于演示与自验 `ateng-cloud-dubbo` 核心微服务治理能力在真实分布式拓扑场景下的开箱使用。

---

## 1. 快速启动与服务端口

- **默认 HTTP 端口**：`8080`（可在 `application.yml` 中自定义修改）
- **Triple RPC 端口**：`50051`
- **治理自省端点**：`GET /actuator/dubboServices`
- **启动方式**：
  ```bash
  # 方式一：IDE 中直接运行 SampleDubboApplication.java 的 main 方法
  # 方式二：Maven 命令行启动
  mvn spring-boot:run -pl ateng-cloud-samples/sample-cloud-dubbo
  ```

---

## 2. 运行环境与双模切换

- **默认/CI 模式（离线自洽）**：内置提供者与自洽环境配置（`dubbo.registry.address=N/A`），无需启动外部 Nacos 注册中心即可秒级启动工程并跑通全部端到端测试（包含真实 `threads=1, queues=0` 的 Triple 与经典 TCP `dubbo` 过载 429 压测）；
- **Local 真实模式（直连物理 Nacos 集群）**：
  - 复制 `src/main/resources/application-local.example.yml` 为 `src/main/resources/application-local.yml` 并填写真实 Nacos 地址与凭据（默认对齐 `register-mode: instance`）；
  - 启动或测试时指定 `-Dspring.profiles.active=local` 即可自动走真实 Nacos 注册发现与 `TagStateRouter` 集群路由（`application-local.yml` 已被 `.gitignore` 物理忽略，严禁提交真实凭据）。

---

## 3. 核心 Controller 接口与一键体验

应用启动后，可通过以下 cURL 命令直接体验交易业务消费、微服务治理容灾与只读自省端点：

| 功能场景 | Controller / 端点 | 请求方式与路径 | 快速体验 cURL 命令 |
| :--- | :--- | :--- | :--- |
| **单笔原生 POJO 强契约结算** | `DubboTradeConsumerController` | `POST /sample/cloud/dubbo/trade/settle/pojo` | `curl -s -X POST "http://localhost:8080/sample/cloud/dubbo/trade/settle/pojo" -H "Content-Type: application/json" -d "{\"orderNo\":\"ORD_20261103_001\",\"accountId\":999001,\"amount\":258.50,\"tradeType\":\"PURCHASE\"}"` |
| **单笔统一包装 Result 契约结算** | `DubboTradeConsumerController` | `POST /sample/cloud/dubbo/trade/settle/result` | `curl -s -X POST "http://localhost:8080/sample/cloud/dubbo/trade/settle/result" -H "Content-Type: application/json" -d "{\"orderNo\":\"ORD_20261103_002\",\"accountId\":999002,\"amount\":88.00,\"tradeType\":\"PURCHASE\"}"` |
| **业务失败断言转译** | `DubboTradeConsumerController` | `POST /sample/cloud/dubbo/trade/settle/failed` | `curl -s -X POST "http://localhost:8080/sample/cloud/dubbo/trade/settle/failed" -H "Content-Type: application/json" -d "{\"orderNo\":\"ORD_FAIL_001\",\"accountId\":999003,\"amount\":999999.00,\"tradeType\":\"PURCHASE\"}"` |
| **Triple 原生 Server Stream 流式对账** | `DubboTradeConsumerController` | `GET /sample/cloud/dubbo/trade/stream/bills` | `curl -s "http://localhost:8080/sample/cloud/dubbo/trade/stream/bills?accountId=10001&limit=5"` |
| **全链路上下文、调用源与灰度穿透** | `DubboTradeConsumerController` | `GET /sample/cloud/dubbo/trade/context/probe` | `curl -s "http://localhost:8080/sample/cloud/dubbo/trade/context/probe" -H "X-User-Id: user-vip-01" -H "X-Tenant-Id: tenant-trade" -H "X-Traffic-Tag: canary-v2" -H "Accept-Language: en-US"` |
| **Web 边界参数格式防卫拦截** | `DubboGovernanceConsumerController` | `POST /sample/cloud/dubbo/governance/validation` | `curl -s -X POST "http://localhost:8080/sample/cloud/dubbo/governance/validation" -H "Content-Type: application/json" -d "{\"username\":\"ateng-admin\",\"age\":25}"` |
| **RPC 协议边界 Bean 参数防卫** | `DubboGovernanceConsumerController` | `POST /sample/cloud/dubbo/governance/validation/rpc` | `curl -s -X POST "http://localhost:8080/sample/cloud/dubbo/governance/validation/rpc" -H "Content-Type: application/json" -d "{\"username\":\"\",\"age\":0}"` |
| **RPC 集合容器级联参数校验** | `DubboGovernanceConsumerController` | `POST /sample/cloud/dubbo/governance/validation/batch` | `curl -s -X POST "http://localhost:8080/sample/cloud/dubbo/governance/validation/batch" -H "Content-Type: application/json" -d "[{\"username\":\"ateng-ok\",\"age\":20},{\"username\":\"\",\"age\":0}]"` |
| **RPC 标量方法签名参数校验** | `DubboGovernanceConsumerController` | `GET /sample/cloud/dubbo/governance/validation/scalar` | `curl -s "http://localhost:8080/sample/cloud/dubbo/governance/validation/scalar?accountId=0&bizCode="` |
| **Optional 空返回防 NPE 归一化** | `DubboGovernanceConsumerController` | `GET /sample/cloud/dubbo/governance/optional-user` | `curl -s "http://localhost:8080/sample/cloud/dubbo/governance/optional-user?id=0"` |
| **受管业务异常因果保真 (404)** | `DubboGovernanceConsumerController` | `GET /sample/cloud/dubbo/governance/business-exception` | `curl -s "http://localhost:8080/sample/cloud/dubbo/governance/business-exception"` |
| **底层未受检异常因果转译 (500)** | `DubboGovernanceConsumerController` | `GET /sample/cloud/dubbo/governance/custom-exception` | `curl -s "http://localhost:8080/sample/cloud/dubbo/governance/custom-exception"` |
| **核心线程池过载 429 限流保护** | `DubboGovernanceConsumerController` | `GET /sample/cloud/dubbo/governance/overload` | `curl -s "http://localhost:8080/sample/cloud/dubbo/governance/overload"` |
| **RPC 慢调用监测与 Micrometer 打点** | `DubboGovernanceConsumerController` | `GET /sample/cloud/dubbo/governance/slow-call` | `curl -s "http://localhost:8080/sample/cloud/dubbo/governance/slow-call?sleepMillis=3200"` |
| **Dubbo 3 原生客户端 Mock 降级** | `DubboGovernanceConsumerController` | `GET /sample/cloud/dubbo/governance/mock/fallback` | `curl -s "http://localhost:8080/sample/cloud/dubbo/governance/mock/fallback?id=888"` |
| **正常在线健康直连调用** | `DubboGovernanceConsumerController` | `GET /sample/cloud/dubbo/governance/mock/live` | `curl -s "http://localhost:8080/sample/cloud/dubbo/governance/mock/live?id=123"` |
| **零信任 Same-Token 受信凭据校验** | `DubboGovernanceConsumerController` | `GET /sample/cloud/dubbo/governance/same-token` | `curl -s "http://localhost:8080/sample/cloud/dubbo/governance/same-token"` |
| **只读 Dubbo 治理全景自省端点** | `DubboServicesEndpoint` | `GET /actuator/dubboServices` | `curl -s "http://localhost:8080/actuator/dubboServices"` |

---

## 4. 全真自动化回归命令

```bash
# 离线自洽全量回归（默认/CI 准出）
mvn test -pl ateng-cloud-dubbo,ateng-cloud-samples/sample-cloud-dubbo -am -T 1C -nsu -B

# Local 真实 Nacos 集群双模回归（需预先配置本地 application-local.yml）
mvn test -pl ateng-cloud-dubbo,ateng-cloud-samples/sample-cloud-dubbo -Dspring.profiles.active=local -nsu -B
```

> 详细原理机制、配置清单与扩展定制，请参阅核心 Starter 文档：[ateng-cloud-dubbo README](../../ateng-cloud-dubbo/README.md)。
