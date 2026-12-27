package io.github.atengk.cloud.sample.dubbo;

import io.github.atengk.cloud.dubbo.actuator.DubboServicesEndpoint;
import io.github.atengk.cloud.dubbo.filter.DubboTrafficTagFilter;
import io.github.atengk.cloud.sample.dubbo.api.GrayEchoRpcService;
import io.github.atengk.cloud.sample.dubbo.api.UserRpcService;
import org.apache.dubbo.config.annotation.DubboReference;
import org.apache.dubbo.rpc.Constants;
import org.apache.dubbo.rpc.RpcContext;
import org.apache.dubbo.rpc.RpcException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.core.env.Environment;
import org.springframework.core.env.Profiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.util.TestSocketUtils;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * 双模测试：离线模式自动跳过远端依赖；激活 {@code -Dspring.profiles.active=local} 时直连真实 Nacos 集群，
 * 端到端验证应用级服务注册与发现、集群层 {@code DubboTrafficTagClusterFilter} + {@code TagStateRouter} 路由与
 * {@code /actuator/dubboServices} 零凭据脱敏共存诊断。
 *
 * @author Ateng
 * @since 2026-12-27
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
public class LocalNacosDualModeDubboRpcTest {

    @DynamicPropertySource
    static void configureProperties(DynamicPropertyRegistry registry) {
        int dubboPort = TestSocketUtils.findAvailableTcpPort();
        registry.add("dubbo.protocol.port", () -> dubboPort);
        registry.add("test.dual.dubbo.port", () -> dubboPort);
    }

    /**
     * 离线默认直连本机随机端口；激活 local profile 时由 application-local.yml 置空 dubbo.test.reference.url 走真实 Nacos 发现
     */
    @DubboReference(url = "${dubbo.test.reference.url:tri://127.0.0.1:${test.dual.dubbo.port}}", check = false, timeout = 5000)
    private UserRpcService userRpcService;

    @DubboReference(url = "${dubbo.test.reference.url:tri://127.0.0.1:${test.dual.dubbo.port}}", check = false, timeout = 5000)
    private GrayEchoRpcService grayEchoRpcService;

    @Autowired
    private Environment environment;

    @Autowired(required = false)
    private DubboServicesEndpoint dubboServicesEndpoint;

    @AfterEach
    void tearDown() {
        io.github.atengk.cloud.traffic.context.TrafficContextHolder.clear();
        MDC.clear();
        RpcContext.removeClientAttachment();
    }

    @Test
    @DisplayName("双模自洽校验：离线直连与 local 真实 Nacos 服务发现、集群灰度路由及脱敏诊断全链路验证")
    @SuppressWarnings("unchecked")
    void testDualModeDiscoveryTrafficRoutingAndActuatorDiagnostics() throws Exception {
        boolean isLocalProfile = environment.acceptsProfiles(Profiles.of("local"));
        if (isLocalProfile) {
            String registryAddress = environment.getProperty("dubbo.registry.address", "N/A");
            Assumptions.assumeTrue(!"N/A".equalsIgnoreCase(registryAddress),
                    "local profile 下未配置真实 Nacos 地址，跳过远端实测");
            // 给真实 Nacos 注册表短暂同步发现窗口（最多轮询 10 秒等待服务元数据同步就绪）
            String pingResp = waitUntilNacosServiceReady();
            assertThat(pingResp).isEqualTo("pong: local-nacos-ready");
        } else {
            assertThat(userRpcService.ping("offline-ready")).isEqualTo("pong: offline-ready");
        }

        // 1. 验证集群层 DubboTrafficTagClusterFilter 弹性平滑降级至基线实例
        MDC.put(DubboTrafficTagFilter.DEFAULT_TRAFFIC_TAG_HEADER, "canary-not-deployed");
        assertThat(grayEchoRpcService.echo("dual")).isEqualTo("baseline:dual");

        // 2. 验证强隔离 tagForce=true 在不存在目标灰度实例时 Fail-Fast 阻断
        RpcContext.getClientAttachment().setAttachment(Constants.FORCE_USE_TAG, "true");
        assertThrows(RpcException.class, () -> grayEchoRpcService.echo("strict"));
        RpcContext.removeClientAttachment();
        MDC.clear();

        // 3. 验证 /actuator/dubboServices 输出与零凭据脱敏
        if (dubboServicesEndpoint != null) {
            Map<String, Object> snapshot = dubboServicesEndpoint.dubboServices();
            Map<String, Object> coexistence = (Map<String, Object>) snapshot.get("nacosCoexistence");
            assertThat(coexistence).isNotNull();
            if (isLocalProfile) {
                List<String> registries = (List<String>) coexistence.get("activeRegistries");
                assertThat(registries).isNotEmpty();
                for (String reg : registries) {
                    assertThat(reg).doesNotContain("password=").doesNotContain("@");
                }
            }
        }
    }

    private String waitUntilNacosServiceReady() throws InterruptedException {
        long deadline = System.currentTimeMillis() + 10_000L;
        Throwable lastError = null;
        while (System.currentTimeMillis() < deadline) {
            try {
                return userRpcService.ping("local-nacos-ready");
            } catch (Throwable ex) {
                lastError = ex;
                Thread.sleep(400L);
            }
        }
        throw new AssertionError("等待真实 Nacos 服务发现就绪超时: "
                + (lastError != null ? lastError.getMessage() : "unknown"), lastError);
    }
}
