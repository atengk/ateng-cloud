package io.github.atengk.cloud.sample.feign;

import io.github.atengk.boot.core.code.CommonResultCode;
import io.github.atengk.boot.core.context.TenantContextHolder;
import io.github.atengk.boot.core.context.UserContextHolder;
import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.cloud.feign.metrics.FeignMetricsManager;
import io.github.atengk.cloud.feign.spi.SameTokenProvider;
import io.github.atengk.cloud.sample.feign.client.DiscoveryProductFeignClient;
import io.github.atengk.cloud.sample.feign.client.ExternalPartnerFeignClient;
import io.github.atengk.cloud.sample.feign.client.OrderRemoteFeignClient;
import io.github.atengk.cloud.sample.feign.client.ProductFeignClient;
import io.github.atengk.cloud.sample.feign.model.ProductDetailVO;
import io.github.atengk.cloud.sample.feign.model.ProductSearchQueryDTO;
import io.github.atengk.cloud.sample.feign.model.ProductStatusEnum;
import io.github.atengk.cloud.sample.feign.model.RegionCodeVO;
import io.micrometer.core.instrument.MeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.cloud.client.DefaultServiceInstance;
import org.springframework.cloud.client.ServiceInstance;
import org.springframework.cloud.client.discovery.DiscoveryClient;
import org.springframework.cloud.client.discovery.ReactiveDiscoveryClient;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Profile;
import org.springframework.context.i18n.LocaleContext;
import org.springframework.context.i18n.LocaleContextHolder;
import org.springframework.core.env.Environment;
import org.springframework.core.env.Profiles;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import reactor.core.publisher.Flux;

import java.net.ServerSocket;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Feign 服务发现（离线桩 / local 真实 Nacos 双模自适应）、零信任隔离与全场景加固端到端集成测试
 *
 * @author Ateng
 * @since 2026-12-27
 */
@SpringBootTest(
        classes = SampleFeignApplication.class,
        webEnvironment = SpringBootTest.WebEnvironment.DEFINED_PORT
)
@Import({
        DiscoveryAndHardeningFeignTest.OfflineDiscoveryConfig.class,
        DiscoveryAndHardeningFeignTest.TestSameTokenConfig.class
})
@DirtiesContext
@DisplayName("Feign 服务发现双模与全场景加固端到端测试")
class DiscoveryAndHardeningFeignTest {

    private static final String TEST_SAME_TOKEN = "satoken-governance-secret-2026";
    private static volatile int allocatedPort;

    @DynamicPropertySource
    static void configureProperties(DynamicPropertyRegistry registry) {
        allocatedPort = findAvailablePort();
        registry.add("server.port", () -> allocatedPort);
        registry.add("test.server.port", () -> allocatedPort);
    }

    private static int findAvailablePort() {
        try (ServerSocket socket = new ServerSocket(0)) {
            socket.setReuseAddress(true);
            int localPort = socket.getLocalPort();
            return localPort >= 10000 ? localPort : 20000 + (int) (Math.random() * 30000);
        } catch (Exception e) {
            return 20000 + (int) (Math.random() * 30000);
        }
    }

    /**
     * 离线服务发现内存桩：仅在非 local 模式下激活；开启 -Dspring.profiles.active=local 后自动让位给真实 Nacos 注册中心
     */
    @TestConfiguration
    @Profile("!local")
    static class OfflineDiscoveryConfig {

        @Bean
        public DiscoveryClient offlineDiscoveryClient(@Value("${test.server.port:8080}") int serverPort) {
            return new DiscoveryClient() {
                @Override
                public String description() {
                    return "OfflineFeignDiscoveryClient";
                }

                @Override
                public List<ServiceInstance> getInstances(String serviceId) {
                    if ("sample-cloud-feign".equalsIgnoreCase(serviceId)) {
                        return List.of(new DefaultServiceInstance(
                                "sample-cloud-feign-offline-1",
                                "sample-cloud-feign",
                                "127.0.0.1",
                                serverPort,
                                false
                        ));
                    }
                    return Collections.emptyList();
                }

                @Override
                public List<String> getServices() {
                    return List.of("sample-cloud-feign");
                }
            };
        }

        @Bean
        public ReactiveDiscoveryClient offlineReactiveDiscoveryClient(DiscoveryClient discoveryClient) {
            return new ReactiveDiscoveryClient() {
                @Override
                public String description() {
                    return "OfflineFeignReactiveDiscoveryClient";
                }

                @Override
                public Flux<ServiceInstance> getInstances(String serviceId) {
                    return Flux.fromIterable(discoveryClient.getInstances(serviceId));
                }

                @Override
                public Flux<String> getServices() {
                    return Flux.fromIterable(discoveryClient.getServices());
                }
            };
        }
    }

    @TestConfiguration
    static class TestSameTokenConfig {
        @Bean
        public SameTokenProvider governanceSameTokenProvider() {
            return () -> TEST_SAME_TOKEN;
        }
    }

    @Autowired
    private DiscoveryProductFeignClient discoveryProductFeignClient;

    @Autowired
    private ExternalPartnerFeignClient externalPartnerFeignClient;

    @Autowired
    private ProductFeignClient productFeignClient;

    @Autowired
    private OrderRemoteFeignClient orderRemoteFeignClient;

    @Autowired
    private DiscoveryClient discoveryClient;

    @Autowired
    private Environment environment;

    @Autowired
    private TestRestTemplate restTemplate;

    @Autowired(required = false)
    private MeterRegistry meterRegistry;

    private LocaleContext previousLocaleContext;

    @BeforeEach
    void setUp() throws InterruptedException {
        previousLocaleContext = LocaleContextHolder.getLocaleContext();
        // 在 local 真实 Nacos 模式下等待本机测试实例完成服务注册与订阅同步，避免竞态
        if (environment.acceptsProfiles(Profiles.of("local"))) {
            long deadline = System.currentTimeMillis() + 15_000L;
            boolean registered = false;
            while (System.currentTimeMillis() < deadline) {
                List<ServiceInstance> instances = discoveryClient.getInstances("sample-cloud-feign");
                if (instances != null && instances.stream().anyMatch(i -> i.getPort() == allocatedPort)) {
                    registered = true;
                    break;
                }
                Thread.sleep(300L);
            }
            assertThat(registered)
                    .as("local 模式下 sample-cloud-feign 必须在真实 Nacos 中成功注册并发现端口 %d", allocatedPort)
                    .isTrue();
        }
    }

    @AfterEach
    void tearDown() {
        MDC.clear();
        UserContextHolder.clear();
        TenantContextHolder.clear();
        LocaleContextHolder.setLocaleContext(previousLocaleContext);
    }

    @Test
    @DisplayName("1. 验证无硬编码 URL 的服务发现态 FeignClient（离线桩 / local 真实 Nacos + LoadBalancer）完成自适应解包与全维度上下文透传")
    void testServiceDiscoveryClientUnwrapAndFullContextPropagation() {
        // 1.1 商品查询（验证 Nacos Discovery / LoadBalancer -> HC5 -> Adaptive Unwrap）
        ProductDetailVO product = discoveryProductFeignClient.getProductById(108L);
        assertThat(product).isNotNull();
        assertThat(product.getId()).isEqualTo(108L);
        assertThat(product.getSkuCode()).isEqualTo("SKU-108");

        // 1.2 全维度上下文（四维 + Accept-Language 语种 + X-Origin-Service + 灰度 + Same-Token）经由服务发现全链路对称还原
        MDC.put("traceId", "trace-discovery-2026");
        MDC.put("X-Traffic-Tag", "canary-nacos");
        UserContextHolder.setUserId("user-discovery-01");
        TenantContextHolder.setTenantId("tenant-discovery-01");
        LocaleContextHolder.setLocale(Locale.SIMPLIFIED_CHINESE);

        Map<String, String> observed = discoveryProductFeignClient.echoGovernanceContext();
        assertThat(observed).isNotNull();
        assertThat(observed.get("traceId")).isEqualTo("trace-discovery-2026");
        assertThat(observed.get("userId")).isEqualTo("user-discovery-01");
        assertThat(observed.get("tenantId")).isEqualTo("tenant-discovery-01");
        assertThat(observed.get("locale")).isEqualTo("zh-CN");
        assertThat(observed.get("originService")).isEqualTo("sample-cloud-feign");
        assertThat(observed.get("trafficTag")).isEqualTo("canary-nacos");
        assertThat(observed.get("sameToken")).isEqualTo(TEST_SAME_TOKEN);

        // 1.3 验证对外 HTTP 体验路由同样可达
        ResponseEntity<String> discoveryHttp = restTemplate.getForEntity(
                "/sample/cloud/feign/governance/discovery/product/108", String.class);
        assertThat(discoveryHttp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(discoveryHttp.getBody()).contains("SKU-108");
    }

    @Test
    @DisplayName("2. 验证外部客户端阻断 Same-Token 泄露、严格信封防误杀含数字 code 裸 DTO、Optional/dismiss404 与 ResponseEntity 解包")
    void testExternalClientZeroTrustStrictEnvelopeOptionalDismiss404AndResponseEntity() {
        // 2.1 外部客户端 propagate-same-token=false 严禁泄露任何 Same-Token 标头
        Map<String, String> externalHeaders = externalPartnerFeignClient.echoExternalHeaders();
        assertThat(externalHeaders)
                .doesNotContainKeys("same-token", "sa-same-token", "same_token");

        // 2.2 第三方含数字 code=110101 的裸 DTO 原样反序列化，绝不误判为 Result 报错
        RegionCodeVO region = externalPartnerFeignClient.getRegionCode(110101);
        assertThat(region).isNotNull();
        assertThat(region.getCode()).isEqualTo(110101);
        assertThat(region.getName()).isEqualTo("北京市东城区");

        // 2.3 Optional<T> 正常值、data=null 及 dismiss404=true 遇 HTTP 404 均安全返回 Optional
        Optional<ProductDetailVO> found = externalPartnerFeignClient.findOptionalProduct(5L);
        assertThat(found).isPresent();
        assertThat(found.get().getSkuCode()).isEqualTo("OPT-SKU-5");
        assertThat(externalPartnerFeignClient.findOptionalProduct(0L)).isEmpty();
        assertThat(externalPartnerFeignClient.findOptionalProduct(404L)).isEmpty();

        // 2.4 ResponseEntity<T> 剥离 Result 同时保留 HTTP 201 状态码与自定义响应头
        ResponseEntity<ProductDetailVO> entity = externalPartnerFeignClient.getProductEntity(9L);
        assertThat(entity.getStatusCode().value()).isEqualTo(201);
        assertThat(entity.getHeaders().getFirst("X-Provider-Version")).isEqualTo("v2026");
        assertThat(entity.getBody()).isNotNull();
        assertThat(entity.getBody().getSkuCode()).isEqualTo("ENT-SKU-9");

        // 2.5 验证对应体验控制器 HTTP 路由
        assertThat(restTemplate.getForEntity("/sample/cloud/feign/governance/external/region/110101", String.class)
                .getBody()).contains("北京市东城区");
        assertThat(restTemplate.getForEntity("/sample/cloud/feign/governance/external/optional/404", String.class)
                .getBody()).contains("\"present\":false");
        assertThat(restTemplate.getForEntity("/sample/cloud/feign/governance/external/entity/9", String.class)
                .getBody()).contains("v2026");
        assertThat(restTemplate.getForEntity("/sample/cloud/feign/governance/external/headers", String.class)
                .getBody()).doesNotContain(TEST_SAME_TOKEN);
    }

    @Test
    @DisplayName("3. 验证时间与 IBaseEnum 统一格式化（QueryMap + RequestParam）、504 映射、302 禁重定向与超大错误体有界截断")
    void testCodecFormatting504RedirectGuardAndErrorBodyTruncation() {
        // 3.1 QueryMap + RequestParam 自动格式化 LocalDateTime / LocalDate / IBaseEnum
        ProductSearchQueryDTO query = new ProductSearchQueryDTO(
                "laptop",
                LocalDateTime.of(2026, 12, 27, 9, 30, 0),
                LocalDate.of(2026, 12, 27),
                ProductStatusEnum.ON_SALE
        );
        Map<String, String> echoedCodec = productFeignClient.searchWithTemporalAndEnum(
                query, ProductStatusEnum.OFF_SHELF, LocalDateTime.of(2026, 12, 27, 18, 0, 0));
        assertThat(echoedCodec)
                .containsEntry("keyword", "laptop")
                .containsEntry("startTime", "2026-12-27 09:30:00")
                .containsEntry("bizDate", "2026-12-27")
                .containsEntry("status", "1")
                .containsEntry("statusParam", "2")
                .containsEntry("queryTime", "2026-12-27 18:00:00");

        // 3.2 HTTP 504 -> CommonResultCode.GATEWAY_TIMEOUT (504)
        BusinessException ex504 = assertThrows(BusinessException.class, () -> orderRemoteFeignClient.getHttp504());
        assertThat(ex504.getCode()).isEqualTo(CommonResultCode.GATEWAY_TIMEOUT.getCode());

        // 3.3 HTTP 302 默认不跟随重定向并提示检查 follow-redirects
        BusinessException ex302 = assertThrows(BusinessException.class, () -> orderRemoteFeignClient.getRedirect302());
        assertThat(ex302.getMsg()).contains("重定向");

        // 3.4 256KB 超大 HTTP 500 错误体按 max-error-body-size(64KB) 安全截断，保留 500 状态码且绝不误抛 413
        BusinessException ex500 = assertThrows(BusinessException.class, () -> orderRemoteFeignClient.getHuge500());
        assertThat(ex500.getCode()).isEqualTo(CommonResultCode.INTERNAL_SERVER_ERROR.getCode());

        // 3.5 验证对应体验路由
        assertThat(restTemplate.getForEntity("/sample/cloud/feign/governance/codec/search?keyword=phone", String.class)
                .getBody()).contains("2026-12-27 09:30:00");
        assertThat(restTemplate.getForEntity("/sample/cloud/feign/governance/tolerance/http-504", String.class)
                .getBody()).contains("\"errorCode\":504");
        assertThat(restTemplate.getForEntity("/sample/cloud/feign/governance/tolerance/redirect-guard", String.class)
                .getBody()).contains("HTTP-302-Redirect-Guard");
        assertThat(restTemplate.getForEntity("/sample/cloud/feign/governance/tolerance/error-truncation", String.class)
                .getBody()).contains("\"errorCode\":500");
    }

    @Test
    @DisplayName("4. 验证 /actuator/feignClients 只读诊断端点与 Micrometer HC5 连接池水位指标实时生效")
    void testActuatorFeignClientsEndpointAndHc5PoolMetrics() {
        // 先触发一次调用确保 HC5 连接池产生路由统计
        discoveryProductFeignClient.getProductById(1L);

        ResponseEntity<String> actuatorResp = restTemplate.getForEntity("/actuator/feignClients", String.class);
        assertThat(actuatorResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(actuatorResp.getBody())
                .contains("discoveryProductFeignClient")
                .contains("external-partner-client")
                .contains("connectionPool")
                .contains("governanceCounters")
                .contains("preheat")
                .doesNotContain(TEST_SAME_TOKEN);

        ResponseEntity<String> controllerDiag = restTemplate.getForEntity(
                "/sample/cloud/feign/governance/diagnostics", String.class);
        assertThat(controllerDiag.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(controllerDiag.getBody()).contains("discoveryProductFeignClient");

        if (meterRegistry != null) {
            assertThat(meterRegistry.find(FeignMetricsManager.METRIC_HC5_POOL_LEASED).gauge()).isNotNull();
            assertThat(meterRegistry.find(FeignMetricsManager.METRIC_HC5_POOL_AVAILABLE).gauge()).isNotNull();
            assertThat(meterRegistry.find(FeignMetricsManager.METRIC_HC5_POOL_PENDING).gauge()).isNotNull();
            assertThat(meterRegistry.find(FeignMetricsManager.METRIC_HC5_POOL_MAX).gauge()).isNotNull();
        }
    }
}
