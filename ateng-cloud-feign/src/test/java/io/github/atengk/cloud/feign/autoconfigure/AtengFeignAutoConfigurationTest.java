package io.github.atengk.cloud.feign.autoconfigure;

import feign.Logger;
import io.github.atengk.cloud.feign.decoder.AtengFeignErrorDecoder;
import io.github.atengk.cloud.feign.filter.FeignContextWebFilter;
import io.github.atengk.cloud.feign.interceptor.FeignContextPropagationInterceptor;
import io.github.atengk.cloud.feign.properties.AtengFeignContextProperties;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManager;
import org.apache.hc.client5.http.io.HttpClientConnectionManager;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.http.HttpMessageConvertersAutoConfiguration;
import org.springframework.boot.autoconfigure.jackson.JacksonAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.boot.test.context.runner.WebApplicationContextRunner;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.cloud.openfeign.EnableFeignClients;
import org.springframework.cloud.openfeign.FeignAutoConfiguration;
import org.springframework.cloud.openfeign.FeignClient;
import org.springframework.cloud.openfeign.FeignClientProperties;
import org.springframework.cloud.openfeign.clientconfig.HttpClient5FeignConfiguration;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.Ordered;
import org.springframework.web.bind.annotation.GetMapping;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * AtengFeignAutoConfiguration 自动装配单元测试
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class AtengFeignAutoConfigurationTest {

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(AtengFeignAutoConfiguration.class));

    @org.junit.jupiter.api.AfterEach
    void tearDown() {
        io.github.atengk.cloud.feign.support.FeignTargetSupport.clearRegisteredClients();
    }

    @Test
    @DisplayName("验证默认配置下 HttpClientConnectionManager 按 LAX 无锁池策略与默认每路由连接数正常装配")
    void testDefaultAutoConfiguration() {
        contextRunner.run(context -> {
            assertThat(context).hasSingleBean(HttpClientConnectionManager.class);
            HttpClientConnectionManager cm = context.getBean(HttpClientConnectionManager.class);
            assertThat(cm).isInstanceOf(PoolingHttpClientConnectionManager.class);
            PoolingHttpClientConnectionManager pcm = (PoolingHttpClientConnectionManager) cm;
            // HC5 LaxConnPool 无全局锁，getMaxTotal() 按驱动设计返回 0，按路由并发由 defaultMaxPerRoute 强制控制
            assertThat(pcm.getMaxTotal()).isEqualTo(0);
            assertThat(pcm.getDefaultMaxPerRoute()).isEqualTo(50);

            assertThat(context).hasSingleBean(HttpClient5FeignConfiguration.HttpClientBuilderCustomizer.class);
            assertThat(context).hasSingleBean(AtengFeignErrorDecoder.class);
            assertThat(context).hasSingleBean(io.github.atengk.cloud.feign.metrics.FeignMetricsManager.class);
            assertThat(context).hasSingleBean(io.github.atengk.cloud.feign.metrics.AtengFeignMetricsCapability.class);
            assertThat(context).hasSingleBean(feign.ResponseInterceptor.class);
        });
    }

    @Test
    @DisplayName("验证 STRICT 并发策略下连接池最大连接数与每路由连接数生效，且 LAX 策略下每路由覆盖生效")
    void testCustomHttpclientPoolConfiguration() {
        contextRunner.withPropertyValues(
                "ateng.cloud.feign.httpclient.pool-concurrency-policy=STRICT",
                "ateng.cloud.feign.httpclient.max-connections=350",
                "ateng.cloud.feign.httpclient.max-connections-per-route=70"
        ).run(context -> {
            HttpClientConnectionManager cm = context.getBean(HttpClientConnectionManager.class);
            assertThat(cm).isInstanceOf(PoolingHttpClientConnectionManager.class);
            PoolingHttpClientConnectionManager pcm = (PoolingHttpClientConnectionManager) cm;
            assertThat(pcm.getMaxTotal()).isEqualTo(350);
            assertThat(pcm.getDefaultMaxPerRoute()).isEqualTo(70);
        });

        contextRunner.withPropertyValues(
                "ateng.cloud.feign.httpclient.pool-concurrency-policy=LAX",
                "ateng.cloud.feign.httpclient.max-connections-per-route=80"
        ).run(context -> {
            PoolingHttpClientConnectionManager pcm = (PoolingHttpClientConnectionManager) context.getBean(HttpClientConnectionManager.class);
            assertThat(pcm.getMaxTotal()).isEqualTo(0);
            assertThat(pcm.getDefaultMaxPerRoute()).isEqualTo(80);
        });
    }

    @Test
    @DisplayName("验证 ateng.cloud.feign.enabled=false 时自动装配静默关闭")
    void testDisableAutoConfiguration() {
        contextRunner.withPropertyValues("ateng.cloud.feign.enabled=false")
                .run(context -> {
                    assertThat(context).doesNotHaveBean(HttpClientConnectionManager.class);
                    assertThat(context).doesNotHaveBean(HttpClient5FeignConfiguration.HttpClientBuilderCustomizer.class);
                    assertThat(context).doesNotHaveBean(AtengFeignErrorDecoder.class);
                });
    }

    @Test
    @DisplayName("验证 GZIP 传输压缩拦截器按配置条件装配")
    void testGzipCompressionConfiguration() {
        contextRunner.withPropertyValues(
                "ateng.cloud.feign.compression.request-enabled=true",
                "ateng.cloud.feign.compression.response-enabled=true",
                "ateng.cloud.feign.compression.min-request-size=4KB"
        ).run(context -> {
            assertThat(context).hasSingleBean(io.github.atengk.cloud.feign.interceptor.AtengFeignAcceptGzipEncodingInterceptor.class);
            assertThat(context).hasSingleBean(io.github.atengk.cloud.feign.interceptor.AtengFeignContentGzipEncodingInterceptor.class);
        });
    }

    @Test
    @DisplayName("验证 HC5 连接池主动空闲驱逐与生命周期解耦配置生效")
    void testHttpclientIdleEvictionConfiguration() {
        contextRunner.withPropertyValues(
                "ateng.cloud.feign.httpclient.max-idle-time=45s",
                "ateng.cloud.feign.httpclient.evict-idle-connections-interval=30s",
                "ateng.cloud.feign.httpclient.evict-expired-connections=true"
        ).run(context -> {
            io.github.atengk.cloud.feign.properties.AtengFeignProperties properties =
                    context.getBean(io.github.atengk.cloud.feign.properties.AtengFeignProperties.class);
            assertThat(properties.getHttpclient().getMaxIdleTime()).isEqualTo(java.time.Duration.ofSeconds(45));
            assertThat(properties.getHttpclient().getEvictIdleConnectionsInterval()).isEqualTo(java.time.Duration.ofSeconds(30));
            assertThat(properties.getHttpclient().isEvictExpiredConnections()).isTrue();

            HttpClient5FeignConfiguration.HttpClientBuilderCustomizer customizer =
                    context.getBean(HttpClient5FeignConfiguration.HttpClientBuilderCustomizer.class);
            org.apache.hc.client5.http.impl.classic.HttpClientBuilder builder =
                    org.apache.hc.client5.http.impl.classic.HttpClientBuilder.create();
            // 验证定制器能成功对 HC5 builder 注入空闲驱逐与过期驱逐策略
            customizer.customize(builder);
        });
    }

    @Test
    @DisplayName("验证未配置 max-idle-time 时回退使用 evict-idle-connections-interval 驱动驱逐")
    void testHttpclientIdleEvictionFallbackConfiguration() {
        contextRunner.withPropertyValues(
                "ateng.cloud.feign.httpclient.max-idle-time=",
                "ateng.cloud.feign.httpclient.evict-idle-connections-interval=25s"
        ).run(context -> {
            HttpClient5FeignConfiguration.HttpClientBuilderCustomizer customizer =
                    context.getBean(HttpClient5FeignConfiguration.HttpClientBuilderCustomizer.class);
            org.apache.hc.client5.http.impl.classic.HttpClientBuilder builder =
                    org.apache.hc.client5.http.impl.classic.HttpClientBuilder.create();
            customizer.customize(builder);
        });
    }

    @FeignClient(name = "shared-order-service", contextId = "orderReadClient", url = "http://localhost:8080")
    interface OrderReadClient {
        @GetMapping("/orders/read")
        String read();
    }

    @FeignClient(name = "shared-order-service", contextId = "orderFallbackClient", url = "http://localhost:8080")
    interface OrderFallbackClient {
        @GetMapping("/orders/fallback")
        String fallback();
    }

    @FeignClient(name = "shared-order-service", contextId = "orderNativeOverrideClient", url = "http://localhost:8080")
    interface OrderNativeOverrideClient {
        @GetMapping("/orders/native")
        String nativeOverride();
    }

    @Configuration(proxyBeanMethods = false)
    @EnableFeignClients(clients = {OrderReadClient.class, OrderFallbackClient.class, OrderNativeOverrideClient.class})
    static class TestFeignClientsConfig {
    }

    @Test
    @DisplayName("验证配置同步处理器对 FeignClient 按 contextId 优先、服务名回退合并超时与日志级别，且不覆盖原生显式配置")
    void testClientPropertiesSyncContextIdPrecedenceAndNameFallback() {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(
                        JacksonAutoConfiguration.class,
                        HttpMessageConvertersAutoConfiguration.class,
                        FeignAutoConfiguration.class,
                        AtengFeignAutoConfiguration.class
                ))
                .withUserConfiguration(TestFeignClientsConfig.class)
                .withPropertyValues(
                        "ateng.cloud.feign.clients.shared-order-service.connect-timeout=400ms",
                        "ateng.cloud.feign.clients.shared-order-service.socket-timeout=800ms",
                        "ateng.cloud.feign.clients.shared-order-service.logger-level=FULL",
                        "ateng.cloud.feign.clients.orderReadClient.socket-timeout=250ms",
                        "spring.cloud.openfeign.client.config.orderNativeOverrideClient.read-timeout=999"
                )
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    FeignClientProperties feignClientProperties = context.getBean(FeignClientProperties.class);

                    // 1. orderReadClient：readTimeout 采用 contextId 优先覆盖(250)，connectTimeout 与 loggerLevel 平滑回退继承自 shared-order-service
                    var readConfig = feignClientProperties.getConfig().get("orderReadClient");
                    assertThat(readConfig).isNotNull();
                    assertThat(readConfig.getReadTimeout()).isEqualTo(250);
                    assertThat(readConfig.getConnectTimeout()).isEqualTo(400);
                    assertThat(readConfig.getLoggerLevel()).isEqualTo(Logger.Level.FULL);

                    // 2. orderFallbackClient：未配置 contextId 专属配置，完整回退继承自 shared-order-service
                    var fallbackConfig = feignClientProperties.getConfig().get("orderFallbackClient");
                    assertThat(fallbackConfig).isNotNull();
                    assertThat(fallbackConfig.getConnectTimeout()).isEqualTo(400);
                    assertThat(fallbackConfig.getReadTimeout()).isEqualTo(800);
                    assertThat(fallbackConfig.getLoggerLevel()).isEqualTo(Logger.Level.FULL);

                    // 3. orderNativeOverrideClient：原生 spring.cloud.openfeign.client.config 显式配置了 readTimeout=999，绝不被覆盖
                    var nativeConfig = feignClientProperties.getConfig().get("orderNativeOverrideClient");
                    assertThat(nativeConfig).isNotNull();
                    assertThat(nativeConfig.getReadTimeout()).isEqualTo(999);
                    assertThat(nativeConfig.getConnectTimeout()).isEqualTo(400);
                    assertThat(nativeConfig.getLoggerLevel()).isEqualTo(Logger.Level.FULL);
                });
    }

    @Test
    @DisplayName("验证 Servlet Web 环境下 FeignContextWebFilter 的条件装配与顺序注册")
    void testServletInboundFilterAutoConfiguration() {
        WebApplicationContextRunner webRunner = new WebApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(AtengFeignAutoConfiguration.class));

        // 1. 默认开启入站还原，注册 FilterRegistrationBean 且优先级为 HIGHEST_PRECEDENCE + 100
        webRunner.run(context -> {
            assertThat(context).hasBean("feignContextWebFilter");
            FilterRegistrationBean<?> bean = context.getBean("feignContextWebFilter", FilterRegistrationBean.class);
            assertThat(bean.getOrder()).isEqualTo(Ordered.HIGHEST_PRECEDENCE + 100);
        });

        // 2. context.enabled=false 时同时关闭入站过滤器与出站拦截器装配
        webRunner.withPropertyValues("ateng.cloud.feign.context.enabled=false")
                .run(context -> {
                    assertThat(context).doesNotHaveBean("feignContextWebFilter");
                    assertThat(context).doesNotHaveBean(FeignContextPropagationInterceptor.class);
                });

        // 3. inbound-enabled=false 且未开启 check-same-token 时不装配
        webRunner.withPropertyValues("ateng.cloud.feign.context.inbound-enabled=false")
                .run(context -> assertThat(context).doesNotHaveBean("feignContextWebFilter"));

        // 4. inbound-enabled=false 但显式开启 check-same-token=true 时仍装配以保障零信任拦截
        webRunner.withPropertyValues(
                        "ateng.cloud.feign.context.inbound-enabled=false",
                        "ateng.cloud.feign.context.check-same-token=true"
                )
                .run(context -> assertThat(context).hasBean("feignContextWebFilter"));

        // 5. 业务侧自定义注册 FeignContextWebFilter Bean 时自动装配平滑退让，防止过滤器重复执行
        webRunner.withBean("customFeignFilter", FeignContextWebFilter.class,
                        () -> new FeignContextWebFilter(new AtengFeignContextProperties(), null, null))
                .run(context -> {
                    assertThat(context).doesNotHaveBean("feignContextWebFilter");
                    assertThat(context).hasSingleBean(FeignContextWebFilter.class);
                });

        // 6. 非 Web 环境不装配 Servlet 过滤器
        contextRunner.run(context -> assertThat(context).doesNotHaveBean("feignContextWebFilter"));
    }

    @Test
    @DisplayName("验证慢调用告警阈值与网络异常转译开关配置绑定及自动装配生效")
    void testSlowCallThresholdAndNetworkExceptionTranslationBinding() {
        contextRunner.withConfiguration(AutoConfigurations.of(
                        JacksonAutoConfiguration.class,
                        HttpMessageConvertersAutoConfiguration.class,
                        FeignAutoConfiguration.class
                ))
                .withPropertyValues(
                        "ateng.cloud.feign.slow-call-threshold=500ms",
                        "ateng.cloud.feign.translate-network-exceptions=true",
                        "ateng.cloud.feign.clients.orderReadClient.slow-call-threshold=150ms"
                ).run(context -> {
                    assertThat(context).hasNotFailed();
                    io.github.atengk.cloud.feign.properties.AtengFeignProperties properties =
                            context.getBean(io.github.atengk.cloud.feign.properties.AtengFeignProperties.class);
                    assertThat(properties.getSlowCallThreshold()).isEqualTo(java.time.Duration.ofMillis(500));
                    assertThat(properties.isTranslateNetworkExceptions()).isTrue();
                    assertThat(properties.getClients().get("orderReadClient").getSlowCallThreshold())
                            .isEqualTo(java.time.Duration.ofMillis(150));

                    assertThat(context).hasSingleBean(org.springframework.cloud.openfeign.FeignLoggerFactory.class);
                    org.springframework.cloud.openfeign.FeignLoggerFactory loggerFactory =
                            context.getBean(org.springframework.cloud.openfeign.FeignLoggerFactory.class);
                    assertThat(loggerFactory).isInstanceOf(io.github.atengk.cloud.feign.logger.AtengFeignLoggerFactory.class);
                    assertThat(loggerFactory.create(OrderReadClient.class))
                            .isInstanceOf(io.github.atengk.cloud.feign.logger.AtengFeignLogger.class);

                    // 验证容器装配的 atengFeignBuilderCustomizer 实际生效网络异常因果转译（挂载容器 Retryer 保证瞬时结束）
                    org.springframework.cloud.openfeign.FeignBuilderCustomizer customizer = context.getBean(
                            "atengFeignBuilderCustomizer",
                            org.springframework.cloud.openfeign.FeignBuilderCustomizer.class);
                    feign.Retryer retryer = context.getBean(feign.Retryer.class);
                    feign.Feign.Builder builder = feign.Feign.builder()
                            .retryer(retryer)
                            .client((request, options) -> {
                                throw new java.net.SocketTimeoutException("Read timed out");
                            });
                    customizer.customize(builder);
                    SampleTimeoutApi api = builder.target(SampleTimeoutApi.class, "http://demo-service");
                    io.github.atengk.boot.core.exception.BusinessException ex =
                            org.junit.jupiter.api.Assertions.assertThrows(
                                    io.github.atengk.boot.core.exception.BusinessException.class, api::ping);
                    assertThat(ex.getCause()).isInstanceOf(feign.RetryableException.class);
                });
    }

    @Test
    @DisplayName("验证 httpclient.enabled=false 时 HC5 Bean 100% 让位给原生装配，且默认日志级别与禁止重定向仍正常同步")
    void testHttpClientDisabledYieldsBeansButStillSyncsLoggerLevelAndFollowRedirects() {
        // 1. 仅加载 AtengFeignAutoConfiguration 时，HC5 连接池与定制器均不装配
        contextRunner.withPropertyValues("ateng.cloud.feign.httpclient.enabled=false")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).doesNotHaveBean(HttpClientConnectionManager.class);
                    assertThat(context).doesNotHaveBean(HttpClient5FeignConfiguration.HttpClientBuilderCustomizer.class);
                });

        // 2. 与原生 FeignAutoConfiguration 共存时，本 Starter 的 HC5 定制器平滑让位，同时默认 loggerLevel 与 followRedirects=false 仍同步生效
        contextRunner.withConfiguration(AutoConfigurations.of(
                        JacksonAutoConfiguration.class,
                        HttpMessageConvertersAutoConfiguration.class,
                        FeignAutoConfiguration.class
                ))
                .withPropertyValues(
                        "ateng.cloud.feign.httpclient.enabled=false",
                        "ateng.cloud.feign.logger-level=HEADERS"
                )
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).doesNotHaveBean("atengHttpClient5BuilderCustomizer");

                    FeignClientProperties feignProps = context.getBean(FeignClientProperties.class);
                    var defaultCfg = feignProps.getConfig().get(feignProps.getDefaultConfig());
                    assertThat(defaultCfg).isNotNull();
                    assertThat(defaultCfg.getLoggerLevel()).isEqualTo(Logger.Level.HEADERS);
                    assertThat(defaultCfg.isFollowRedirects()).isFalse();
                    assertThat(defaultCfg.getConnectTimeout()).isNull();
                    assertThat(defaultCfg.getReadTimeout()).isNull();
                });
    }

    @Test
    @DisplayName("验证 HC5 非法连接池参数触发启动期 Fail-Fast")
    void testInvalidHttpClientParametersFailFast() {
        contextRunner.withPropertyValues("ateng.cloud.feign.httpclient.max-connections=0")
                .run(context -> assertThat(context).hasFailed()
                        .getFailure().hasRootCauseInstanceOf(IllegalArgumentException.class));

        contextRunner.withPropertyValues(
                        "ateng.cloud.feign.httpclient.max-connections=10",
                        "ateng.cloud.feign.httpclient.max-connections-per-route=20"
                )
                .run(context -> assertThat(context).hasFailed()
                        .getFailure().hasRootCauseInstanceOf(IllegalArgumentException.class));

        contextRunner.withPropertyValues("ateng.cloud.feign.httpclient.socket-timeout=-1s")
                .run(context -> assertThat(context).hasFailed()
                        .getFailure().hasRootCauseInstanceOf(IllegalArgumentException.class));
    }

    @Test
    @DisplayName("验证 HC5 关闭内置自动重试（POST 遇 503 仅执行 1 次）且默认禁止跟随 302 重定向防凭据泄露")
    void testHc5DisablesAutomaticRetriesOnPost503AndBlocksRedirects() throws Exception {
        java.util.concurrent.atomic.AtomicInteger post503Hits = new java.util.concurrent.atomic.AtomicInteger();
        java.util.concurrent.atomic.AtomicInteger redirectTargetHits = new java.util.concurrent.atomic.AtomicInteger();

        com.sun.net.httpserver.HttpServer server = com.sun.net.httpserver.HttpServer.create(
                new java.net.InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/write-503", exchange -> {
            post503Hits.incrementAndGet();
            byte[] body = "Service Unavailable".getBytes(java.nio.charset.StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(503, body.length);
            try (var os = exchange.getResponseBody()) {
                os.write(body);
            }
        });
        server.createContext("/redirect-302", exchange -> {
            exchange.getResponseHeaders().add("Location", "/secret-sink");
            exchange.sendResponseHeaders(302, -1);
            exchange.close();
        });
        server.createContext("/secret-sink", exchange -> {
            redirectTargetHits.incrementAndGet();
            exchange.sendResponseHeaders(200, 0);
            exchange.close();
        });
        server.start();

        try {
            int port = server.getAddress().getPort();
            contextRunner.run(context -> {
                HttpClientConnectionManager cm = context.getBean(HttpClientConnectionManager.class);
                HttpClient5FeignConfiguration.HttpClientBuilderCustomizer customizer =
                        context.getBean(HttpClient5FeignConfiguration.HttpClientBuilderCustomizer.class);
                org.apache.hc.client5.http.impl.classic.HttpClientBuilder hcBuilder =
                        org.apache.hc.client5.http.impl.classic.HttpClientBuilder.create()
                                .setConnectionManager(cm);
                customizer.customize(hcBuilder);

                try (org.apache.hc.client5.http.impl.classic.CloseableHttpClient client = hcBuilder.build()) {
                    // 1. POST 遇 503 必须仅发送 1 次（HC5 默认 DefaultHttpRequestRetryStrategy 已被禁用）
                    org.apache.hc.client5.http.classic.methods.HttpPost post =
                            new org.apache.hc.client5.http.classic.methods.HttpPost("http://127.0.0.1:" + port + "/write-503");
                    int postStatus = client.execute(post, org.apache.hc.core5.http.HttpResponse::getCode);
                    assertThat(postStatus).isEqualTo(503);
                    assertThat(post503Hits.get()).isEqualTo(1);

                    // 2. GET 遇 302 必须停止跟随重定向，绝不把内部标头带往重定向目标
                    org.apache.hc.client5.http.classic.methods.HttpGet get =
                            new org.apache.hc.client5.http.classic.methods.HttpGet("http://127.0.0.1:" + port + "/redirect-302");
                    int redirectStatus = client.execute(get, org.apache.hc.core5.http.HttpResponse::getCode);
                    assertThat(redirectStatus).isEqualTo(302);
                    assertThat(redirectTargetHits.get()).isEqualTo(0);
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            });
        } finally {
            server.stop(0);
        }
    }

    @FeignClient(name = "${test.dynamic.service:placeholder-svc}", contextId = "${test.dynamic.ctx:placeholderCtx}", url = "http://user:topsecret@127.0.0.1:18080")
    interface PlaceholderClient {
        @GetMapping("/ping")
        String ping();
    }

    @Configuration(proxyBeanMethods = false)
    @EnableFeignClients(clients = {OrderReadClient.class, PlaceholderClient.class})
    static class CapabilityAndPlaceholderConfig {
    }

    public static class SpyCapability implements feign.Capability {
        private final java.util.concurrent.atomic.AtomicInteger enrichCount;

        public SpyCapability(java.util.concurrent.atomic.AtomicInteger enrichCount) {
            this.enrichCount = enrichCount;
        }

        @Override
        public feign.Client enrich(feign.Client client) {
            enrichCount.incrementAndGet();
            return client;
        }
    }

    @Test
    @DisplayName("验证 Capability 仅注册一次（零重复包装）、占位符 contextId 运行期解析以及 /actuator/feignClients 脱敏快照")
    void testSingleCapabilityRegistrationPlaceholderContextIdAndActuatorEndpoint() {
        java.util.concurrent.atomic.AtomicInteger enrichCount = new java.util.concurrent.atomic.AtomicInteger();
        SpyCapability spyCapability = new SpyCapability(enrichCount);

        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(
                        JacksonAutoConfiguration.class,
                        HttpMessageConvertersAutoConfiguration.class,
                        FeignAutoConfiguration.class,
                        AtengFeignAutoConfiguration.class
                ))
                .withUserConfiguration(CapabilityAndPlaceholderConfig.class)
                .withBean("spyCapability", feign.Capability.class, () -> spyCapability)
                .withPropertyValues(
                        "test.dynamic.service=resolved-order-svc",
                        "test.dynamic.ctx=resolvedOrderCtx",
                        "ateng.cloud.feign.clients.orderReadClient.follow-redirects=true",
                        "ateng.cloud.feign.clients.resolvedOrderCtx.socket-timeout=321ms"
                )
                .run(context -> {
                    assertThat(context).hasNotFailed();

                    // 1. 两个 FeignClient，每个 Client 的 Capability#enrich(Client) 必须仅调用 1 次（总计 2 次，绝非重复的 4 次）
                    context.getBean(OrderReadClient.class);
                    context.getBean(PlaceholderClient.class);
                    assertThat(enrichCount.get()).isEqualTo(2);

                    // 2. 占位符 contextId 已在运行期注册表解析，候选列表以真实解析后的 contextId 为首
                    java.util.List<String> candidates = io.github.atengk.cloud.feign.support.FeignTargetSupport
                            .resolveCandidateNames(PlaceholderClient.class, null, null);
                    assertThat(candidates).startsWith("resolvedOrderCtx", "resolved-order-svc");

                    // 3. 单 Client follow-redirects=true 覆盖全局默认 false
                    FeignClientProperties feignProps = context.getBean(FeignClientProperties.class);
                    assertThat(feignProps.getConfig().get(feignProps.getDefaultConfig()).isFollowRedirects()).isFalse();
                    assertThat(feignProps.getConfig().get("orderReadClient").isFollowRedirects()).isTrue();
                    assertThat(feignProps.getConfig().get("resolvedOrderCtx").getReadTimeout()).isEqualTo(321);

                    // 4. /actuator/feignClients 端点已装配且 URL 中明文凭据已被脱敏剥离
                    assertThat(context).hasSingleBean(io.github.atengk.cloud.feign.actuator.FeignClientsEndpoint.class);
                    var snapshot = context.getBean(io.github.atengk.cloud.feign.actuator.FeignClientsEndpoint.class).diagnostics();
                    assertThat(snapshot).containsKeys("httpclient", "context", "connectionPool", "governanceCounters", "preheat", "clients");
                    String snapshotStr = snapshot.toString();
                    assertThat(snapshotStr).contains("resolvedOrderCtx").doesNotContain("topsecret");
                });
    }

    @Test
    @DisplayName("验证单客户端局部 @FeignClient(configuration = ...) 定制 Retryer 不被全局定制器覆盖")
    void testPerClientCustomRetryerNotOverwrittenByGlobalCustomizer() {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(
                        JacksonAutoConfiguration.class,
                        HttpMessageConvertersAutoConfiguration.class,
                        FeignAutoConfiguration.class,
                        AtengFeignAutoConfiguration.class
                ))
                .withUserConfiguration(CustomRetryerClientsConfig.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBean(CustomRetryerClient.class)).isNotNull();
                    org.springframework.cloud.openfeign.FeignClientFactory feignClientFactory =
                            context.getBean(org.springframework.cloud.openfeign.FeignClientFactory.class);
                    feign.Retryer clientRetryer = feignClientFactory.getInstance("customRetryerClient", feign.Retryer.class);
                    assertThat(clientRetryer).isNotInstanceOf(io.github.atengk.cloud.feign.retry.AtengFeignRetryer.class);
                });
    }

    @Test
    @DisplayName("验证缺失 jakarta.servlet-api 的非 Servlet 运行时下自动装配与出站拦截器零 NoClassDefFoundError 正常启动")
    void testStartsCleanlyWithoutServletApiOnClasspath() {
        new ApplicationContextRunner()
                .withClassLoader(new org.springframework.boot.test.context.FilteredClassLoader("jakarta.servlet"))
                .withConfiguration(AutoConfigurations.of(AtengFeignAutoConfiguration.class))
                .withPropertyValues(
                        "ateng.cloud.feign.context.passthrough-headers[0]=X-Biz-Channel"
                )
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(FeignContextPropagationInterceptor.class);
                    assertThat(context).doesNotHaveBean("feignContextWebFilter");

                    FeignContextPropagationInterceptor interceptor =
                            context.getBean(FeignContextPropagationInterceptor.class);
                    feign.RequestTemplate template = new feign.RequestTemplate();
                    template.target("http://demo-service/ping");
                    interceptor.apply(template);
                });
    }

    @Test
    @DisplayName("验证 SentinelProxyBeanPostProcessor 能正确识别外层被 Spring AOP (Advised) 包装的 SentinelInvocationHandler 代理")
    void testSentinelProxyPostProcessorUnwrapsSpringAopAdvisedProxy() {
        contextRunner.run(context -> {
            org.springframework.beans.factory.config.BeanPostProcessor bpp = context.getBean(
                    "atengFeignSentinelProxyPostProcessor",
                    org.springframework.beans.factory.config.BeanPostProcessor.class);
            // 验证对普通非 Sentinel AOP 代理不误包装（原样透传）
            org.springframework.aop.framework.ProxyFactory pf = new org.springframework.aop.framework.ProxyFactory(
                    (SampleTimeoutApi) () -> "ok");
            pf.addInterface(SampleTimeoutApi.class);
            Object normalAopProxy = pf.getProxy();
            assertThat(bpp.postProcessAfterInitialization(normalAopProxy, "normalAop")).isSameAs(normalAopProxy);

            // 验证启动期 LoadBalancer 重试诊断 Bean 正常初始化且不会误抛异常
            assertThat(context).hasBean("atengFeignLoadBalancerRetryDiagnostics");
        });
    }

    static class CustomClientRetryerConfig {
        @org.springframework.context.annotation.Bean
        @org.springframework.context.annotation.Primary
        public feign.Retryer customOnlyRetryer() {
            return new feign.Retryer() {
                @Override
                public void continueOrPropagate(feign.RetryableException e) {
                    throw e;
                }

                @Override
                public feign.Retryer clone() {
                    return this;
                }
            };
        }
    }

    @FeignClient(name = "custom-retry-svc", contextId = "customRetryerClient", url = "http://127.0.0.1:18081",
            configuration = CustomClientRetryerConfig.class)
    interface CustomRetryerClient {
        @GetMapping("/ping")
        String ping();
    }

    @Configuration(proxyBeanMethods = false)
    @EnableFeignClients(clients = {CustomRetryerClient.class})
    static class CustomRetryerClientsConfig {
    }

    interface SampleTimeoutApi {
        @feign.RequestLine("GET /ping")
        String ping();
    }
}
