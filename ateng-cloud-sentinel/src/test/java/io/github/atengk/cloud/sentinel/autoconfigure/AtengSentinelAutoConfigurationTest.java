package io.github.atengk.cloud.sentinel.autoconfigure;

import com.alibaba.cloud.sentinel.endpoint.SentinelHealthIndicator;
import com.alibaba.csp.sentinel.adapter.spring.webmvc_v6x.SentinelWebInterceptor;
import com.alibaba.csp.sentinel.adapter.spring.webmvc_v6x.callback.BlockExceptionHandler;
import com.alibaba.csp.sentinel.adapter.spring.webmvc_v6x.callback.RequestOriginParser;
import com.alibaba.csp.sentinel.adapter.spring.webmvc_v6x.config.SentinelWebMvcConfig;
import com.alibaba.csp.sentinel.adapter.web.common.UrlCleaner;
import com.alibaba.csp.sentinel.annotation.aspectj.SentinelResourceAspect;
import feign.Feign;
import io.github.atengk.cloud.sentinel.advice.SentinelBlockExceptionAdvice;
import io.github.atengk.cloud.sentinel.advice.SentinelExceptionTraceAdvice;
import io.github.atengk.cloud.sentinel.aspect.AtengSentinelResourceAspect;
import io.github.atengk.cloud.sentinel.cleaner.AtengUrlCleaner;
import io.github.atengk.cloud.sentinel.endpoint.SentinelBlockCounter;
import io.github.atengk.cloud.sentinel.endpoint.SentinelPanoramaEndpoint;
import io.github.atengk.cloud.sentinel.event.SentinelCircuitBreakerObserver;
import io.github.atengk.cloud.sentinel.feign.AtengSentinelFeignBuilder;
import io.github.atengk.cloud.sentinel.handler.AtengBlockExceptionHandler;
import io.github.atengk.cloud.sentinel.health.AtengSentinelHealthIndicator;
import io.github.atengk.cloud.sentinel.http.AtengSentinelHttpRequestInterceptor;
import io.github.atengk.cloud.sentinel.interceptor.AtengSentinelWebInterceptor;
import io.github.atengk.cloud.sentinel.metrics.SentinelMetricsManager;
import io.github.atengk.cloud.sentinel.metrics.SentinelSlotMetricsCallback;
import io.github.atengk.cloud.sentinel.parser.AtengRequestOriginParser;
import io.github.atengk.cloud.sentinel.policy.SentinelTracePolicy;
import io.github.atengk.cloud.sentinel.properties.AtengSentinelProperties;
import io.github.atengk.cloud.sentinel.template.AtengSentinelTemplate;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import jakarta.servlet.http.HttpServletRequest;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.actuate.endpoint.EndpointId;
import org.springframework.boot.actuate.endpoint.annotation.Endpoint;
import org.springframework.boot.actuate.endpoint.web.PathMapper;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.FilteredClassLoader;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.boot.test.context.runner.WebApplicationContextRunner;
import org.springframework.boot.web.client.RestClientCustomizer;
import org.springframework.boot.web.client.RestTemplateCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpStatus;
import org.springframework.web.servlet.HandlerExceptionResolver;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link AtengSentinelAutoConfiguration} 与 {@link AtengSentinelActuatorAutoConfiguration} 分层自动装配测试
 *
 * @author Ateng
 * @since 2026-10-29
 */
class AtengSentinelAutoConfigurationTest {

    private final WebApplicationContextRunner webContextRunner = new WebApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                    AtengSentinelAutoConfiguration.class,
                    AtengSentinelActuatorAutoConfiguration.class));

    private final ApplicationContextRunner nonWebContextRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                    AtengSentinelAutoConfiguration.class,
                    AtengSentinelActuatorAutoConfiguration.class));

    @Test
    @DisplayName("Servlet Web 宿主默认全量装配：核心、WebMVC、切面、HTTP 客户端、指标、探针与全景端点全部就位")
    void testDefaultWebAutoConfiguration() {
        webContextRunner
                .withUserConfiguration(MeterRegistryAndInterceptorConfig.class)
                .withPropertyValues("feign.sentinel.enabled=true")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(SentinelTracePolicy.class);
                    assertThat(context).hasSingleBean(AtengSentinelTemplate.class);
                    assertThat(context).hasSingleBean(SentinelBlockCounter.class);
                    assertThat(context).hasSingleBean(AtengUrlCleaner.class);
                    assertThat(context).hasSingleBean(UrlCleaner.class);

                    assertThat(context).hasSingleBean(AtengBlockExceptionHandler.class);
                    assertThat(context).hasSingleBean(BlockExceptionHandler.class);
                    assertThat(context).hasSingleBean(AtengRequestOriginParser.class);
                    assertThat(context).hasSingleBean(RequestOriginParser.class);
                    assertThat(context).hasSingleBean(SentinelBlockExceptionAdvice.class);
                    assertThat(context).hasSingleBean(SentinelExceptionTraceAdvice.class);

                    // 验证原生 SentinelWebInterceptor 被无感升级为修复版 AtengSentinelWebInterceptor
                    assertThat(context.getBean(SentinelWebInterceptor.class))
                            .isInstanceOf(AtengSentinelWebInterceptor.class);

                    // 验证增强切面、Feign Builder、HTTP 拦截器（默认不自动挂全局 Customizer）
                    assertThat(context.getBean(SentinelResourceAspect.class))
                            .isInstanceOf(AtengSentinelResourceAspect.class);
                    assertThat(context.getBean("feignSentinelBuilder"))
                            .isInstanceOf(AtengSentinelFeignBuilder.class);
                    assertThat(context).hasSingleBean(AtengSentinelHttpRequestInterceptor.class);
                    assertThat(context).doesNotHaveBean(RestClientCustomizer.class);
                    assertThat(context).doesNotHaveBean(RestTemplateCustomizer.class);

                    // 验证指标绑定、熔断观察器、无阻塞健康探针与连字符 PathMapper
                    SentinelMetricsManager metricsManager = context.getBean(SentinelMetricsManager.class);
                    assertThat(metricsManager.isMicrometerBound()).isTrue();
                    assertThat(context).hasSingleBean(SentinelSlotMetricsCallback.class);
                    assertThat(context).hasSingleBean(SentinelCircuitBreakerObserver.class);
                    assertThat(context).hasSingleBean(SentinelPanoramaEndpoint.class);
                    assertThat(context.getBean(SentinelHealthIndicator.class))
                            .isInstanceOf(AtengSentinelHealthIndicator.class);
                    PathMapper pathMapper = context.getBean("atengSentinelPanoramaPathMapper", PathMapper.class);
                    assertThat(pathMapper.getRootPath(EndpointId.of("sentinelPanorama")))
                            .isEqualTo("sentinel-panorama");

                    AtengSentinelProperties props = context.getBean(AtengSentinelProperties.class);
                    assertThat(props.getTrace().isEnabled()).isTrue();
                    assertThat(props.getTrace().isTraceBusinessException()).isFalse();
                    assertThat(props.getTrace().getIgnoreExceptions()).isEmpty();
                });
    }

    @Test
    @DisplayName("非 Servlet 宿主隔离（纯 Dubbo/MQ 容器）：跳过全部 Servlet Bean，核心门面与指标平滑运行")
    void testNonServletHostIsolation() {
        nonWebContextRunner.run(context -> {
            assertThat(context).hasNotFailed();
            // 核心宿主中立 Bean 正常加载
            assertThat(context).hasSingleBean(SentinelTracePolicy.class);
            assertThat(context).hasSingleBean(AtengSentinelTemplate.class);
            assertThat(context).hasSingleBean(AtengUrlCleaner.class);
            assertThat(context).hasSingleBean(SentinelBlockCounter.class);
            assertThat(context).hasSingleBean(SentinelMetricsManager.class);
            assertThat(context).hasSingleBean(SentinelCircuitBreakerObserver.class);
            assertThat(context).hasSingleBean(AtengSentinelHttpRequestInterceptor.class);
            assertThat(context).hasSingleBean(SentinelPanoramaEndpoint.class);

            // Servlet 专属 Bean 严格物理隔离跳过
            assertThat(context).doesNotHaveBean(AtengBlockExceptionHandler.class);
            assertThat(context).doesNotHaveBean(AtengRequestOriginParser.class);
            assertThat(context).doesNotHaveBean(SentinelBlockExceptionAdvice.class);
            assertThat(context).doesNotHaveBean(SentinelExceptionTraceAdvice.class);
        });
    }

    @Test
    @DisplayName("全局禁用：ateng.cloud.sentinel.enabled=false 时不装配任何 Bean")
    void testDisabledGlobally() {
        webContextRunner.withPropertyValues("ateng.cloud.sentinel.enabled=false")
                .run(context -> {
                    assertThat(context).doesNotHaveBean(AtengBlockExceptionHandler.class);
                    assertThat(context).doesNotHaveBean(AtengUrlCleaner.class);
                    assertThat(context).doesNotHaveBean(AtengRequestOriginParser.class);
                    assertThat(context).doesNotHaveBean(SentinelBlockExceptionAdvice.class);
                    assertThat(context).doesNotHaveBean(SentinelExceptionTraceAdvice.class);
                    assertThat(context).doesNotHaveBean(SentinelBlockCounter.class);
                    assertThat(context).doesNotHaveBean(SentinelPanoramaEndpoint.class);
                    assertThat(context).doesNotHaveBean(AtengSentinelTemplate.class);
                    assertThat(context).doesNotHaveBean(AtengSentinelHealthIndicator.class);
                });
    }

    @Test
    @DisplayName("端点局部禁用与 HTTP 客户端 Opt-in 自动挂载开关验证")
    void testEndpointDisabledAndHttpClientAutoRegister() {
        webContextRunner.withPropertyValues(
                "ateng.cloud.sentinel.endpoint.enabled=false",
                "ateng.cloud.sentinel.http-client.auto-register=true"
        ).run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context).hasSingleBean(SentinelBlockCounter.class);
            assertThat(context).doesNotHaveBean(SentinelPanoramaEndpoint.class);
            assertThat(context).hasSingleBean(RestClientCustomizer.class);
            assertThat(context).hasSingleBean(RestTemplateCustomizer.class);
        });
    }

    @Test
    @DisplayName("局部禁用：各项独立开关为 false 时分别跳过对应装配")
    void testPartialDisabled() {
        webContextRunner.withPropertyValues(
                "ateng.cloud.sentinel.block-handler.enabled=false",
                "ateng.cloud.sentinel.url-clean.enabled=false",
                "ateng.cloud.sentinel.origin-parser.enabled=false",
                "ateng.cloud.sentinel.block-advice.enabled=false",
                "ateng.cloud.sentinel.trace.enabled=false",
                "ateng.cloud.sentinel.trace.aspect-enabled=false",
                "ateng.cloud.sentinel.health.enabled=false",
                "ateng.cloud.sentinel.metrics.enabled=false",
                "ateng.cloud.sentinel.http-client.enabled=false"
        ).run(context -> {
            assertThat(context).doesNotHaveBean(AtengBlockExceptionHandler.class);
            assertThat(context).doesNotHaveBean(AtengUrlCleaner.class);
            assertThat(context).doesNotHaveBean(AtengRequestOriginParser.class);
            assertThat(context).doesNotHaveBean(SentinelBlockExceptionAdvice.class);
            assertThat(context).doesNotHaveBean(SentinelExceptionTraceAdvice.class);
            assertThat(context).doesNotHaveBean(SentinelResourceAspect.class);
            assertThat(context).doesNotHaveBean(AtengSentinelHealthIndicator.class);
            assertThat(context).doesNotHaveBean(SentinelMetricsManager.class);
            assertThat(context).doesNotHaveBean(AtengSentinelHttpRequestInterceptor.class);
        });
    }

    @Test
    @DisplayName("可选依赖缺失守卫：缺失 HandlerExceptionResolver / MeterRegistry / Endpoint / Feign 时安全退让无 ClassNotFound")
    void testOptionalDependencyClassIsolation() {
        webContextRunner
                .withClassLoader(new FilteredClassLoader(HandlerExceptionResolver.class))
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(SentinelBlockCounter.class);
                    assertThat(context).doesNotHaveBean(SentinelBlockExceptionAdvice.class);
                    assertThat(context).doesNotHaveBean(SentinelExceptionTraceAdvice.class);
                });

        nonWebContextRunner
                .withClassLoader(new FilteredClassLoader(MeterRegistry.class, Endpoint.class, Feign.class))
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(SentinelMetricsManager.class);
                    assertThat(context.getBean(SentinelMetricsManager.class).isMicrometerBound()).isFalse();
                    assertThat(context).doesNotHaveBean(SentinelPanoramaEndpoint.class);
                    assertThat(context).doesNotHaveBean("feignSentinelBuilder");
                });

        // 真正缺失 jakarta.servlet.http.HttpServletRequest 与 spring-web HttpStatus 的纯非 Servlet 宿主物理类隔离验证
        nonWebContextRunner
                .withClassLoader(new FilteredClassLoader(HttpServletRequest.class, HttpStatus.class))
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(AtengSentinelProperties.class);
                    assertThat(context).hasSingleBean(AtengSentinelTemplate.class);
                    assertThat(context).hasSingleBean(SentinelMetricsManager.class);
                    assertThat(context).hasSingleBean(SentinelPanoramaEndpoint.class);
                    assertThat(context).doesNotHaveBean(AtengBlockExceptionHandler.class);
                    assertThat(context).doesNotHaveBean(AtengRequestOriginParser.class);
                });
    }

    @Test
    @DisplayName("Actuator PathMapper 遵循 hyphenated-path 开关与用户显式 path-mapping 覆盖")
    void testActuatorPathMapperToggleAndUserOverride() {
        webContextRunner
                .withPropertyValues("ateng.cloud.sentinel.endpoint.hyphenated-path=false")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).doesNotHaveBean("atengSentinelPanoramaPathMapper");
                });

        webContextRunner
                .withPropertyValues("management.endpoints.web.path-mapping.sentinelPanorama=custom-sentinel")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    PathMapper mapper = context.getBean("atengSentinelPanoramaPathMapper", PathMapper.class);
                    assertThat(mapper.getRootPath(EndpointId.of("sentinelPanorama"))).isNull();
                });
    }

    @Test
    @DisplayName("启动期 Fail-Fast 强校验：非法配置参数阻断上下文启动")
    void testStartupFailFastOnInvalidProperties() {
        webContextRunner
                .withPropertyValues("ateng.cloud.sentinel.origin-parser.origin-max-length=0")
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure())
                            .hasRootCauseInstanceOf(IllegalArgumentException.class)
                            .hasStackTraceContaining("origin-max-length");
                });
    }

    @Test
    @DisplayName("自定义覆盖：业务显式声明自定义组件时，框架默认 Bean 与拦截器子类自动让位")
    void testCustomComponentsBackoff() {
        webContextRunner.withUserConfiguration(CustomComponentsConfig.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(BlockExceptionHandler.class);
                    assertThat(context).doesNotHaveBean(AtengBlockExceptionHandler.class);

                    assertThat(context).hasSingleBean(UrlCleaner.class);
                    assertThat(context).doesNotHaveBean(AtengUrlCleaner.class);

                    assertThat(context).hasSingleBean(RequestOriginParser.class);
                    assertThat(context).doesNotHaveBean(AtengRequestOriginParser.class);

                    assertThat(context).hasSingleBean(SentinelBlockExceptionAdvice.class);
                    assertThat(context).getBean(SentinelBlockExceptionAdvice.class)
                            .isSameAs(context.getBean("customBlockAdvice"));

                    // 用户自定义 SentinelWebInterceptor 子类不被覆盖
                    assertThat(context.getBean(SentinelWebInterceptor.class))
                            .isExactlyInstanceOf(CustomWebInterceptor.class);
                });
    }

    @Configuration(proxyBeanMethods = false)
    static class MeterRegistryAndInterceptorConfig {
        @Bean
        public MeterRegistry meterRegistry() {
            return new SimpleMeterRegistry();
        }

        @Bean
        public SentinelWebMvcConfig sentinelWebMvcConfig() {
            return new SentinelWebMvcConfig();
        }

        @Bean
        public SentinelWebInterceptor sentinelWebInterceptor(SentinelWebMvcConfig config) {
            return new SentinelWebInterceptor(config);
        }
    }

    static class CustomWebInterceptor extends SentinelWebInterceptor {
        CustomWebInterceptor(SentinelWebMvcConfig config) {
            super(config);
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class CustomComponentsConfig {
        @Bean
        public BlockExceptionHandler customHandler() {
            return (request, response, resourceName, e) -> response.setStatus(418);
        }

        @Bean
        public UrlCleaner customUrlCleaner() {
            return url -> "/custom-clean";
        }

        @Bean
        public RequestOriginParser customOriginParser() {
            return request -> "custom-origin";
        }

        @Bean
        public SentinelBlockExceptionAdvice customBlockAdvice() {
            return new SentinelBlockExceptionAdvice(new AtengSentinelProperties());
        }

        @Bean
        public SentinelWebMvcConfig sentinelWebMvcConfig() {
            return new SentinelWebMvcConfig();
        }

        @Bean
        public SentinelWebInterceptor customWebInterceptor(SentinelWebMvcConfig config) {
            return new CustomWebInterceptor(config);
        }
    }
}
