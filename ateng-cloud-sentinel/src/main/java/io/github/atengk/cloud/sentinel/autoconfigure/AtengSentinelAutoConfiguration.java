package io.github.atengk.cloud.sentinel.autoconfigure;

import com.alibaba.csp.sentinel.adapter.spring.webmvc_v6x.SentinelWebInterceptor;
import com.alibaba.csp.sentinel.adapter.spring.webmvc_v6x.callback.BlockExceptionHandler;
import com.alibaba.csp.sentinel.adapter.spring.webmvc_v6x.callback.RequestOriginParser;
import com.alibaba.csp.sentinel.adapter.spring.webmvc_v6x.config.SentinelWebMvcConfig;
import com.alibaba.csp.sentinel.adapter.web.common.UrlCleaner;
import com.alibaba.csp.sentinel.annotation.aspectj.SentinelResourceAspect;
import com.alibaba.csp.sentinel.slots.block.BlockException;
import com.fasterxml.jackson.databind.ObjectMapper;
import feign.Feign;
import io.github.atengk.cloud.sentinel.advice.SentinelBlockExceptionAdvice;
import io.github.atengk.cloud.sentinel.advice.SentinelExceptionTraceAdvice;
import io.github.atengk.cloud.sentinel.aspect.AtengSentinelResourceAspect;
import io.github.atengk.cloud.sentinel.cleaner.AtengUrlCleaner;
import io.github.atengk.cloud.sentinel.datasource.SentinelNacosRuleSubscriber;
import io.github.atengk.cloud.sentinel.endpoint.SentinelBlockCounter;
import io.github.atengk.cloud.sentinel.event.SentinelCircuitBreakerObserver;
import io.github.atengk.cloud.sentinel.fallback.SeataTransactionGuard;
import io.github.atengk.cloud.sentinel.feign.AtengSentinelFeignBuilder;
import io.github.atengk.cloud.sentinel.handler.AtengBlockExceptionHandler;
import io.github.atengk.cloud.sentinel.http.AtengSentinelHttpRequestInterceptor;
import io.github.atengk.cloud.sentinel.interceptor.AtengSentinelWebInterceptor;
import io.github.atengk.cloud.sentinel.lifecycle.AtengSentinelLifecycleManager;
import io.github.atengk.cloud.sentinel.metrics.SentinelMetricsManager;
import io.github.atengk.cloud.sentinel.metrics.SentinelSlotMetricsCallback;
import io.github.atengk.cloud.sentinel.parser.AtengRequestOriginParser;
import io.github.atengk.cloud.sentinel.parser.OriginCardinalityStats;
import io.github.atengk.cloud.sentinel.policy.SentinelTracePolicy;
import io.github.atengk.cloud.sentinel.properties.AtengSentinelProperties;
import io.github.atengk.cloud.sentinel.properties.AtengSentinelPropertiesValidator;
import io.github.atengk.cloud.sentinel.template.AtengSentinelTemplate;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.BeansException;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.AutoConfigureAfter;
import org.springframework.boot.autoconfigure.AutoConfigureBefore;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.web.client.RestClientCustomizer;
import org.springframework.boot.web.client.RestTemplateCustomizer;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Scope;
import org.springframework.core.Ordered;

/**
 * Sentinel 流量防卫增强底座分层自动装配
 *
 * <p>严格按宿主类型与可选依赖物理分层隔离：
 * <ul>
 *     <li><b>核心层（宿主中立）</b>：配置 Fail-Fast 校验、统一 {@link SentinelTracePolicy}、高并发无锁 {@link SentinelBlockCounter}、
 *     编程式门面 {@link AtengSentinelTemplate}、路径清洗 {@link AtengUrlCleaner}、字节码类隔离 {@link SentinelMetricsManager}、
 *     熔断器跃迁监听 {@link SentinelCircuitBreakerObserver} 与优雅停机治理，纯 Dubbo/MQ 非 Web 容器亦可平滑运行；</li>
 *     <li><b>Servlet WebMVC 层</b>：仅在 Servlet Web 宿主激活阻断响应、可信代理溯源、拦截器上游 Bug 修复及切面兜底；</li>
 *     <li><b>AspectJ / OpenFeign / HTTP 客户端 / Micrometer 层</b>：按类路径与配置条件精准条件装配，绝不引入强耦合。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-29
 */
@AutoConfiguration
@AutoConfigureAfter(name = "org.springframework.boot.autoconfigure.jackson.JacksonAutoConfiguration")
@AutoConfigureBefore(name = {
        "com.alibaba.cloud.sentinel.custom.SentinelAutoConfiguration",
        "com.alibaba.cloud.sentinel.SentinelWebAutoConfiguration",
        "com.alibaba.cloud.sentinel.feign.SentinelFeignAutoConfiguration"
})
@ConditionalOnClass(BlockException.class)
@ConditionalOnProperty(prefix = "ateng.cloud.sentinel", name = "enabled", havingValue = "true", matchIfMissing = true)
@EnableConfigurationProperties(AtengSentinelProperties.class)
public class AtengSentinelAutoConfiguration {

    /**
     * 启动期 Fail-Fast 校验核心配置并同步全局 Seata 降级防卫开关
     */
    @Bean
    @ConditionalOnMissingBean(name = "atengSentinelCoreStartupValidator")
    public InitializingBean atengSentinelCoreStartupValidator(AtengSentinelProperties properties) {
        return () -> {
            AtengSentinelPropertiesValidator.validateCore(properties);
            SeataTransactionGuard.setGlobalDefenseEnabled(properties.getFallback().isSeataDefenseEnabled());
        };
    }

    /**
     * 注册跨入口统一异常追踪与对称豁免策略判定器
     */
    @Bean
    @ConditionalOnMissingBean
    public SentinelTracePolicy sentinelTracePolicy(AtengSentinelProperties properties) {
        return new SentinelTracePolicy(properties);
    }

    /**
     * 注册高并发无锁阻断计数器与有界环形事件历史（无外部网络 IO 与锁竞争）
     */
    @Bean
    @ConditionalOnMissingBean
    public SentinelBlockCounter sentinelBlockCounter(
            AtengSentinelProperties properties,
            ObjectProvider<ApplicationEventPublisher> eventPublisherProvider) {
        SentinelBlockCounter counter = new SentinelBlockCounter(properties.getEndpoint().getBlockHistorySize());
        counter.configureEventPublishing(
                eventPublisherProvider.getIfAvailable(),
                properties.getEvents().isBlockEventEnabled());
        return counter;
    }

    /**
     * 注册 RESTful URL 路径归一化清洗器（宿主中立，WebMVC 与 HTTP 客户端共同复用）
     */
    @Bean
    @ConditionalOnMissingBean(UrlCleaner.class)
    @ConditionalOnClass(UrlCleaner.class)
    @ConditionalOnProperty(prefix = "ateng.cloud.sentinel.url-clean", name = "enabled", havingValue = "true", matchIfMissing = true)
    public AtengUrlCleaner atengUrlCleaner(AtengSentinelProperties properties) {
        return new AtengUrlCleaner(properties);
    }

    /**
     * 注册受管编程式 Sentinel 流量防卫门面（同步 / 热点参数 / CompletableFuture 异步）
     */
    @Bean
    @ConditionalOnMissingBean
    public AtengSentinelTemplate atengSentinelTemplate(
            SentinelTracePolicy tracePolicy,
            ObjectProvider<SentinelBlockCounter> counterProvider) {
        return new AtengSentinelTemplate(tracePolicy, counterProvider.getIfAvailable());
    }

    /**
     * 注册字节码物理类隔离低基数 Sentinel 指标管理器（缺 Micrometer 时平滑降级至 LongAdder 内存快照）
     */
    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnProperty(prefix = "ateng.cloud.sentinel.metrics", name = "enabled", havingValue = "true", matchIfMissing = true)
    public SentinelMetricsManager sentinelMetricsManager(
            ObjectProvider<OriginCardinalityStats> originStatsProvider,
            ObjectProvider<SentinelCircuitBreakerObserver> circuitBreakerObserverProvider,
            ObjectProvider<SentinelNacosRuleSubscriber> nacosRuleSubscriberProvider) {
        return new SentinelMetricsManager(
                originStatsProvider, circuitBreakerObserverProvider, nacosRuleSubscriberProvider);
    }

    /**
     * 注册 Sentinel 统计槽全局回调桥接器（容器关闭时对称注销，防多上下文单测泄漏）
     */
    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnProperty(
            prefix = "ateng.cloud.sentinel.metrics",
            name = {"enabled", "slot-callback-enabled"},
            havingValue = "true",
            matchIfMissing = true)
    public SentinelSlotMetricsCallback sentinelSlotMetricsCallback(
            ObjectProvider<SentinelMetricsManager> metricsManagerProvider,
            AtengSentinelProperties properties) {
        return new SentinelSlotMetricsCallback(metricsManagerProvider.getIfAvailable(), properties);
    }

    /**
     * 注册熔断器状态跃迁全局监听器（实时追踪 OPEN/HALF_OPEN 态、联动指标并发布 Spring 事件）
     */
    @Bean
    @ConditionalOnMissingBean
    public SentinelCircuitBreakerObserver sentinelCircuitBreakerObserver(
            AtengSentinelProperties properties,
            ObjectProvider<ApplicationEventPublisher> eventPublisherProvider,
            ObjectProvider<SentinelMetricsManager> metricsManagerProvider) {
        return new SentinelCircuitBreakerObserver(
                properties,
                eventPublisherProvider.getIfAvailable(),
                metricsManagerProvider.getIfAvailable());
    }

    /**
     * 注册优雅停机生命周期管理器（JVM 退出时优雅关闭 CommandCenter 监听端口）
     */
    @Bean
    @ConditionalOnMissingBean
    public AtengSentinelLifecycleManager atengSentinelLifecycleManager(AtengSentinelProperties properties) {
        return new AtengSentinelLifecycleManager(properties);
    }

    /**
     * Micrometer 物理类隔离绑定配置（仅在存在 MeterRegistry 时触发绑定）
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(name = "io.micrometer.core.instrument.MeterRegistry")
    @ConditionalOnProperty(prefix = "ateng.cloud.sentinel.metrics", name = "enabled", havingValue = "true", matchIfMissing = true)
    static class SentinelMicrometerBindingConfiguration {

        @Bean
        @ConditionalOnMissingBean(name = "sentinelMicrometerRegistryBinder")
        public InitializingBean sentinelMicrometerRegistryBinder(
                ObjectProvider<SentinelMetricsManager> metricsManagerProvider,
                ObjectProvider<MeterRegistry> meterRegistryProvider) {
            return () -> {
                SentinelMetricsManager manager = metricsManagerProvider.getIfAvailable();
                MeterRegistry registry = meterRegistryProvider.getIfAvailable();
                if (manager != null && registry != null) {
                    manager.bindRegistry(registry);
                }
            };
        }
    }

    /**
     * Servlet WebMVC 入口防卫装配层（严格物理隔离非 Servlet / 响应式网关宿主）
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.SERVLET)
    @ConditionalOnClass(name = {
            "jakarta.servlet.http.HttpServletRequest",
            "com.alibaba.csp.sentinel.adapter.spring.webmvc_v6x.callback.BlockExceptionHandler"
    })
    public static class SentinelServletWebConfiguration {

        /**
         * 注册统一 Spring MVC 阻断异常处理器
         */
        @Bean
        @ConditionalOnMissingBean(BlockExceptionHandler.class)
        @ConditionalOnProperty(prefix = "ateng.cloud.sentinel.block-handler", name = "enabled", havingValue = "true", matchIfMissing = true)
        public AtengBlockExceptionHandler atengBlockExceptionHandler(
                ObjectProvider<ObjectMapper> objectMapperProvider,
                AtengSentinelProperties properties,
                ObjectProvider<SentinelBlockCounter> counterProvider,
                ObjectProvider<RequestOriginParser> originParserProvider) {
            return new AtengBlockExceptionHandler(
                    objectMapperProvider.getIfAvailable(ObjectMapper::new),
                    properties,
                    counterProvider.getIfAvailable(),
                    originParserProvider.getIfAvailable());
        }

        /**
         * 注册可信代理防伪造与基数防爆多级请求调用源解析器
         */
        @Bean
        @ConditionalOnMissingBean(RequestOriginParser.class)
        @ConditionalOnProperty(prefix = "ateng.cloud.sentinel.origin-parser", name = "enabled", havingValue = "true", matchIfMissing = true)
        public AtengRequestOriginParser atengRequestOriginParser(AtengSentinelProperties properties) {
            return new AtengRequestOriginParser(properties);
        }

        /**
         * 无感升级原生默认 {@link SentinelWebInterceptor} 为修复版 {@link AtengSentinelWebInterceptor}，
         * 修复 Sentinel 1.8.8 {@code webmvc_v6x} 的 {@code httpMethodSpecify} 失效与 {@code context-path} 击穿白名单缺陷；
         * 若开发者注册了自定义子类则自动退让不覆盖。
         */
        @Bean
        @ConditionalOnMissingBean(name = "atengSentinelWebInterceptorPostProcessor")
        @ConditionalOnClass(SentinelWebInterceptor.class)
        @ConditionalOnProperty(prefix = "ateng.cloud.sentinel.web-interceptor", name = "enabled", havingValue = "true", matchIfMissing = true)
        public static BeanPostProcessor atengSentinelWebInterceptorPostProcessor(
                ObjectProvider<SentinelWebMvcConfig> webMvcConfigProvider,
                ObjectProvider<AtengSentinelProperties> propertiesProvider) {
            return new SentinelWebInterceptorUpgradePostProcessor(webMvcConfigProvider, propertiesProvider);
        }
    }

    /**
     * Spring WebMVC 切面异常兜底与熔断追踪桥接配置（仅在 Servlet Web 宿主且存在 HandlerExceptionResolver 时生效）
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.SERVLET)
    @ConditionalOnClass(name = {
            "jakarta.servlet.http.HttpServletRequest",
            "org.springframework.web.servlet.HandlerExceptionResolver"
    })
    public static class SentinelWebMvcAdviceConfiguration {

        /**
         * 注册 @SentinelResource 未捕获与受管降级异常全局切面兜底
         */
        @Bean
        @ConditionalOnMissingBean(SentinelBlockExceptionAdvice.class)
        @ConditionalOnProperty(prefix = "ateng.cloud.sentinel.block-advice", name = "enabled", havingValue = "true", matchIfMissing = true)
        public SentinelBlockExceptionAdvice sentinelBlockExceptionAdvice(
                AtengSentinelProperties properties,
                ObjectProvider<SentinelBlockCounter> counterProvider,
                ObjectProvider<RequestOriginParser> originParserProvider,
                ObjectProvider<ObjectMapper> objectMapperProvider) {
            return new SentinelBlockExceptionAdvice(
                    properties,
                    counterProvider.getIfAvailable(),
                    originParserProvider.getIfAvailable(),
                    objectMapperProvider.getIfAvailable(ObjectMapper::new));
        }

        /**
         * 注册 Web 异常 Sentinel 熔断自动追踪桥接器
         */
        @Bean
        @ConditionalOnMissingBean(SentinelExceptionTraceAdvice.class)
        @ConditionalOnProperty(prefix = "ateng.cloud.sentinel.trace", name = "enabled", havingValue = "true", matchIfMissing = true)
        public SentinelExceptionTraceAdvice sentinelExceptionTraceAdvice(
                AtengSentinelProperties properties,
                SentinelTracePolicy tracePolicy) {
            return new SentinelExceptionTraceAdvice(properties, tracePolicy);
        }
    }

    /**
     * 增强型 {@code @SentinelResource} 切面自动装配（在 SCA SentinelAutoConfiguration 之前接管）
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(name = {
            "com.alibaba.csp.sentinel.annotation.aspectj.SentinelResourceAspect",
            "org.aspectj.lang.ProceedingJoinPoint"
    })
    @ConditionalOnProperty(prefix = "ateng.cloud.sentinel.trace", name = "aspect-enabled", havingValue = "true", matchIfMissing = true)
    public static class SentinelResourceAspectConfiguration {

        @Bean
        @ConditionalOnMissingBean(SentinelResourceAspect.class)
        public SentinelResourceAspect sentinelResourceAspect(SentinelTracePolicy tracePolicy) {
            return new AtengSentinelResourceAspect(tracePolicy);
        }
    }

    /**
     * 增强型 OpenFeign Sentinel Builder 自动装配（在 SCA SentinelFeignAutoConfiguration 之前接管）
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(name = {
            "feign.Feign",
            "com.alibaba.cloud.sentinel.feign.SentinelFeign",
            "org.springframework.cloud.openfeign.FeignClientFactory"
    })
    @ConditionalOnProperty(name = "feign.sentinel.enabled", havingValue = "true")
    public static class SentinelFeignBuilderConfiguration {

        @Bean
        @Scope("prototype")
        @ConditionalOnMissingBean(Feign.Builder.class)
        @ConditionalOnProperty(prefix = "ateng.cloud.sentinel.trace", name = "feign-enabled", havingValue = "true", matchIfMissing = true)
        public Feign.Builder feignSentinelBuilder(SentinelTracePolicy tracePolicy) {
            return new AtengSentinelFeignBuilder(tracePolicy);
        }
    }

    /**
     * RestClient / RestTemplate 出站 Sentinel 保护自动装配（默认提供拦截器 Bean，全局自动挂载按需 Opt-in）
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(name = "org.springframework.http.client.ClientHttpRequestInterceptor")
    @ConditionalOnProperty(prefix = "ateng.cloud.sentinel.http-client", name = "enabled", havingValue = "true", matchIfMissing = true)
    public static class SentinelHttpClientConfiguration {

        @Bean
        @ConditionalOnMissingBean
        public AtengSentinelHttpRequestInterceptor atengSentinelHttpRequestInterceptor(
                AtengSentinelProperties properties,
                ObjectProvider<UrlCleaner> urlCleanerProvider,
                SentinelTracePolicy tracePolicy,
                ObjectProvider<SentinelBlockCounter> counterProvider) {
            return new AtengSentinelHttpRequestInterceptor(
                    properties,
                    urlCleanerProvider.getIfAvailable(),
                    tracePolicy,
                    counterProvider.getIfAvailable());
        }

        @Configuration(proxyBeanMethods = false)
        @ConditionalOnClass(name = "org.springframework.boot.web.client.RestClientCustomizer")
        @ConditionalOnProperty(prefix = "ateng.cloud.sentinel.http-client", name = "auto-register", havingValue = "true")
        static class SentinelRestClientAutoRegisterConfiguration {

            @Bean
            @ConditionalOnMissingBean(name = "atengSentinelRestClientCustomizer")
            public RestClientCustomizer atengSentinelRestClientCustomizer(
                    AtengSentinelHttpRequestInterceptor interceptor) {
                return restClientBuilder -> restClientBuilder.requestInterceptor(interceptor);
            }
        }

        @Configuration(proxyBeanMethods = false)
        @ConditionalOnClass(name = "org.springframework.boot.web.client.RestTemplateCustomizer")
        @ConditionalOnProperty(prefix = "ateng.cloud.sentinel.http-client", name = "auto-register", havingValue = "true")
        static class SentinelRestTemplateAutoRegisterConfiguration {

            @Bean
            @ConditionalOnMissingBean(name = "atengSentinelRestTemplateCustomizer")
            public RestTemplateCustomizer atengSentinelRestTemplateCustomizer(
                    AtengSentinelHttpRequestInterceptor interceptor) {
                return restTemplate -> {
                    if (!restTemplate.getInterceptors().contains(interceptor)) {
                        restTemplate.getInterceptors().add(interceptor);
                    }
                };
            }
        }
    }

    private static final class SentinelWebInterceptorUpgradePostProcessor implements BeanPostProcessor, Ordered {

        private final ObjectProvider<SentinelWebMvcConfig> webMvcConfigProvider;
        private final ObjectProvider<AtengSentinelProperties> propertiesProvider;

        private SentinelWebInterceptorUpgradePostProcessor(
                ObjectProvider<SentinelWebMvcConfig> webMvcConfigProvider,
                ObjectProvider<AtengSentinelProperties> propertiesProvider) {
            this.webMvcConfigProvider = webMvcConfigProvider;
            this.propertiesProvider = propertiesProvider;
        }

        @Override
        public int getOrder() {
            return Ordered.HIGHEST_PRECEDENCE + 200;
        }

        @Override
        public Object postProcessAfterInitialization(Object bean, String beanName) throws BeansException {
            if (bean == null || bean.getClass() != SentinelWebInterceptor.class) {
                return bean;
            }
            SentinelWebMvcConfig config = webMvcConfigProvider.getIfAvailable();
            if (config == null) {
                return bean;
            }
            AtengSentinelProperties props = propertiesProvider.getIfAvailable(AtengSentinelProperties::new);
            if (!props.getWebInterceptor().isEnabled()) {
                return bean;
            }
            return new AtengSentinelWebInterceptor(config, props);
        }
    }
}
