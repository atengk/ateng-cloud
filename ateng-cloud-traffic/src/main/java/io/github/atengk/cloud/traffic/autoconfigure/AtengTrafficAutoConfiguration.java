package io.github.atengk.cloud.traffic.autoconfigure;

import io.github.atengk.cloud.traffic.aspect.TrafficTagAspect;
import io.github.atengk.cloud.traffic.constant.TrafficConstants;
import io.github.atengk.cloud.traffic.context.TrafficContextSnapshotProvider;
import io.github.atengk.cloud.traffic.context.TrafficContextThreadLocalAccessor;
import io.github.atengk.cloud.traffic.filter.TrafficContextFilter;
import io.github.atengk.cloud.traffic.interceptor.TrafficClientHttpRequestInterceptor;
import io.github.atengk.cloud.traffic.metrics.TrafficMetricsManager;
import io.github.atengk.cloud.traffic.properties.AtengTrafficProperties;
import io.github.atengk.cloud.traffic.properties.AtengTrafficPropertiesValidator;
import io.github.atengk.cloud.traffic.rule.hash.StickyHashPartitioner;
import io.github.atengk.cloud.traffic.rule.matcher.TrafficPredicateMatcher;
import io.github.atengk.cloud.traffic.rule.matcher.TrafficRuleMatcher;
import io.github.atengk.cloud.traffic.rule.provider.PropertiesTrafficRuleProvider;
import io.github.atengk.cloud.traffic.rule.provider.TrafficRuleProvider;
import io.micrometer.context.ContextRegistry;
import io.micrometer.context.ThreadLocalAccessor;
import io.micrometer.core.instrument.MeterRegistry;
import org.aspectj.lang.ProceedingJoinPoint;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.AutoConfigureAfter;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.web.client.RestClientCustomizer;
import org.springframework.boot.web.client.RestTemplateCustomizer;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import org.springframework.http.client.ClientHttpRequestInterceptor;
import org.springframework.web.client.RestClient;

/**
 * 全链路流量治理与灰度调度核心自动装配配置类
 *
 * <p>核心装配特性：
 * <ul>
 *     <li>注册零依赖启动期 Fail-Fast 校验器 {@link AtengTrafficPropertiesValidator}；</li>
 *     <li>{@code RestTemplateCustomizer} 与 {@code RestClientCustomizer} 将流量透传拦截器插至首位，
 *     确保严格先于 LoadBalancer 拦截器执行；</li>
 *     <li>{@link TrafficMetricsManager} 采用字节码级类隔离无条件装配，仅当存在 {@code MeterRegistry} 时经静态内部配置自动绑定；</li>
 *     <li>存在 Micrometer {@code context-propagation} 时自动注册 {@link TrafficContextThreadLocalAccessor} 至 {@code ContextRegistry}。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-29
 */
@AutoConfiguration
@AutoConfigureAfter(AtengTrafficNacosAutoConfiguration.class)
@EnableConfigurationProperties(AtengTrafficProperties.class)
@ConditionalOnProperty(prefix = TrafficConstants.PROPERTIES_PREFIX, name = "enabled", havingValue = "true", matchIfMissing = true)
public class AtengTrafficAutoConfiguration {

    /**
     * 注册启动期零依赖配置与静态规则全量语义校验器（Fail-Fast）
     */
    @Bean
    @ConditionalOnMissingBean
    public AtengTrafficPropertiesValidator atengTrafficPropertiesValidator(AtengTrafficProperties properties) {
        return new AtengTrafficPropertiesValidator(properties);
    }

    /**
     * 注册 Servlet 运行时入站流量三元组染色过滤器
     */
    @Bean(name = "trafficContextFilter")
    @ConditionalOnMissingBean(name = "trafficContextFilter")
    @ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.SERVLET)
    public FilterRegistrationBean<TrafficContextFilter> trafficContextFilter(
            AtengTrafficProperties properties,
            ObjectProvider<TrafficRuleMatcher> ruleMatcherProvider,
            ObjectProvider<TrafficRuleProvider> ruleProvider,
            ObjectProvider<TrafficMetricsManager> metricsManagerProvider,
            Environment environment) {
        String serviceName = environment != null ? environment.getProperty("spring.application.name") : null;
        FilterRegistrationBean<TrafficContextFilter> registration = new FilterRegistrationBean<>(
                new TrafficContextFilter(properties,
                        ruleMatcherProvider::getIfAvailable,
                        ruleProvider::getIfAvailable,
                        metricsManagerProvider::getIfAvailable,
                        serviceName)
        );
        registration.setOrder(properties.getFilterOrder());
        registration.addUrlPatterns("/*");
        return registration;
    }

    /**
     * 注册异步线程池快照提供者 Bean（同时已通过 ServiceLoader 注册至 AsyncContext，靠 equals/hashCode 去重）
     */
    @Bean
    @ConditionalOnMissingBean
    public TrafficContextSnapshotProvider trafficContextSnapshotProvider() {
        return new TrafficContextSnapshotProvider();
    }

    /**
     * 注册出站 HTTP 请求（RestTemplate / RestClient）流量三元组透传拦截器
     */
    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnClass(ClientHttpRequestInterceptor.class)
    public TrafficClientHttpRequestInterceptor trafficClientHttpRequestInterceptor(AtengTrafficProperties properties) {
        return new TrafficClientHttpRequestInterceptor(properties);
    }

    /**
     * 注册 RestTemplate 自动定制器，将流量透传拦截器插入拦截器列表首位（先于 LoadBalancerInterceptor 执行）
     */
    @Bean
    @ConditionalOnMissingBean(name = "trafficRestTemplateCustomizer")
    @ConditionalOnClass({RestTemplateCustomizer.class, ClientHttpRequestInterceptor.class})
    public RestTemplateCustomizer trafficRestTemplateCustomizer(TrafficClientHttpRequestInterceptor interceptor) {
        return restTemplate -> {
            if (!restTemplate.getInterceptors().contains(interceptor)) {
                restTemplate.getInterceptors().add(0, interceptor);
            }
        };
    }

    /**
     * 注册 Spring 6 RestClient 自动定制器，将流量透传拦截器插入拦截器列表首位（先于 LoadBalancerInterceptor 执行）
     */
    @Bean
    @ConditionalOnMissingBean(name = "trafficRestClientCustomizer")
    @ConditionalOnClass({RestClientCustomizer.class, RestClient.class, ClientHttpRequestInterceptor.class})
    public RestClientCustomizer trafficRestClientCustomizer(TrafficClientHttpRequestInterceptor interceptor) {
        return restClientBuilder -> restClientBuilder.requestInterceptors(interceptors -> {
            if (!interceptors.contains(interceptor)) {
                interceptors.add(0, interceptor);
            }
        });
    }

    /**
     * 注册一致性哈希粘性切流分发器 Bean
     */
    @Bean
    @ConditionalOnMissingBean
    public StickyHashPartitioner stickyHashPartitioner() {
        return new StickyHashPartitioner();
    }

    /**
     * 注册轻量谓词匹配器 Bean
     */
    @Bean
    @ConditionalOnMissingBean
    public TrafficPredicateMatcher trafficPredicateMatcher() {
        return new TrafficPredicateMatcher();
    }

    /**
     * 注册流量规则决策引擎 Bean
     */
    @Bean
    @ConditionalOnMissingBean
    public TrafficRuleMatcher trafficRuleMatcher(StickyHashPartitioner stickyHashPartitioner,
                                                 TrafficPredicateMatcher predicateMatcher) {
        return new TrafficRuleMatcher(stickyHashPartitioner, predicateMatcher);
    }

    /**
     * 注册声明式流量染色与泳道绑定切面 Bean
     */
    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnClass(ProceedingJoinPoint.class)
    public TrafficTagAspect trafficTagAspect(Environment environment) {
        return new TrafficTagAspect(environment);
    }

    /**
     * 注册基于本地配置属性的静态流量规则兜底提供者（当未启用 Nacos 或未自定义提供者时生效）
     */
    @Bean
    @ConditionalOnMissingBean(TrafficRuleProvider.class)
    public PropertiesTrafficRuleProvider propertiesTrafficRuleProvider(AtengTrafficProperties properties) {
        return new PropertiesTrafficRuleProvider(properties);
    }

    /**
     * 注册全链路流量治理低基数指标度量管理器 Bean（字节码物理隔离，无 Micrometer 依赖时仍维护纯内存统计）
     */
    @Bean
    @ConditionalOnMissingBean
    public TrafficMetricsManager trafficMetricsManager(
            AtengTrafficProperties properties,
            ObjectProvider<TrafficRuleProvider> ruleProvider) {
        return new TrafficMetricsManager(null, ruleProvider.getIfAvailable(), properties);
    }

    /**
     * 可选 Micrometer 注册表绑定器（类路径存在 {@link MeterRegistry} 时自动将指标管理器绑定至全局注册表）
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(MeterRegistry.class)
    static class TrafficMicrometerBinderConfiguration {

        @Bean
        @ConditionalOnMissingBean(name = "trafficMicrometerRegistryBinder")
        public SmartInitializingSingleton trafficMicrometerRegistryBinder(
                TrafficMetricsManager metricsManager,
                ObjectProvider<MeterRegistry> meterRegistryProvider) {
            return () -> {
                MeterRegistry registry = meterRegistryProvider.getIfAvailable();
                if (registry != null) {
                    metricsManager.bindRegistry(registry);
                }
            };
        }
    }

    /**
     * 可选 Micrometer {@code context-propagation} 桥接装配（类路径存在时自动注册访问器，并在容器销毁时对称注销）
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass({ThreadLocalAccessor.class, ContextRegistry.class})
    static class TrafficContextPropagationConfiguration {

        @Bean
        @ConditionalOnMissingBean
        public TrafficContextThreadLocalAccessor trafficContextThreadLocalAccessor() {
            return new TrafficContextThreadLocalAccessor();
        }

        @Bean
        @ConditionalOnMissingBean(name = "trafficContextThreadLocalAccessorRegistrar")
        public DisposableBean trafficContextThreadLocalAccessorRegistrar(TrafficContextThreadLocalAccessor accessor) {
            ContextRegistry registry = ContextRegistry.getInstance();
            registry.registerThreadLocalAccessor(accessor);
            return () -> registry.removeThreadLocalAccessor(TrafficContextThreadLocalAccessor.KEY);
        }
    }
}
