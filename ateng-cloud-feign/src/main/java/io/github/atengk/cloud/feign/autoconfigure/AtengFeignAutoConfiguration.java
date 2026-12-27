package io.github.atengk.cloud.feign.autoconfigure;

import com.fasterxml.jackson.databind.ObjectMapper;
import feign.Feign;
import feign.QueryMapEncoder;
import feign.ResponseInterceptor;
import feign.Retryer;
import feign.codec.Decoder;
import feign.codec.ErrorDecoder;
import feign.micrometer.MicrometerObservationCapability;
import feign.optionals.OptionalDecoder;
import io.github.atengk.cloud.feign.actuator.FeignClientsEndpoint;
import io.github.atengk.cloud.feign.codec.AtengFeignFormatterRegistrar;
import io.github.atengk.cloud.feign.codec.AtengFeignQueryMapEncoder;
import io.github.atengk.cloud.feign.decoder.AtengFeignDecoder;
import io.github.atengk.cloud.feign.decoder.AtengFeignErrorDecoder;
import io.github.atengk.cloud.feign.decoder.AtengFeignResponseInterceptor;
import io.github.atengk.cloud.feign.filter.FeignContextWebFilter;
import io.github.atengk.cloud.feign.interceptor.AtengFeignAcceptGzipEncodingInterceptor;
import io.github.atengk.cloud.feign.interceptor.AtengFeignContentGzipEncodingInterceptor;
import io.github.atengk.cloud.feign.interceptor.FeignContextPropagationInterceptor;
import io.github.atengk.cloud.feign.logger.AtengFeignLoggerFactory;
import io.github.atengk.cloud.feign.metrics.AtengFeignMetricsCapability;
import io.github.atengk.cloud.feign.metrics.FeignMetricsManager;
import io.github.atengk.cloud.feign.preheat.AtengFeignPreheatListener;
import io.github.atengk.cloud.feign.properties.AtengFeignClientProperties;
import io.github.atengk.cloud.feign.properties.AtengFeignContextProperties;
import io.github.atengk.cloud.feign.properties.AtengFeignHttpClientProperties;
import io.github.atengk.cloud.feign.properties.AtengFeignProperties;
import io.github.atengk.cloud.feign.retry.AtengFeignRetryer;
import io.github.atengk.cloud.feign.spi.SameTokenProvider;
import io.github.atengk.cloud.feign.support.AtengFeignInvocationHandlerFactory;
import io.github.atengk.cloud.feign.support.FeignTargetSupport;
import io.github.atengk.cloud.feign.support.SaTokenSameTokenProvider;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.observation.ObservationRegistry;
import org.apache.hc.client5.http.ConnectionKeepAliveStrategy;
import org.apache.hc.client5.http.config.ConnectionConfig;
import org.apache.hc.client5.http.config.RequestConfig;
import org.apache.hc.client5.http.impl.DefaultConnectionKeepAliveStrategy;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManagerBuilder;
import org.apache.hc.client5.http.io.HttpClientConnectionManager;
import org.apache.hc.client5.http.ssl.NoopHostnameVerifier;
import org.apache.hc.client5.http.ssl.SSLConnectionSocketFactoryBuilder;
import org.apache.hc.client5.http.ssl.TrustAllStrategy;
import org.apache.hc.core5.http.io.SocketConfig;
import org.apache.hc.core5.pool.PoolConcurrencyPolicy;
import org.apache.hc.core5.pool.PoolReusePolicy;
import org.apache.hc.core5.ssl.SSLContexts;
import org.apache.hc.core5.util.TimeValue;
import org.apache.hc.core5.util.Timeout;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.aop.framework.Advised;
import org.springframework.beans.factory.ObjectFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.AutoConfigureAfter;
import org.springframework.boot.autoconfigure.AutoConfigureBefore;
import org.springframework.boot.autoconfigure.condition.AnyNestedCondition;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication;
import org.springframework.boot.autoconfigure.http.HttpMessageConverters;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.cloud.openfeign.FeignAutoConfiguration;
import org.springframework.cloud.openfeign.FeignBuilderCustomizer;
import org.springframework.cloud.openfeign.FeignClientFactoryBean;
import org.springframework.cloud.openfeign.FeignClientProperties;
import org.springframework.cloud.openfeign.FeignLoggerFactory;
import org.springframework.cloud.openfeign.clientconfig.HttpClient5FeignConfiguration;
import org.springframework.cloud.openfeign.support.HttpMessageConverterCustomizer;
import org.springframework.cloud.openfeign.support.ResponseEntityDecoder;
import org.springframework.cloud.openfeign.support.SpringDecoder;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Conditional;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.Ordered;
import org.springframework.core.env.Environment;
import org.springframework.util.ClassUtils;
import org.springframework.util.StringUtils;

import javax.net.ssl.SSLContext;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.security.GeneralSecurityException;
import java.time.Duration;
import java.util.List;
import java.util.Map;

/**
 * Feign 客户端核心治理自动装配
 * <p>
 * 统管 HC5 5.3 现代高并发连接池底座（含关闭隐式自动重试、LAX/LIFO 池策略、禁重定向防凭据泄露）、
 * 双模自适应解包、有界错误解码、响应前置剥壳、防雪崩重试、双向全链路上下文、安全日志、Micrometer 指标、
 * 启动期预热与只读 {@code /actuator/feignClients} 诊断端点。
 * </p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
@AutoConfiguration
@AutoConfigureAfter(name = {
        "org.springframework.boot.autoconfigure.jackson.JacksonAutoConfiguration",
        "org.springframework.boot.actuate.autoconfigure.observation.ObservationAutoConfiguration",
        "org.springframework.boot.actuate.autoconfigure.metrics.CompositeMeterRegistryAutoConfiguration"
})
@AutoConfigureBefore(FeignAutoConfiguration.class)
@ConditionalOnClass(Feign.class)
@EnableConfigurationProperties(AtengFeignProperties.class)
@ConditionalOnProperty(prefix = "ateng.cloud.feign", name = "enabled", havingValue = "true", matchIfMissing = true)
public class AtengFeignAutoConfiguration {

    private static final Logger log = LoggerFactory.getLogger(AtengFeignAutoConfiguration.class);

    /**
     * 默认连接空闲后探活阈值（毫秒），避免对空闲连接过于频繁发起握手探测，取 min(maxIdleTime, 5000ms)
     */
    private static final long DEFAULT_VALIDATE_AFTER_INACTIVITY_MS = 5000L;

    /**
     * Apache HttpClient 5 高并发连接池自动装配（显式受 {@code ateng.cloud.feign.httpclient.enabled} 开关守护，关闭时 100% 让位给原生装配）
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(HttpClientConnectionManager.class)
    @ConditionalOnProperty(prefix = "ateng.cloud.feign.httpclient", name = "enabled", havingValue = "true", matchIfMissing = true)
    static class FeignHttpClient5Configuration {

        @Bean
        @ConditionalOnMissingBean(HttpClientConnectionManager.class)
        public HttpClientConnectionManager hc5ConnectionManager(AtengFeignProperties properties) {
            AtengFeignHttpClientProperties httpProps = properties.getHttpclient() != null
                    ? properties.getHttpclient()
                    : new AtengFeignHttpClientProperties();
            validateHttpClientProperties(httpProps);

            PoolingHttpClientConnectionManagerBuilder builder = PoolingHttpClientConnectionManagerBuilder.create()
                    .setMaxConnTotal(httpProps.getMaxConnections())
                    .setMaxConnPerRoute(httpProps.getMaxConnectionsPerRoute())
                    .setPoolConcurrencyPolicy(httpProps.getPoolConcurrencyPolicy() != null
                            ? httpProps.getPoolConcurrencyPolicy()
                            : PoolConcurrencyPolicy.LAX)
                    .setConnPoolPolicy(httpProps.getPoolReusePolicy() != null
                            ? httpProps.getPoolReusePolicy()
                            : PoolReusePolicy.LIFO);

            // 现代 HC5 5.3 ConnectionConfig（替代废弃的 setConnectionTimeToLive / setValidateAfterInactivity）
            ConnectionConfig.Builder connConfigBuilder = ConnectionConfig.custom();
            if (httpProps.getConnectionTimeout() != null) {
                connConfigBuilder.setConnectTimeout(Timeout.ofMilliseconds(httpProps.getConnectionTimeout().toMillis()));
            }
            if (httpProps.getSocketTimeout() != null) {
                connConfigBuilder.setSocketTimeout(Timeout.ofMilliseconds(httpProps.getSocketTimeout().toMillis()));
            }
            if (httpProps.getTimeToLive() != null) {
                connConfigBuilder.setTimeToLive(TimeValue.ofMilliseconds(httpProps.getTimeToLive().toMillis()));
            }
            if (httpProps.getMaxIdleTime() != null) {
                connConfigBuilder.setValidateAfterInactivity(TimeValue.ofMilliseconds(
                        Math.min(httpProps.getMaxIdleTime().toMillis(), DEFAULT_VALIDATE_AFTER_INACTIVITY_MS)));
            }
            builder.setDefaultConnectionConfig(connConfigBuilder.build());

            // 同步配置底层 SocketConfig 读超时
            if (httpProps.getSocketTimeout() != null) {
                builder.setDefaultSocketConfig(SocketConfig.custom()
                        .setSoTimeout(Timeout.ofMilliseconds(httpProps.getSocketTimeout().toMillis()))
                        .build());
            }

            if (httpProps.isDisableSslValidation()) {
                log.warn("[FEIGN-SECURITY] 已开启 ateng.cloud.feign.httpclient.disable-ssl-validation=true，HTTPS 证书与主机名校验已禁用，严禁用于公网生产环境！");
                builder.setSSLSocketFactory(SSLConnectionSocketFactoryBuilder.create()
                        .setSslContext(buildTrustAllSslContext())
                        .setHostnameVerifier(NoopHostnameVerifier.INSTANCE)
                        .build());
            }

            return builder.build();
        }

        @Bean
        @ConditionalOnMissingBean
        @ConditionalOnClass(HttpClient5FeignConfiguration.HttpClientBuilderCustomizer.class)
        public HttpClient5FeignConfiguration.HttpClientBuilderCustomizer atengHttpClient5BuilderCustomizer(
                AtengFeignProperties properties) {
            return builder -> {
                AtengFeignHttpClientProperties httpProps = properties.getHttpclient();
                if (httpProps == null || !httpProps.isEnabled()) {
                    return;
                }
                validateHttpClientProperties(httpProps);

                // 1. 禁用 HC5 内置自动重试，防止 429/503 或连接抖动绕过 AtengFeignRetryer 静默重试非幂等写请求
                if (httpProps.isDisableAutomaticRetries()) {
                    builder.disableAutomaticRetries();
                }

                // 2. 尊重系统代理/TLS 属性
                builder.useSystemProperties();

                // 3. 构建请求默认超时与重定向安全策略（默认禁止跟随 3xx 防 Same-Token 凭据泄露）
                RequestConfig.Builder requestConfigBuilder = RequestConfig.custom()
                        .setRedirectsEnabled(httpProps.isFollowRedirects());
                if (httpProps.getSocketTimeout() != null) {
                    requestConfigBuilder.setResponseTimeout(Timeout.ofMilliseconds(httpProps.getSocketTimeout().toMillis()));
                }
                if (httpProps.getConnectionRequestTimeout() != null) {
                    requestConfigBuilder.setConnectionRequestTimeout(
                            Timeout.ofMilliseconds(httpProps.getConnectionRequestTimeout().toMillis()));
                }
                builder.setDefaultRequestConfig(requestConfigBuilder.build());

                // 4. 兜底 Keep-Alive 策略：尊重服务端 Keep-Alive 响应头，缺失时以 defaultKeepAlive 封顶防无限半开连接
                if (httpProps.getDefaultKeepAlive() != null && httpProps.getDefaultKeepAlive().toMillis() > 0) {
                    TimeValue fallbackKeepAlive = TimeValue.ofMilliseconds(httpProps.getDefaultKeepAlive().toMillis());
                    ConnectionKeepAliveStrategy keepAliveStrategy = (response, context) -> {
                        TimeValue serverKeepAlive = DefaultConnectionKeepAliveStrategy.INSTANCE.getKeepAliveDuration(response, context);
                        if (serverKeepAlive != null && serverKeepAlive.toMilliseconds() > 0) {
                            return serverKeepAlive;
                        }
                        return fallbackKeepAlive;
                    };
                    builder.setKeepAliveStrategy(keepAliveStrategy);
                }

                // 5. 主动后台驱逐空闲连接与超过 TTL 的失效连接
                TimeValue maxIdle = httpProps.getMaxIdleTime() != null
                        ? TimeValue.ofMilliseconds(httpProps.getMaxIdleTime().toMillis())
                        : (httpProps.getEvictIdleConnectionsInterval() != null
                                ? TimeValue.ofMilliseconds(httpProps.getEvictIdleConnectionsInterval().toMillis())
                                : null);
                if (maxIdle != null && maxIdle.toMilliseconds() > 0) {
                    builder.evictIdleConnections(maxIdle);
                }
                if (httpProps.isEvictExpiredConnections()) {
                    builder.evictExpiredConnections();
                }
            };
        }

        private static void validateHttpClientProperties(AtengFeignHttpClientProperties httpProps) {
            if (httpProps.getMaxConnections() <= 0) {
                throw new IllegalArgumentException(
                        "ateng.cloud.feign.httpclient.max-connections 必须大于 0，当前值: " + httpProps.getMaxConnections());
            }
            if (httpProps.getMaxConnectionsPerRoute() <= 0) {
                throw new IllegalArgumentException(
                        "ateng.cloud.feign.httpclient.max-connections-per-route 必须大于 0，当前值: " + httpProps.getMaxConnectionsPerRoute());
            }
            if (httpProps.getMaxConnectionsPerRoute() > httpProps.getMaxConnections()) {
                throw new IllegalArgumentException(String.format(
                        "ateng.cloud.feign.httpclient.max-connections-per-route (%d) 不能大于 max-connections (%d)",
                        httpProps.getMaxConnectionsPerRoute(), httpProps.getMaxConnections()));
            }
            validateNonNegativeDuration(httpProps.getTimeToLive(), "time-to-live");
            validateNonNegativeDuration(httpProps.getConnectionTimeout(), "connection-timeout");
            validateNonNegativeDuration(httpProps.getConnectionRequestTimeout(), "connection-request-timeout");
            validateNonNegativeDuration(httpProps.getSocketTimeout(), "socket-timeout");
            validateNonNegativeDuration(httpProps.getMaxIdleTime(), "max-idle-time");
            validateNonNegativeDuration(httpProps.getEvictIdleConnectionsInterval(), "evict-idle-connections-interval");
            validateNonNegativeDuration(httpProps.getDefaultKeepAlive(), "default-keep-alive");
        }

        private static void validateNonNegativeDuration(Duration duration, String name) {
            if (duration != null && duration.isNegative()) {
                throw new IllegalArgumentException("ateng.cloud.feign.httpclient." + name + " 不能为负数: " + duration);
            }
        }

        private static SSLContext buildTrustAllSslContext() {
            try {
                return SSLContexts.custom()
                        .loadTrustMaterial(null, TrustAllStrategy.INSTANCE)
                        .build();
            } catch (GeneralSecurityException e) {
                throw new IllegalStateException("初始化 HC5 TrustAll SSLContext 失败", e);
            }
        }
    }

    @Bean
    @ConditionalOnMissingBean
    public FeignMetricsManager feignMetricsManager(ObjectProvider<MeterRegistry> meterRegistryProvider,
                                                   ObjectProvider<HttpClientConnectionManager> connectionManagerProvider) {
        return new FeignMetricsManager(
                meterRegistryProvider.getIfAvailable(),
                connectionManagerProvider.getIfAvailable()
        );
    }

    @Bean
    @ConditionalOnMissingBean
    public AtengFeignMetricsCapability atengFeignMetricsCapability(AtengFeignProperties properties,
                                                                   ObjectProvider<FeignMetricsManager> metricsManagerProvider) {
        return new AtengFeignMetricsCapability(properties, metricsManagerProvider.getIfAvailable());
    }

    @Bean
    @ConditionalOnMissingBean
    public Decoder feignDecoder(ObjectFactory<HttpMessageConverters> messageConverters,
                                ObjectProvider<HttpMessageConverterCustomizer> customizers,
                                AtengFeignProperties properties,
                                ObjectProvider<ObjectMapper> objectMapperProvider,
                                ObjectProvider<FeignMetricsManager> metricsManagerProvider) {
        Decoder delegate = new OptionalDecoder(new ResponseEntityDecoder(new SpringDecoder(messageConverters, customizers)));
        ObjectMapper objectMapper = objectMapperProvider.getIfAvailable(AtengFeignAutoConfiguration::createDefaultObjectMapper);
        return new AtengFeignDecoder(delegate, properties, objectMapper, metricsManagerProvider.getIfAvailable());
    }

    @Bean
    @ConditionalOnMissingBean
    public ErrorDecoder feignErrorDecoder(ObjectProvider<ObjectMapper> objectMapperProvider,
                                          AtengFeignProperties properties,
                                          ObjectProvider<FeignMetricsManager> metricsManagerProvider) {
        ObjectMapper objectMapper = objectMapperProvider.getIfAvailable(AtengFeignAutoConfiguration::createDefaultObjectMapper);
        return new AtengFeignErrorDecoder(objectMapper, properties, metricsManagerProvider.getIfAvailable());
    }

    @Bean
    @ConditionalOnMissingBean(ResponseInterceptor.class)
    public ResponseInterceptor atengFeignResponseInterceptor() {
        return new AtengFeignResponseInterceptor();
    }

    @Bean
    @ConditionalOnMissingBean(Retryer.class)
    public AtengFeignRetryer feignRetryer(AtengFeignProperties properties,
                                          ObjectProvider<FeignMetricsManager> metricsManagerProvider) {
        return new AtengFeignRetryer(properties, metricsManagerProvider.getIfAvailable());
    }

    @Bean
    @ConditionalOnMissingBean(QueryMapEncoder.class)
    public QueryMapEncoder feignQueryMapEncoder(AtengFeignProperties properties) {
        return new AtengFeignQueryMapEncoder(properties);
    }

    @Bean
    @ConditionalOnMissingBean(AtengFeignFormatterRegistrar.class)
    public AtengFeignFormatterRegistrar atengFeignFormatterRegistrar(AtengFeignProperties properties) {
        return new AtengFeignFormatterRegistrar(properties);
    }

    @Bean
    @ConditionalOnClass(name = "feign.micrometer.MicrometerObservationCapability")
    @ConditionalOnBean(ObservationRegistry.class)
    @ConditionalOnMissingBean(MicrometerObservationCapability.class)
    public MicrometerObservationCapability feignMicrometerObservationCapability(ObservationRegistry registry) {
        return new MicrometerObservationCapability(registry);
    }

    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnProperty(prefix = "ateng.cloud.feign.preheat", name = "enabled", havingValue = "true", matchIfMissing = true)
    public AtengFeignPreheatListener atengFeignPreheatListener(ApplicationContext applicationContext, AtengFeignProperties properties) {
        return new AtengFeignPreheatListener(applicationContext, properties);
    }

    /**
     * 启动期 LoadBalancer + Spring Retry 双层嵌套重试风险诊断（仅日志提醒，不强行覆盖业务侧显式配置）
     */
    @Bean
    @ConditionalOnMissingBean(name = "atengFeignLoadBalancerRetryDiagnostics")
    public SmartInitializingSingleton atengFeignLoadBalancerRetryDiagnostics(Environment environment,
                                                                             AtengFeignProperties properties) {
        return () -> {
            if (properties.getRetry() == null || !properties.getRetry().isEnabled()) {
                return;
            }
            ClassLoader cl = AtengFeignAutoConfiguration.class.getClassLoader();
            boolean hasRetryTemplate = ClassUtils.isPresent("org.springframework.retry.support.RetryTemplate", cl);
            boolean hasRetryableLbClient = ClassUtils.isPresent(
                    "org.springframework.cloud.openfeign.loadbalancer.RetryableFeignBlockingLoadBalancerClient", cl);
            boolean lbRetryEnabled = environment.getProperty("spring.cloud.loadbalancer.retry.enabled", Boolean.class, Boolean.TRUE);
            if (hasRetryTemplate && hasRetryableLbClient && lbRetryEnabled) {
                log.warn("[FEIGN-RESILIENCE] 检测到类路径同时存在 spring-retry 与 Spring Cloud LoadBalancer 且 "
                        + "spring.cloud.loadbalancer.retry.enabled=true，可能与 AtengFeignRetryer 形成双层重试放大效应；"
                        + "生产建议关闭 spring.cloud.loadbalancer.retry.enabled=false，由 AtengFeignRetryer 统一执行防雪崩重试纪律。");
            }
        };
    }

    /**
     * 定制 Feign.Builder：
     * 1. 启用 {@code decodeVoid()} 支持 {@code void} 方法校验 {@code Result} 状态码；
     * 2. 非 Sentinel 场景挂载 {@link AtengFeignInvocationHandlerFactory} 剥壳与可选网络异常转译；
     * 3. 不再重复调用 {@code addCapability} / {@code retryer} / {@code queryMapEncoder}，交由 {@code FeignClientFactoryBean}
     * 唯一注册并完整保留单 Client 局部 {@code @FeignClient(configuration = ...)} 定制优先级。
     */
    @Bean
    @ConditionalOnMissingBean
    public FeignBuilderCustomizer atengFeignBuilderCustomizer(AtengFeignProperties properties) {
        return builder -> {
            builder.decodeVoid();
            if (!isSentinelFeignBuilder(builder)) {
                builder.invocationHandlerFactory(new AtengFeignInvocationHandlerFactory(properties));
            }
        };
    }

    /**
     * 为 SentinelFeign 生成的客户端代理补充外层异常剥壳与可选网络异常转译支持，
     * 规避 {@code SentinelFeign$Builder#invocationHandlerFactory} 抛出 {@link UnsupportedOperationException}，
     * 并兼容外层已被 Spring AOP（{@link Advised}）包装的场景。
     */
    @Bean
    @ConditionalOnMissingBean(name = "atengFeignSentinelProxyPostProcessor")
    public static BeanPostProcessor atengFeignSentinelProxyPostProcessor(
            ObjectProvider<AtengFeignProperties> propertiesProvider) {
        return new SentinelProxyBeanPostProcessor(propertiesProvider);
    }

    private static boolean isSentinelFeignBuilder(Feign.Builder builder) {
        return builder != null
                && "com.alibaba.cloud.sentinel.feign.SentinelFeign$Builder".equals(builder.getClass().getName());
    }

    private static boolean isSentinelInvocationHandler(Object handler) {
        return handler != null
                && "com.alibaba.cloud.sentinel.feign.SentinelInvocationHandler".equals(handler.getClass().getName());
    }

    private static ObjectMapper createDefaultObjectMapper() {
        return new ObjectMapper().findAndRegisterModules();
    }

    private static final class SentinelProxyBeanPostProcessor implements BeanPostProcessor, Ordered {

        private final ObjectProvider<AtengFeignProperties> propertiesProvider;

        private SentinelProxyBeanPostProcessor(ObjectProvider<AtengFeignProperties> propertiesProvider) {
            this.propertiesProvider = propertiesProvider;
        }

        @Override
        public int getOrder() {
            return Ordered.HIGHEST_PRECEDENCE + 100;
        }

        @Override
        public Object postProcessAfterInitialization(Object bean, String beanName) {
            if (bean == null || !isSentinelBackedProxy(bean)) {
                return bean;
            }
            Class<?>[] interfaces = resolveFeignInterfaces(bean);
            if (interfaces.length == 0) {
                return bean;
            }
            Class<?> primaryType = interfaces[0];
            return Proxy.newProxyInstance(
                    bean.getClass().getClassLoader(),
                    interfaces,
                    new SentinelProxyInvocationHandler(bean, primaryType, propertiesProvider)
            );
        }

        private boolean isSentinelBackedProxy(Object candidate) {
            Object current = candidate;
            for (int depth = 0; current != null && depth < 8; depth++) {
                if (Proxy.isProxyClass(current.getClass())) {
                    Object handler = Proxy.getInvocationHandler(current);
                    if (handler instanceof SentinelProxyInvocationHandler) {
                        return false;
                    }
                    if (isSentinelInvocationHandler(handler)) {
                        return true;
                    }
                }
                if (current instanceof Advised advised) {
                    try {
                        Object target = advised.getTargetSource().getTarget();
                        if (target == current) {
                            break;
                        }
                        current = target;
                        continue;
                    } catch (Exception ignored) {
                        break;
                    }
                }
                break;
            }
            return false;
        }

        private Class<?>[] resolveFeignInterfaces(Object bean) {
            Class<?>[] all = bean.getClass().getInterfaces();
            if (all.length > 0) {
                return all;
            }
            if (bean instanceof Advised advised) {
                return advised.getProxiedInterfaces();
            }
            return new Class<?>[0];
        }
    }

    private static final class SentinelProxyInvocationHandler implements InvocationHandler {

        private final Object targetProxy;
        private final Class<?> primaryType;
        private final ObjectProvider<AtengFeignProperties> propertiesProvider;

        private SentinelProxyInvocationHandler(Object targetProxy,
                                               Class<?> primaryType,
                                               ObjectProvider<AtengFeignProperties> propertiesProvider) {
            this.targetProxy = targetProxy;
            this.primaryType = primaryType;
            this.propertiesProvider = propertiesProvider;
        }

        @Override
        public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
            if (method.getDeclaringClass() == Object.class) {
                return invokeObjectMethod(proxy, method, args);
            }
            try {
                return method.invoke(targetProxy, args);
            } catch (InvocationTargetException ite) {
                Throwable target = ite.getTargetException();
                if (target instanceof feign.FeignException fe) {
                    throw AtengFeignInvocationHandlerFactory.translateInvocationException(
                            primaryType, method, fe, propertiesProvider.getIfAvailable());
                }
                throw target;
            }
        }

        private Object invokeObjectMethod(Object proxy, Method method, Object[] args) throws Throwable {
            String name = method.getName();
            if ("equals".equals(name) && args != null && args.length == 1) {
                Object other = args[0];
                if (other == proxy) {
                    return true;
                }
                if (other == null) {
                    return false;
                }
                if (Proxy.isProxyClass(other.getClass())
                        && Proxy.getInvocationHandler(other) instanceof SentinelProxyInvocationHandler otherHandler) {
                    return targetProxy.equals(otherHandler.targetProxy);
                }
                return targetProxy.equals(other);
            }
            return method.invoke(targetProxy, args);
        }
    }

    @Bean
    @ConditionalOnMissingBean(name = "atengFeignClientPropertiesSyncPostProcessor")
    public static BeanPostProcessor atengFeignClientPropertiesSyncPostProcessor(
            ObjectProvider<AtengFeignProperties> propertiesProvider,
            ObjectProvider<FeignClientProperties> feignClientPropertiesProvider) {
        return new BeanPostProcessor() {
            @Override
            public Object postProcessAfterInitialization(Object bean, String beanName) {
                if (bean instanceof FeignClientProperties feignClientProperties) {
                    AtengFeignProperties properties = propertiesProvider.getIfAvailable();
                    if (properties != null) {
                        syncFeignClientProperties(feignClientProperties, properties);
                    }
                } else if (bean instanceof FeignClientFactoryBean factoryBean) {
                    // 优先向运行期注册表登记 Spring 已解析完成的 contextId/name/url，解决占位符 contextId 运行时失配
                    FeignTargetSupport.registerResolvedClientIdentity(
                            factoryBean.getType(),
                            factoryBean.getContextId(),
                            factoryBean.getName(),
                            factoryBean.getUrl()
                    );
                    AtengFeignProperties properties = propertiesProvider.getIfAvailable();
                    FeignClientProperties feignClientProperties = feignClientPropertiesProvider.getIfAvailable();
                    if (properties != null && feignClientProperties != null) {
                        syncFeignClientFactoryBeanProperties(factoryBean, feignClientProperties, properties);
                    }
                }
                return bean;
            }
        };
    }

    private static void syncFeignClientProperties(FeignClientProperties feignClientProperties,
                                                  AtengFeignProperties properties) {
        // 1. 同步全局默认基线配置（loggerLevel 与 followRedirects 独立于 httpclient.enabled 生效；超时仅在 httpclient 启用时同步）
        var defaultConfig = feignClientProperties.getConfig()
                .computeIfAbsent(feignClientProperties.getDefaultConfig(), k -> new FeignClientProperties.FeignClientConfiguration());
        boolean hcEnabled = properties.getHttpclient() != null && properties.getHttpclient().isEnabled();
        Duration defaultConnectTimeout = hcEnabled ? properties.getHttpclient().getConnectionTimeout() : null;
        Duration defaultReadTimeout = hcEnabled ? properties.getHttpclient().getSocketTimeout() : null;
        Boolean defaultFollowRedirects = properties.getHttpclient() != null
                ? properties.getHttpclient().isFollowRedirects()
                : Boolean.FALSE;
        applyClientConfiguration(
                defaultConfig,
                defaultConnectTimeout,
                defaultReadTimeout,
                properties.getLoggerLevel(),
                defaultFollowRedirects
        );

        // 2. 映射单 Client 独立隔离配置 (ateng.cloud.feign.clients.<name>.*)
        if (properties.getClients() != null) {
            for (Map.Entry<String, AtengFeignClientProperties> entry : properties.getClients().entrySet()) {
                String clientName = entry.getKey();
                var clientProps = entry.getValue();
                if (clientProps == null) {
                    continue;
                }
                var config = feignClientProperties.getConfig()
                        .computeIfAbsent(clientName, k -> new FeignClientProperties.FeignClientConfiguration());
                applyClientConfiguration(
                        config,
                        clientProps.getConnectTimeout(),
                        clientProps.getReadTimeout() != null ? clientProps.getReadTimeout() : clientProps.getSocketTimeout(),
                        clientProps.getLoggerLevel(),
                        clientProps.getFollowRedirects()
                );
            }
        }
    }

    private static void syncFeignClientFactoryBeanProperties(FeignClientFactoryBean factoryBean,
                                                             FeignClientProperties feignClientProperties,
                                                             AtengFeignProperties properties) {
        List<String> candidateNames = FeignTargetSupport.resolveCandidateNames(
                factoryBean.getType(), factoryBean.getContextId(), factoryBean.getName());
        String contextId = FeignTargetSupport.resolvePrimaryClientName(candidateNames);
        if (!StringUtils.hasText(contextId)) {
            return;
        }

        Duration connectTimeout = FeignTargetSupport.resolveClientSetting(
                properties, candidateNames, AtengFeignClientProperties::getConnectTimeout);
        Duration readTimeout = FeignTargetSupport.resolveClientSetting(
                properties, candidateNames, AtengFeignClientProperties::getReadTimeout);
        feign.Logger.Level loggerLevel = FeignTargetSupport.resolveClientSetting(
                properties, candidateNames, AtengFeignClientProperties::getLoggerLevel);
        Boolean followRedirects = FeignTargetSupport.resolveClientSetting(
                properties, candidateNames, AtengFeignClientProperties::getFollowRedirects);

        if (connectTimeout == null && readTimeout == null && loggerLevel == null && followRedirects == null) {
            return;
        }

        var config = feignClientProperties.getConfig()
                .computeIfAbsent(contextId, k -> new FeignClientProperties.FeignClientConfiguration());
        applyClientConfiguration(config, connectTimeout, readTimeout, loggerLevel, followRedirects);
    }

    private static void applyClientConfiguration(FeignClientProperties.FeignClientConfiguration config,
                                                 Duration connectTimeout,
                                                 Duration readTimeout,
                                                 feign.Logger.Level loggerLevel,
                                                 Boolean followRedirects) {
        if (config.getConnectTimeout() == null && connectTimeout != null) {
            config.setConnectTimeout(toTimeoutMillis(connectTimeout, "connect-timeout"));
        }
        if (config.getReadTimeout() == null && readTimeout != null) {
            config.setReadTimeout(toTimeoutMillis(readTimeout, "read-timeout"));
        }
        if (config.getLoggerLevel() == null && loggerLevel != null) {
            config.setLoggerLevel(loggerLevel);
        }
        if (config.isFollowRedirects() == null && followRedirects != null) {
            config.setFollowRedirects(followRedirects);
        }
    }

    private static int toTimeoutMillis(Duration timeout, String fieldName) {
        long millis = timeout.toMillis();
        if (millis < 0 || millis > Integer.MAX_VALUE) {
            throw new IllegalArgumentException(
                    String.format("Feign %s 超时时间毫秒值非法或超出 int 上限: %s", fieldName, timeout));
        }
        return (int) millis;
    }

    @Bean
    @ConditionalOnClass(name = "cn.dev33.satoken.same.SaSameUtil")
    @ConditionalOnMissingBean(SameTokenProvider.class)
    public SameTokenProvider saTokenSameTokenProvider() {
        return new SaTokenSameTokenProvider();
    }

    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnProperty(prefix = "ateng.cloud.feign.context", name = "enabled", havingValue = "true", matchIfMissing = true)
    public FeignContextPropagationInterceptor feignContextPropagationInterceptor(
            ObjectProvider<SameTokenProvider> sameTokenProvider,
            AtengFeignProperties properties,
            Environment environment) {
        return new FeignContextPropagationInterceptor(sameTokenProvider.getIfAvailable(), properties, environment);
    }

    @Bean
    @ConditionalOnMissingBean(FeignLoggerFactory.class)
    public FeignLoggerFactory feignLoggerFactory(AtengFeignProperties properties,
                                                 ObjectProvider<FeignMetricsManager> metricsManagerProvider) {
        return new AtengFeignLoggerFactory(properties, metricsManagerProvider.getIfAvailable());
    }

    @Bean
    @ConditionalOnMissingBean(feign.Logger.Level.class)
    public feign.Logger.Level feignLoggerLevel(AtengFeignProperties properties) {
        return properties.getLoggerLevel() != null ? properties.getLoggerLevel() : feign.Logger.Level.BASIC;
    }

    @Bean
    @ConditionalOnMissingBean(AtengFeignAcceptGzipEncodingInterceptor.class)
    @ConditionalOnProperty(prefix = "ateng.cloud.feign.compression", name = "response-enabled", havingValue = "true")
    public AtengFeignAcceptGzipEncodingInterceptor atengFeignAcceptGzipEncodingInterceptor() {
        return new AtengFeignAcceptGzipEncodingInterceptor();
    }

    @Bean
    @ConditionalOnMissingBean(AtengFeignContentGzipEncodingInterceptor.class)
    public AtengFeignContentGzipEncodingInterceptor atengFeignContentGzipEncodingInterceptor(AtengFeignProperties properties) {
        return new AtengFeignContentGzipEncodingInterceptor(properties);
    }

    /**
     * Spring Boot Actuator 存在时自动装配只读诊断端点 {@code /actuator/feignClients}
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(name = "org.springframework.boot.actuate.endpoint.annotation.Endpoint")
    static class FeignActuatorEndpointConfiguration {

        @Bean
        @ConditionalOnMissingBean
        public FeignClientsEndpoint feignClientsEndpoint(
                AtengFeignProperties properties,
                ObjectProvider<FeignMetricsManager> metricsManagerProvider,
                ObjectProvider<AtengFeignPreheatListener> preheatListenerProvider) {
            return new FeignClientsEndpoint(properties, metricsManagerProvider, preheatListenerProvider);
        }
    }

    /**
     * Servlet Web 环境下 Feign 入站上下文对称还原与零信任校验过滤器自动装配
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.SERVLET)
    @ConditionalOnClass(name = {
            "jakarta.servlet.Filter",
            "org.springframework.boot.web.servlet.FilterRegistrationBean"
    })
    @ConditionalOnProperty(prefix = "ateng.cloud.feign.context", name = "enabled", havingValue = "true", matchIfMissing = true)
    @Conditional(OnFeignContextWebFilterEnabledCondition.class)
    static class FeignServletInboundContextConfiguration {

        @Bean(name = "feignContextWebFilter")
        @ConditionalOnMissingBean(value = FeignContextWebFilter.class, parameterizedContainer = FilterRegistrationBean.class)
        public FilterRegistrationBean<FeignContextWebFilter> feignContextWebFilter(
                AtengFeignProperties properties,
                ObjectProvider<SameTokenProvider> sameTokenProvider,
                ObjectProvider<ObjectMapper> objectMapperProvider,
                ObjectProvider<FeignMetricsManager> metricsManagerProvider,
                Environment environment) {
            AtengFeignContextProperties contextProps = properties.getContext() != null
                    ? properties.getContext() : new AtengFeignContextProperties();
            FeignContextWebFilter filter = new FeignContextWebFilter(
                    properties,
                    sameTokenProvider.getIfAvailable(),
                    objectMapperProvider.getIfAvailable(AtengFeignAutoConfiguration::createDefaultObjectMapper),
                    metricsManagerProvider.getIfAvailable(),
                    environment
            );
            FilterRegistrationBean<FeignContextWebFilter> registration = new FilterRegistrationBean<>(filter);
            registration.setOrder(contextProps.getFilterOrder());
            registration.addUrlPatterns("/*");
            return registration;
        }
    }

    static class OnFeignContextWebFilterEnabledCondition extends AnyNestedCondition {

        OnFeignContextWebFilterEnabledCondition() {
            super(ConfigurationPhase.REGISTER_BEAN);
        }

        @ConditionalOnProperty(prefix = "ateng.cloud.feign.context", name = "inbound-enabled", havingValue = "true", matchIfMissing = true)
        static class InboundEnabled {
        }

        @ConditionalOnProperty(prefix = "ateng.cloud.feign.context", name = "check-same-token", havingValue = "true")
        static class CheckSameTokenEnabled {
        }
    }
}
