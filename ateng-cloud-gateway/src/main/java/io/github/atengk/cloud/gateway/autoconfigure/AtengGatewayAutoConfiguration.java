package io.github.atengk.cloud.gateway.autoconfigure;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.atengk.cloud.gateway.filter.GatewayAccessLogFilter;
import io.github.atengk.cloud.gateway.filter.GatewayClientIpFilter;
import io.github.atengk.cloud.gateway.filter.GatewayDynamicCorsWebFilter;
import io.github.atengk.cloud.gateway.filter.GatewayHeaderSanitizeFilter;
import io.github.atengk.cloud.gateway.filter.GatewayIpFilter;
import io.github.atengk.cloud.gateway.filter.GatewayPathValidationFilter;
import io.github.atengk.cloud.gateway.filter.GatewayRateLimitResponseFilter;
import io.github.atengk.cloud.gateway.filter.GatewaySecurityHeadersFilter;
import io.github.atengk.cloud.gateway.filter.GatewaySignGuardFilter;
import io.github.atengk.cloud.gateway.filter.GatewayTenantFilter;
import io.github.atengk.cloud.gateway.filter.GatewayTraceFilter;
import io.github.atengk.cloud.gateway.filter.GatewayTrafficTagFilter;
import io.github.atengk.cloud.gateway.filter.OpenApiGuardFilter;
import io.github.atengk.cloud.gateway.filter.SaTokenGatewayFilter;
import io.github.atengk.cloud.gateway.filter.factory.AtengRetryGatewayFilterFactory;
import io.github.atengk.cloud.gateway.handler.GatewayGlobalExceptionHandler;
import io.github.atengk.cloud.gateway.loadbalancer.GrayLoadBalancerClientConfiguration;
import io.github.atengk.cloud.gateway.metrics.GatewayMetricsManager;
import io.github.atengk.cloud.gateway.properties.AtengGatewayHttpClientPoolProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewayProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewayPropertiesValidator;
import io.github.atengk.cloud.gateway.provider.InMemoryGatewayNonceValidator;
import io.github.atengk.cloud.gateway.provider.InMemoryReactiveGatewayNonceValidator;
import io.github.atengk.cloud.gateway.provider.InMemorySignSecretProvider;
import io.github.atengk.cloud.gateway.provider.LegacyGatewayNonceValidatorAdapter;
import io.github.atengk.cloud.gateway.provider.PropertiesGatewaySignKeyProvider;
import io.github.atengk.cloud.gateway.provider.PropertiesIpFilterProvider;
import io.github.atengk.cloud.gateway.provider.SaTokenDaoReactiveGatewayWsTicketResolver;
import io.github.atengk.cloud.gateway.ratelimit.ApiKeyResolver;
import io.github.atengk.cloud.gateway.ratelimit.HeaderKeyResolver;
import io.github.atengk.cloud.gateway.ratelimit.IpKeyResolver;
import io.github.atengk.cloud.gateway.ratelimit.UserKeyResolver;
import io.github.atengk.cloud.gateway.resolver.DefaultTrafficTagResolver;
import io.github.atengk.cloud.gateway.route.GatewayRouteRefreshListener;
import io.github.atengk.cloud.gateway.route.NacosRouteDefinitionRepository;
import io.github.atengk.cloud.gateway.route.ShadowAwarePropertiesRouteDefinitionLocator;
import io.github.atengk.cloud.gateway.sign.signer.HmacSha256GatewaySigner;
import io.github.atengk.cloud.gateway.sign.signer.RsaGatewaySigner;
import io.github.atengk.cloud.gateway.sign.signer.Sm2GatewaySigner;
import io.github.atengk.cloud.gateway.spi.GatewayApiSigner;
import io.github.atengk.cloud.gateway.spi.GatewayNonceValidator;
import io.github.atengk.cloud.gateway.spi.GatewaySignContextPropagator;
import io.github.atengk.cloud.gateway.spi.GatewaySignKeyProvider;
import io.github.atengk.cloud.gateway.spi.GatewayTenantSwitchValidator;
import io.github.atengk.cloud.gateway.spi.IpFilterProvider;
import io.github.atengk.cloud.gateway.spi.ReactiveCorsOriginProvider;
import io.github.atengk.cloud.gateway.spi.ReactiveGatewayNonceValidator;
import io.github.atengk.cloud.gateway.spi.ReactiveGatewayWsTicketResolver;
import io.github.atengk.cloud.gateway.spi.ReactiveIpFilterProvider;
import io.github.atengk.cloud.gateway.spi.SignSecretProvider;
import io.github.atengk.cloud.gateway.spi.TrafficTagResolver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.web.codec.CodecCustomizer;
import org.springframework.cloud.gateway.config.GatewayAutoConfiguration;
import org.springframework.cloud.gateway.config.GatewayProperties;
import org.springframework.cloud.gateway.config.GlobalCorsProperties;
import org.springframework.cloud.gateway.config.HttpClientCustomizer;
import org.springframework.cloud.gateway.config.HttpClientProperties;
import org.springframework.cloud.gateway.config.PropertiesRouteDefinitionLocator;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.cloud.gateway.filter.factory.GatewayFilterFactory;
import org.springframework.cloud.gateway.handler.predicate.RoutePredicateFactory;
import org.springframework.cloud.gateway.route.RouteDefinitionRepository;
import org.springframework.cloud.loadbalancer.annotation.LoadBalancerClients;
import org.springframework.cloud.loadbalancer.cache.LoadBalancerCacheProperties;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.core.env.Environment;
import org.springframework.util.StringUtils;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * ateng-cloud 响应式网关自动装配核心配置类
 *
 * <p>核心加固装配保障：
 * <ul>
 *     <li>启动期执行全量 15 组属性 Fail-Fast 校验（{@link AtengGatewayPropertiesValidator}）；</li>
 *     <li>严格隔离可选 Nacos / Micrometer / Tracing 依赖至条件内部类，缺失依赖零 {@link NoClassDefFoundError}；</li>
 *     <li>父容器 {@code static BeanPostProcessor} 就地对齐 {@link LoadBalancerCacheProperties} TTL（默认 3s），消除子上下文遮蔽；</li>
 *     <li>装配 {@link ShadowAwarePropertiesRouteDefinitionLocator} 确保 Nacos 动态路由按 {@code routeId} 确定性覆盖主配置同名路由。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
@AutoConfiguration(
        after = {
                AtengGatewaySignRedisAutoConfiguration.class,
                AtengGatewayWsTicketRedisAutoConfiguration.class,
                AtengGatewaySaTokenRedisAutoConfiguration.class
        },
        afterName = "org.springframework.boot.autoconfigure.jackson.JacksonAutoConfiguration",
        before = GatewayAutoConfiguration.class,
        beforeName = {
                "io.github.atengk.cloud.nacos.loadbalancer.AtengNacosLoadBalancerAutoConfiguration",
                "org.springframework.cloud.loadbalancer.config.LoadBalancerCacheAutoConfiguration"
        }
)
@ConditionalOnClass(GlobalFilter.class)
@ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.REACTIVE)
@EnableConfigurationProperties(AtengGatewayProperties.class)
@ConditionalOnProperty(prefix = "ateng.cloud.gateway", name = "enabled", havingValue = "true", matchIfMissing = true)
@LoadBalancerClients(defaultConfiguration = GrayLoadBalancerClientConfiguration.class)
public class AtengGatewayAutoConfiguration {

    private static final Logger log = LoggerFactory.getLogger(AtengGatewayAutoConfiguration.class);

    /**
     * 启动期全量网关配置属性原生 Fail-Fast 强校验钩子
     */
    @Bean
    @ConditionalOnMissingBean(name = "atengGatewayPropertiesValidatorInitializer")
    public InitializingBean atengGatewayPropertiesValidatorInitializer(
            AtengGatewayProperties properties,
            Environment environment) {
        return () -> AtengGatewayPropertiesValidator.validate(properties, environment);
    }

    /**
     * 注册类隔离零强依赖 Micrometer 的网关全维度可观测指标管理器
     */
    @Bean
    @ConditionalOnMissingBean
    public GatewayMetricsManager gatewayMetricsManager(AtengGatewayProperties properties) {
        return new GatewayMetricsManager(properties);
    }

    /**
     * 当类路径存在 Micrometer {@code MeterRegistry} 时，将其自动绑定至 {@link GatewayMetricsManager}
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(name = "io.micrometer.core.instrument.MeterRegistry")
    static class MicrometerMetricsBindingConfiguration {

        @Bean
        @ConditionalOnMissingBean(name = "atengGatewayMetricsBinder")
        public InitializingBean atengGatewayMetricsBinder(
                GatewayMetricsManager metricsManager,
                ObjectProvider<io.micrometer.core.instrument.MeterRegistry> meterRegistryProvider) {
            return () -> {
                io.micrometer.core.instrument.MeterRegistry registry = meterRegistryProvider.getIfAvailable();
                if (registry != null) {
                    metricsManager.bindRegistry(registry);
                }
            };
        }
    }

    /**
     * 父容器就地对齐 Spring Cloud LoadBalancer 缓存 TTL 默认值（默认 3s，尊重用户显式配置 {@code spring.cloud.loadbalancer.cache.ttl}）
     */
    @Bean
    @ConditionalOnClass(LoadBalancerCacheProperties.class)
    @ConditionalOnMissingBean(name = "atengGatewayLoadBalancerCacheTtlPostProcessor")
    public static BeanPostProcessor atengGatewayLoadBalancerCacheTtlPostProcessor(Environment environment) {
        AtomicBoolean logged = new AtomicBoolean(false);
        return new BeanPostProcessor() {
            @Override
            public Object postProcessAfterInitialization(Object bean, String beanName) {
                if (bean instanceof LoadBalancerCacheProperties cacheProperties) {
                    boolean explicitSpringTtl = environment != null
                            && StringUtils.hasText(environment.getProperty("spring.cloud.loadbalancer.cache.ttl"));
                    if (!explicitSpringTtl) {
                        Duration targetTtl = environment != null
                                ? Binder.get(environment)
                                        .bind("ateng.cloud.gateway.traffic.cache-ttl", Duration.class)
                                        .orElse(Duration.ofSeconds(3))
                                : Duration.ofSeconds(3);
                        if (targetTtl != null && !targetTtl.isZero() && !targetTtl.isNegative()) {
                            cacheProperties.setTtl(targetTtl);
                            if (logged.compareAndSet(false, true)) {
                                log.info("[ateng-cloud-gateway] 已对齐全局 LoadBalancer 实例缓存 TTL 为 {}（可通过 spring.cloud.loadbalancer.cache.ttl 覆写）", targetTtl);
                            }
                        }
                    }
                }
                return bean;
            }
        };
    }

    /**
     * 注册全局响应式统一异常处理器
     */
    @Bean
    @ConditionalOnMissingBean
    public GatewayGlobalExceptionHandler gatewayGlobalExceptionHandler(
            ObjectProvider<ObjectMapper> objectMapperProvider,
            AtengGatewayProperties properties,
            GatewayMetricsManager metricsManager,
            ObjectProvider<GlobalCorsProperties> globalCorsPropertiesProvider) {
        return new GatewayGlobalExceptionHandler(
                objectMapperProvider.getIfAvailable(ObjectMapper::new),
                properties,
                metricsManager,
                globalCorsPropertiesProvider
        );
    }

    /**
     * 定制 WebFlux 编解码器最大直接内存上限（载荷防爆硬防线，按名注册避免被其他 CodecCustomizer 意外跳过）
     */
    @Bean(name = "atengGatewayCodecCustomizer")
    @ConditionalOnMissingBean(name = "atengGatewayCodecCustomizer")
    public CodecCustomizer atengGatewayCodecCustomizer(AtengGatewayProperties properties) {
        long bytes = properties.getMaxInMemorySize() != null ? properties.getMaxInMemorySize().toBytes() : 2L * 1024 * 1024;
        int safeBytes = (int) Math.min(Math.max(bytes, 1L), Integer.MAX_VALUE);
        return configurer -> configurer.defaultCodecs().maxInMemorySize(safeBytes);
    }

    /**
     * 注册 Netty 响应式 HTTP 客户端连接超时、连接池空闲驱逐与 WebSocket 参数兜底定制器（按名注册避免被其他定制器屏蔽）
     */
    @Bean(name = "gatewayHttpClientCustomizer")
    @ConditionalOnMissingBean(name = "gatewayHttpClientCustomizer")
    @ConditionalOnClass(HttpClientCustomizer.class)
    public HttpClientCustomizer gatewayHttpClientCustomizer(
            AtengGatewayProperties properties,
            ObjectProvider<HttpClientProperties> httpClientPropertiesProvider,
            Environment environment) {
        HttpClientProperties httpClientProperties = httpClientPropertiesProvider.getIfAvailable();
        if (httpClientProperties != null) {
            if (httpClientProperties.getResponseTimeout() == null
                    && properties.getResponseTimeout() != null) {
                httpClientProperties.setResponseTimeout(properties.getResponseTimeout());
            }
            AtengGatewayHttpClientPoolProperties poolProps = properties.getHttpClientPool();
            if (poolProps != null && httpClientProperties.getPool() != null) {
                HttpClientProperties.Pool targetPool = httpClientProperties.getPool();
                if (targetPool.getMaxIdleTime() == null && poolProps.getMaxIdleTime() != null) {
                    targetPool.setMaxIdleTime(poolProps.getMaxIdleTime());
                }
                if (targetPool.getMaxLifeTime() == null && poolProps.getMaxLifeTime() != null) {
                    targetPool.setMaxLifeTime(poolProps.getMaxLifeTime());
                }
                if (targetPool.getEvictionInterval() == null && poolProps.getEvictionInterval() != null) {
                    targetPool.setEvictionInterval(poolProps.getEvictionInterval());
                }
                if (poolProps.getAcquireTimeout() != null
                        && (environment == null || !environment.containsProperty("spring.cloud.gateway.httpclient.pool.acquire-timeout"))) {
                    targetPool.setAcquireTimeout(poolProps.getAcquireTimeout().toMillis());
                }
            }
            if (properties.getWebsocket() != null) {
                HttpClientProperties.Websocket wsProps = httpClientProperties.getWebsocket();
                if (wsProps.getMaxFramePayloadLength() == null
                        && properties.getWebsocket().getMaxFramePayloadLength() != null) {
                    wsProps.setMaxFramePayloadLength(AtengGatewayEnvironmentPostProcessor.resolveMaxFramePayloadBytes(
                            properties.getWebsocket().getMaxFramePayloadLength(), null));
                }
                if (environment == null || !environment.containsProperty("spring.cloud.gateway.httpclient.websocket.proxy-ping")) {
                    wsProps.setProxyPing(properties.getWebsocket().isProxyPing());
                }
            }
        }
        return httpClient -> {
            reactor.netty.http.client.HttpClient client = httpClient;
            if (properties.getConnectTimeout() != null) {
                long connectMs = properties.getConnectTimeout().toMillis();
                int safeConnectMs = (int) Math.min(Math.max(connectMs, 1L), Integer.MAX_VALUE);
                client = client.option(io.netty.channel.ChannelOption.CONNECT_TIMEOUT_MILLIS, safeConnectMs);
            }
            return client;
        };
    }

    /**
     * 注册弹性防雪崩安全重试过滤器工厂（纯读白名单建连失败重试 1 次 + 死节点避让）
     */
    @Bean
    @ConditionalOnMissingBean
    public AtengRetryGatewayFilterFactory atengRetryGatewayFilterFactory() {
        return new AtengRetryGatewayFilterFactory();
    }

    /**
     * 注册默认全链路灰度染色标签解析器（受控于 allow-inbound-tag）
     */
    @Bean
    @ConditionalOnMissingBean(TrafficTagResolver.class)
    @ConditionalOnProperty(prefix = "ateng.cloud.gateway.traffic", name = "enabled", havingValue = "true", matchIfMissing = true)
    public TrafficTagResolver defaultTrafficTagResolver(AtengGatewayProperties properties) {
        return new DefaultTrafficTagResolver(properties.getTraffic());
    }

    /**
     * 注册全链路灰度染色标签解析全局过滤器
     */
    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnProperty(prefix = "ateng.cloud.gateway.traffic", name = "enabled", havingValue = "true", matchIfMissing = true)
    public GatewayTrafficTagFilter gatewayTrafficTagFilter(
            AtengGatewayProperties properties,
            TrafficTagResolver trafficTagResolver,
            GatewayMetricsManager metricsManager) {
        return new GatewayTrafficTagFilter(properties.getTraffic(), trafficTagResolver, metricsManager);
    }

    /**
     * 注册 OWASP 等保三级合规安全响应头强化与跨域出站标头去重 WebFilter
     */
    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnProperty(prefix = "ateng.cloud.gateway.security-headers", name = "enabled", havingValue = "true", matchIfMissing = true)
    public GatewaySecurityHeadersFilter gatewaySecurityHeadersFilter(AtengGatewayProperties properties) {
        return new GatewaySecurityHeadersFilter(
                properties.getSecurityHeaders(),
                properties.getSign(),
                properties.getCrypto(),
                properties.getSecurity()
        );
    }

    /**
     * 注册响应式动态路径级 CORS 来源校验 WebFilter
     */
    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnProperty(prefix = "ateng.cloud.gateway.cors", name = "enabled", havingValue = "true", matchIfMissing = true)
    public GatewayDynamicCorsWebFilter gatewayDynamicCorsWebFilter(
            AtengGatewayProperties properties,
            ObjectProvider<ReactiveCorsOriginProvider> corsProvidersProvider,
            ObjectProvider<ObjectMapper> objectMapperProvider,
            GatewayMetricsManager metricsManager) {
        return new GatewayDynamicCorsWebFilter(
                properties.getCors(),
                properties.getSecurity(),
                corsProvidersProvider.orderedStream().toList(),
                objectMapperProvider.getIfAvailable(ObjectMapper::new),
                metricsManager
        );
    }

    /**
     * 注册微服务 OpenAPI / Swagger 统一接口文档访问安全守卫 WebFilter（默认 DISABLED 零暴露）
     */
    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnProperty(prefix = "ateng.cloud.gateway.openapi", name = "enabled", havingValue = "true", matchIfMissing = true)
    public OpenApiGuardFilter openApiGuardFilter(
            AtengGatewayProperties properties,
            ObjectProvider<ObjectMapper> objectMapperProvider,
            GatewayMetricsManager metricsManager) {
        return new OpenApiGuardFilter(
                properties.getOpenapi(),
                properties.getSecurity(),
                objectMapperProvider.getIfAvailable(ObjectMapper::new),
                metricsManager
        );
    }

    /**
     * 注册轻量级响应式访问日志审计与慢请求度量告警 WebFilter
     */
    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnProperty(prefix = "ateng.cloud.gateway.access-log", name = "enabled", havingValue = "true", matchIfMissing = false)
    public GatewayAccessLogFilter gatewayAccessLogFilter(
            AtengGatewayProperties properties,
            Environment environment,
            GatewayMetricsManager metricsManager) {
        return new GatewayAccessLogFilter(properties.getAccessLog(), properties.getSecurity(), environment, metricsManager);
    }

    @Bean
    @ConditionalOnMissingBean(SignSecretProvider.class)
    @ConditionalOnProperty(prefix = "ateng.cloud.gateway.sign", name = "enabled", havingValue = "true", matchIfMissing = false)
    public SignSecretProvider defaultSignSecretProvider() {
        return new InMemorySignSecretProvider();
    }

    @Bean
    @ConditionalOnMissingBean(HmacSha256GatewaySigner.class)
    @ConditionalOnProperty(prefix = "ateng.cloud.gateway.sign", name = "enabled", havingValue = "true", matchIfMissing = false)
    public HmacSha256GatewaySigner hmacSha256GatewaySigner() {
        return new HmacSha256GatewaySigner();
    }

    @Bean
    @ConditionalOnMissingBean(RsaGatewaySigner.class)
    @ConditionalOnProperty(prefix = "ateng.cloud.gateway.sign", name = "enabled", havingValue = "true", matchIfMissing = false)
    public RsaGatewaySigner rsaGatewaySigner() {
        return new RsaGatewaySigner();
    }

    @Bean
    @ConditionalOnMissingBean(Sm2GatewaySigner.class)
    @ConditionalOnProperty(prefix = "ateng.cloud.gateway.sign", name = "enabled", havingValue = "true", matchIfMissing = false)
    public Sm2GatewaySigner sm2GatewaySigner() {
        return new Sm2GatewaySigner();
    }

    @Bean
    @ConditionalOnMissingBean(GatewaySignKeyProvider.class)
    @ConditionalOnProperty(prefix = "ateng.cloud.gateway.sign", name = "enabled", havingValue = "true", matchIfMissing = false)
    public GatewaySignKeyProvider gatewaySignKeyProvider(
            AtengGatewayProperties properties,
            ObjectProvider<SignSecretProvider> secretProviderProvider) {
        return new PropertiesGatewaySignKeyProvider(properties.getSign(), secretProviderProvider);
    }

    @Bean
    @ConditionalOnMissingBean(ReactiveGatewayNonceValidator.class)
    @ConditionalOnProperty(prefix = "ateng.cloud.gateway.sign", name = "enabled", havingValue = "true", matchIfMissing = false)
    public ReactiveGatewayNonceValidator reactiveGatewayNonceValidator(
            AtengGatewayProperties properties,
            ObjectProvider<GatewayNonceValidator> legacyNonceValidatorProvider) {
        GatewayNonceValidator legacyValidator = legacyNonceValidatorProvider.getIfAvailable();
        if (legacyValidator != null) {
            Duration timeout = properties != null && properties.getSign() != null
                    ? properties.getSign().getNonceRedisTimeout()
                    : Duration.ofSeconds(3);
            return new LegacyGatewayNonceValidatorAdapter(legacyValidator, timeout);
        }
        int maxCapacity = properties != null && properties.getSign() != null
                ? properties.getSign().getNonceMaxCapacity()
                : InMemoryGatewayNonceValidator.DEFAULT_MAX_CAPACITY;
        return new InMemoryReactiveGatewayNonceValidator(maxCapacity);
    }

    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnProperty(prefix = "ateng.cloud.gateway.sign", name = "enabled", havingValue = "true", matchIfMissing = false)
    public GatewaySignGuardFilter gatewaySignGuardFilter(
            AtengGatewayProperties properties,
            GatewaySignKeyProvider signKeyProvider,
            ReactiveGatewayNonceValidator reactiveNonceValidator,
            ObjectProvider<GatewayApiSigner> signersProvider,
            ObjectProvider<GatewaySignContextPropagator> contextPropagatorProvider,
            ObjectProvider<ObjectMapper> objectMapperProvider,
            GatewayMetricsManager metricsManager) {
        return new GatewaySignGuardFilter(
                properties.getSign(),
                signKeyProvider,
                reactiveNonceValidator,
                signersProvider.orderedStream().toList(),
                contextPropagatorProvider.getIfAvailable(),
                objectMapperProvider.getIfAvailable(ObjectMapper::new),
                metricsManager
        );
    }

    /**
     * 网关边缘安全防卫与过滤器自动装配
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnProperty(prefix = "ateng.cloud.gateway.security", name = "enabled", havingValue = "true", matchIfMissing = true)
    public static class SecurityFilterAutoConfiguration {

        @Bean
        @ConditionalOnMissingBean
        @ConditionalOnProperty(prefix = "ateng.cloud.gateway.security", name = "path-validation-enabled", havingValue = "true", matchIfMissing = true)
        public GatewayPathValidationFilter gatewayPathValidationFilter(GatewayMetricsManager metricsManager) {
            return new GatewayPathValidationFilter(metricsManager);
        }

        @Bean
        @ConditionalOnMissingBean(GatewayTraceFilter.class)
        @ConditionalOnProperty(prefix = "ateng.cloud.gateway.security", name = "trace-enabled", havingValue = "true", matchIfMissing = true)
        public GatewayTraceFilter gatewayTraceFilter(org.springframework.beans.factory.BeanFactory beanFactory) {
            Object tracer = null;
            try {
                Class<?> tracerClass = org.springframework.util.ClassUtils.forName(
                        "io.micrometer.tracing.Tracer", AtengGatewayAutoConfiguration.class.getClassLoader());
                tracer = beanFactory.getBeanProvider(tracerClass).getIfAvailable();
            } catch (Throwable ignored) {
                // 类路径未引入 Micrometer Tracing 时零依赖降级运行
            }
            return new GatewayTraceFilter(tracer);
        }

        @Bean
        @ConditionalOnMissingBean
        @ConditionalOnProperty(prefix = "ateng.cloud.gateway.security", name = "header-sanitize-enabled", havingValue = "true", matchIfMissing = true)
        public GatewayHeaderSanitizeFilter gatewayHeaderSanitizeFilter(
                AtengGatewayProperties properties,
                Environment environment) {
            String callerName = environment != null
                    ? environment.getProperty("spring.application.name", "ateng-gateway")
                    : "ateng-gateway";
            return new GatewayHeaderSanitizeFilter(
                    properties.getSecurity(),
                    properties.getTenant(),
                    properties.getSign(),
                    properties.getTraffic(),
                    callerName
            );
        }

        @Bean
        @ConditionalOnMissingBean
        @ConditionalOnProperty(prefix = "ateng.cloud.gateway.security", name = "client-ip-enabled", havingValue = "true", matchIfMissing = true)
        public GatewayClientIpFilter gatewayClientIpFilter(AtengGatewayProperties properties) {
            return new GatewayClientIpFilter(properties.getSecurity());
        }

        @Bean
        @ConditionalOnMissingBean(IpFilterProvider.class)
        public IpFilterProvider ipFilterProvider(AtengGatewayProperties properties) {
            return new PropertiesIpFilterProvider(properties.getSecurity());
        }

        @Bean
        @ConditionalOnMissingBean
        @ConditionalOnProperty(prefix = "ateng.cloud.gateway.security", name = "ip-filter-enabled", havingValue = "true", matchIfMissing = true)
        public GatewayIpFilter gatewayIpFilter(
                IpFilterProvider ipFilterProvider,
                ObjectProvider<ReactiveIpFilterProvider> reactiveIpFilterProvider,
                AtengGatewayProperties properties,
                GatewayMetricsManager metricsManager) {
            return new GatewayIpFilter(
                    ipFilterProvider,
                    reactiveIpFilterProvider.getIfAvailable(),
                    properties.getSecurity(),
                    metricsManager
            );
        }

        @Bean
        @ConditionalOnMissingBean(ReactiveGatewayWsTicketResolver.class)
        @ConditionalOnProperty(prefix = "ateng.cloud.gateway.security", name = "sa-token-enabled", havingValue = "true", matchIfMissing = true)
        public ReactiveGatewayWsTicketResolver saTokenDaoReactiveGatewayWsTicketResolver(
                AtengGatewayProperties properties,
                ObjectProvider<ObjectMapper> objectMapperProvider) {
            return new SaTokenDaoReactiveGatewayWsTicketResolver(
                    properties.getSecurity(),
                    objectMapperProvider.getIfAvailable()
            );
        }

        @Bean
        @ConditionalOnMissingBean
        @ConditionalOnProperty(prefix = "ateng.cloud.gateway.security", name = "sa-token-enabled", havingValue = "true", matchIfMissing = true)
        public SaTokenGatewayFilter saTokenGatewayFilter(
                AtengGatewayProperties properties,
                ObjectProvider<ReactiveGatewayWsTicketResolver> wsTicketResolverProvider,
                GatewayMetricsManager metricsManager) {
            cn.dev33.satoken.strategy.SaFirewallStrategy.instance.checkFailHandle = (e, req, res, ext) -> {
                throw new org.springframework.web.server.ResponseStatusException(
                        org.springframework.http.HttpStatus.BAD_REQUEST, "非法请求路径：检测到目录穿越或畸形字符", e);
            };
            return new SaTokenGatewayFilter(
                    properties.getSecurity(),
                    properties.getTenant(),
                    wsTicketResolverProvider.getIfAvailable(),
                    metricsManager
            );
        }
    }

    /**
     * 多租户入站解析与防跨越隔离自动装配
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnProperty(prefix = "ateng.cloud.gateway.tenant", name = "enabled", havingValue = "true", matchIfMissing = true)
    public static class TenantFilterAutoConfiguration {

        @Bean
        @ConditionalOnMissingBean
        public GatewayTenantFilter gatewayTenantFilter(
                AtengGatewayProperties properties,
                ObjectProvider<GatewayTenantSwitchValidator> switchValidatorProvider,
                GatewayMetricsManager metricsManager) {
            return new GatewayTenantFilter(
                    properties.getTenant(),
                    switchValidatorProvider.getIfAvailable(),
                    metricsManager
            );
        }
    }

    /**
     * 网关双轨动态路由（主配置动态感知 + 独立 Nacos 动态路由 + 同 ID 权威遮蔽）自动装配
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnProperty(prefix = "ateng.cloud.gateway.dynamic-route", name = "enabled", havingValue = "true", matchIfMissing = true)
    public static class DynamicRouteAutoConfiguration {

        @Bean
        @ConditionalOnMissingBean
        public GatewayRouteRefreshListener gatewayRouteRefreshListener(
                ObjectProvider<GatewayProperties> gatewayPropertiesProvider,
                Environment environment,
                ApplicationEventPublisher applicationEventPublisher,
                AtengGatewayProperties properties,
                ObjectProvider<RoutePredicateFactory> predicateFactoriesProvider,
                ObjectProvider<GatewayFilterFactory> filterFactoriesProvider,
                GatewayMetricsManager metricsManager) {
            return new GatewayRouteRefreshListener(
                    gatewayPropertiesProvider.getIfAvailable(),
                    environment,
                    applicationEventPublisher,
                    properties.getDynamicRoute(),
                    predicateFactoriesProvider,
                    filterFactoriesProvider,
                    metricsManager
            );
        }

        /**
         * 严格隔离 Nacos 可选类依赖的 Track A 动态路由装配（缺失 Nacos starter 时零 NoClassDefFoundError）
         */
        @Configuration(proxyBeanMethods = false)
        @ConditionalOnClass(name = "com.alibaba.cloud.nacos.NacosConfigManager")
        static class NacosDynamicRouteConfiguration {

            @Bean
            @ConditionalOnMissingBean(RouteDefinitionRepository.class)
            public NacosRouteDefinitionRepository nacosRouteDefinitionRepository(
                    ObjectProvider<com.alibaba.cloud.nacos.NacosConfigManager> nacosConfigManagerProvider,
                    AtengGatewayProperties properties,
                    ObjectProvider<ObjectMapper> objectMapperProvider,
                    ApplicationEventPublisher applicationEventPublisher,
                    ObjectProvider<RoutePredicateFactory> predicateFactoriesProvider,
                    ObjectProvider<GatewayFilterFactory> filterFactoriesProvider,
                    GatewayMetricsManager metricsManager) {
                return new NacosRouteDefinitionRepository(
                        nacosConfigManagerProvider,
                        properties.getDynamicRoute(),
                        objectMapperProvider.getIfAvailable(ObjectMapper::new),
                        applicationEventPublisher,
                        predicateFactoriesProvider,
                        filterFactoriesProvider,
                        metricsManager
                );
            }

            /**
             * 替换默认 {@link PropertiesRouteDefinitionLocator}，实现 Nacos 动态路由按 {@code routeId} 确定性遮蔽同名主配置静态路由
             * <p>本配置位于 {@code @AutoConfiguration(before = GatewayAutoConfiguration.class)}，不依赖 {@code @ConditionalOnBean(GatewayProperties.class)}
             * 且不额外重复注册 {@code @EnableConfigurationProperties(GatewayProperties.class)}（避免与 {@link GatewayAutoConfiguration#gatewayProperties()} 产生双 Bean 冲突）：
             * BeanDefinition 在 {@code GatewayAutoConfiguration} 之前完成注册，使原生 {@code propertiesRouteDefinitionLocator} 依 {@code @ConditionalOnMissingBean} 退让，
             * 运行期再通过 {@link ObjectProvider} 注入单一权威 {@link GatewayProperties}。</p>
             */
            @Bean
            @ConditionalOnMissingBean(PropertiesRouteDefinitionLocator.class)
            public PropertiesRouteDefinitionLocator propertiesRouteDefinitionLocator(
                    ObjectProvider<GatewayProperties> gatewayPropertiesProvider,
                    ObjectProvider<NacosRouteDefinitionRepository> nacosRepoProvider) {
                return new ShadowAwarePropertiesRouteDefinitionLocator(
                        gatewayPropertiesProvider.getIfAvailable(GatewayProperties::new),
                        nacosRepoProvider
                );
            }
        }
    }

    /**
     * 网关分布式多维限流与 429/空键 403 统一转译自动装配
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnProperty(prefix = "ateng.cloud.gateway.rate-limiter", name = "enabled", havingValue = "true", matchIfMissing = true)
    public static class RateLimiterAutoConfiguration {

        @Bean(name = "ipKeyResolver")
        @Primary
        @ConditionalOnMissingBean(name = "ipKeyResolver")
        public IpKeyResolver ipKeyResolver() {
            return new IpKeyResolver();
        }

        @Bean(name = "userKeyResolver")
        @ConditionalOnMissingBean(name = "userKeyResolver")
        public UserKeyResolver userKeyResolver() {
            return new UserKeyResolver();
        }

        @Bean(name = "apiKeyResolver")
        @ConditionalOnMissingBean(name = "apiKeyResolver")
        public ApiKeyResolver apiKeyResolver(AtengGatewayProperties properties) {
            return new ApiKeyResolver(properties != null ? properties.getRateLimiter() : null);
        }

        @Bean(name = "headerKeyResolver")
        @ConditionalOnMissingBean(name = "headerKeyResolver")
        public HeaderKeyResolver headerKeyResolver(AtengGatewayProperties properties) {
            return new HeaderKeyResolver(properties != null ? properties.getRateLimiter() : null);
        }

        @Bean
        @ConditionalOnMissingBean
        public GatewayRateLimitResponseFilter gatewayRateLimitResponseFilter(
                ObjectProvider<ObjectMapper> objectMapperProvider,
                AtengGatewayProperties properties,
                GatewayMetricsManager metricsManager) {
            return new GatewayRateLimitResponseFilter(
                    objectMapperProvider.getIfAvailable(ObjectMapper::new),
                    properties != null ? properties.getRateLimiter() : null,
                    metricsManager
            );
        }
    }
}
