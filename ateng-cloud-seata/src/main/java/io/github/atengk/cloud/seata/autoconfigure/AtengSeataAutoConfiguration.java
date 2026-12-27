package io.github.atengk.cloud.seata.autoconfigure;

import io.github.atengk.boot.core.spi.TenantIgnoreTableProvider;
import io.github.atengk.cloud.seata.aspect.SeataDynamicDatasourceGuardAspect;
import io.github.atengk.cloud.seata.aspect.SeataExceptionTranslationAspect;
import io.github.atengk.cloud.seata.aspect.SeataGlobalLockAspect;
import io.github.atengk.cloud.seata.constant.SeataConstants;
import io.github.atengk.cloud.seata.context.SeataAsyncContextSnapshotProvider;
import io.github.atengk.cloud.seata.datasource.SeataDynamicDataSourceCoordinator;
import io.github.atengk.cloud.seata.datasource.SeataDynamicDataSourcePropertiesCustomizer;
import io.github.atengk.cloud.seata.datasource.UndoLogTableInitializer;
import io.github.atengk.cloud.seata.datasource.guard.SeataDynamicDatasourceGuard;
import io.github.atengk.cloud.seata.failure.AtengSeataFailureHandler;
import io.github.atengk.cloud.seata.failure.SeataFailureListener;
import io.github.atengk.cloud.seata.fallback.SeataFallbackDefense;
import io.github.atengk.cloud.seata.http.SeataClientHttpRequestInterceptor;
import io.github.atengk.cloud.seata.http.SeataWebClientExchangeFilterFunction;
import io.github.atengk.cloud.seata.interceptor.SeataFeignContextInterceptor;
import io.github.atengk.cloud.seata.interceptor.SeataWebHandlerInterceptor;
import io.github.atengk.cloud.seata.lock.SeataGlobalLockTemplate;
import io.github.atengk.cloud.seata.metrics.SeataMetricsManager;
import io.github.atengk.cloud.seata.properties.AtengSeataPropertiesValidator;
import io.github.atengk.cloud.seata.properties.SeataProperties;
import io.github.atengk.cloud.seata.tcc.InMemoryTccFenceRepository;
import io.github.atengk.cloud.seata.tcc.JdbcTccFenceRepository;
import io.github.atengk.cloud.seata.tcc.SeataTccFenceTemplate;
import io.github.atengk.cloud.seata.tcc.TccFenceBarrier;
import io.github.atengk.cloud.seata.tcc.TccFenceLogCleanScheduler;
import io.github.atengk.cloud.seata.tcc.TccFenceRepository;
import io.github.atengk.cloud.seata.tcc.TccFenceTableInitializer;
import io.github.atengk.cloud.seata.tenant.SeataTenantIgnoreTableProvider;
import io.github.atengk.cloud.seata.tenant.SeataTenantLineHandlerPostProcessor;
import io.github.atengk.cloud.seata.tx.SeataTransactionTemplate;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.seata.common.Constants;
import org.apache.seata.common.holder.ObjectHolder;
import org.apache.seata.integration.tx.api.fence.store.db.CommonFenceStoreDataBaseDAO;
import org.apache.seata.rm.GlobalLockTemplate;
import org.apache.seata.rm.fence.SpringFenceConfig;
import org.apache.seata.spring.annotation.GlobalLock;
import org.apache.seata.tm.api.FailureHandler;
import org.apache.seata.tm.api.GlobalTransaction;
import org.aspectj.lang.ProceedingJoinPoint;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.AutoConfigureAfter;
import org.springframework.boot.autoconfigure.AutoConfigureBefore;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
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
import org.springframework.core.env.Environment;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.util.StringUtils;

import javax.sql.DataSource;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.ScheduledExecutorService;

/**
 * 分布式事务增强底座核心自动装配类
 * <p>
 * 统管配置启动期 Fail-Fast 强校验、低基数遥测与二阶段故障接管、编程式全局事务模板、
 * 异常因果转译与慢事务监控切面、TCC 防卫屏障与原生 {@code SpringFenceConfig} 协同、
 * 高并发全局锁治理、动态多数据源代理协同、多租户排除表 SPI 与多协议跨进程透传组件装配。
 * </p>
 *
 * @author Ateng
 * @since 2026-10-29
 */
@AutoConfiguration
@AutoConfigureAfter(
        value = AtengSeataDatasourceBridgeAutoConfiguration.class,
        name = {
                "org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration",
                "com.baomidou.dynamic.datasource.spring.boot.autoconfigure.DynamicDataSourceAutoConfiguration",
                "com.baomidou.mybatisplus.autoconfigure.MybatisPlusAutoConfiguration",
                "com.baomidou.mybatisplus.autoconfigure.MybatisPlusInnerInterceptorAutoConfiguration"
        }
)
@AutoConfigureBefore(name = {
        "com.alibaba.cloud.seata.autoconfigure.SeataAutoConfiguration",
        "org.apache.seata.spring.boot.autoconfigure.SeataAutoConfiguration",
        "org.apache.seata.spring.boot.autoconfigure.SeataSpringFenceAutoConfiguration",
        "org.apache.seata.spring.boot.autoconfigure.SeataHttpAutoConfiguration"
})
@EnableConfigurationProperties(SeataProperties.class)
@ConditionalOnProperty(prefix = SeataConstants.PROPERTIES_PREFIX, name = "enabled", havingValue = "true", matchIfMissing = true)
public class AtengSeataAutoConfiguration {

    private static final Logger log = LoggerFactory.getLogger(AtengSeataAutoConfiguration.class);

    public AtengSeataAutoConfiguration(SeataProperties properties, Environment environment) {
        log.info("初始化 ateng-cloud-seata 分布式事务增强自动装配底座");
        AtengSeataPropertiesValidator.validate(properties, environment);
    }

    /**
     * 注册分布式事务增强标记 Bean（当配置生效时对外供给）
     *
     * @param properties Seata 配置属性
     * @return SeataMarker 标记实例
     */
    @Bean
    @ConditionalOnMissingBean
    public SeataMarker seataMarker(SeataProperties properties) {
        log.debug("装配 SeataMarker 事务标记组件，全局事务默认超时: {}s，锁重试间隔: {}ms",
                properties.getTx().getDefaultTimeout().toSeconds(),
                properties.getLock().getRetryInterval().toMillis());
        return new SeataMarker(properties);
    }

    /**
     * Micrometer 指标与无锁遥测管理器装配（类路径存在 Micrometer 时注入 MeterRegistry）
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(MeterRegistry.class)
    static class SeataMicrometerConfiguration {

        @Bean
        @ConditionalOnMissingBean(SeataMetricsManager.class)
        public SeataMetricsManager seataMetricsManager(
                SeataProperties properties,
                ObjectProvider<MeterRegistry> meterRegistryProvider) {
            SeataMetricsManager manager = new SeataMetricsManager(
                    meterRegistryProvider.getIfAvailable(),
                    properties.getMetrics().isEnabled(),
                    properties.getEndpoint().getRecentEventHistorySize()
            );
            SeataFallbackDefense.setMetricsManager(manager);
            return manager;
        }
    }

    /**
     * 无 Micrometer 依赖时的纯内存保底遥测管理器装配
     *
     * @param properties Seata 配置属性
     * @return SeataMetricsManager 实例
     */
    @Bean
    @ConditionalOnMissingBean(SeataMetricsManager.class)
    public SeataMetricsManager fallbackSeataMetricsManager(SeataProperties properties) {
        SeataMetricsManager manager = new SeataMetricsManager(
                null,
                false,
                properties.getEndpoint().getRecentEventHistorySize()
        );
        SeataFallbackDefense.setMetricsManager(manager);
        return manager;
    }

    /**
     * 注册二阶段提交/回滚故障接管处理器（以标准名称 {@code failureHandler} 满足 Seata {@code GlobalTransactionScanner} 的 {@code @DependsOn} 契约）
     *
     * @param metricsManagerProvider 指标管理器提供者（延迟解析防提前初始化）
     * @param eventPublisher         Spring 事件发布器
     * @param listenersProvider      故障监听 SPI 集合（延迟解析防提前初始化）
     * @return AtengSeataFailureHandler 实例
     */
    @Bean(name = Constants.BEAN_NAME_FAILURE_HANDLER)
    @ConditionalOnMissingBean(FailureHandler.class)
    @ConditionalOnClass(FailureHandler.class)
    public AtengSeataFailureHandler atengSeataFailureHandler(
            ObjectProvider<SeataMetricsManager> metricsManagerProvider,
            ApplicationEventPublisher eventPublisher,
            ObjectProvider<SeataFailureListener> listenersProvider) {
        log.debug("装配 AtengSeataFailureHandler (beanName={}) 二阶段故障接管处理器", Constants.BEAN_NAME_FAILURE_HANDLER);
        return new AtengSeataFailureHandler(
                metricsManagerProvider::getIfAvailable,
                eventPublisher,
                () -> listenersProvider.orderedStream().toList()
        );
    }

    /**
     * 注册编程式 Seata 全局事务执行模板
     *
     * @param properties             Seata 配置属性
     * @param failureHandlerProvider 故障处理器提供者
     * @param metricsManagerProvider 指标管理器提供者
     * @return SeataTransactionTemplate 实例
     */
    @Bean
    @ConditionalOnMissingBean
    public SeataTransactionTemplate seataTransactionTemplate(
            SeataProperties properties,
            ObjectProvider<FailureHandler<GlobalTransaction>> failureHandlerProvider,
            ObjectProvider<SeataMetricsManager> metricsManagerProvider) {
        log.debug("装配 SeataTransactionTemplate 编程式全局事务执行模板");
        return new SeataTransactionTemplate(
                properties,
                failureHandlerProvider.getIfAvailable(),
                metricsManagerProvider.getIfAvailable()
        );
    }

    /**
     * Feign 跨进程 XID 与分支类型透传拦截器装配配置
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(name = "feign.RequestInterceptor")
    public static class SeataFeignConfiguration {

        @Bean
        @ConditionalOnMissingBean
        public SeataFeignContextInterceptor seataFeignContextInterceptor(SeataProperties properties) {
            log.debug("装配 SeataFeignContextInterceptor 跨进程 XID 透传拦截器");
            return new SeataFeignContextInterceptor(properties);
        }
    }

    /**
     * WebMVC 入站 XID 上下文生命周期拦截器装配配置
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.SERVLET)
    @ConditionalOnClass(name = "org.springframework.web.servlet.config.annotation.WebMvcConfigurer")
    public static class SeataWebMvcConfiguration {

        @Bean
        @ConditionalOnMissingBean
        public SeataWebHandlerInterceptor seataWebHandlerInterceptor(SeataProperties properties) {
            log.debug("装配 SeataWebHandlerInterceptor Web 入站 XID 生命周期拦截器");
            return new SeataWebHandlerInterceptor(properties);
        }

        @Bean
        @ConditionalOnMissingBean
        public SeataWebMvcConfigurer seataWebMvcConfigurer(SeataWebHandlerInterceptor seataWebHandlerInterceptor) {
            log.debug("装配 SeataWebMvcConfigurer WebMVC 拦截器注册配置");
            return new SeataWebMvcConfigurer(seataWebHandlerInterceptor);
        }
    }

    /**
     * Spring RestTemplate 与 Spring 6 RestClient 出站 XID 透明透传装配配置
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(name = "org.springframework.http.client.ClientHttpRequestInterceptor")
    @ConditionalOnProperty(prefix = SeataConstants.PROPERTIES_PREFIX + ".propagation", name = "enabled", havingValue = "true", matchIfMissing = true)
    public static class SeataHttpClientConfiguration {

        @Bean
        @ConditionalOnMissingBean
        public SeataClientHttpRequestInterceptor seataClientHttpRequestInterceptor(SeataProperties properties) {
            log.debug("装配 SeataClientHttpRequestInterceptor 出站 HTTP XID 透传拦截器");
            return new SeataClientHttpRequestInterceptor(properties);
        }

        @Bean
        @ConditionalOnMissingBean(name = "seataRestTemplateCustomizer")
        @ConditionalOnClass(RestTemplateCustomizer.class)
        @ConditionalOnProperty(prefix = SeataConstants.PROPERTIES_PREFIX + ".propagation", name = "rest-template-enabled", havingValue = "true", matchIfMissing = true)
        public RestTemplateCustomizer seataRestTemplateCustomizer(SeataClientHttpRequestInterceptor interceptor) {
            return restTemplate -> {
                if (!restTemplate.getInterceptors().contains(interceptor)) {
                    restTemplate.getInterceptors().add(interceptor);
                }
            };
        }

        @Bean
        @ConditionalOnMissingBean(name = "seataRestClientCustomizer")
        @ConditionalOnClass(RestClientCustomizer.class)
        @ConditionalOnProperty(prefix = SeataConstants.PROPERTIES_PREFIX + ".propagation", name = "rest-client-enabled", havingValue = "true", matchIfMissing = true)
        public RestClientCustomizer seataRestClientCustomizer(SeataClientHttpRequestInterceptor interceptor) {
            return restClientBuilder -> restClientBuilder.requestInterceptor(interceptor);
        }
    }

    /**
     * Spring WebFlux WebClient 可选出站透传过滤器装配（严守 Servlet 与 WebFlux 物理隔离）
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(name = "org.springframework.web.reactive.function.client.WebClient")
    @ConditionalOnProperty(prefix = SeataConstants.PROPERTIES_PREFIX + ".propagation", name = "enabled", havingValue = "true", matchIfMissing = true)
    public static class SeataWebClientConfiguration {

        @Bean
        @ConditionalOnMissingBean
        @ConditionalOnProperty(prefix = SeataConstants.PROPERTIES_PREFIX + ".propagation", name = "web-client-enabled", havingValue = "true", matchIfMissing = true)
        public SeataWebClientExchangeFilterFunction seataWebClientExchangeFilterFunction(SeataProperties properties) {
            log.debug("装配 SeataWebClientExchangeFilterFunction 响应式 WebClient XID 透传过滤器");
            return new SeataWebClientExchangeFilterFunction(properties);
        }
    }

    /**
     * 注册 Seata 异常因果转译、TM 发起方 MDC 同步与慢事务监测切面
     *
     * @param properties             Seata 配置属性
     * @param metricsManagerProvider 指标管理器提供者
     * @return SeataExceptionTranslationAspect 实例
     */
    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnClass(ProceedingJoinPoint.class)
    public SeataExceptionTranslationAspect seataExceptionTranslationAspect(
            SeataProperties properties,
            ObjectProvider<SeataMetricsManager> metricsManagerProvider) {
        Duration effectiveSlow = (properties != null && properties.getTx() != null)
                ? properties.getTx().resolveEffectiveSlowThreshold()
                : null;
        log.debug("装配 SeataExceptionTranslationAspect 异常因果转译与慢事务监测切面, 生效慢阈值: {}ms",
                effectiveSlow != null ? effectiveSlow.toMillis() : null);
        return new SeataExceptionTranslationAspect(properties, metricsManagerProvider.getIfAvailable());
    }

    /**
     * 注册 Seata 五维异步线程池快照提供者 Bean (同时已通过 SPI 注册至 AsyncContext)
     *
     * @return SeataAsyncContextSnapshotProvider 实例
     */
    @Bean
    @ConditionalOnMissingBean
    public SeataAsyncContextSnapshotProvider seataAsyncContextSnapshotProvider() {
        log.debug("装配 SeataAsyncContextSnapshotProvider 五维异步上下文快照透传组件");
        return new SeataAsyncContextSnapshotProvider();
    }

    /**
     * 向 {@code ateng-boot-core} 标准 {@link TenantIgnoreTableProvider} SPI 贡献 Seata 内部系统表白名单
     * （零 MyBatis-Plus 耦合，包含默认及自定义 undo_log 与 tcc_fence_log）
     *
     * @param properties  Seata 配置属性
     * @param environment Spring 运行环境
     * @return SeataTenantIgnoreTableProvider 实例
     */
    @Bean
    @ConditionalOnMissingBean(SeataTenantIgnoreTableProvider.class)
    public SeataTenantIgnoreTableProvider seataTenantIgnoreTableProvider(
            SeataProperties properties,
            Environment environment) {
        String customTcc = properties.getTcc().getTableName();
        String customUndo = AtengSeataPropertiesValidator.resolveUndoLogTableName(environment);
        log.debug("注册 SeataTenantIgnoreTableProvider 免多租户表白名单: tcc={}, undo={}", customTcc, customUndo);
        return new SeataTenantIgnoreTableProvider(customTcc, customUndo);
    }

    /**
     * MyBatis-Plus 自定义 TenantLineHandler 内部表自动排除后置处理器配置
     * （对 ateng-boot-mybatis-plus DefaultTenantLineHandler 刻意跳过包装以保留其原生策略）
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(name = "com.baomidou.mybatisplus.extension.plugins.handler.TenantLineHandler")
    public static class SeataTenantConfiguration {

        @Bean
        @ConditionalOnMissingBean
        public static SeataTenantLineHandlerPostProcessor seataTenantLineHandlerPostProcessor(Environment env) {
            String customTccTableName = env != null
                    ? env.getProperty("ateng.cloud.seata.tcc.table-name", SeataConstants.DEFAULT_TCC_FENCE_TABLE_NAME)
                    : SeataConstants.DEFAULT_TCC_FENCE_TABLE_NAME;
            String customUndoTableName = AtengSeataPropertiesValidator.resolveUndoLogTableName(env);
            log.debug("装配 SeataTenantLineHandlerPostProcessor 多租户内部表排除后置处理器，TCC 表: {}, Undo 表: {}",
                    customTccTableName, customUndoTableName);
            return new SeataTenantLineHandlerPostProcessor(customTccTableName, customUndoTableName);
        }
    }

    /**
     * Baomidou dynamic-datasource 属性与连接池协同配置
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(name = "com.baomidou.dynamic.datasource.spring.boot.autoconfigure.DynamicDataSourcePropertiesCustomizer")
    public static class SeataDynamicDataSourceConfiguration {

        @Bean
        @ConditionalOnMissingBean(SeataDynamicDataSourcePropertiesCustomizer.class)
        @ConditionalOnProperty(prefix = SeataConstants.PROPERTIES_PREFIX + ".dynamic-datasource", name = "enabled", havingValue = "true", matchIfMissing = true)
        public SeataDynamicDataSourcePropertiesCustomizer seataDynamicDataSourcePropertiesCustomizer(SeataProperties properties) {
            log.debug("装配 SeataDynamicDataSourcePropertiesCustomizer 动态数据源属性定制器（兜底装配）");
            return new SeataDynamicDataSourcePropertiesCustomizer(properties);
        }

        @Bean
        @ConditionalOnMissingBean
        @ConditionalOnProperty(prefix = SeataConstants.PROPERTIES_PREFIX + ".dynamic-datasource", name = "enabled", havingValue = "true", matchIfMissing = true)
        public SeataDynamicDataSourceCoordinator seataDynamicDataSourceCoordinator(SeataProperties properties) {
            log.debug("装配 SeataDynamicDataSourceCoordinator 动态数据源代理协同协调器");
            return new SeataDynamicDataSourceCoordinator(properties);
        }
    }

    /**
     * Baomidou dynamic-datasource 切源安全守卫与声明式 @DS 假切源自动防卫切面配置
     * （隔离可选依赖，无 dynamic-datasource 时零类加载风险）
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(name = "com.baomidou.dynamic.datasource.DynamicRoutingDataSource")
    @ConditionalOnProperty(prefix = SeataConstants.PROPERTIES_PREFIX + ".dynamic-datasource", name = "guard-enabled", havingValue = "true", matchIfMissing = true)
    public static class SeataDynamicDatasourceGuardConfiguration {

        @Bean
        @ConditionalOnMissingBean
        public SeataDynamicDatasourceGuard seataDynamicDatasourceGuard(
                SeataProperties properties,
                ObjectProvider<SeataMetricsManager> metricsManagerProvider) {
            log.debug("装配 SeataDynamicDatasourceGuard 动态数据源切源安全守卫");
            return new SeataDynamicDatasourceGuard(properties, metricsManagerProvider.getIfAvailable());
        }

        @Bean
        @ConditionalOnMissingBean(value = SeataDynamicDatasourceGuardAspect.class, name = "seataAwareDynamicDatasourceGuard")
        @ConditionalOnBean(SeataDynamicDatasourceGuard.class)
        @ConditionalOnClass(name = {
                "com.baomidou.dynamic.datasource.annotation.DS",
                "org.aspectj.lang.ProceedingJoinPoint"
        })
        public SeataDynamicDatasourceGuardAspect seataDynamicDatasourceGuardAspect(
                SeataDynamicDatasourceGuard guard,
                ObjectProvider<com.baomidou.dynamic.datasource.processor.DsProcessor> dsProcessorProvider) {
            log.debug("装配 SeataDynamicDatasourceGuardAspect 声明式 @DS 假切源防卫切面");
            return new SeataDynamicDatasourceGuardAspect(guard, dsProcessorProvider.getIfAvailable());
        }
    }

    /**
     * 注册高并发轻量防脏读 @GlobalLock 声明式拦截切面
     *
     * @param properties             Seata 配置属性
     * @param metricsManagerProvider 指标管理器提供者
     * @return SeataGlobalLockAspect 实例
     */
    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnClass({ProceedingJoinPoint.class, GlobalLock.class})
    public SeataGlobalLockAspect seataGlobalLockAspect(
            SeataProperties properties,
            ObjectProvider<SeataMetricsManager> metricsManagerProvider) {
        log.debug("装配 SeataGlobalLockAspect 全局排他锁声明式拦截切面");
        return new SeataGlobalLockAspect(properties, metricsManagerProvider.getIfAvailable());
    }

    /**
     * 注册编程式高并发轻量全局锁执行模板
     *
     * @param properties             Seata 配置属性
     * @param metricsManagerProvider 指标管理器提供者
     * @return SeataGlobalLockTemplate 实例
     */
    @Bean
    @ConditionalOnMissingBean
    public SeataGlobalLockTemplate seataGlobalLockTemplate(
            SeataProperties properties,
            ObjectProvider<SeataMetricsManager> metricsManagerProvider) {
        log.debug("装配 SeataGlobalLockTemplate 编程式全局锁执行模板");
        return new SeataGlobalLockTemplate(properties, metricsManagerProvider.getIfAvailable());
    }

    /**
     * 注册 Apache Seata 原生 GlobalLockTemplate 门面组件
     *
     * @return GlobalLockTemplate 实例
     */
    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnClass(GlobalLockTemplate.class)
    public GlobalLockTemplate globalLockTemplate() {
        log.debug("装配 Apache Seata 原生 GlobalLockTemplate 门面组件");
        return new GlobalLockTemplate();
    }

    /**
     * 注册 AT 模式 {@code undo_log} 表按需安全自愈建表初始化器（生产环境默认关闭）
     *
     * @param dataSource  数据源
     * @param properties  Seata 配置属性
     * @param environment Spring 运行环境
     * @return UndoLogTableInitializer 实例
     */
    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnBean(DataSource.class)
    @ConditionalOnProperty(prefix = SeataConstants.PROPERTIES_PREFIX + ".tx", name = "auto-init-undo-log", havingValue = "true")
    public UndoLogTableInitializer undoLogTableInitializer(
            DataSource dataSource,
            SeataProperties properties,
            Environment environment) {
        log.debug("装配 UndoLogTableInitializer AT 回滚日志表安全自愈初始化器");
        return new UndoLogTableInitializer(dataSource, properties, environment);
    }

    /**
     * 注册 TCC 防卫日志数据表按需安全自愈建表初始化器（生产环境默认关闭）
     *
     * @param dataSourceProvider    主数据源提供者
     * @param springFenceDataSource 专用 TCC Fence 数据源（可选，通过 @Qualifier 注入）
     * @param properties            Seata 配置属性
     * @return TccFenceTableInitializer 实例
     */
    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnBean(DataSource.class)
    @ConditionalOnProperty(prefix = SeataConstants.PROPERTIES_PREFIX + ".tcc", name = "auto-init-table", havingValue = "true")
    public TccFenceTableInitializer tccFenceTableInitializer(
            ObjectProvider<DataSource> dataSourceProvider,
            @Qualifier(SeataConstants.SPRING_FENCE_DATA_SOURCE_BEAN_NAME) @Autowired(required = false)
            DataSource springFenceDataSource,
            SeataProperties properties) {
        DataSource targetDs = resolveFenceDataSource(springFenceDataSource, dataSourceProvider);
        log.debug("装配 TccFenceTableInitializer TCC 防卫表安全自愈初始化器");
        return new TccFenceTableInitializer(targetDs, properties);
    }

    /**
     * 注册基于 JDBC 数据源的 TCC Fence 本地日志仓储
     *
     * @param dataSourceProvider       主数据源提供者
     * @param springFenceDataSource    专用 TCC Fence 数据源（可选）
     * @param properties               配置属性
     * @param tableInitializerProvider 可选的自愈建表初始化器提供者
     * @return JdbcTccFenceRepository 实例
     */
    @Bean
    @ConditionalOnMissingBean(TccFenceRepository.class)
    @ConditionalOnBean(DataSource.class)
    @ConditionalOnProperty(prefix = SeataConstants.PROPERTIES_PREFIX + ".tcc", name = "fence-enabled", havingValue = "true", matchIfMissing = true)
    public TccFenceRepository jdbcTccFenceRepository(
            ObjectProvider<DataSource> dataSourceProvider,
            @Qualifier(SeataConstants.SPRING_FENCE_DATA_SOURCE_BEAN_NAME) @Autowired(required = false)
            DataSource springFenceDataSource,
            SeataProperties properties,
            ObjectProvider<TccFenceTableInitializer> tableInitializerProvider) {
        // 显式触发可选自愈建表初始化器（InitializingBean）的时序执行，确保仓储装配前已完成建表探测
        tableInitializerProvider.ifAvailable(init -> {});
        DataSource targetDs = resolveFenceDataSource(springFenceDataSource, dataSourceProvider);
        String tableName = (properties != null && properties.getTcc() != null)
                ? properties.getTcc().getTableName()
                : null;
        log.debug("装配 JdbcTccFenceRepository 本地数据库防卫仓储，表名: {}", tableName);
        return new JdbcTccFenceRepository(targetDs, tableName);
    }

    /**
     * 注册内存态自洽 TCC Fence 本地日志仓储（无物理 DataSource 时的保底装配）
     *
     * @return InMemoryTccFenceRepository 实例
     */
    @Bean
    @ConditionalOnMissingBean(TccFenceRepository.class)
    @ConditionalOnProperty(prefix = SeataConstants.PROPERTIES_PREFIX + ".tcc", name = "fence-enabled", havingValue = "true", matchIfMissing = true)
    public TccFenceRepository inMemoryTccFenceRepository() {
        log.debug("装配 InMemoryTccFenceRepository 纯内存防卫仓储");
        return new InMemoryTccFenceRepository();
    }

    /**
     * 注册受管 TCC Fence 业务防卫屏障组件（支持 JDBC 本地事务原子性与 BranchType.TCC 隔离）
     *
     * @param repository                    TCC Fence 日志仓储
     * @param transactionManagerProvider    主本地事务管理器提供者
     * @param springFenceTransactionManager 专用 TCC Fence 事务管理器（可选）
     * @param metricsManagerProvider        指标管理器提供者
     * @return TccFenceBarrier 实例
     */
    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnProperty(prefix = SeataConstants.PROPERTIES_PREFIX + ".tcc", name = "fence-enabled", havingValue = "true", matchIfMissing = true)
    public TccFenceBarrier tccFenceBarrier(
            TccFenceRepository repository,
            ObjectProvider<PlatformTransactionManager> transactionManagerProvider,
            @Qualifier(SeataConstants.SPRING_FENCE_TRANSACTION_MANAGER_BEAN_NAME) @Autowired(required = false)
            PlatformTransactionManager springFenceTransactionManager,
            ObjectProvider<SeataMetricsManager> metricsManagerProvider) {
        PlatformTransactionManager targetTm = resolveFenceTransactionManager(
                springFenceTransactionManager, transactionManagerProvider);
        log.debug("装配 TccFenceBarrier 业务防卫屏障组件, transactionalMode={}",
                targetTm != null && repository instanceof JdbcTccFenceRepository);
        return new TccFenceBarrier(repository, targetTm, metricsManagerProvider.getIfAvailable());
    }

    /**
     * 注册编程式 TCC Fence 业务防卫执行模板
     *
     * @param barrier TCC Fence 业务防卫屏障
     * @return SeataTccFenceTemplate 实例
     */
    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnProperty(prefix = SeataConstants.PROPERTIES_PREFIX + ".tcc", name = "fence-enabled", havingValue = "true", matchIfMissing = true)
    public SeataTccFenceTemplate seataTccFenceTemplate(TccFenceBarrier barrier) {
        log.debug("装配 SeataTccFenceTemplate 编程式防卫执行模板");
        return new SeataTccFenceTemplate(barrier);
    }

    /**
     * 注册 TCC 防卫日志分级生命周期定时清理调度器
     *
     * @param repository             TCC 防卫日志仓储
     * @param properties             Seata 配置属性
     * @param executorProvider       可选的自定义调度执行器提供者
     * @param metricsManagerProvider 指标管理器提供者
     * @return TccFenceLogCleanScheduler 实例
     */
    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnProperty(prefix = SeataConstants.PROPERTIES_PREFIX + ".tcc", name = "fence-enabled", havingValue = "true", matchIfMissing = true)
    public TccFenceLogCleanScheduler tccFenceLogCleanScheduler(
            TccFenceRepository repository,
            SeataProperties properties,
            ObjectProvider<ScheduledExecutorService> executorProvider,
            ObjectProvider<SeataMetricsManager> metricsManagerProvider) {
        ScheduledExecutorService executor = executorProvider.getIfAvailable();
        log.debug("装配 TccFenceLogCleanScheduler 定时清理调度器, cleanEnabled: {}, 自定义调度器: {}",
                properties.getTcc().isCleanEnabled(), executor != null);
        return new TccFenceLogCleanScheduler(repository, properties, executor, metricsManagerProvider.getIfAvailable());
    }

    /**
     * 注册 Apache Seata 原生 SpringFenceConfig 配置（协同原生 @TwoPhaseBusinessAction(useTCCFence = true) 声明式防卫）
     * <p>
     * 显式同步自定义 {@code table-name} 至 {@link SpringFenceConfig} 与 {@link CommonFenceStoreDataBaseDAO} 单例，
     * 并在 {@code disable-native-clean-task=true} 时设置 {@code cleanPeriod=Duration.ZERO} 停用原生 1 天粗粒度清理器，
     * 统一交由 {@link TccFenceLogCleanScheduler} 执行终态 3 天 / 悬挂 9 天分级清理。
     * </p>
     *
     * @param dataSourceProvider            主数据源提供者
     * @param transactionManagerProvider    主事务管理器提供者
     * @param springFenceDataSource         专用 TCC Fence 数据源（可选）
     * @param springFenceTransactionManager 专用 TCC Fence 事务管理器（可选）
     * @param properties                    Seata 配置属性
     * @return SpringFenceConfig 实例
     */
    @Bean
    @ConditionalOnMissingBean(SpringFenceConfig.class)
    @ConditionalOnClass(SpringFenceConfig.class)
    @ConditionalOnBean({DataSource.class, PlatformTransactionManager.class})
    @ConditionalOnProperty(prefix = SeataConstants.PROPERTIES_PREFIX + ".tcc", name = "fence-enabled", havingValue = "true", matchIfMissing = true)
    public SpringFenceConfig springFenceConfig(
            ObjectProvider<DataSource> dataSourceProvider,
            ObjectProvider<PlatformTransactionManager> transactionManagerProvider,
            @Qualifier(SeataConstants.SPRING_FENCE_DATA_SOURCE_BEAN_NAME) @Autowired(required = false)
            DataSource springFenceDataSource,
            @Qualifier(SeataConstants.SPRING_FENCE_TRANSACTION_MANAGER_BEAN_NAME) @Autowired(required = false)
            PlatformTransactionManager springFenceTransactionManager,
            SeataProperties properties) {
        DataSource targetDs = resolveFenceDataSource(springFenceDataSource, dataSourceProvider);
        PlatformTransactionManager targetTm = resolveFenceTransactionManager(
                springFenceTransactionManager, transactionManagerProvider);
        SpringFenceConfig config = new SpringFenceConfig(targetDs, targetTm);

        String tableName = properties.getTcc().getTableName();
        if (StringUtils.hasText(tableName)) {
            String trimmedTable = tableName.trim();
            config.setLogTableName(trimmedTable);
            // 弥补 Seata 上游在实现类标注 @TwoPhaseBusinessAction 时可能跳过 commonFenceConfig.init() 的缺陷
            CommonFenceStoreDataBaseDAO.getInstance().setLogTableName(trimmedTable);
        }
        if (properties.getTcc().isDisableNativeCleanTask()) {
            config.setCleanPeriod(Duration.ZERO);
            log.info("已停用 Seata 原生 CommonFenceConfig 清理任务 (cleanPeriod=0)，统一交由 TccFenceLogCleanScheduler 分级清理");
        }

        ObjectHolder.INSTANCE.setObject(Constants.BEAN_NAME_SPRING_FENCE_CONFIG, config);
        log.debug("装配 Apache Seata 原生 SpringFenceConfig 组件, logTableName={}", tableName);
        return config;
    }

    private static DataSource resolveFenceDataSource(
            DataSource qualifiedDs, ObjectProvider<DataSource> primaryProvider) {
        return qualifiedDs != null ? qualifiedDs : primaryProvider.getIfAvailable();
    }

    private static PlatformTransactionManager resolveFenceTransactionManager(
            PlatformTransactionManager qualifiedTm, ObjectProvider<PlatformTransactionManager> primaryProvider) {
        return qualifiedTm != null ? qualifiedTm : primaryProvider.getIfAvailable();
    }

    /**
     * 分布式事务基础设施装配守卫标记类
     */
    public static class SeataMarker {
        private final SeataProperties properties;

        public SeataMarker(SeataProperties properties) {
            this.properties = properties;
        }

        public SeataProperties getProperties() {
            return properties;
        }
    }
}
