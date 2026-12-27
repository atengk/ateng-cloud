package io.github.atengk.cloud.dubbo.autoconfigure;

import io.github.atengk.cloud.dubbo.metrics.DubboMetricsManager;
import io.github.atengk.cloud.dubbo.overload.DubboOverloadMetrics;
import io.github.atengk.cloud.dubbo.overload.DubboVirtualOverloadThreadPool;
import io.github.atengk.cloud.dubbo.properties.AtengDubboProperties;
import io.github.atengk.cloud.dubbo.spi.DubboSameTokenProvider;
import io.github.atengk.cloud.dubbo.support.DubboNacosCoexistenceDiagnostics;
import io.github.atengk.cloud.dubbo.support.DubboPropertiesHolder;
import io.github.atengk.cloud.dubbo.support.DubboSlowCallMetrics;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.dubbo.config.ApplicationConfig;
import org.apache.dubbo.config.ConsumerConfig;
import org.apache.dubbo.config.ProtocolConfig;
import org.apache.dubbo.config.ProviderConfig;
import org.apache.dubbo.config.RegistryConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.FilteredClassLoader;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.Ordered;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.util.unit.DataSize;

import java.time.Duration;
import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Dubbo 自动装配白盒单元测试 (验证装配条件、边界 Fail-Fast、配置属性绑定、多协议隔离、类隔离与定制器生效)
 *
 * @author Ateng
 * @since 2026-10-31
 */
class AtengDubboAutoConfigurationTest {

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                    AtengDubboPropertiesSyncConfiguration.class,
                    AtengDubboAutoConfiguration.class
            ));

    @AfterEach
    void tearDown() {
        System.clearProperty(AtengDubboEnvironmentPostProcessor.DUBBO_SERVICE_SHUTDOWN_WAIT_KEY);
        DubboSlowCallMetrics.reset();
        DubboMetricsManager.resetGlobalState();
        DubboPropertiesHolder.reset();
    }

    @Test
    @DisplayName("默认配置下成功加载核心 Bean、DubboMetricsManager 与基线定制器")
    void testDefaultAutoConfiguration() {
        contextRunner
                .withBean(MeterRegistry.class, SimpleMeterRegistry::new)
                .run(context -> {
                    assertThat(context).hasSingleBean(AtengDubboAutoConfiguration.class);
                    assertThat(context).hasSingleBean(AtengDubboAutoConfiguration.AtengDubboConfigBeanCustomizer.class);
                    assertThat(context).hasSingleBean(DubboMetricsManager.class);
                    assertThat(context).hasSingleBean(DubboOverloadMetrics.class);
                    assertThat(context).hasSingleBean(DubboSlowCallMetrics.class);
                    assertThat(context).hasSingleBean(DubboSameTokenProvider.class);
                    assertThat(context).hasBean("atengDubboApplicationConfigCustomizer");
                    assertThat(context).hasSingleBean(DubboNacosCoexistenceDiagnostics.class);

                    AtengDubboProperties properties = context.getBean(AtengDubboProperties.class);
                    assertThat(properties.isEnabled()).isTrue();
                    assertThat(properties.getRetries()).isEqualTo(0);
                    assertThat(properties.getTimeout()).isEqualTo(Duration.ofSeconds(5));
                    assertThat(properties.getPayload()).isEqualTo(DataSize.ofMegabytes(16));
                    assertThat(properties.getApplication().getQosEnable()).isFalse();
                    assertThat(properties.getOverload().getThreads()).isEqualTo(200);
                    assertThat(properties.getOverload().getQueues()).isEqualTo(0);
                    assertThat(properties.getOverload().isDumpJstack()).isFalse();
                    assertThat(properties.getOverload().isVirtualThreads()).isFalse();
                    assertThat(properties.getOverload().getVirtualMaxConcurrency()).isEqualTo(500);
                    assertThat(properties.getSameToken().getExcludeInterfaces()).isEmpty();
                    assertThat(properties.getSameToken().getExcludeOutboundInterfaces()).isEmpty();
                    assertThat(properties.getSameToken().isFailClosedOnMissingProvider()).isFalse();
                    assertThat(properties.getContract().isAssertNonNullResult()).isTrue();
                    assertThat(properties.getContract().isNormalizeNullOptional()).isTrue();
                    assertThat(properties.getException().isTranslateConsumerRpcException()).isFalse();
                    assertThat(properties.getValidation().getMaxContainerElements()).isEqualTo(1000);
                    assertThat(properties.getValidation().isValidateOnConsumer()).isFalse();
                    assertThat(properties.getMetrics().isEnabled()).isTrue();
                    assertThat(properties.getMetrics().isRecordRpcTimer()).isTrue();
                    assertThat(properties.getLogging().getMode().name()).isEqualTo("OFF");
                    assertThat(properties.getSlowCall().isEnabled()).isTrue();
                    assertThat(properties.getSlowCall().getThreshold()).isEqualTo(Duration.ofMillis(3000));
                });
    }

    @Test
    @DisplayName("支持强类型绑定新增扩展属性")
    void testExtendedPropertiesBinding() {
        contextRunner
                .withPropertyValues(
                        "ateng.cloud.dubbo.same-token.exclude-interfaces[0]=com.example.OpenService",
                        "ateng.cloud.dubbo.same-token.exclude-outbound-interfaces[0]=com.partner.*",
                        "ateng.cloud.dubbo.same-token.fail-closed-on-missing-provider=true",
                        "ateng.cloud.dubbo.overload.threads=300",
                        "ateng.cloud.dubbo.overload.queues=64",
                        "ateng.cloud.dubbo.overload.virtual-threads=true",
                        "ateng.cloud.dubbo.overload.virtual-max-concurrency=800",
                        "ateng.cloud.dubbo.contract.assert-non-null-result=false",
                        "ateng.cloud.dubbo.contract.normalize-null-optional=false",
                        "ateng.cloud.dubbo.exception.translate-consumer-rpc-exception=true",
                        "ateng.cloud.dubbo.slow-call.threshold=1500ms",
                        "ateng.cloud.dubbo.slow-call.include-consumer=false",
                        "ateng.cloud.dubbo.slow-call.include-provider=true",
                        "ateng.cloud.dubbo.logging.mode=ON_ERROR_OR_SLOW",
                        "ateng.cloud.dubbo.logging.max-payload-length=2KB",
                        "ateng.cloud.dubbo.traffic.provider-tag=gray-v2",
                        "ateng.cloud.dubbo.validation.max-container-elements=500",
                        "ateng.cloud.dubbo.validation.validate-on-consumer=true"
                )
                .run(context -> {
                    AtengDubboProperties properties = context.getBean(AtengDubboProperties.class);
                    assertThat(properties.getSameToken().getExcludeInterfaces()).containsExactly("com.example.OpenService");
                    assertThat(properties.getSameToken().getExcludeOutboundInterfaces()).containsExactly("com.partner.*");
                    assertThat(properties.getSameToken().isFailClosedOnMissingProvider()).isTrue();
                    assertThat(properties.getOverload().getThreads()).isEqualTo(300);
                    assertThat(properties.getOverload().getQueues()).isEqualTo(64);
                    assertThat(properties.getOverload().isVirtualThreads()).isTrue();
                    assertThat(properties.getOverload().getVirtualMaxConcurrency()).isEqualTo(800);
                    assertThat(properties.getContract().isAssertNonNullResult()).isFalse();
                    assertThat(properties.getContract().isNormalizeNullOptional()).isFalse();
                    assertThat(properties.getException().isTranslateConsumerRpcException()).isTrue();
                    assertThat(properties.getSlowCall().getThreshold()).isEqualTo(Duration.ofMillis(1500));
                    assertThat(properties.getSlowCall().isIncludeConsumer()).isFalse();
                    assertThat(properties.getLogging().getMode().name()).isEqualTo("ON_ERROR_OR_SLOW");
                    assertThat(properties.getLogging().getMaxPayloadLength()).isEqualTo(DataSize.ofKilobytes(2));
                    assertThat(properties.getTraffic().getProviderTag()).isEqualTo("gray-v2");
                    assertThat(properties.getValidation().getMaxContainerElements()).isEqualTo(500);
                    assertThat(properties.getValidation().isValidateOnConsumer()).isTrue();
                });
    }

    @Test
    @DisplayName("配置 ateng.cloud.dubbo.enabled=false 时短路装配并将 DubboPropertiesHolder 同步置为禁用态防止 SPI 逃逸")
    void testDisabledAutoConfigurationSyncsHolder() {
        contextRunner
                .withPropertyValues("ateng.cloud.dubbo.enabled=false")
                .run(context -> {
                    assertThat(context).doesNotHaveBean(AtengDubboAutoConfiguration.class);
                    assertThat(context).doesNotHaveBean(AtengDubboAutoConfiguration.AtengDubboConfigBeanCustomizer.class);
                    assertThat(context).doesNotHaveBean(DubboOverloadMetrics.class);
                    assertThat(DubboPropertiesHolder.get().isEnabled()).isFalse();
                });
    }

    @Test
    @DisplayName("启动期 Fail-Fast 边界防卫: 非法 timeout/retries/payload/port/registerMode/shutWait/checkStatus 立即抛异常")
    void testValidatePropertiesFailFast() {
        AtengDubboProperties zeroTimeout = new AtengDubboProperties();
        zeroTimeout.setTimeout(Duration.ZERO);
        assertThatThrownBy(() -> AtengDubboAutoConfiguration.validateProperties(zeroTimeout))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("timeout");

        AtengDubboProperties overflowTimeout = new AtengDubboProperties();
        overflowTimeout.setTimeout(Duration.ofDays(30));
        assertThatThrownBy(() -> AtengDubboAutoConfiguration.validateProperties(overflowTimeout))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("timeout");

        AtengDubboProperties negativeRetries = new AtengDubboProperties();
        negativeRetries.setRetries(-1);
        assertThatThrownBy(() -> AtengDubboAutoConfiguration.validateProperties(negativeRetries))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("retries");

        AtengDubboProperties invalidPort = new AtengDubboProperties();
        invalidPort.getProtocol().setPort(70000);
        assertThatThrownBy(() -> AtengDubboAutoConfiguration.validateProperties(invalidPort))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("port");

        AtengDubboProperties invalidMode = new AtengDubboProperties();
        invalidMode.getApplication().setRegisterMode("invalid-mode");
        assertThatThrownBy(() -> AtengDubboAutoConfiguration.validateProperties(invalidMode))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("register-mode");

        AtengDubboProperties negativeShutWait = new AtengDubboProperties();
        negativeShutWait.getApplication().setShutWait(Duration.ofSeconds(-5));
        assertThatThrownBy(() -> AtengDubboAutoConfiguration.validateProperties(negativeShutWait))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("shut-wait");

        AtengDubboProperties invalidCheckStatus = new AtengDubboProperties();
        invalidCheckStatus.getSecurity().getSerialize().setCheckStatus("INVALID");
        assertThatThrownBy(() -> AtengDubboAutoConfiguration.validateProperties(invalidCheckStatus))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("check-status");
    }

    @Test
    @DisplayName("配置 ateng.cloud.dubbo.slow-call.enabled=false 或 overload.metrics-enabled=false 按条件控制指标 Bean")
    void testConditionalMetricsBeans() {
        contextRunner
                .withBean(MeterRegistry.class, SimpleMeterRegistry::new)
                .withPropertyValues("ateng.cloud.dubbo.slow-call.enabled=false")
                .run(context -> assertThat(context).doesNotHaveBean(DubboSlowCallMetrics.class));

        contextRunner
                .withBean(MeterRegistry.class, SimpleMeterRegistry::new)
                .withPropertyValues("ateng.cloud.dubbo.overload.metrics-enabled=false")
                .run(context -> {
                    assertThat(context).hasSingleBean(AtengDubboAutoConfiguration.class);
                    assertThat(context).doesNotHaveBean(DubboOverloadMetrics.class);
                });
    }

    @Test
    @DisplayName("支持下游工程通过 @Bean 自定义扩展并覆盖默认 Customizer")
    void testConditionalOnMissingBeanCustomizer() {
        contextRunner
                .withUserConfiguration(CustomCustomizerConfig.class)
                .run(context -> {
                    assertThat(context).hasSingleBean(AtengDubboAutoConfiguration.AtengDubboConfigBeanCustomizer.class);
                    AtengDubboAutoConfiguration.AtengDubboConfigBeanCustomizer customizer =
                            context.getBean(AtengDubboAutoConfiguration.AtengDubboConfigBeanCustomizer.class);
                    assertThat(customizer).isSameAs(CustomCustomizerConfig.CUSTOM_INSTANCE);
                });
    }

    @Test
    @DisplayName("AtengDubboConfigBeanCustomizer: ConsumerConfig 属性注入与不变量守护")
    void testCustomizeConsumerConfig() {
        AtengDubboProperties props = new AtengDubboProperties();
        props.setRetries(2);
        props.setTimeout(Duration.ofSeconds(5));

        AtengDubboAutoConfiguration.AtengDubboConfigBeanCustomizer customizer =
                new AtengDubboAutoConfiguration.AtengDubboConfigBeanCustomizer(props);
        assertThat(customizer.getOrder()).isEqualTo(Ordered.LOWEST_PRECEDENCE);

        ConsumerConfig consumerConfig = new ConsumerConfig();
        customizer.customize("consumerConfig", consumerConfig);
        assertThat(consumerConfig.getRetries()).isEqualTo(2);
        assertThat(consumerConfig.getTimeout()).isEqualTo(5000);

        ConsumerConfig userConsumerConfig = new ConsumerConfig();
        userConsumerConfig.setRetries(5);
        userConsumerConfig.setTimeout(10000);
        customizer.customize("userConsumerConfig", userConsumerConfig);
        assertThat(userConsumerConfig.getRetries()).isEqualTo(5);
        assertThat(userConsumerConfig.getTimeout()).isEqualTo(10000);
    }

    @Test
    @DisplayName("AtengDubboConfigBeanCustomizer: ProviderConfig 单引擎校验(不注入原生 validation=true)、过载/虚拟线程池与 providerTag")
    void testCustomizeProviderConfig() {
        AtengDubboProperties props = new AtengDubboProperties();
        props.setRetries(1);
        props.setTimeout(Duration.ofSeconds(6));
        props.setPayload(DataSize.ofMegabytes(10));
        props.getValidation().setEnabled(true);
        props.getOverload().setEnabled(true);
        props.getTraffic().setProviderTag("canary-v1");

        AtengDubboAutoConfiguration.AtengDubboConfigBeanCustomizer customizer =
                new AtengDubboAutoConfiguration.AtengDubboConfigBeanCustomizer(props);

        // 1. 缺省注入（不再注入原生 validation="true"，彻底消除双重校验）
        ProviderConfig providerConfig = new ProviderConfig();
        customizer.customize("providerConfig", providerConfig);
        assertThat(providerConfig.getRetries()).isEqualTo(1);
        assertThat(providerConfig.getTimeout()).isEqualTo(6000);
        assertThat(providerConfig.getPayload()).isEqualTo((int) DataSize.ofMegabytes(10).toBytes());
        assertThat(providerConfig.getValidation()).isNull();
        assertThat(providerConfig.getTag()).isEqualTo("canary-v1");
        assertThat(providerConfig.getThreadpool()).isEqualTo("overload");
        assertThat(providerConfig.getThreads()).isEqualTo(200);
        assertThat(providerConfig.getQueues()).isEqualTo(0);

        // 2. 开启 virtualThreads=true 时注入 virtual-overload 与 virtual-max-concurrency 参数
        AtengDubboProperties virtualProps = new AtengDubboProperties();
        virtualProps.getOverload().setVirtualThreads(true);
        virtualProps.getOverload().setVirtualMaxConcurrency(600);
        ProviderConfig virtualProvider = new ProviderConfig();
        new AtengDubboAutoConfiguration.AtengDubboConfigBeanCustomizer(virtualProps)
                .customize("virtualProvider", virtualProvider);
        assertThat(virtualProvider.getThreadpool()).isEqualTo("virtual-overload");
        assertThat(virtualProvider.getParameters())
                .containsEntry(DubboVirtualOverloadThreadPool.URL_PARAM_VIRTUAL_MAX_CONCURRENCY, "600");

        // 3. 用户显式设置不予覆盖
        ProviderConfig userProviderConfig = new ProviderConfig();
        userProviderConfig.setValidation("customValidation");
        userProviderConfig.setTag("explicit-tag");
        userProviderConfig.setThreadpool("fixed");
        userProviderConfig.setThreads(512);
        userProviderConfig.setQueues(128);
        customizer.customize("userProviderConfig", userProviderConfig);
        assertThat(userProviderConfig.getValidation()).isEqualTo("customValidation");
        assertThat(userProviderConfig.getTag()).isEqualTo("explicit-tag");
        assertThat(userProviderConfig.getThreadpool()).isEqualTo("fixed");
        assertThat(userProviderConfig.getThreads()).isEqualTo(512);
        assertThat(userProviderConfig.getQueues()).isEqualTo(128);

        // 4. 禁用 overload 时不注入过载线程池参数
        AtengDubboProperties disabledProps = new AtengDubboProperties();
        disabledProps.getOverload().setEnabled(false);
        ProviderConfig disabledProviderConfig = new ProviderConfig();
        new AtengDubboAutoConfiguration.AtengDubboConfigBeanCustomizer(disabledProps)
                .customize("disabledProviderConfig", disabledProviderConfig);
        assertThat(disabledProviderConfig.getThreadpool()).isNull();
        assertThat(disabledProviderConfig.getThreads()).isNull();
        assertThat(disabledProviderConfig.getQueues()).isNull();

        // 5. 非法 overload.threads (<=0) 与 overload.queues (<0) 不向 ProviderConfig 注入
        AtengDubboProperties invalidOverloadProps = new AtengDubboProperties();
        invalidOverloadProps.getOverload().setThreads(0);
        invalidOverloadProps.getOverload().setQueues(-1);
        ProviderConfig invalidOverloadProviderConfig = new ProviderConfig();
        new AtengDubboAutoConfiguration.AtengDubboConfigBeanCustomizer(invalidOverloadProps)
                .customize("invalidOverloadProviderConfig", invalidOverloadProviderConfig);
        assertThat(invalidOverloadProviderConfig.getThreadpool()).isEqualTo("overload");
        assertThat(invalidOverloadProviderConfig.getThreads()).isNull();
        assertThat(invalidOverloadProviderConfig.getQueues()).isNull();
    }

    @Test
    @DisplayName("AtengDubboConfigBeanCustomizer: 多协议端口冲突防卫、QoS 默认关闭与序列化安全属性注入")
    void testMultiProtocolPortIsolationAndApplicationSecurityConfig() {
        AtengDubboProperties props = new AtengDubboProperties();
        props.getProtocol().setName("tri");
        props.getProtocol().setPort(50051);
        props.getProtocol().setSerialization("fastjson2");
        props.getApplication().setRegisterMode("instance");
        props.getApplication().setShutWait(Duration.ofSeconds(20));
        props.getApplication().setQosEnable(false);
        props.getSecurity().getSerialize().setCheckStatus("STRICT");
        props.getSecurity().getSerialize().setAutoTrustSerializeClass(true);
        props.getSecurity().getSerialize().setTrustSerializeClassLevel(4);

        AtengDubboAutoConfiguration.AtengDubboConfigBeanCustomizer customizer =
                new AtengDubboAutoConfiguration.AtengDubboConfigBeanCustomizer(props);

        // 1. 主协议未指定协议名时正常注入 tri + 50051
        ProtocolConfig primaryProtocol = new ProtocolConfig();
        customizer.customize("primaryProtocol", primaryProtocol);
        assertThat(primaryProtocol.getName()).isEqualTo("tri");
        assertThat(primaryProtocol.getPort()).isEqualTo(50051);
        assertThat(primaryProtocol.getSerialization()).isEqualTo("fastjson2");

        // 2. 次协议显式指定为 dubbo 且未配端口时，严禁误注入主协议端口 50051（防 BindException）
        ProtocolConfig secondaryDubboProtocol = new ProtocolConfig();
        secondaryDubboProtocol.setName("dubbo");
        customizer.customize("secondaryDubboProtocol", secondaryDubboProtocol);
        assertThat(secondaryDubboProtocol.getName()).isEqualTo("dubbo");
        assertThat(secondaryDubboProtocol.getPort()).isNull();
        assertThat(secondaryDubboProtocol.getSerialization()).isEqualTo("fastjson2");

        // 3. ApplicationConfig 对齐 registerMode / protocol / shutwait / qosEnable / serializeCheckStatus
        ApplicationConfig applicationConfig = new ApplicationConfig();
        customizer.customize("applicationConfig", applicationConfig);
        assertThat(applicationConfig.getRegisterMode()).isEqualTo("instance");
        assertThat(applicationConfig.getProtocol()).isEqualTo("tri");
        assertThat(applicationConfig.getShutwait()).isEqualTo("20000");
        assertThat(applicationConfig.getQosEnable()).isFalse();
        assertThat(applicationConfig.getSerializeCheckStatus()).isEqualTo("STRICT");
        assertThat(applicationConfig.getAutoTrustSerializeClass()).isTrue();
        assertThat(applicationConfig.getTrustSerializeClassLevel()).isEqualTo(4);

        RegistryConfig registryConfig = new RegistryConfig();
        customizer.customize("registryConfig", registryConfig);
        assertThat(registryConfig.getRegisterMode()).isEqualTo("instance");
    }

    @Test
    @DisplayName("AtengDubboConfigBeanCustomizer: 不覆盖显式 Config 且协同对齐原生 Environment 配置")
    void testCustomizeRespectsExplicitAndNativeProperties() {
        AtengDubboProperties defaultProps = new AtengDubboProperties();
        MockEnvironment nativeEnv = new MockEnvironment()
                .withProperty("dubbo.protocol.name", "dubbo")
                .withProperty("dubbo.application.register-mode", "interface")
                .withProperty("dubbo.application.qos-enable", "true");

        AtengDubboAutoConfiguration.AtengDubboConfigBeanCustomizer customizer =
                new AtengDubboAutoConfiguration.AtengDubboConfigBeanCustomizer(defaultProps, nativeEnv);

        ApplicationConfig appFromNativeEnv = new ApplicationConfig();
        customizer.customize("applicationConfig", appFromNativeEnv);
        assertThat(appFromNativeEnv.getProtocol()).isEqualTo("dubbo");
        assertThat(appFromNativeEnv.getRegisterMode()).isEqualTo("interface");
        assertThat(appFromNativeEnv.getQosEnable()).isNull(); // 原生显式配置优先，不覆盖

        RegistryConfig regFromNativeEnv = new RegistryConfig();
        customizer.customize("registryConfig", regFromNativeEnv);
        assertThat(regFromNativeEnv.getRegisterMode()).isEqualTo("interface");

        ApplicationConfig explicitApp = new ApplicationConfig();
        explicitApp.setProtocol("hessian");
        explicitApp.setRegisterMode("all");
        customizer.customize("explicitApp", explicitApp);
        assertThat(explicitApp.getProtocol()).isEqualTo("hessian");
        assertThat(explicitApp.getRegisterMode()).isEqualTo("all");

        RegistryConfig explicitReg = new RegistryConfig();
        explicitReg.setRegisterMode("all");
        customizer.customize("explicitReg", explicitReg);
        assertThat(explicitReg.getRegisterMode()).isEqualTo("all");
    }

    @Test
    @DisplayName("验证 SmartInitializingSingleton 运行与反序列化白名单安全加载")
    void testSmartInitializingSingleton() {
        AtengDubboProperties props = new AtengDubboProperties();
        props.getSecurity().getSerialize().setAllowPackages(Collections.singletonList("io.github.atengk.cloud.demo"));

        AtengDubboAutoConfiguration autoConfig = new AtengDubboAutoConfiguration(props);
        SmartInitializingSingleton singleton = autoConfig.atengDubboApplicationConfigCustomizer(props);
        assertThat(singleton).isNotNull();
        singleton.afterSingletonsInstantiated();
    }

    @Test
    @DisplayName("类路径缺失 MeterRegistry 时自动装配绝对类隔离：不加载 Micrometer 绑定器，但保留 DubboMetricsManager 内存快照能力")
    void testMeterRegistryClassIsolation() {
        contextRunner
                .withClassLoader(new FilteredClassLoader(MeterRegistry.class))
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(AtengDubboAutoConfiguration.class);
                    assertThat(context).hasSingleBean(AtengDubboAutoConfiguration.AtengDubboConfigBeanCustomizer.class);
                    assertThat(context).hasSingleBean(DubboMetricsManager.class);
                    assertThat(context.getBean(DubboMetricsManager.class).isMeterRegistryAvailable()).isFalse();
                    assertThat(context).doesNotHaveBean(DubboOverloadMetrics.class);
                    assertThat(context).doesNotHaveBean(DubboSlowCallMetrics.class);
                });
    }

    @Configuration(proxyBeanMethods = false)
    static class CustomCustomizerConfig {
        static final AtengDubboAutoConfiguration.AtengDubboConfigBeanCustomizer CUSTOM_INSTANCE =
                new AtengDubboAutoConfiguration.AtengDubboConfigBeanCustomizer(new AtengDubboProperties());

        @Bean
        AtengDubboAutoConfiguration.AtengDubboConfigBeanCustomizer atengDubboConfigBeanCustomizer() {
            return CUSTOM_INSTANCE;
        }
    }
}
