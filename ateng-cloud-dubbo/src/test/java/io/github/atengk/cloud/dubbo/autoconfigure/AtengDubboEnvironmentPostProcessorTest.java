package io.github.atengk.cloud.dubbo.autoconfigure;

import io.github.atengk.cloud.dubbo.support.DubboPropertiesHolder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringApplication;
import org.springframework.core.Ordered;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.env.StandardEnvironment;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Dubbo 生产级安全基线环境后置处理器单元测试
 *
 * @author Ateng
 * @since 2026-10-31
 */
class AtengDubboEnvironmentPostProcessorTest {

    private final AtengDubboEnvironmentPostProcessor processor = new AtengDubboEnvironmentPostProcessor();

    @org.junit.jupiter.api.BeforeEach
    void setUp() {
        System.clearProperty(AtengDubboEnvironmentPostProcessor.DUBBO_SERVICE_SHUTDOWN_WAIT_KEY);
    }

    @AfterEach
    void tearDown() {
        System.clearProperty(AtengDubboEnvironmentPostProcessor.DUBBO_SERVICE_SHUTDOWN_WAIT_KEY);
        DubboPropertiesHolder.reset();
    }

    @Test
    @DisplayName("默认情况下注入 Dubbo 3.3 官方停机键 dubbo.service.shutdown.wait=15000 与 qos-enable=false")
    void testDefaultShutdownWaitAndQos() {
        StandardEnvironment environment = new StandardEnvironment();
        processor.postProcessEnvironment(environment, new SpringApplication());

        assertThat(environment.getProperty(AtengDubboEnvironmentPostProcessor.DUBBO_SERVICE_SHUTDOWN_WAIT_KEY))
                .isEqualTo("15000");
        assertThat(environment.getProperty("dubbo.application.shut-down.wait")).isEqualTo("15000");
        assertThat(environment.getProperty("dubbo.application.shutwait")).isEqualTo("15000");
        assertThat(environment.getProperty("dubbo.application.qos-enable")).isEqualTo("false");
        assertThat(environment.getPropertySources().contains("atengDubboDefaultProperties")).isTrue();
    }

    @Test
    @DisplayName("当 ateng.cloud.dubbo.enabled=false 时退让不注入任何默认属性，并同步置 DubboPropertiesHolder 为禁用态")
    void testDisabledSkipsInjectionAndMarksHolderDisabled() {
        StandardEnvironment environment = new StandardEnvironment();
        environment.getPropertySources().addFirst(new MapPropertySource("disableSource",
                Map.of("ateng.cloud.dubbo.enabled", "false")));

        processor.postProcessEnvironment(environment, new SpringApplication());

        assertThat(environment.getPropertySources().contains("atengDubboDefaultProperties")).isFalse();
        assertThat(environment.getProperty(AtengDubboEnvironmentPostProcessor.DUBBO_SERVICE_SHUTDOWN_WAIT_KEY)).isNull();
        assertThat(DubboPropertiesHolder.get().isEnabled()).isFalse();
    }

    @Test
    @DisplayName("支持秒级单位 (s) 自适应解析与转换")
    void testSecondsDurationParsing() {
        StandardEnvironment environment = new StandardEnvironment();
        environment.getPropertySources().addFirst(new MapPropertySource("testSource",
                Map.of("ateng.cloud.dubbo.application.shut-wait", "30s")));

        processor.postProcessEnvironment(environment, new SpringApplication());

        assertThat(environment.getProperty(AtengDubboEnvironmentPostProcessor.DUBBO_SERVICE_SHUTDOWN_WAIT_KEY))
                .isEqualTo("30000");
        assertThat(environment.getProperty("dubbo.application.shut-down.wait")).isEqualTo("30000");
        assertThat(environment.getProperty("dubbo.application.shutwait")).isEqualTo("30000");
    }

    @Test
    @DisplayName("支持分钟单位 (m)、ISO-8601 (PT10S)、毫秒 (ms) 与纯数字解析")
    void testVariousDurationUnitsParsing() {
        StandardEnvironment envMinutes = new StandardEnvironment();
        envMinutes.getPropertySources().addFirst(new MapPropertySource("mSource",
                Map.of("ateng.cloud.dubbo.application.shutwait", "2m")));
        processor.postProcessEnvironment(envMinutes, new SpringApplication());
        assertThat(envMinutes.getProperty(AtengDubboEnvironmentPostProcessor.DUBBO_SERVICE_SHUTDOWN_WAIT_KEY))
                .isEqualTo("120000");

        StandardEnvironment envMillis = new StandardEnvironment();
        envMillis.getPropertySources().addFirst(new MapPropertySource("msSource",
                Map.of("ateng.cloud.dubbo.application.shut-wait", "800ms")));
        processor.postProcessEnvironment(envMillis, new SpringApplication());
        assertThat(envMillis.getProperty(AtengDubboEnvironmentPostProcessor.DUBBO_SERVICE_SHUTDOWN_WAIT_KEY))
                .isEqualTo("800");

        StandardEnvironment envIso = new StandardEnvironment();
        envIso.getPropertySources().addFirst(new MapPropertySource("isoSource",
                Map.of("ateng.cloud.dubbo.application.shut-wait", "PT10S")));
        processor.postProcessEnvironment(envIso, new SpringApplication());
        assertThat(envIso.getProperty(AtengDubboEnvironmentPostProcessor.DUBBO_SERVICE_SHUTDOWN_WAIT_KEY))
                .isEqualTo("10000");

        StandardEnvironment envNumeric = new StandardEnvironment();
        envNumeric.getPropertySources().addFirst(new MapPropertySource("numSource",
                Map.of("ateng.cloud.dubbo.application.shut-wait", "25000")));
        processor.postProcessEnvironment(envNumeric, new SpringApplication());
        assertThat(envNumeric.getProperty(AtengDubboEnvironmentPostProcessor.DUBBO_SERVICE_SHUTDOWN_WAIT_KEY))
                .isEqualTo("25000");
    }

    @Test
    @DisplayName("负数或不可解析的 shut-wait 立即 Fail-Fast 抛 IllegalArgumentException")
    void testNegativeAndInvalidDurationHandling() {
        StandardEnvironment negativeEnv = new StandardEnvironment();
        negativeEnv.getPropertySources().addFirst(new MapPropertySource("negativeSource",
                Map.of("ateng.cloud.dubbo.application.shut-wait", "-5s")));
        assertThatThrownBy(() -> processor.postProcessEnvironment(negativeEnv, new SpringApplication()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("shut-wait");

        StandardEnvironment invalidEnv = new StandardEnvironment();
        invalidEnv.getPropertySources().addFirst(new MapPropertySource("invalidSource",
                Map.of("ateng.cloud.dubbo.application.shut-wait", "invalid-format")));
        assertThatThrownBy(() -> processor.postProcessEnvironment(invalidEnv, new SpringApplication()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("shut-wait");
    }

    @Test
    @DisplayName("验证后置处理器处于最低优先级，用户原生 dubbo.application.qos-enable=true 绝对优先")
    void testProcessorOrderAndNativeOverride() {
        assertThat(processor.getOrder()).isEqualTo(Ordered.LOWEST_PRECEDENCE);

        StandardEnvironment env = new StandardEnvironment();
        env.getPropertySources().addFirst(new MapPropertySource("userNative",
                Map.of("dubbo.application.qos-enable", "true", "dubbo.service.shutdown.wait", "45000")));
        processor.postProcessEnvironment(env, new SpringApplication());

        assertThat(env.getProperty("dubbo.application.qos-enable")).isEqualTo("true");
        assertThat(env.getProperty(AtengDubboEnvironmentPostProcessor.DUBBO_SERVICE_SHUTDOWN_WAIT_KEY))
                .isEqualTo("45000");
    }
}
