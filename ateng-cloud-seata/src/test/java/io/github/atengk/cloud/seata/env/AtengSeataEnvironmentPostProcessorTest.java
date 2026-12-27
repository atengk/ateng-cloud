package io.github.atengk.cloud.seata.env;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringApplication;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.env.StandardEnvironment;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Seata 原生属性低优先级桥接器单元测试
 *
 * @author Ateng
 * @since 2026-12-27
 */
@DisplayName("AtengSeataEnvironmentPostProcessor 原生属性桥接单测")
class AtengSeataEnvironmentPostProcessorTest {

    private final AtengSeataEnvironmentPostProcessor processor = new AtengSeataEnvironmentPostProcessor();

    @Test
    @DisplayName("默认应将增强配置低优先级桥接至全部原生 seata.* 属性键")
    void shouldBridgeAllNativePropertiesByDefault() {
        StandardEnvironment env = new StandardEnvironment();
        env.getPropertySources().addFirst(new MapPropertySource("test-user", Map.of(
                "ateng.cloud.seata.tx.default-timeout", "45s",
                "ateng.cloud.seata.lock.retry-interval", "80ms",
                "ateng.cloud.seata.lock.retry-times", "15",
                "ateng.cloud.seata.tcc.table-name", "custom_tcc_fence"
        )));

        processor.postProcessEnvironment(env, new SpringApplication());

        assertThat(env.getPropertySources().contains(AtengSeataEnvironmentPostProcessor.PROPERTY_SOURCE_NAME)).isTrue();
        assertThat(env.getProperty("seata.client.tm.default-global-transaction-timeout")).isEqualTo("45000");
        assertThat(env.getProperty("seata.client.tm.degrade-check")).isEqualTo("false");
        assertThat(env.getProperty("seata.client.rm.lock.retry-interval")).isEqualTo("80");
        assertThat(env.getProperty("seata.client.rm.lock.retry-times")).isEqualTo("15");
        assertThat(env.getProperty("seata.tcc.context-json-parser-type")).isEqualTo("jackson");
        assertThat(env.getProperty("seata.tcc.fence.log-table-name")).isEqualTo("custom_tcc_fence");
        assertThat(env.getProperty("seata.tcc.fence.clean-period")).isEqualTo("PT0S");
        assertThat(env.getProperty("seata.client.http.interceptor-enabled")).isEqualTo("false");
        assertThat(env.getProperty("seata.excludes-for-auto-proxying"))
                .contains(AtengSeataEnvironmentPostProcessor.DYNAMIC_ROUTING_DS_CLASS)
                .contains(AtengSeataEnvironmentPostProcessor.ATENG_DYNAMIC_ROUTING_DS_CLASS);
    }

    @Test
    @DisplayName("用户显式配置的原生 seata.* 属性必须绝对优先，不被桥接层覆盖")
    void shouldRespectExplicitNativeUserProperties() {
        StandardEnvironment env = new StandardEnvironment();
        env.getPropertySources().addFirst(new MapPropertySource("explicit-native", Map.of(
                "ateng.cloud.seata.tx.default-timeout", "30s",
                "seata.client.tm.default-global-transaction-timeout", "90000",
                "seata.tcc.context-json-parser-type", "fastjson",
                "seata.client.http.interceptor-enabled", "true"
        )));

        processor.postProcessEnvironment(env, new SpringApplication());

        assertThat(env.getProperty("seata.client.tm.default-global-transaction-timeout")).isEqualTo("90000");
        assertThat(env.getProperty("seata.tcc.context-json-parser-type")).isEqualTo("fastjson");
        assertThat(env.getProperty("seata.client.http.interceptor-enabled")).isEqualTo("true");
    }

    @Test
    @DisplayName("关闭 enabled 或 sync-native-properties 时跳过原生属性注入")
    void shouldSkipWhenDisabledOrSyncDisabled() {
        StandardEnvironment disabledEnv = new StandardEnvironment();
        disabledEnv.getPropertySources().addFirst(new MapPropertySource("disabled", Map.of(
                "ateng.cloud.seata.enabled", "false"
        )));
        processor.postProcessEnvironment(disabledEnv, new SpringApplication());
        assertThat(disabledEnv.getPropertySources().contains(AtengSeataEnvironmentPostProcessor.PROPERTY_SOURCE_NAME)).isFalse();

        StandardEnvironment syncOffEnv = new StandardEnvironment();
        syncOffEnv.getPropertySources().addFirst(new MapPropertySource("sync-off", Map.of(
                "ateng.cloud.seata.tx.sync-native-properties", "false"
        )));
        processor.postProcessEnvironment(syncOffEnv, new SpringApplication());
        assertThat(syncOffEnv.getPropertySources().contains(AtengSeataEnvironmentPostProcessor.PROPERTY_SOURCE_NAME)).isFalse();
    }
}
