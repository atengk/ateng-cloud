package io.github.atengk.cloud.seata.properties;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.mock.env.MockEnvironment;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Seata 配置启动期 Fail-Fast 强校验与金融级风险巡检单元测试
 *
 * @author Ateng
 * @since 2026-12-27
 */
@DisplayName("AtengSeataPropertiesValidator 启动期强校验单测")
class AtengSeataPropertiesValidatorTest {

    @Test
    @DisplayName("默认配置与安全环境应顺利通过校验")
    void shouldPassWithDefaultProperties() {
        SeataProperties props = new SeataProperties();
        MockEnvironment env = new MockEnvironment();
        assertThatCode(() -> AtengSeataPropertiesValidator.validate(props, env))
                .doesNotThrowAnyException();
    }

    @Test
    @DisplayName("开启原生 seata.client.tm.degrade-check=true 且未显式放行时应 Fail-Fast 阻断启动")
    void shouldRejectNativeDegradeCheckByDefault() {
        SeataProperties props = new SeataProperties();
        MockEnvironment env = new MockEnvironment()
                .withProperty("seata.client.tm.degrade-check", "true");

        assertThatThrownBy(() -> AtengSeataPropertiesValidator.validate(props, env))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("degrade-check")
                .hasMessageContaining("allow-degrade-check=true");
    }

    @Test
    @DisplayName("显式配置 allow-degrade-check=true 后允许放行原生 degrade-check")
    void shouldAllowDegradeCheckWhenExplicitlyEnabled() {
        SeataProperties props = new SeataProperties();
        props.getTx().setAllowDegradeCheck(true);
        MockEnvironment env = new MockEnvironment()
                .withProperty("seata.client.tm.degrade-check", "true");

        assertThatCode(() -> AtengSeataPropertiesValidator.validate(props, env))
                .doesNotThrowAnyException();
    }

    @Test
    @DisplayName("非法数值边界与 SQL 注入表名应被逐项拦截")
    void shouldRejectInvalidBoundsAndSqlInjectionTableNames() {
        SeataProperties badTimeout = new SeataProperties();
        badTimeout.getTx().setDefaultTimeout(Duration.ZERO);
        assertThatThrownBy(() -> AtengSeataPropertiesValidator.validate(badTimeout, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("default-timeout");

        SeataProperties badSlow = new SeataProperties();
        badSlow.getTx().setSlowThreshold(Duration.ofSeconds(-1));
        assertThatThrownBy(() -> AtengSeataPropertiesValidator.validate(badSlow, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("slow-threshold");

        SeataProperties badLock = new SeataProperties();
        badLock.getLock().setRetryTimes(-1);
        assertThatThrownBy(() -> AtengSeataPropertiesValidator.validate(badLock, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("retry-times");

        SeataProperties badTccTable = new SeataProperties();
        badTccTable.getTcc().setTableName("tcc_fence_log; DROP TABLE users");
        assertThatThrownBy(() -> AtengSeataPropertiesValidator.validate(badTccTable, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("table-name");

        SeataProperties badDsMode = new SeataProperties();
        badDsMode.getDynamicDatasource().setMode("SAGA");
        assertThatThrownBy(() -> AtengSeataPropertiesValidator.validate(badDsMode, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("AT 或 XA");

        SeataProperties badXidLen = new SeataProperties();
        badXidLen.getPropagation().setMaxXidLength(8);
        assertThatThrownBy(() -> AtengSeataPropertiesValidator.validate(badXidLen, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("max-xid-length");

        SeataProperties badHealth = new SeataProperties();
        badHealth.getHealth().setFailureWarningThreshold(0L);
        assertThatThrownBy(() -> AtengSeataPropertiesValidator.validate(badHealth, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("failure-warning-threshold");

        SeataProperties badHistory = new SeataProperties();
        badHistory.getEndpoint().setRecentEventHistorySize(5000);
        assertThatThrownBy(() -> AtengSeataPropertiesValidator.validate(badHistory, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("recent-event-history-size");

        MockEnvironment badUndoEnv = new MockEnvironment()
                .withProperty("seata.client.undo.log-table", "undo_log -- inject");
        assertThatThrownBy(() -> AtengSeataPropertiesValidator.validate(new SeataProperties(), badUndoEnv))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("seata.client.undo.log-table");
    }

    @Test
    @DisplayName("总开关 ateng.cloud.seata.enabled=false 时跳过校验")
    void shouldSkipWhenDisabled() {
        SeataProperties props = new SeataProperties();
        props.setEnabled(false);
        props.getTx().setDefaultTimeout(Duration.ZERO);
        assertThatCode(() -> AtengSeataPropertiesValidator.validate(props, null))
                .doesNotThrowAnyException();
    }
}
