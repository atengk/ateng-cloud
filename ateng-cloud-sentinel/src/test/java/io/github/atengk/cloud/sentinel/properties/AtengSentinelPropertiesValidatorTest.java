package io.github.atengk.cloud.sentinel.properties;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.mock.env.MockEnvironment;

import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link AtengSentinelPropertiesValidator} 启动期 Fail-Fast 强校验单元测试
 *
 * @author Ateng
 * @since 2026-12-27
 */
class AtengSentinelPropertiesValidatorTest {

    @Test
    @DisplayName("默认核心配置与合法 Nacos 配置应无异常通过校验")
    void shouldPassOnValidDefaults() {
        AtengSentinelProperties core = new AtengSentinelProperties();
        core.getOriginParser().setTrustedProxyCidrs(List.of("10.0.0.0/8", "127.0.0.1", "fe80::/10"));
        assertThatCode(() -> AtengSentinelPropertiesValidator.validateCore(core)).doesNotThrowAnyException();

        AtengSentinelNacosRuleProperties nacos = new AtengSentinelNacosRuleProperties();
        nacos.setEnabled(true);
        nacos.setServerAddr("127.0.0.1:8848");
        assertThatCode(() -> AtengSentinelPropertiesValidator.validateNacosRules(nacos, new MockEnvironment()))
                .doesNotThrowAnyException();
    }

    @Test
    @DisplayName("核心配置非法边界应立即 Fail-Fast 抛出 IllegalArgumentException")
    void shouldRejectInvalidCoreProperties() {
        // 1. 负值 retryAfter
        AtengSentinelProperties negRetry = new AtengSentinelProperties();
        negRetry.getBlockHandler().setRetryAfter(Duration.ofSeconds(-1));
        assertThatThrownBy(() -> AtengSentinelPropertiesValidator.validateCore(negRetry))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("retry-after");

        // 2. originMaxLength <= 0
        AtengSentinelProperties badMaxLen = new AtengSentinelProperties();
        badMaxLen.getOriginParser().setOriginMaxLength(0);
        assertThatThrownBy(() -> AtengSentinelPropertiesValidator.validateCore(badMaxLen))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("origin-max-length");

        // 3. 负值 trustedProxyCount
        AtengSentinelProperties badProxyCount = new AtengSentinelProperties();
        badProxyCount.getOriginParser().setTrustedProxyCount(-1);
        assertThatThrownBy(() -> AtengSentinelPropertiesValidator.validateCore(badProxyCount))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("trusted-proxy-count");

        // 4. 非法 CIDR 网段
        AtengSentinelProperties badCidr = new AtengSentinelProperties();
        badCidr.getOriginParser().setTrustedProxyCidrs(List.of("10.0.0.0/33"));
        assertThatThrownBy(() -> AtengSentinelPropertiesValidator.validateCore(badCidr))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("trusted-proxy-cidrs");

        // 5. 空白 overflowOrigin
        AtengSentinelProperties badOverflow = new AtengSentinelProperties();
        badOverflow.getOriginParser().setMaxDistinctOrigins(10);
        badOverflow.getOriginParser().setOverflowOrigin("  ");
        assertThatThrownBy(() -> AtengSentinelPropertiesValidator.validateCore(badOverflow))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("overflow-origin");

        // 6. 越界 blockHistorySize
        AtengSentinelProperties badHistory = new AtengSentinelProperties();
        badHistory.getEndpoint().setBlockHistorySize(-1);
        assertThatThrownBy(() -> AtengSentinelPropertiesValidator.validateCore(badHistory))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("block-history-size");

        // 7. 越界容量预警阈值
        AtengSentinelProperties badRatio = new AtengSentinelProperties();
        badRatio.getHealth().setResourceCapacityWarningRatio(1.5d);
        assertThatThrownBy(() -> AtengSentinelPropertiesValidator.validateCore(badRatio))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("resource-capacity-warning-ratio");

        // 8. 非法自定义 URL 正则
        AtengSentinelProperties badRegex = new AtengSentinelProperties();
        badRegex.getUrlClean().setCustomPatterns(List.of(
                new AtengSentinelProperties.UrlCleanProperties.CustomPattern("[unclosed", "{x}")));
        assertThatThrownBy(() -> AtengSentinelPropertiesValidator.validateCore(badRegex))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("regex");
    }

    @Test
    @DisplayName("Nacos 规则引擎启用时非法参数应立即 Fail-Fast 拦截")
    void shouldRejectInvalidNacosRuleProperties() {
        AtengSentinelNacosRuleProperties blankGroup = new AtengSentinelNacosRuleProperties();
        blankGroup.setEnabled(true);
        blankGroup.setGroupId("  ");
        assertThatThrownBy(() -> AtengSentinelPropertiesValidator.validateNacosRules(blankGroup, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("group-id");

        AtengSentinelNacosRuleProperties badTimeout = new AtengSentinelNacosRuleProperties();
        badTimeout.setEnabled(true);
        badTimeout.setReadTimeout(Duration.ZERO);
        assertThatThrownBy(() -> AtengSentinelPropertiesValidator.validateNacosRules(badTimeout, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("read-timeout");

        AtengSentinelNacosRuleProperties blankSuffix = new AtengSentinelNacosRuleProperties();
        blankSuffix.setEnabled(true);
        blankSuffix.getFlow().setDataIdSuffix(" ");
        assertThatThrownBy(() -> AtengSentinelPropertiesValidator.validateNacosRules(blankSuffix, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("data-id-suffix");
    }
}
