package io.github.atengk.cloud.sentinel.util;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link SentinelMaskingUtil} 日志防注入与凭据脱敏单元测试
 *
 * @author Ateng
 * @since 2026-12-27
 */
class SentinelMaskingUtilTest {

    @Test
    @DisplayName("应剥离 CRLF 与控制字符并按上限安全截断")
    void shouldSanitizeCrlfAndTruncate() {
        String raw = "line1\r\nline2\t\u0007end";
        assertThat(SentinelMaskingUtil.sanitizeForLog(raw, 64)).isEqualTo("line1  line2 end");
        assertThat(SentinelMaskingUtil.sanitizeForLog("abcdefghij", 5)).isEqualTo("abcde...");
        assertThat(SentinelMaskingUtil.sanitizeForLog(null, 10)).isNull();
    }

    @Test
    @DisplayName("应全面脱敏异常摘要中的密码、SK、Bearer Token 与 URL 内嵌账号密码")
    void shouldMaskSecretsInDiagnosticText() {
        String dirty = "Connect http://admin:superSecret@nacos:8848 failed: password=myPwd123, secretKey=sk-999, Authorization: Bearer eyJhbGci.token.sig\r\nforged";
        String masked = SentinelMaskingUtil.maskSensitiveText(dirty, 512);
        assertThat(masked)
                .doesNotContain("superSecret")
                .doesNotContain("myPwd123")
                .doesNotContain("sk-999")
                .doesNotContain("eyJhbGci")
                .doesNotContain("\r")
                .doesNotContain("\n")
                .contains("******");
    }

    @Test
    @DisplayName("格式化 Nacos Properties 时严禁泄露 password/accessKey/secretKey 明文")
    void shouldMaskNacosProperties() {
        Properties props = new Properties();
        props.setProperty("serverAddr", "127.0.0.1:8848");
        props.setProperty("username", "nacos");
        props.setProperty("password", "TopSecret#2026");
        props.setProperty("accessKey", "ak-live-123");
        props.setProperty("secretKey", "sk-live-456");

        String formatted = SentinelMaskingUtil.formatMaskedNacosProperties(props);
        assertThat(formatted)
                .contains("127.0.0.1:8848")
                .contains("nacos")
                .doesNotContain("TopSecret#2026")
                .doesNotContain("ak-live-123")
                .doesNotContain("sk-live-456")
                .contains("password=******");
    }
}
