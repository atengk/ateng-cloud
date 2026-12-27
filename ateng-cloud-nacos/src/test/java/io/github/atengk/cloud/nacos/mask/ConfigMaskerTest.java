package io.github.atengk.cloud.nacos.mask;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link ConfigMasker} 配置属性敏感脱敏屏障单元测试
 *
 * @author Ateng
 * @since 2026-10-27
 */
class ConfigMaskerTest {

    @AfterEach
    void tearDown() {
        ConfigMasker.clearCustomSensitiveKeys();
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "spring.datasource.password",
            "server.ssl.key-store-password",
            "ateng.cloud.nacos.secret-key",
            "sa-token.jwt-secret-key",
            "security.oauth2.client.client-secret",
            "app.auth.token",
            "wechat.pay.private-key",
            "wechat.pay.private_key",
            "alipay.privateKey",
            "cloud.oss.access_key",
            "cloud.oss.secret_key",
            "gateway.api_key",
            "http.header.authorization",
            "security.jwt.issuer",
            "http.auth.bearer",
            "session.cookie",
            "tls.sslCert",
            "tls.client.pem",
            "crypto.hashSalt",
            "redis.password",
            "my.credential",
            "passphrase",
            "db.pwd"
    })
    @DisplayName("敏感特征键命中判定为敏感")
    void testSensitiveKeyMatching(String sensitiveKey) {
        assertThat(ConfigMasker.isSensitive(sensitiveKey)).isTrue();
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "server.port",
            "spring.application.name",
            "ateng.cloud.nacos.zone",
            "ateng.cloud.nacos.cluster",
            "spring.cloud.nacos.discovery.enabled",
            "logging.level.root",
            "management.endpoints.web.exposure.include",
            "app.certainty",
            "spring.data.redis.key-prefix"
    })
    @DisplayName("非敏感特征键判定为非敏感")
    void testNonSensitiveKeyMatching(String nonSensitiveKey) {
        assertThat(ConfigMasker.isSensitive(nonSensitiveKey)).isFalse();
    }

    @Test
    @DisplayName("敏感特征值实施星号脱敏掩码")
    void testMaskSensitiveValue() {
        String masked = ConfigMasker.mask("spring.datasource.password", "Root@123456");
        assertThat(masked).isEqualTo("******");
    }

    @Test
    @DisplayName("非敏感特征值保持原始明文")
    void testMaskNonSensitiveValue() {
        String val = ConfigMasker.mask("server.port", "8080");
        assertThat(val).isEqualTo("8080");
    }

    @Test
    @DisplayName("null 或空值脱敏安全防御")
    void testMaskNullOrEmpty() {
        assertThat(ConfigMasker.mask("spring.datasource.password", null)).isNull();
        assertThat(ConfigMasker.mask("spring.datasource.password", "")).isEmpty();
        assertThat(ConfigMasker.mask(null, "someValue")).isEqualTo("someValue");
        assertThat(ConfigMasker.isSensitive(null)).isFalse();
    }

    @Test
    @DisplayName("自定义敏感关键词、Map 脱敏与异常消息内联凭据清洗")
    void testCustomKeysMaskMapAndMaskMessage() {
        ConfigMasker.setCustomSensitiveKeys(List.of("merchant-sign", "webhook_url"));
        assertThat(ConfigMasker.isSensitive("pay.merchant-sign")).isTrue();
        assertThat(ConfigMasker.mask("notify.webhook_url", "https://hook.example.com/abc")).isEqualTo("******");

        Map<String, String> raw = new LinkedHashMap<>();
        raw.put("version", "1.0.0");
        raw.put("db.password", "PlainSecret999");
        raw.put("pay.merchant-sign", "SignRawValue");
        Map<String, String> maskedMap = ConfigMasker.maskMap(raw);
        assertThat(maskedMap)
                .containsEntry("version", "1.0.0")
                .containsEntry("db.password", "******")
                .containsEntry("pay.merchant-sign", "******");
        assertThat(raw.get("db.password")).isEqualTo("PlainSecret999");

        String rawError = "Field error in object 'dbProps' on field 'dbPassword': rejected value [Root@999]; " +
                "spring.datasource.password=Root@999, \"api_key\":\"sk-live-123\", Bearer eyJhbGciOiJIUzI1NiJ9, port=8080";
        String safeError = ConfigMasker.maskMessage(rawError);
        assertThat(safeError)
                .doesNotContain("Root@999")
                .doesNotContain("sk-live-123")
                .doesNotContain("eyJhbGciOiJIUzI1NiJ9")
                .contains("rejected value [******]")
                .contains("spring.datasource.password=******")
                .contains("\"api_key\":\"******\"")
                .contains("Bearer ******")
                .contains("port=8080");
    }
}
