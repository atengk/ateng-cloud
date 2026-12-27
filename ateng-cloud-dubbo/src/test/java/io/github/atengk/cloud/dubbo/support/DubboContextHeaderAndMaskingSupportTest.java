package io.github.atengk.cloud.dubbo.support;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link DubboContextHeaderSupport} 与 {@link DubboMaskingSupport} 安全边界防卫单元测试
 *
 * @author Ateng
 * @since 2026-12-27
 */
class DubboContextHeaderAndMaskingSupportTest {

    @Test
    @DisplayName("DubboContextHeaderSupport: 控制字符拦截、TraceId 64 字符白名单、W3C traceparent 严格校验与 TenantId 严格格式")
    void testHeaderValidationRules() {
        assertThat(DubboContextHeaderSupport.normalize("  hello  ")).isEqualTo("hello");
        assertThat(DubboContextHeaderSupport.normalize("null")).isNull();
        assertThat(DubboContextHeaderSupport.normalize("abc\r\ndef")).isNull();
        assertThat(DubboContextHeaderSupport.normalizeBounded("abcdef", 4)).isNull();

        assertThat(DubboContextHeaderSupport.isValidTraceId("trace-123_abc.456:789")).isTrue();
        assertThat(DubboContextHeaderSupport.isValidTraceId("bad trace")).isFalse();
        assertThat(DubboContextHeaderSupport.isValidTraceId("a".repeat(65))).isFalse();

        assertThat(DubboContextHeaderSupport.extractTraceIdFromTraceparent(
                "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"))
                .isEqualTo("4bf92f3577b34da6a3ce929d0e0e4736");
        assertThat(DubboContextHeaderSupport.extractTraceIdFromTraceparent(
                "ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")).isNull();
        assertThat(DubboContextHeaderSupport.extractTraceIdFromTraceparent(
                "00-00000000000000000000000000000000-00f067aa0ba902b7-01")).isNull();
        assertThat(DubboContextHeaderSupport.extractTraceIdFromTraceparent(
                "00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01")).isNull();

        assertThat(DubboContextHeaderSupport.isValidTenantId("tenant_01.prod-a")).isTrue();
        assertThat(DubboContextHeaderSupport.isValidTenantId("-leading-dash")).isFalse();
        assertThat(DubboContextHeaderSupport.isValidTenantId("tenant..traversal")).isFalse();
        assertThat(DubboContextHeaderSupport.isValidTenantId("tenant.")).isFalse();
        assertThat(DubboContextHeaderSupport.isValidTenantId("a".repeat(65))).isFalse();
    }

    @Test
    @DisplayName("DubboMaskingSupport: 凭据掩码、URL 凭据清洗与深层 JSON 脱敏有界截断")
    void testMaskingAndSanitization() {
        String masked = DubboMaskingSupport.maskToken("super-secret-same-token-1234");
        assertThat(masked).contains("******").doesNotContain("secret");
        assertThat(DubboMaskingSupport.maskToken("1234")).startsWith("******");

        assertThat(DubboMaskingSupport.sanitizeUrl("nacos://user:pass123@10.0.0.1:8848/dubbo?password=abc"))
                .isEqualTo("nacos://10.0.0.1:8848/dubbo");

        String formatted = DubboMaskingSupport.formatArguments(
                new Object[]{Map.of("name", "alice", "nested", Map.of("bankCard", "6222021234567890", "bizKey", "rawVal"))},
                200,
                List.of("bizKey")
        );
        assertThat(formatted).contains("\"name\":\"alice\"")
                .contains("\"bankCard\":\"******\"")
                .contains("\"bizKey\":\"******\"")
                .doesNotContain("6222021234567890")
                .doesNotContain("rawVal");
    }
}
