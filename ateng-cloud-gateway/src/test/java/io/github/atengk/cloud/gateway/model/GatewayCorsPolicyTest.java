package io.github.atengk.cloud.gateway.model;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link GatewayCorsPolicy} RFC 6454 Origin 规范化与合规硬不变量单元测试
 *
 * @author Ateng
 * @since 2026-12-14
 */
class GatewayCorsPolicyTest {

    @Test
    @DisplayName("RFC 6454 规范化忽略协议主机大小写、默认端口与尾斜杠并拒收畸形 Origin")
    void shouldNormalizeValidOriginsAndRejectMalformedValues() {
        assertEquals("https://spa.example.com", GatewayCorsPolicy.normalizeOrigin("HTTPS://SPA.Example.COM:443/"));
        assertEquals("http://spa.example.com", GatewayCorsPolicy.normalizeOrigin("http://SPA.Example.COM:80"));
        assertEquals("https://spa.example.com:8443", GatewayCorsPolicy.normalizeOrigin("https://spa.example.com:8443/"));
        assertEquals("http://[::1]:8080", GatewayCorsPolicy.normalizeOrigin("http://[::1]:8080/"));

        assertNull(GatewayCorsPolicy.normalizeOrigin(null));
        assertNull(GatewayCorsPolicy.normalizeOrigin(""));
        assertNull(GatewayCorsPolicy.normalizeOrigin("null"));
        assertNull(GatewayCorsPolicy.normalizeOrigin("NULL"));
        assertNull(GatewayCorsPolicy.normalizeOrigin("ftp://spa.example.com"));
        assertNull(GatewayCorsPolicy.normalizeOrigin("javascript:alert(1)"));
        assertNull(GatewayCorsPolicy.normalizeOrigin("https://user@spa.example.com"));
        assertNull(GatewayCorsPolicy.normalizeOrigin("https://spa.example.com/oauth2"));
        assertNull(GatewayCorsPolicy.normalizeOrigin("https://spa.example.com?a=1"));
        assertNull(GatewayCorsPolicy.normalizeOrigin("https://spa.example.com#frag"));
        assertNull(GatewayCorsPolicy.normalizeOrigin("https://spa.example.com\r\nX-Evil: 1"));
        assertNull(GatewayCorsPolicy.normalizeOrigin(" https://spa.example.com"));
        assertNull(GatewayCorsPolicy.normalizeOrigin("https://spa.example.com:99999"));
    }

    @Test
    @DisplayName("验证三态静态工厂：deny、publicReadOnly、精确白名单与空白名单拒止")
    void shouldSupportTriStatePolicyFactories() {
        GatewayCorsPolicy denyPolicy = GatewayCorsPolicy.deny();
        assertTrue(denyPolicy.isDenied());
        assertFalse(denyPolicy.isOriginAllowed("https://spa.example.com"));
        assertFalse(denyPolicy.isMethodAllowed("GET"));

        GatewayCorsPolicy publicPolicy = GatewayCorsPolicy.publicReadOnly(Duration.ofMinutes(30));
        assertFalse(publicPolicy.isDenied());
        assertTrue(publicPolicy.isAllowAnyOrigin());
        assertFalse(publicPolicy.isAllowCredentials());
        assertTrue(publicPolicy.isOriginAllowed("https://any.example.com"));
        assertTrue(publicPolicy.isMethodAllowed("GET"));
        assertTrue(publicPolicy.isMethodAllowed("HEAD"));
        assertFalse(publicPolicy.isMethodAllowed("POST"));
        assertTrue(publicPolicy.isAllowAnyHeader());
        assertEquals(Duration.ofMinutes(30), publicPolicy.getMaxAge());

        GatewayCorsPolicy singleOriginPolicy = GatewayCorsPolicy.allowOrigin("https://App.Example.com:443/");
        assertTrue(singleOriginPolicy.isOriginAllowed("https://app.example.com"));
        assertFalse(singleOriginPolicy.isOriginAllowed("https://other.example.com"));

        GatewayCorsPolicy emptyOriginPolicy = GatewayCorsPolicy.allowOrigins(List.of());
        assertFalse(emptyOriginPolicy.isDenied());
        assertFalse(emptyOriginPolicy.isOriginAllowed("https://app.example.com"));
    }

    @Test
    @DisplayName("硬禁止通配来源 (*) 与 allowCredentials=true 并存")
    void shouldRejectWildcardOriginWithCredentials() {
        assertThrows(IllegalArgumentException.class, () ->
                GatewayCorsPolicy.builder()
                        .allowAnyOrigin(true)
                        .allowCredentials(true)
                        .build());

        assertThrows(IllegalArgumentException.class, () ->
                GatewayCorsPolicy.builder()
                        .allowedOrigin("*")
                        .allowCredentials(true)
                        .build());
    }
}
