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

    @Test
    @DisplayName("默认拒绝非 HTTP/HTTPS 自定义协议，显式 Opt-in 后按严格层级规则放行且不折叠端口")
    void shouldSupportOptInCustomSchemesWithStrictNormalization() {
        // 1. 默认（无 Opt-in）严格拒收现代桌面/混合壳 Origin
        assertNull(GatewayCorsPolicy.normalizeOrigin("tauri://localhost"));
        assertNull(GatewayCorsPolicy.normalizeOrigin("capacitor://localhost"));
        assertNull(GatewayCorsPolicy.normalizeOrigin("app://my-desktop"));
        assertNull(GatewayCorsPolicy.normalizeOrigin("tauri://localhost", List.of()));
        assertThrows(IllegalArgumentException.class, () -> GatewayCorsPolicy.allowOrigin("tauri://localhost"));

        // 2. 显式 Opt-in 后按 RFC 6454 规范化放行（大小写不敏感、剥离单尾斜杠、自定义协议保留 :80/:443）
        List<String> customSchemes = List.of(" TAURI ", "capacitor", "app", "chrome-extension");
        assertEquals("tauri://localhost", GatewayCorsPolicy.normalizeOrigin("TAURI://LocalHost/", customSchemes));
        assertEquals("tauri://localhost:80", GatewayCorsPolicy.normalizeOrigin("tauri://localhost:80", customSchemes));
        assertEquals("tauri://localhost:443", GatewayCorsPolicy.normalizeOrigin("tauri://localhost:443/", customSchemes));
        assertEquals("capacitor://localhost", GatewayCorsPolicy.normalizeOrigin("capacitor://localhost", customSchemes));
        assertEquals("app://my-desktop:8080", GatewayCorsPolicy.normalizeOrigin("APP://My-Desktop:8080/", customSchemes));
        assertEquals("chrome-extension://abcdefghijklmnop",
                GatewayCorsPolicy.normalizeConfiguredOrigin("  chrome-extension://ABCDEFGHIJKLMNOP  ", customSchemes));

        // 3. 畸形或不透明自定义协议 Origin 仍强制拒收
        assertNull(GatewayCorsPolicy.normalizeOrigin("tauri:localhost", customSchemes));
        assertNull(GatewayCorsPolicy.normalizeOrigin("app://.", customSchemes));
        assertNull(GatewayCorsPolicy.normalizeOrigin("app://..", customSchemes));
        assertNull(GatewayCorsPolicy.normalizeOrigin("tauri://user@localhost", customSchemes));
        assertNull(GatewayCorsPolicy.normalizeOrigin("tauri://localhost/path", customSchemes));
        assertNull(GatewayCorsPolicy.normalizeOrigin("tauri://localhost?a=1", customSchemes));
        assertNull(GatewayCorsPolicy.normalizeOrigin("tauri://localhost#frag", customSchemes));
        assertNull(GatewayCorsPolicy.normalizeConfiguredOrigin("tauri://localhost\r\n", customSchemes));
        assertNull(GatewayCorsPolicy.normalizeOrigin("electron://localhost", customSchemes));
    }

    @Test
    @DisplayName("永久危险协议黑名单不可绕过，即使误配进 allowedCustomSchemes 也强制拦截")
    void shouldPermanentlyRejectAllForbiddenSchemesEvenWhenConfigured() {
        assertEquals(23, GatewayCorsPolicy.getPermanentlyForbiddenSchemes().size());
        assertTrue(GatewayCorsPolicy.isValidSchemeSyntax("tauri"));
        assertTrue(GatewayCorsPolicy.isValidSchemeSyntax("chrome-extension"));
        assertTrue(GatewayCorsPolicy.isValidSchemeSyntax("app+v2.1"));
        assertFalse(GatewayCorsPolicy.isValidSchemeSyntax("tauri://"));
        assertFalse(GatewayCorsPolicy.isValidSchemeSyntax("*"));
        assertFalse(GatewayCorsPolicy.isValidSchemeSyntax("123app"));
        assertFalse(GatewayCorsPolicy.isValidSchemeSyntax("tauri\r\n"));

        for (String forbidden : GatewayCorsPolicy.getPermanentlyForbiddenSchemes()) {
            assertTrue(GatewayCorsPolicy.isForbiddenScheme(forbidden));
            assertTrue(GatewayCorsPolicy.isForbiddenScheme(forbidden.toUpperCase()));
            assertNull(
                    GatewayCorsPolicy.normalizeOrigin(forbidden + "://localhost", List.of(forbidden)),
                    "永久黑名单协议严禁放行: " + forbidden
            );
            assertNull(
                    GatewayCorsPolicy.normalizeOrigin(forbidden + ":payload", List.of(forbidden)),
                    "不透明危险协议严禁放行: " + forbidden
            );
        }

        assertThrows(IllegalArgumentException.class, () ->
                GatewayCorsPolicy.builder()
                        .allowedCustomSchemes(List.of("file", "javascript"))
                        .allowedOrigin("file://localhost")
                        .build());
    }

    @Test
    @DisplayName("Builder 支持任意链式顺序并静默剔除黑名单、非法语法与内置 http/https")
    void shouldDecoupleBuilderOrderAndSanitizeAllowedCustomSchemes() {
        // 先调用 allowedOrigin 再调用 allowedCustomScheme 依然成功
        GatewayCorsPolicy policy = GatewayCorsPolicy.builder()
                .allowedOrigin("TAURI://LocalHost/")
                .allowedOrigin("https://SPA.Example.com:443/")
                .allowedCustomSchemes(List.of("http", "https", "javascript", "file", "tauri://", "tauri\r\n", " TAURI "))
                .allowCredentials(true)
                .build();

        assertEquals(java.util.Set.of("tauri"), policy.getAllowedCustomSchemes());
        assertTrue(policy.isOriginAllowed("tauri://localhost"));
        assertTrue(policy.isOriginAllowed("https://spa.example.com"));
        assertFalse(policy.isOriginAllowed("file://localhost"));

        GatewayCorsPolicy factorySingle = GatewayCorsPolicy.allowOrigin("capacitor://localhost", List.of("capacitor"));
        assertTrue(factorySingle.isOriginAllowed("capacitor://localhost"));

        GatewayCorsPolicy factoryMulti = GatewayCorsPolicy.allowOrigins(
                List.of("tauri://localhost", "app://desktop:9000"),
                List.of("tauri", "app"));
        assertTrue(factoryMulti.isOriginAllowed("tauri://localhost"));
        assertTrue(factoryMulti.isOriginAllowed("app://desktop:9000"));
    }
}
