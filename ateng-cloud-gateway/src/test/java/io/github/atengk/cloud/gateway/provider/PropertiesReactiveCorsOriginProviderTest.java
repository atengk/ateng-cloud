package io.github.atengk.cloud.gateway.provider;

import io.github.atengk.cloud.gateway.model.GatewayCorsPolicy;
import io.github.atengk.cloud.gateway.properties.AtengGatewayCorsProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewayCorsProperties.CorsRuleProperties;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpMethod;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;

import java.net.URI;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link PropertiesReactiveCorsOriginProvider} 路径仲裁、编码防绕过与动态热更单元测试
 *
 * @author Ateng
 * @since 2026-12-27
 */
@DisplayName("声明式动态 CORS 规则解析器单元测试")
class PropertiesReactiveCorsOriginProviderTest {

    @Test
    @DisplayName("最具体路径优先仲裁、空来源规则编译为 Fail-Closed deny、未命中返回空")
    void testMostSpecificPatternAndFailClosedDeny() {
        AtengGatewayCorsProperties props = new AtengGatewayCorsProperties();

        CorsRuleProperties broad = new CorsRuleProperties();
        broad.setPathPatterns(List.of("/api/**"));
        broad.setAllowedOrigins(List.of("https://broad.example.com"));

        CorsRuleProperties specific = new CorsRuleProperties();
        specific.setPathPatterns(List.of("/api/oauth2/token"));
        specific.setAllowedOrigins(List.of("https://exact.example.com"));
        specific.setAllowCredentials(true);

        CorsRuleProperties emptyOrigins = new CorsRuleProperties();
        emptyOrigins.setPathPatterns(List.of("/api/internal/**"));
        emptyOrigins.setAllowedOrigins(List.of());

        props.setRules(List.of(broad, specific, emptyOrigins));

        PropertiesReactiveCorsOriginProvider provider = new PropertiesReactiveCorsOriginProvider(props);
        assertTrue(provider.hasConfiguredRules());

        // 1. 精确路径胜出通配路径
        GatewayCorsPolicy exactPolicy = provider.resolve(
                MockServerWebExchange.from(MockServerHttpRequest.post("/api/oauth2/token").build())).block();
        assertNotNull(exactPolicy);
        assertTrue(exactPolicy.isOriginAllowed("https://exact.example.com"));
        assertFalse(exactPolicy.isOriginAllowed("https://broad.example.com"));
        assertTrue(exactPolicy.isAllowCredentials());

        // 2. 百分号编码路径归一化后仍命中精确规则（防 /%61pi/oauth2/token 绕过）
        GatewayCorsPolicy encodedPolicy = provider.resolve(
                MockServerWebExchange.from(MockServerHttpRequest.method(HttpMethod.POST, URI.create("/%61pi/oauth2/token")).build())).block();
        assertNotNull(encodedPolicy);
        assertTrue(encodedPolicy.isOriginAllowed("https://exact.example.com"));

        // 3. 声明路径但来源为空 -> Fail-Closed deny
        GatewayCorsPolicy denyPolicy = provider.resolve(
                MockServerWebExchange.from(MockServerHttpRequest.get("/api/internal/metrics").build())).block();
        assertNotNull(denyPolicy);
        assertTrue(denyPolicy.isDenied());

        // 4. 未命中任何规则 -> Mono.empty()
        GatewayCorsPolicy unmatched = provider.resolve(
                MockServerWebExchange.from(MockServerHttpRequest.get("/unmatched/path").build())).block();
        assertNull(unmatched);
    }

    @Test
    @DisplayName("动态热更感知：运行期修改 rules 列表后无需重启自动重建规则快照")
    void testDynamicRuleHotReloadAndPublicReadOnlyValidation() {
        AtengGatewayCorsProperties props = new AtengGatewayCorsProperties();
        PropertiesReactiveCorsOriginProvider provider = new PropertiesReactiveCorsOriginProvider(props);
        assertFalse(provider.hasConfiguredRules());
        assertNull(provider.resolve(MockServerWebExchange.from(MockServerHttpRequest.get("/.well-known/jwks").build())).block());

        // 运行期模拟 Nacos 热更新追加 publicReadOnly 规则
        CorsRuleProperties wellKnown = new CorsRuleProperties();
        wellKnown.setPathPatterns(List.of("/.well-known/**"));
        wellKnown.setPublicReadOnly(true);
        wellKnown.setMaxAge(Duration.ofMinutes(30));
        props.setRules(new ArrayList<>(List.of(wellKnown)));

        assertTrue(provider.hasConfiguredRules());
        GatewayCorsPolicy reloaded = provider.resolve(
                MockServerWebExchange.from(MockServerHttpRequest.get("/.well-known/jwks").build())).block();
        assertNotNull(reloaded);
        assertTrue(reloaded.isAllowAnyOrigin());
        assertFalse(reloaded.isAllowCredentials());
        assertEquals(Duration.ofMinutes(30), reloaded.getMaxAge());

        // 非法配置：publicReadOnly=true + allowCredentials=true 必须快速失败
        CorsRuleProperties invalid = new CorsRuleProperties();
        invalid.setPathPatterns(List.of("/bad/**"));
        invalid.setPublicReadOnly(true);
        invalid.setAllowCredentials(true);
        props.setRules(List.of(invalid));
        assertThrows(IllegalArgumentException.class, provider::hasConfiguredRules);
    }

    @Test
    @DisplayName("顶层 allowedCustomSchemes 透传至 YAML 规则并纳入热更快照指纹感知变更")
    void testAllowedCustomSchemesPropagationAndHotReloadSignature() {
        AtengGatewayCorsProperties props = new AtengGatewayCorsProperties();
        props.setAllowedCustomSchemes(new ArrayList<>(List.of("tauri")));

        CorsRuleProperties desktopRule = new CorsRuleProperties();
        desktopRule.setPathPatterns(List.of("/api/desktop/**"));
        desktopRule.setAllowedOrigins(List.of("TAURI://LocalHost/", "https://web.example.com"));
        desktopRule.setAllowCredentials(true);
        props.setRules(new ArrayList<>(List.of(desktopRule)));

        PropertiesReactiveCorsOriginProvider provider = new PropertiesReactiveCorsOriginProvider(props);
        assertTrue(provider.hasRawConfiguredRules());
        assertTrue(provider.hasConfiguredRules());

        GatewayCorsPolicy policy = provider.resolve(
                MockServerWebExchange.from(MockServerHttpRequest.get("/api/desktop/info").build())).block();
        assertNotNull(policy);
        assertTrue(policy.isOriginAllowed("tauri://localhost"));
        assertTrue(policy.isOriginAllowed("https://web.example.com"));
        assertEquals(java.util.Set.of("tauri"), policy.getAllowedCustomSchemes());

        // 运行期热更移除顶层 allowedCustomSchemes 后，快照指纹必须变化并触发重编译拦截残留的 tauri://localhost
        props.setAllowedCustomSchemes(new ArrayList<>());
        assertThrows(IllegalArgumentException.class, provider::hasConfiguredRules);
    }
}
