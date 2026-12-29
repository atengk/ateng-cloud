package io.github.atengk.cloud.gateway.properties;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.util.unit.DataSize;

import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link AtengGatewayPropertiesValidator} 启动期全量 Fail-Fast 配置强校验单元测试
 *
 * @author Ateng
 * @since 2026-12-27
 */
@DisplayName("网关配置启动期 Fail-Fast 校验器单元测试")
class AtengGatewayPropertiesValidatorTest {

    @Test
    @DisplayName("默认开箱配置通过全部 15 组校验规则，关闭总开关时跳过校验")
    void testDefaultPropertiesValidAndDisabledSkipped() {
        AtengGatewayProperties defaults = new AtengGatewayProperties();
        assertDoesNotThrow(() -> AtengGatewayPropertiesValidator.validate(defaults, new MockEnvironment()));

        AtengGatewayProperties disabled = new AtengGatewayProperties();
        disabled.setEnabled(false);
        disabled.setMaxInMemorySize(DataSize.ofBytes(0));
        assertDoesNotThrow(() -> AtengGatewayPropertiesValidator.validate(disabled, null));
    }

    @Test
    @DisplayName("非法内存护栏、超时边界、连接池与 WebSocket 帧上限触发 Fail-Fast")
    void testTopLevelAndPoolBoundaries() {
        AtengGatewayProperties zeroMem = new AtengGatewayProperties();
        zeroMem.setMaxInMemorySize(DataSize.ofBytes(0));
        assertThrows(IllegalArgumentException.class, () -> AtengGatewayPropertiesValidator.validate(zeroMem, null));

        AtengGatewayProperties negRespTimeout = new AtengGatewayProperties();
        negRespTimeout.setResponseTimeout(Duration.ofSeconds(-1));
        assertThrows(IllegalArgumentException.class, () -> AtengGatewayPropertiesValidator.validate(negRespTimeout, null));

        AtengGatewayProperties zeroPoolIdle = new AtengGatewayProperties();
        zeroPoolIdle.getHttpClientPool().setMaxIdleTime(Duration.ZERO);
        assertThrows(IllegalArgumentException.class, () -> AtengGatewayPropertiesValidator.validate(zeroPoolIdle, null));

        AtengGatewayProperties zeroWsFrame = new AtengGatewayProperties();
        zeroWsFrame.getWebsocket().setMaxFramePayloadLength(DataSize.ofBytes(0));
        assertThrows(IllegalArgumentException.class, () -> AtengGatewayPropertiesValidator.validate(zeroWsFrame, null));
    }

    @Test
    @DisplayName("非法 CIDR、OpenAPI BASIC 缺凭据、CORS 通配+凭证互斥、签名/加密头碰撞与跨层内存超限全部阻断")
    void testSecurityOpenApiCorsSignCryptoConstraints() {
        // 1. 非法 CIDR
        AtengGatewayProperties badCidr = new AtengGatewayProperties();
        badCidr.getSecurity().setTrustedProxyCidrs(List.of("10.0.0.1/99"));
        assertThrows(IllegalArgumentException.class, () -> AtengGatewayPropertiesValidator.validate(badCidr, null));

        // 2. OpenAPI BASIC 缺少密码
        AtengGatewayProperties badBasic = new AtengGatewayProperties();
        badBasic.getOpenapi().setGuardMode(AtengGatewayOpenApiProperties.GuardMode.BASIC);
        badBasic.getOpenapi().getBasicAuth().setUsername("admin");
        badBasic.getOpenapi().getBasicAuth().setPassword("");
        assertThrows(IllegalArgumentException.class, () -> AtengGatewayPropertiesValidator.validate(badBasic, null));

        // 3. OpenAPI 双斜杠开放重定向路径
        AtengGatewayProperties badOpenApiPath = new AtengGatewayProperties();
        badOpenApiPath.getOpenapi().setTargetPath("//evil.com/swagger");
        assertThrows(IllegalArgumentException.class, () -> AtengGatewayPropertiesValidator.validate(badOpenApiPath, null));

        // 4. CORS allowed-origins=* 与 allow-credentials=true 互斥
        AtengGatewayProperties badCors = new AtengGatewayProperties();
        AtengGatewayCorsProperties.CorsRuleProperties rule = new AtengGatewayCorsProperties.CorsRuleProperties();
        rule.setPathPatterns(List.of("/api/**"));
        rule.setAllowedOrigins(List.of("*"));
        rule.setAllowCredentials(true);
        badCors.getCors().setRules(List.of(rule));
        assertThrows(IllegalArgumentException.class, () -> AtengGatewayPropertiesValidator.validate(badCors, null));

        // 5. Sign max-body-size 超过网关全局 max-in-memory-size
        AtengGatewayProperties overSignBody = new AtengGatewayProperties();
        overSignBody.setMaxInMemorySize(DataSize.ofMegabytes(1));
        overSignBody.getSign().setMaxBodySize(DataSize.ofMegabytes(2));
        IllegalArgumentException signEx = assertThrows(IllegalArgumentException.class,
                () -> AtengGatewayPropertiesValidator.validate(overSignBody, null));
        assertTrue(signEx.getMessage().contains("max-in-memory-size"));

        // 6. Sign trustedAppIdHeader 与 headerAppId 同名碰撞
        AtengGatewayProperties sameTrustedHeader = new AtengGatewayProperties();
        sameTrustedHeader.getSign().setTrustedAppIdHeader(sameTrustedHeader.getSign().getHeaderAppId());
        assertThrows(IllegalArgumentException.class, () -> AtengGatewayPropertiesValidator.validate(sameTrustedHeader, null));

        // 7. Crypto 两个信封头同名碰撞
        AtengGatewayProperties dupCryptoHeader = new AtengGatewayProperties();
        dupCryptoHeader.getCrypto().setHeaderEncryptIv(dupCryptoHeader.getCrypto().getHeaderEncryptKey());
        assertThrows(IllegalArgumentException.class, () -> AtengGatewayPropertiesValidator.validate(dupCryptoHeader, null));

        // 8. 安全响应头含 CRLF 控制字符
        AtengGatewayProperties crlfHeader = new AtengGatewayProperties();
        crlfHeader.getSecurityHeaders().setReferrerPolicy("no-referrer\r\nX-Inject: 1");
        assertThrows(IllegalArgumentException.class, () -> AtengGatewayPropertiesValidator.validate(crlfHeader, null));

        // 9. 动态路由 maxRouteCount <= 0 与限流 maxKeyLength < 16
        AtengGatewayProperties badRoute = new AtengGatewayProperties();
        badRoute.getDynamicRoute().setMaxRouteCount(0);
        assertThrows(IllegalArgumentException.class, () -> AtengGatewayPropertiesValidator.validate(badRoute, null));

        AtengGatewayProperties badRateLimit = new AtengGatewayProperties();
        badRateLimit.getRateLimiter().setMaxKeyLength(8);
        assertThrows(IllegalArgumentException.class, () -> AtengGatewayPropertiesValidator.validate(badRateLimit, null));
    }

    @Test
    @DisplayName("CORS allowed-custom-schemes 启动期强校验：阻断黑名单、畸形语法与未放行规则来源，放行合法自定义协议")
    void testCorsAllowedCustomSchemesValidation() {
        // 1. 合法 Opt-in 配置（含大小写、内置 http/https 幂等项）及匹配规则来源 -> 校验通过
        AtengGatewayProperties valid = new AtengGatewayProperties();
        valid.getCors().setAllowedCustomSchemes(List.of("TAURI", "capacitor", "chrome-extension", "https"));
        AtengGatewayCorsProperties.CorsRuleProperties validRule = new AtengGatewayCorsProperties.CorsRuleProperties();
        validRule.setPathPatterns(List.of("/api/desktop/**"));
        validRule.setAllowedOrigins(List.of("tauri://localhost", "https://spa.example.com"));
        valid.getCors().setRules(List.of(validRule));
        assertDoesNotThrow(() -> AtengGatewayPropertiesValidator.validate(valid, null));

        // 2. 配置永久危险黑名单协议 -> 启动期 Fail-Fast
        for (String dangerous : List.of("javascript", "FILE", "data", "blob", "vbscript", "about", "mailto", "jndi", "ws")) {
            AtengGatewayProperties bad = new AtengGatewayProperties();
            bad.getCors().setAllowedCustomSchemes(List.of(dangerous));
            assertThrows(IllegalArgumentException.class,
                    () -> AtengGatewayPropertiesValidator.validate(bad, null),
                    "黑名单协议必须在启动期阻断: " + dangerous);
        }

        // 3. 配置非法 RFC 3986 协议名或控制字符 -> 启动期 Fail-Fast
        for (String malformed : List.of("tauri://", "tauri:", "*", "123app", "bad scheme", "tauri\r\n", "\r\n")) {
            AtengGatewayProperties bad = new AtengGatewayProperties();
            bad.getCors().setAllowedCustomSchemes(List.of(malformed));
            assertThrows(IllegalArgumentException.class,
                    () -> AtengGatewayPropertiesValidator.validate(bad, null),
                    "非法协议语法必须在启动期阻断: " + malformed);
        }

        // 4. 规则声明了 tauri://localhost 但顶层未配置 allowed-custom-schemes -> 启动期精准 Fail-Fast
        AtengGatewayProperties missingOptIn = new AtengGatewayProperties();
        AtengGatewayCorsProperties.CorsRuleProperties desktopRule = new AtengGatewayCorsProperties.CorsRuleProperties();
        desktopRule.setPathPatterns(List.of("/api/desktop/**"));
        desktopRule.setAllowedOrigins(List.of("tauri://localhost"));
        missingOptIn.getCors().setRules(List.of(desktopRule));
        IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
                () -> AtengGatewayPropertiesValidator.validate(missingOptIn, null));
        assertTrue(ex.getMessage().contains("allowed-custom-schemes"));
    }
}
