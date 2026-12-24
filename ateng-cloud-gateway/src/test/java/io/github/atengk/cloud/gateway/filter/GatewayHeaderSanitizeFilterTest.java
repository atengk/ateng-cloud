package io.github.atengk.cloud.gateway.filter;

import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import io.github.atengk.cloud.gateway.properties.AtengGatewaySecurityProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewaySignProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewayTenantProperties;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import reactor.core.publisher.Mono;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * 敏感标头清洗过滤器单元测试
 *
 * @author Ateng
 * @since 2026-10-28
 */
@DisplayName("敏感标头清洗过滤器单元测试")
class GatewayHeaderSanitizeFilterTest {

    @Test
    @DisplayName("默认情况下物理剥离所有内部敏感标头 (X-User-Id, X-Tenant-Id, Same-Token)")
    void testDefaultSanitizeHeaders() {
        AtengGatewaySecurityProperties securityProperties = new AtengGatewaySecurityProperties();
        GatewayHeaderSanitizeFilter filter = new GatewayHeaderSanitizeFilter(securityProperties);

        MockServerHttpRequest request = MockServerHttpRequest.get("/api/test")
                .header(GatewayConstants.X_USER_ID, "forged-user-1")
                .header(GatewayConstants.X_TENANT_ID, "forged-tenant-1")
                .header(GatewayConstants.X_IGNORE_TENANT, "true")
                .header(GatewayConstants.SAME_TOKEN, "forged-token-1")
                .header(GatewayConstants.SAME_TOKEN_UPPER, "forged-token-upper")
                .header(GatewayConstants.SA_SAME_TOKEN, "forged-sa-same-token")
                .header(GatewayConstants.TX_XID, "forged-xid-123")
                .header(GatewayConstants.X_TRAFFIC_LANE, "forged-lane")
                .header(GatewayConstants.X_TRAFFIC_RULE, "forged-rule")
                .header("Custom-Header", "keep-me")
                .build();
        MockServerWebExchange exchange = MockServerWebExchange.from(request);

        GatewayFilterChain chain = ex -> {
            assertNull(ex.getRequest().getHeaders().getFirst(GatewayConstants.X_USER_ID));
            assertNull(ex.getRequest().getHeaders().getFirst(GatewayConstants.X_TENANT_ID));
            assertNull(ex.getRequest().getHeaders().getFirst(GatewayConstants.X_IGNORE_TENANT));
            assertNull(ex.getRequest().getHeaders().getFirst(GatewayConstants.SAME_TOKEN));
            assertNull(ex.getRequest().getHeaders().getFirst(GatewayConstants.SAME_TOKEN_UPPER));
            assertNull(ex.getRequest().getHeaders().getFirst(GatewayConstants.SA_SAME_TOKEN));
            assertNull(ex.getRequest().getHeaders().getFirst(GatewayConstants.TX_XID));
            assertNull(ex.getRequest().getHeaders().getFirst(GatewayConstants.X_TRAFFIC_LANE));
            assertNull(ex.getRequest().getHeaders().getFirst(GatewayConstants.X_TRAFFIC_RULE));
            assertEquals("keep-me", ex.getRequest().getHeaders().getFirst("Custom-Header"));
            return Mono.empty();
        };

        filter.filter(exchange, chain).block();
    }

    @Test
    @DisplayName("当 tenantProperties.allowHeader=true 时放行 X-Tenant-Id 供下游租户过滤器消费")
    void testAllowTenantHeaderWhenConfigured() {
        AtengGatewaySecurityProperties securityProperties = new AtengGatewaySecurityProperties();
        AtengGatewayTenantProperties tenantProperties = new AtengGatewayTenantProperties();
        tenantProperties.setAllowHeader(true);

        GatewayHeaderSanitizeFilter filter = new GatewayHeaderSanitizeFilter(securityProperties, tenantProperties);

        MockServerHttpRequest request = MockServerHttpRequest.get("/api/test")
                .header(GatewayConstants.X_USER_ID, "forged-user-1")
                .header(GatewayConstants.X_TENANT_ID, "public-tenant-100")
                .header(GatewayConstants.SAME_TOKEN, "forged-token-1")
                .build();
        MockServerWebExchange exchange = MockServerWebExchange.from(request);

        GatewayFilterChain chain = ex -> {
            assertNull(ex.getRequest().getHeaders().getFirst(GatewayConstants.X_USER_ID));
            assertEquals("public-tenant-100", ex.getRequest().getHeaders().getFirst(GatewayConstants.X_TENANT_ID));
            assertNull(ex.getRequest().getHeaders().getFirst(GatewayConstants.SAME_TOKEN));
            return Mono.empty();
        };

        filter.filter(exchange, chain).block();
    }

    @Test
    @DisplayName("开启 allowSuperAdminSwitch 且 allowHeader=false 时暂存目标租户至属性并仍物理剥离 X-Tenant-Id")
    void testCaptureRequestedTenantBeforeSanitizingWhenSuperAdminSwitchEnabled() {
        AtengGatewaySecurityProperties securityProperties = new AtengGatewaySecurityProperties();
        AtengGatewayTenantProperties tenantProperties = new AtengGatewayTenantProperties();
        tenantProperties.setAllowHeader(false);
        tenantProperties.setAllowSuperAdminSwitch(true);

        GatewayHeaderSanitizeFilter filter = new GatewayHeaderSanitizeFilter(securityProperties, tenantProperties);

        MockServerHttpRequest request = MockServerHttpRequest.get("/api/admin/orders")
                .header(GatewayConstants.X_TENANT_ID, "target-tenant-888")
                .header(GatewayConstants.X_USER_ID, "forged-user")
                .build();
        MockServerWebExchange exchange = MockServerWebExchange.from(request);

        GatewayFilterChain chain = ex -> {
            assertNull(ex.getRequest().getHeaders().getFirst(GatewayConstants.X_TENANT_ID));
            assertNull(ex.getRequest().getHeaders().getFirst(GatewayConstants.X_USER_ID));
            assertEquals("target-tenant-888", ex.getAttribute(GatewayConstants.ATTR_REQUESTED_TENANT_ID));
            return Mono.empty();
        };

        filter.filter(exchange, chain).block();
    }

    @Test
    @DisplayName("开启开放签名透传时先洗后注：剥离外部伪造的受信应用与扩展头，同时保留入站签名凭据头")
    void testSanitizeSignTrustedHeadersWithoutStrippingInboundCredentials() {
        AtengGatewaySecurityProperties securityProperties = new AtengGatewaySecurityProperties();
        AtengGatewayTenantProperties tenantProperties = new AtengGatewayTenantProperties();
        AtengGatewaySignProperties signProperties = new AtengGatewaySignProperties();
        signProperties.setEnabled(true);
        signProperties.setHeaderAppId("X-Open-App");
        signProperties.setHeaderTimestamp("X-Open-Ts");
        signProperties.setHeaderNonce("X-Open-Nonce");
        signProperties.setHeaderSignature("X-Open-Sig");
        signProperties.setTrustedAppIdHeader(GatewayConstants.X_SIGN_APP_ID);
        signProperties.setTrustedTenantIdHeader("X-Open-Tenant");
        signProperties.setTrustedHeaders(java.util.List.of("X-Partner-Tier", "X-Open-App"));

        GatewayHeaderSanitizeFilter filter = new GatewayHeaderSanitizeFilter(
                securityProperties, tenantProperties, signProperties);

        MockServerHttpRequest request = MockServerHttpRequest.get("/api/open/orders")
                .header("X-Open-App", "real-app-01")
                .header("X-Open-Ts", "1700000000000")
                .header("X-Open-Nonce", "nonce-1")
                .header("X-Open-Sig", "sig-1")
                .header(GatewayConstants.X_SIGN_APP_ID, "forged-app")
                .header("X-Open-Tenant", "forged-open-tenant")
                .header("X-Partner-Tier", "FORGED_VIP")
                .header(GatewayConstants.X_TENANT_ID, "forged-tenant")
                .build();
        MockServerWebExchange exchange = MockServerWebExchange.from(request);

        GatewayFilterChain chain = ex -> {
            assertEquals("real-app-01", ex.getRequest().getHeaders().getFirst("X-Open-App"));
            assertEquals("1700000000000", ex.getRequest().getHeaders().getFirst("X-Open-Ts"));
            assertEquals("nonce-1", ex.getRequest().getHeaders().getFirst("X-Open-Nonce"));
            assertEquals("sig-1", ex.getRequest().getHeaders().getFirst("X-Open-Sig"));
            assertNull(ex.getRequest().getHeaders().getFirst(GatewayConstants.X_SIGN_APP_ID));
            assertNull(ex.getRequest().getHeaders().getFirst("X-Open-Tenant"));
            assertNull(ex.getRequest().getHeaders().getFirst("X-Partner-Tier"));
            assertNull(ex.getRequest().getHeaders().getFirst(GatewayConstants.X_TENANT_ID));
            return Mono.empty();
        };

        filter.filter(exchange, chain).block();
    }

    @Test
    @DisplayName("allowHeaderPaths 仅在 tenant.enabled=true 时免剥离租户头，未命中路径或关闭租户过滤器时仍物理剥离")
    void testAllowHeaderPathsPreserveOnlyWhenTenantFilterEnabled() {
        AtengGatewaySecurityProperties securityProperties = new AtengGatewaySecurityProperties();
        AtengGatewayTenantProperties tenantProperties = new AtengGatewayTenantProperties();
        tenantProperties.setEnabled(true);
        tenantProperties.setAllowHeader(false);
        tenantProperties.setAllowHeaderPaths(List.of("/app/**"));

        GatewayHeaderSanitizeFilter filter = new GatewayHeaderSanitizeFilter(securityProperties, tenantProperties);

        // 1. 命中 allowHeaderPaths -> 仅放行 X-Tenant-Id，其他敏感头照常剥离
        MockServerWebExchange appExchange = MockServerWebExchange.from(
                MockServerHttpRequest.get("/app/catalog")
                        .header(GatewayConstants.X_TENANT_ID, "1001")
                        .header(GatewayConstants.X_USER_ID, "forged-user")
                        .header(GatewayConstants.SAME_TOKEN, "forged-same")
                        .build());
        filter.filter(appExchange, ex -> {
            assertEquals("1001", ex.getRequest().getHeaders().getFirst(GatewayConstants.X_TENANT_ID));
            assertNull(ex.getRequest().getHeaders().getFirst(GatewayConstants.X_USER_ID));
            assertNull(ex.getRequest().getHeaders().getFirst(GatewayConstants.SAME_TOKEN));
            return Mono.empty();
        }).block();

        // 2. 未命中 allowHeaderPaths -> 物理剥离 X-Tenant-Id
        MockServerWebExchange adminExchange = MockServerWebExchange.from(
                MockServerHttpRequest.get("/admin/auth/login")
                        .header(GatewayConstants.X_TENANT_ID, "1001")
                        .build());
        filter.filter(adminExchange, ex -> {
            assertNull(ex.getRequest().getHeaders().getFirst(GatewayConstants.X_TENANT_ID));
            return Mono.empty();
        }).block();

        // 3. tenant.enabled=false -> 禁用租户过滤器时 allowHeaderPaths 不免剥离，防未校验头裸透下游
        tenantProperties.setEnabled(false);
        MockServerWebExchange disabledExchange = MockServerWebExchange.from(
                MockServerHttpRequest.get("/app/catalog")
                        .header(GatewayConstants.X_TENANT_ID, "1001")
                        .build());
        filter.filter(disabledExchange, ex -> {
            assertNull(ex.getRequest().getHeaders().getFirst(GatewayConstants.X_TENANT_ID));
            return Mono.empty();
        }).block();

        // 4. 向后兼容：allowHeader=true 且 tenant.enabled=false 时仍保持既有免剥离行为
        tenantProperties.setAllowHeader(true);
        MockServerWebExchange legacyGlobalExchange = MockServerWebExchange.from(
                MockServerHttpRequest.get("/admin/auth/login")
                        .header(GatewayConstants.X_TENANT_ID, "1001")
                        .build());
        filter.filter(legacyGlobalExchange, ex -> {
            assertEquals("1001", ex.getRequest().getHeaders().getFirst(GatewayConstants.X_TENANT_ID));
            return Mono.empty();
        }).block();
    }
}
