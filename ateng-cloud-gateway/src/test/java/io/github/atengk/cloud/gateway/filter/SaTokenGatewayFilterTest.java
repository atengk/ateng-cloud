package io.github.atengk.cloud.gateway.filter;

import cn.dev33.satoken.SaManager;
import cn.dev33.satoken.context.SaTokenContext;
import cn.dev33.satoken.dao.SaTokenDaoDefaultImpl;
import cn.dev33.satoken.reactor.context.SaReactorSyncHolder;
import cn.dev33.satoken.reactor.spring.SaTokenContextForSpringReactor;
import cn.dev33.satoken.reactor.spring.SaTokenContextRegister;
import cn.dev33.satoken.same.SaSameUtil;
import cn.dev33.satoken.session.SaSession;
import cn.dev33.satoken.stp.StpLogic;
import cn.dev33.satoken.stp.StpUtil;
import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import io.github.atengk.cloud.gateway.model.GatewayWsTicketPrincipal;
import io.github.atengk.cloud.gateway.properties.AtengGatewaySecurityProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewayTenantProperties;
import io.github.atengk.cloud.gateway.spi.ReactiveGatewayWsTicketResolver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.http.HttpCookie;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.net.URI;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Sa-Token 网关集中鉴权与 Same-Token 开关单元测试
 *
 * @author Ateng
 * @since 2026-11-12
 */
@DisplayName("SaTokenGatewayFilter 单元测试")
class SaTokenGatewayFilterTest {

    private SaTokenContext previousContext;

    @AfterEach
    void cleanupSaContext() {
        SaReactorSyncHolder.clearContext();
        SaManager.removeStpLogic("admin");
        SaManager.removeStpLogic("member");
        SaManager.removeStpLogic("vip");
        if (previousContext != null) {
            SaManager.setSaTokenContext(previousContext);
            previousContext = null;
        }
    }

    @Test
    @DisplayName("多账号路由映射支持 satoken-admin 与最具体路径优先且跨体系绝不回退")
    void testMultiAccountLoginTypeRoutingAndStrictIsolation() {
        setupRealReactorSaContext();
        AtengGatewaySecurityProperties properties = new AtengGatewaySecurityProperties();
        properties.setSameTokenEnabled(false);
        // 故意先写宽泛路径 /admin/**，再写更具体路径 /admin/vip/**，验证最具体模式优先仲裁
        Map<String, List<String>> mappings = new LinkedHashMap<>();
        mappings.put("admin", List.of("/admin/**"));
        mappings.put("vip", List.of("/admin/vip/**"));
        mappings.put("member", List.of("/app/**"));
        properties.setLoginTypeMappings(mappings);
        properties.setExcludePaths(List.of("/admin/public/**"));

        SaTokenGatewayFilter filter = new SaTokenGatewayFilter(properties);

        String adminToken = loginWithCustomLogic("admin", "9001", Map.of("tenantId", "t-admin"));
        String vipToken = loginWithCustomLogic("vip", "9002", Map.of("tenantId", "t-vip"));
        String defaultToken = loginWithDefaultStpUtil("1001", "t-default");

        // 1. /admin/users 命中 admin 体系，携带 satoken-admin 成功放行并注入身份
        ServerWebExchange adminExchange = executeFilterWithHeader(filter, "/admin/users", "satoken-admin", adminToken);
        assertEquals("9001", adminExchange.getRequest().getHeaders().getFirst(GatewayConstants.X_USER_ID));
        assertEquals("t-admin", adminExchange.getRequest().getHeaders().getFirst(GatewayConstants.X_TENANT_ID));
        assertEquals(Boolean.TRUE, adminExchange.getAttribute(GatewayConstants.ATTR_AUTHENTICATED));

        // 2. /admin/vip/orders 虽在 /admin/** 之后声明，仍因最具体模式优先命中 vip 体系
        ServerWebExchange vipExchange = executeFilterWithHeader(filter, "/admin/vip/orders", "satoken-vip", vipToken);
        assertEquals("9002", vipExchange.getRequest().getHeaders().getFirst(GatewayConstants.X_USER_ID));
        assertEquals("t-vip", vipExchange.getRequest().getHeaders().getFirst(GatewayConstants.X_TENANT_ID));

        // 3. 携带默认 satoken 访问 /admin/users 绝不回退至 login 体系，严格 401 阻断
        ResponseStatusException unauthorized = assertThrows(ResponseStatusException.class,
                () -> executeFilterWithHeader(filter, "/admin/users", "satoken", defaultToken));
        assertEquals(HttpStatus.UNAUTHORIZED, unauthorized.getStatusCode());

        // 4. 白名单路径 /admin/public/info 同样按解析出的 admin 体系同步已登录上下文
        ServerWebExchange whitelistAuthExchange = executeFilterWithHeader(filter, "/admin/public/info", "satoken-admin", adminToken);
        assertEquals("9001", whitelistAuthExchange.getRequest().getHeaders().getFirst(GatewayConstants.X_USER_ID));
        assertEquals("t-admin", whitelistAuthExchange.getRequest().getHeaders().getFirst(GatewayConstants.X_TENANT_ID));
        assertEquals(Boolean.TRUE, whitelistAuthExchange.getAttribute(GatewayConstants.ATTR_AUTHENTICATED));

        // 5. 白名单路径未登录时正常放行且不注入已认证标记
        ServerWebExchange whitelistAnonExchange = executeFilter(filter, "/admin/public/info");
        assertNull(whitelistAnonExchange.getRequest().getHeaders().getFirst(GatewayConstants.X_USER_ID));
        assertNull(whitelistAnonExchange.getAttribute(GatewayConstants.ATTR_AUTHENTICATED));
    }

    @Test
    @DisplayName("兼容 AccountSession 与 TokenSession 的 login_user JSON、RunAs 模拟态与复合主键防误拆")
    void testLoginUserSessionExtractionAndCompositeLoginIdUnpacking() {
        setupRealReactorSaContext();
        AtengGatewaySecurityProperties properties = new AtengGatewaySecurityProperties();
        properties.setSameTokenEnabled(false);
        properties.setLoginTypeMappings(Map.of("admin", List.of("/admin/**"), "member", List.of("/app/**")));
        SaTokenGatewayFilter filter = new SaTokenGatewayFilter(properties);

        // 场景 A: Account Session 存 login_user JSON + RunAs 模拟态 (switch_target_user_id)
        String adminJson = "{\"userId\":\"1001\",\"tenantId\":\"000000\"}";
        String adminToken = loginWithCustomLogic("admin", "000000_1001", Map.of(
                "login_user", adminJson,
                "switch_target_user_id", "ops-999"
        ));
        ServerWebExchange runAsExchange = executeFilterWithHeader(filter, "/admin/orders", "satoken-admin", adminToken);
        assertEquals("ops-999", runAsExchange.getRequest().getHeaders().getFirst(GatewayConstants.X_USER_ID));
        assertEquals("000000", runAsExchange.getRequest().getHeaders().getFirst(GatewayConstants.X_TENANT_ID));

        // 场景 B: TokenSession 兜底存 login_user JSON 且 userId 含下划线、无 tenantId 时不被拆解
        String memberJson = "{\"userId\":\"wx_2002\"}";
        String memberToken = loginWithTokenSession("member", "wx_2002", Map.of("login_user", memberJson));
        ServerWebExchange memberExchange = executeFilterWithHeader(filter, "/app/profile", "satoken-member", memberToken);
        assertEquals("wx_2002", memberExchange.getRequest().getHeaders().getFirst(GatewayConstants.X_USER_ID));
        assertNull(memberExchange.getRequest().getHeaders().getFirst(GatewayConstants.X_TENANT_ID));

        // 场景 C: 无 login_user 载荷时按首个下划线解包复合 loginId (000000_usr_99 -> tenant=000000, user=usr_99)
        String compositeOnlyToken = loginWithDefaultStpUtil("000000_usr_99", null);
        ServerWebExchange compositeExchange = executeFilterWithHeader(filter, "/api/orders", "satoken", compositeOnlyToken);
        assertEquals("usr_99", compositeExchange.getRequest().getHeaders().getFirst(GatewayConstants.X_USER_ID));
        assertEquals("000000", compositeExchange.getRequest().getHeaders().getFirst(GatewayConstants.X_TENANT_ID));

        // 场景 D: 禁用 compositeLoginIdEnabled 时保留完整下划线 ID 不拆解
        AtengGatewaySecurityProperties noSplitProps = new AtengGatewaySecurityProperties();
        noSplitProps.setSameTokenEnabled(false);
        noSplitProps.setCompositeLoginIdEnabled(false);
        SaTokenGatewayFilter noSplitFilter = new SaTokenGatewayFilter(noSplitProps);
        String rawUnderscoreToken = loginWithDefaultStpUtil("wx_8888", null);
        ServerWebExchange noSplitExchange = executeFilterWithHeader(noSplitFilter, "/api/orders", "satoken", rawUnderscoreToken);
        assertEquals("wx_8888", noSplitExchange.getRequest().getHeaders().getFirst(GatewayConstants.X_USER_ID));
        assertNull(noSplitExchange.getRequest().getHeaders().getFirst(GatewayConstants.X_TENANT_ID));

        // 场景 E: 畸形 login_user JSON 安全降级至复合主键解包，不抛出 500
        String malformedJsonToken = loginWithDefaultStpUtil("t-safe_3003", null);
        MockServerWebExchange tempEx = MockServerWebExchange.from(MockServerHttpRequest.get("/tmp").header("satoken", malformedJsonToken).build());
        SaReactorSyncHolder.setContext(tempEx, () -> StpUtil.getSession().set("login_user", "{broken-json"));
        ServerWebExchange degradedExchange = executeFilterWithHeader(filter, "/api/orders", "satoken", malformedJsonToken);
        assertEquals("3003", degradedExchange.getRequest().getHeaders().getFirst(GatewayConstants.X_USER_ID));
        assertEquals("t-safe", degradedExchange.getRequest().getHeaders().getFirst(GatewayConstants.X_TENANT_ID));

        // 场景 F: login_user 以 Map 对象形式存储在 TokenSession，且 TokenSession 携带 switch_target_user_id
        String mapToken = loginWithTokenSession("member", "4004", Map.of(
                "login_user", Map.of("userId", "4004", "tenantId", "t-map"),
                "switch_target_user_id", "proxy-4004"
        ));
        ServerWebExchange mapExchange = executeFilterWithHeader(filter, "/app/orders", "satoken-member", mapToken);
        assertEquals("proxy-4004", mapExchange.getRequest().getHeaders().getFirst(GatewayConstants.X_USER_ID));
        assertEquals("t-map", mapExchange.getRequest().getHeaders().getFirst(GatewayConstants.X_TENANT_ID));
    }

    @Test
    @DisplayName("JWT extra 租户标识优先级高于 Session 且支持默认体系回退")
    void testJwtExtraTenantPriority() {
        AtengGatewaySecurityProperties properties = new AtengGatewaySecurityProperties();
        properties.setSameTokenEnabled(false);
        SaTokenGatewayFilter filter = new SaTokenGatewayFilter(properties);

        try (MockedStatic<SaReactorSyncHolder> ctxMock = Mockito.mockStatic(SaReactorSyncHolder.class);
             MockedStatic<StpUtil> stpMock = Mockito.mockStatic(StpUtil.class)) {
            mockLoggedInUser(stpMock, "10086", "session-tenant");
            stpMock.when(() -> StpUtil.getExtra("tenantId")).thenReturn("jwt-extra-tenant");

            ServerWebExchange exchange = executeFilter(filter, "/api/orders");
            assertEquals("10086", exchange.getRequest().getHeaders().getFirst(GatewayConstants.X_USER_ID));
            assertEquals("jwt-extra-tenant", exchange.getRequest().getHeaders().getFirst(GatewayConstants.X_TENANT_ID));
            ctxMock.verify(SaReactorSyncHolder::clearContext);
        }
    }

    @Test
    @DisplayName("开启 sameTokenEnabled(默认) 时向已登录请求注入 Same-Token 标头")
    void testSameTokenInjectedWhenEnabled() {
        AtengGatewaySecurityProperties properties = new AtengGatewaySecurityProperties();
        properties.setExcludePaths(List.of("/api/public/**"));
        SaTokenGatewayFilter filter = new SaTokenGatewayFilter(properties);

        try (MockedStatic<SaReactorSyncHolder> ctxMock = Mockito.mockStatic(SaReactorSyncHolder.class);
             MockedStatic<StpUtil> stpMock = Mockito.mockStatic(StpUtil.class);
             MockedStatic<SaSameUtil> sameMock = Mockito.mockStatic(SaSameUtil.class)) {
            mockLoggedInUser(stpMock, "10086", "t-100");
            sameMock.when(SaSameUtil::getToken).thenReturn("mock-same-token");

            ServerWebExchange downstream = executeFilter(filter, "/api/orders");

            assertNotNull(downstream);
            assertEquals("10086", downstream.getRequest().getHeaders().getFirst(GatewayConstants.X_USER_ID));
            assertEquals("t-100", downstream.getRequest().getHeaders().getFirst(GatewayConstants.X_TENANT_ID));
            assertEquals("mock-same-token", downstream.getRequest().getHeaders().getFirst(GatewayConstants.SAME_TOKEN));
            assertEquals("mock-same-token", downstream.getRequest().getHeaders().getFirst(GatewayConstants.SAME_TOKEN_UPPER));
            assertEquals("mock-same-token", downstream.getRequest().getHeaders().getFirst(GatewayConstants.SA_SAME_TOKEN));
            ctxMock.verify(SaReactorSyncHolder::clearContext);
        }
    }

    @Test
    @DisplayName("开启 allowSuperAdminSwitch 时从 login_user 角色/权限与 StpLogic 识别超管身份")
    void testSuperAdminExtractionFromLoginUserAndStpLogic() {
        setupRealReactorSaContext();
        AtengGatewaySecurityProperties secProps = new AtengGatewaySecurityProperties();
        secProps.setSameTokenEnabled(false);
        secProps.setLoginTypeMappings(Map.of("admin", List.of("/admin/**")));
        AtengGatewayTenantProperties tenantProps = new AtengGatewayTenantProperties();
        tenantProps.setAllowSuperAdminSwitch(true);
        tenantProps.setSuperAdminRoles(List.of("super_admin"));
        tenantProps.setSuperAdminPermissions(List.of("*:*:*"));

        SaTokenGatewayFilter filter = new SaTokenGatewayFilter(secProps, tenantProps);

        String superToken = loginWithCustomLogic("admin", "0_1", Map.of(
                "login_user", "{\"userId\":\"1\",\"tenantId\":\"0\",\"roles\":[\"super_admin\"]}"
        ));
        ServerWebExchange superExchange = executeFilterWithHeader(filter, "/admin/tenants", "satoken-admin", superToken);
        assertEquals(Boolean.TRUE, superExchange.getAttribute(GatewayConstants.ATTR_SUPER_ADMIN));

        String normalToken = loginWithCustomLogic("admin", "0_2", Map.of(
                "login_user", "{\"userId\":\"2\",\"tenantId\":\"0\",\"roles\":[\"operator\"],\"permissions\":[\"order:list\"]}"
        ));
        ServerWebExchange normalExchange = executeFilterWithHeader(filter, "/admin/tenants", "satoken-admin", normalToken);
        assertEquals(Boolean.FALSE, normalExchange.getAttribute(GatewayConstants.ATTR_SUPER_ADMIN));

        String wildcardPermToken = loginWithTokenSession("admin", "0_3", Map.of(
                "login_user", Map.of("userId", "3", "tenantId", "0", "permissions", List.of("*:*:*"))
        ));
        ServerWebExchange permExchange = executeFilterWithHeader(filter, "/admin/tenants", "satoken-admin", wildcardPermToken);
        assertEquals(Boolean.TRUE, permExchange.getAttribute(GatewayConstants.ATTR_SUPER_ADMIN));
    }

    @Test
    @DisplayName("anonymous-only-paths 默认空集合，命中时跳过主会话注入且仅签发 Same-Token，且优先级高于 exclude-paths 与 loginTypeMappings")
    void testAnonymousOnlyPathsBlocksSessionIdentityAndPreservesSameToken() {
        setupRealReactorSaContext();
        AtengGatewaySecurityProperties properties = new AtengGatewaySecurityProperties();
        assertTrue(properties.getAnonymousOnlyPaths().isEmpty(), "默认 anonymous-only-paths 应为空列表保证向后兼容");

        properties.setLoginTypeMappings(Map.of("admin", List.of("/admin/**")));
        properties.setExcludePaths(List.of("/api/public/**", "/admin/screen/**"));
        properties.setAnonymousOnlyPaths(List.of("/open/**", "/admin/screen/**"));
        SaTokenGatewayFilter filter = new SaTokenGatewayFilter(properties);

        String defaultToken = loginWithDefaultStpUtil("10086", "t-session-1");
        String adminToken = loginWithCustomLogic("admin", "9001", Map.of("tenantId", "t-admin"));

        try (MockedStatic<SaSameUtil> sameMock = Mockito.mockStatic(SaSameUtil.class)) {
            sameMock.when(SaSameUtil::getToken).thenReturn("mock-same-token-anon");

            // 1. 普通匿名请求命中 /open/screen -> 放行并注入 Same-Token，无任何用户/租户属性
            ServerWebExchange plainAnon = executeFilter(filter, "/open/screen");
            assertNotNull(plainAnon);
            assertNull(plainAnon.getRequest().getHeaders().getFirst(GatewayConstants.X_USER_ID));
            assertNull(plainAnon.getRequest().getHeaders().getFirst(GatewayConstants.X_TENANT_ID));
            assertNull(plainAnon.getAttribute(GatewayConstants.ATTR_AUTHENTICATED));
            assertEquals("mock-same-token-anon", plainAnon.getRequest().getHeaders().getFirst(GatewayConstants.SAME_TOKEN));
            assertEquals("mock-same-token-anon", plainAnon.getRequest().getHeaders().getFirst(GatewayConstants.SA_SAME_TOKEN));

            // 2. 携带有效主会话 Header + Cookie 访问 /open/report -> 禁止注入 X-User-Id/会话 X-Tenant-Id，但仍签发 Same-Token，且清理超管切换缓存属性
            AtomicReference<ServerWebExchange> capturedCookieEx = new AtomicReference<>();
            MockServerHttpRequest cookieAndHeaderReq = MockServerHttpRequest.get("/open/report")
                    .header("satoken", defaultToken)
                    .cookie(new HttpCookie("satoken", defaultToken))
                    .build();
            MockServerWebExchange exchangeWithAttrs = MockServerWebExchange.from(cookieAndHeaderReq);
            exchangeWithAttrs.getAttributes().put(GatewayConstants.ATTR_REQUESTED_TENANT_ID, "target-switch");
            filter.filter(exchangeWithAttrs, ex -> {
                capturedCookieEx.set(ex);
                return Mono.empty();
            }).block();

            ServerWebExchange downAnon = capturedCookieEx.get();
            assertNotNull(downAnon);
            assertNull(downAnon.getRequest().getHeaders().getFirst(GatewayConstants.X_USER_ID));
            assertNull(downAnon.getRequest().getHeaders().getFirst(GatewayConstants.X_TENANT_ID));
            assertNull(downAnon.getAttribute(GatewayConstants.ATTR_AUTHENTICATED));
            assertNull(downAnon.getAttribute(GatewayConstants.ATTR_USER_ID));
            assertNull(downAnon.getAttribute(GatewayConstants.ATTR_REQUESTED_TENANT_ID));
            assertEquals("mock-same-token-anon", downAnon.getRequest().getHeaders().getFirst(GatewayConstants.SAME_TOKEN));
            assertEquals("mock-same-token-anon", downAnon.getRequest().getHeaders().getFirst(GatewayConstants.SAME_TOKEN_UPPER));
            assertEquals("mock-same-token-anon", downAnon.getRequest().getHeaders().getFirst(GatewayConstants.SA_SAME_TOKEN));

            // 3. 当路径同时命中 anonymous-only-paths、exclude-paths 与 login-type-mappings (/admin/screen/**) 时，anonymous-only-paths 优先短路隔离 admin 会话
            ServerWebExchange precedenceEx = executeFilterWithHeader(filter, "/admin/screen/tv", "satoken-admin", adminToken);
            assertNull(precedenceEx.getRequest().getHeaders().getFirst(GatewayConstants.X_USER_ID));
            assertNull(precedenceEx.getRequest().getHeaders().getFirst(GatewayConstants.X_TENANT_ID));
            assertNull(precedenceEx.getAttribute(GatewayConstants.ATTR_AUTHENTICATED));
            assertEquals("mock-same-token-anon", precedenceEx.getRequest().getHeaders().getFirst(GatewayConstants.SAME_TOKEN));

            // 4. 命中仅在 exclude-paths 中的普通白名单 (/api/public/info) 仍 100% 兼容原有行为，同步已登录会话身份
            ServerWebExchange whitelistAuthEx = executeFilterWithHeader(filter, "/api/public/info", "satoken", defaultToken);
            assertEquals("10086", whitelistAuthEx.getRequest().getHeaders().getFirst(GatewayConstants.X_USER_ID));
            assertEquals("t-session-1", whitelistAuthEx.getRequest().getHeaders().getFirst(GatewayConstants.X_TENANT_ID));
            assertEquals(Boolean.TRUE, whitelistAuthEx.getAttribute(GatewayConstants.ATTR_AUTHENTICATED));

            // 5. 若上游签名过滤器已注入伙伴租户 ATTR_TENANT_ID，命中 anonymous-only-paths 时予以保留且仅屏蔽主会话身份
            AtomicReference<ServerWebExchange> capturedSignedEx = new AtomicReference<>();
            MockServerWebExchange signedEx = MockServerWebExchange.from(
                    MockServerHttpRequest.post("/open/partner/sync").header("satoken", defaultToken).build()
            );
            signedEx.getAttributes().put(GatewayConstants.ATTR_TENANT_ID, "tenant-open-88");
            filter.filter(signedEx, ex -> {
                capturedSignedEx.set(ex);
                return Mono.empty();
            }).block();
            assertEquals("tenant-open-88", capturedSignedEx.get().getAttribute(GatewayConstants.ATTR_TENANT_ID));
            assertNull(capturedSignedEx.get().getAttribute(GatewayConstants.ATTR_USER_ID));
            assertNull(capturedSignedEx.get().getRequest().getHeaders().getFirst(GatewayConstants.X_USER_ID));
            assertEquals("mock-same-token-anon", capturedSignedEx.get().getRequest().getHeaders().getFirst(GatewayConstants.SAME_TOKEN));
        }

        // 6. 关闭 same-token-enabled 时 anonymous-only-paths 不签发 Same-Token 也不提取会话身份
        properties.setSameTokenEnabled(false);
        try (MockedStatic<SaSameUtil> sameMock = Mockito.mockStatic(SaSameUtil.class)) {
            ServerWebExchange noSameTokenAnon = executeFilterWithHeader(filter, "/open/screen", "satoken", defaultToken);
            assertNull(noSameTokenAnon.getRequest().getHeaders().getFirst(GatewayConstants.X_USER_ID));
            assertNull(noSameTokenAnon.getRequest().getHeaders().getFirst(GatewayConstants.SAME_TOKEN));
            sameMock.verifyNoInteractions();
        }
    }

    @Test
    @DisplayName("关闭 sameTokenEnabled 时跳过 Same-Token 注入且保留用户与租户上下文传递")
    void testSameTokenSkippedWhenDisabled() {
        AtengGatewaySecurityProperties properties = new AtengGatewaySecurityProperties();
        properties.setSameTokenEnabled(false);
        properties.setExcludePaths(List.of("/api/public/**"));
        SaTokenGatewayFilter filter = new SaTokenGatewayFilter(properties);

        try (MockedStatic<SaReactorSyncHolder> ctxMock = Mockito.mockStatic(SaReactorSyncHolder.class);
             MockedStatic<StpUtil> stpMock = Mockito.mockStatic(StpUtil.class);
             MockedStatic<SaSameUtil> sameMock = Mockito.mockStatic(SaSameUtil.class)) {
            stpMock.when(StpUtil::isLogin).thenReturn(false);

            ServerWebExchange whitelistExchange = executeFilter(filter, "/api/public/ping");
            assertNotNull(whitelistExchange);
            assertNull(whitelistExchange.getRequest().getHeaders().getFirst(GatewayConstants.SAME_TOKEN));
            assertNull(whitelistExchange.getRequest().getHeaders().getFirst(GatewayConstants.SAME_TOKEN_UPPER));
            assertNull(whitelistExchange.getRequest().getHeaders().getFirst(GatewayConstants.SA_SAME_TOKEN));

            mockLoggedInUser(stpMock, "10086", "t-100");

            ServerWebExchange authExchange = executeFilter(filter, "/api/orders");
            assertNotNull(authExchange);
            assertEquals("10086", authExchange.getRequest().getHeaders().getFirst(GatewayConstants.X_USER_ID));
            assertEquals("t-100", authExchange.getRequest().getHeaders().getFirst(GatewayConstants.X_TENANT_ID));
            assertNull(authExchange.getRequest().getHeaders().getFirst(GatewayConstants.SAME_TOKEN));
            assertNull(authExchange.getRequest().getHeaders().getFirst(GatewayConstants.SAME_TOKEN_UPPER));
            assertNull(authExchange.getRequest().getHeaders().getFirst(GatewayConstants.SA_SAME_TOKEN));
            sameMock.verifyNoInteractions();
            ctxMock.verify(SaReactorSyncHolder::clearContext, Mockito.times(2));
        }
    }

    private void mockLoggedInUser(MockedStatic<StpUtil> stpMock, String userId, String tenantId) {
        stpMock.when(StpUtil::isLogin).thenReturn(true);
        stpMock.when(StpUtil::getLoginIdDefaultNull).thenReturn(userId);
        SaSession session = Mockito.mock(SaSession.class);
        Mockito.when(session.get("tenantId")).thenReturn(tenantId);
        stpMock.when(() -> StpUtil.getSession(false)).thenReturn(session);
    }

    private ServerWebExchange executeFilter(SaTokenGatewayFilter filter, String path) {
        AtomicReference<ServerWebExchange> captured = new AtomicReference<>();
        GatewayFilterChain chain = ex -> {
            captured.set(ex);
            return Mono.empty();
        };
        filter.filter(MockServerWebExchange.from(MockServerHttpRequest.get(path).build()), chain).block();
        return captured.get();
    }

    private ServerWebExchange executeFilterWithHeader(SaTokenGatewayFilter filter, String path, String headerName, String headerVal) {
        AtomicReference<ServerWebExchange> captured = new AtomicReference<>();
        GatewayFilterChain chain = ex -> {
            captured.set(ex);
            return Mono.empty();
        };
        MockServerHttpRequest request = MockServerHttpRequest.get(path)
                .header(headerName, headerVal)
                .build();
        filter.filter(MockServerWebExchange.from(request), chain).block();
        return captured.get();
    }

    private void setupRealReactorSaContext() {
        previousContext = SaManager.getSaTokenContext();
        new SaTokenContextRegister();
        SaManager.setSaTokenContext(new SaTokenContextForSpringReactor());
        SaManager.setSaTokenDao(new SaTokenDaoDefaultImpl());
    }

    private String loginWithTokenSession(String loginType, String loginId, Map<String, Object> tokenSessionAttrs) {
        StpLogic logic = SaTokenGatewayFilter.getOrCreateStpLogic(loginType);
        MockServerWebExchange exchange = MockServerWebExchange.from(MockServerHttpRequest.get("/login").build());
        return SaReactorSyncHolder.setContext(exchange, () -> {
            logic.login(loginId);
            if (tokenSessionAttrs != null && !tokenSessionAttrs.isEmpty()) {
                SaSession tokenSession = logic.getTokenSession();
                tokenSessionAttrs.forEach(tokenSession::set);
            }
            return logic.getTokenValue();
        });
    }

    private String loginWithCustomLogic(String loginType, String loginId, Map<String, Object> sessionAttrs) {
        StpLogic logic = SaTokenGatewayFilter.getOrCreateStpLogic(loginType);
        MockServerWebExchange exchange = MockServerWebExchange.from(MockServerHttpRequest.get("/login").build());
        return SaReactorSyncHolder.setContext(exchange, () -> {
            logic.login(loginId);
            if (sessionAttrs != null && !sessionAttrs.isEmpty()) {
                SaSession session = logic.getSession();
                sessionAttrs.forEach(session::set);
            }
            return logic.getTokenValue();
        });
    }

    private String loginWithDefaultStpUtil(String loginId, String tenantId) {
        MockServerWebExchange exchange = MockServerWebExchange.from(MockServerHttpRequest.get("/login").build());
        return SaReactorSyncHolder.setContext(exchange, () -> {
            StpUtil.login(loginId);
            if (tenantId != null) {
                StpUtil.getSession().set("tenantId", tenantId);
            }
            return StpUtil.getTokenValue();
        });
    }

    @Test
    @DisplayName("WS 握手一次性短票据还原身份并剥离 Query 参数及防重放")
    void testWsShortTicketAuthenticationAndSingleUseReplayBlock() {
        AtengGatewaySecurityProperties properties = new AtengGatewaySecurityProperties();
        properties.setSameTokenEnabled(false);
        properties.getWsTicket().setEnabled(true);
        properties.getWsTicket().setStripQueryParam(true);

        Map<String, GatewayWsTicketPrincipal> oneTimeTickets = new ConcurrentHashMap<>();
        oneTimeTickets.put("tk-valid-1", new GatewayWsTicketPrincipal("u-9527", "t-ws-01"));

        ReactiveGatewayWsTicketResolver resolver = (ex, ticket, loginType) -> {
            GatewayWsTicketPrincipal principal = oneTimeTickets.remove(ticket);
            return Mono.justOrEmpty(principal);
        };

        SaTokenGatewayFilter filter = new SaTokenGatewayFilter(properties, new AtengGatewayTenantProperties(), resolver);

        // 1. 首次合法握手：还原身份、锁定租户、剥离 ticket 参数并保留其余 Query 参数
        MockServerWebExchange firstExchange = MockServerWebExchange.from(
                MockServerHttpRequest.get("/ws/realtime?ticket=tk-valid-1&room=screen-a&lang=zh")
                        .header("Upgrade", "websocket")
                        .header("Connection", "Upgrade")
                        .header("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
                        .header("Sec-WebSocket-Version", "13")
                        .build());
        ServerWebExchange passedExchange = executeAndCaptureExchange(filter, firstExchange);
        assertEquals("u-9527", passedExchange.getRequest().getHeaders().getFirst(GatewayConstants.X_USER_ID));
        assertEquals("t-ws-01", passedExchange.getRequest().getHeaders().getFirst(GatewayConstants.X_TENANT_ID));
        assertEquals(Boolean.TRUE, passedExchange.getAttribute(GatewayConstants.ATTR_AUTHENTICATED));
        assertEquals(Boolean.TRUE, passedExchange.getAttribute(GatewayConstants.ATTR_WS_TICKET_AUTHENTICATED));
        assertEquals(Boolean.TRUE, passedExchange.getAttribute(GatewayConstants.ATTR_TENANT_LOCKED));
        URI forwardedUri = passedExchange.getRequest().getURI();
        assertNull(passedExchange.getRequest().getQueryParams().getFirst("ticket"));
        assertEquals("room=screen-a&lang=zh", forwardedUri.getRawQuery());

        // 2. 重放同票据：已被核销销毁，严格阻断 401
        MockServerWebExchange replayExchange = MockServerWebExchange.from(
                MockServerHttpRequest.get("/ws/realtime?ticket=tk-valid-1&room=screen-a")
                        .header("Upgrade", "websocket")
                        .header("Connection", "Upgrade")
                        .header("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
                        .header("Sec-WebSocket-Version", "13")
                        .build());
        ResponseStatusException replayEx = assertThrows(ResponseStatusException.class,
                () -> executeAndCaptureExchange(filter, replayExchange));
        assertEquals(HttpStatus.UNAUTHORIZED, replayEx.getStatusCode());
    }

    @Test
    @DisplayName("WS 握手白名单路径若显式携带无效票据仍 Fail-Closed 且跨账号体系严禁越界")
    void testWsTicketFailClosedOnWhitelistAndCrossLoginTypeMismatch() {
        setupRealReactorSaContext();
        AtengGatewaySecurityProperties properties = new AtengGatewaySecurityProperties();
        properties.setSameTokenEnabled(false);
        properties.setExcludePaths(List.of("/ws/public/**"));
        Map<String, List<String>> mappings = new LinkedHashMap<>();
        mappings.put("admin", List.of("/ws/admin/**"));
        properties.setLoginTypeMappings(mappings);
        properties.getWsTicket().setEnabled(true);

        Map<String, GatewayWsTicketPrincipal> store = new ConcurrentHashMap<>();
        store.put("tk-member", new GatewayWsTicketPrincipal("m-100", "t-1", "member"));
        ReactiveGatewayWsTicketResolver resolver = (ex, ticket, lt) -> Mono.justOrEmpty(store.remove(ticket));

        SaTokenGatewayFilter filter = new SaTokenGatewayFilter(properties, new AtengGatewayTenantProperties(), resolver);

        // 1. 即使命中白名单路径，只要显式携带无效票据，必须 Fail-Closed 拒绝 401（绝不回退匿名放行）
        MockServerWebExchange invalidWhitelistWs = MockServerWebExchange.from(
                MockServerHttpRequest.get("/ws/public/stream?ws_ticket=invalid-tk")
                        .header("Upgrade", "WebSocket")
                        .header("Connection", "Upgrade")
                        .header("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
                        .header("Sec-WebSocket-Version", "13")
                        .build());
        ResponseStatusException ex1 = assertThrows(ResponseStatusException.class,
                () -> executeAndCaptureExchange(filter, invalidWhitelistWs));
        assertEquals(HttpStatus.UNAUTHORIZED, ex1.getStatusCode());

        // 2. 票据显式声明属于 member 体系，访问 /ws/admin/live（要求 admin 体系）必须阻断 401
        MockServerWebExchange crossTypeWs = MockServerWebExchange.from(
                MockServerHttpRequest.get("/ws/admin/live?ticket=tk-member")
                        .header("Upgrade", "websocket")
                        .header("Connection", "Upgrade")
                        .header("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
                        .header("Sec-WebSocket-Version", "13")
                        .build());
        ResponseStatusException ex2 = assertThrows(ResponseStatusException.class,
                () -> executeAndCaptureExchange(filter, crossTypeWs));
        assertEquals(HttpStatus.UNAUTHORIZED, ex2.getStatusCode());

        // 3. 白名单路径未携带任何票据参数时按原有白名单语义放行
        MockServerWebExchange cleanWhitelistWs = MockServerWebExchange.from(
                MockServerHttpRequest.get("/ws/public/stream")
                        .header("Upgrade", "websocket")
                        .header("Connection", "Upgrade")
                        .header("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
                        .header("Sec-WebSocket-Version", "13")
                        .build());
        ServerWebExchange passedWhitelist = executeAndCaptureExchange(filter, cleanWhitelistWs);
        assertNull(passedWhitelist.getAttribute(GatewayConstants.ATTR_WS_TICKET_AUTHENTICATED));
    }

    @Test
    @DisplayName("anonymous-only-paths 对 WS 票据保持最高隔离优先级并支持同步剥离协议 Bearer")
    void testAnonymousOnlyPathsSkipWsTicketExtractionButStripSubprotocolBearer() {
        AtengGatewaySecurityProperties properties = new AtengGatewaySecurityProperties();
        properties.setSameTokenEnabled(true);
        properties.setAnonymousOnlyPaths(List.of("/public/ws/**"));
        properties.getWsTicket().setEnabled(true);
        properties.setStripSubprotocolBearer(true);

        try (MockedStatic<SaSameUtil> mockedSame = Mockito.mockStatic(SaSameUtil.class)) {
            mockedSame.when(SaSameUtil::getToken).thenReturn("same-anon-ws");

            AtomicBoolean resolverInvoked = new AtomicBoolean(false);
            ReactiveGatewayWsTicketResolver resolver = (ex, ticket, lt) -> {
                resolverInvoked.set(true);
                return Mono.just(new GatewayWsTicketPrincipal("should-not-use", "t-bad"));
            };

            SaTokenGatewayFilter filter = new SaTokenGatewayFilter(properties, new AtengGatewayTenantProperties(), resolver);
            MockServerWebExchange exchange = MockServerWebExchange.from(
                    MockServerHttpRequest.get("/public/ws/notice?ticket=tk-999")
                            .header("Upgrade", "websocket")
                            .header("Connection", "Upgrade")
                            .header("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
                            .header("Sec-WebSocket-Version", "13")
                            .header(GatewayConstants.SEC_WEBSOCKET_PROTOCOL, "bearer, raw.jwt.secret, realtime.v1")
                            .build());
            exchange.getAttributes().put(GatewayConstants.ATTR_USER_ID, "stale-user");

            ServerWebExchange passed = executeAndCaptureExchange(filter, exchange);
            assertFalse(resolverInvoked.get(), "纯匿名通道禁止提取或核销 WS 票据");
            assertNull(passed.getRequest().getHeaders().getFirst(GatewayConstants.X_USER_ID));
            assertNull(passed.getAttribute(GatewayConstants.ATTR_USER_ID));
            assertNull(passed.getAttribute(GatewayConstants.ATTR_WS_TICKET_AUTHENTICATED));
            assertEquals("same-anon-ws", passed.getRequest().getHeaders().getFirst(GatewayConstants.SAME_TOKEN));
            assertEquals("bearer, realtime.v1",
                    passed.getRequest().getHeaders().getFirst(GatewayConstants.SEC_WEBSOCKET_PROTOCOL));
        }
    }

    @Test
    @DisplayName("Sec-WebSocket-Protocol 鉴权令牌多格式受控剥离并保留 RFC 6455 子协议与默认关闭态")
    void testStripSubprotocolBearerMultiFormatsAndOptInSwitch() {
        setupRealReactorSaContext();
        AtengGatewaySecurityProperties properties = new AtengGatewaySecurityProperties();
        properties.setSameTokenEnabled(false);
        properties.setExcludePaths(List.of("/ws/**"));
        properties.setStripSubprotocolBearer(true);

        SaTokenGatewayFilter enabledFilter = new SaTokenGatewayFilter(properties);

        // 格式 1："bearer, <token>, realtime.v1" -> 保留 "bearer" 与 "realtime.v1"
        MockServerWebExchange ex1 = MockServerWebExchange.from(
                MockServerHttpRequest.get("/ws/chat")
                        .header("Upgrade", "websocket")
                        .header("Connection", "Upgrade")
                        .header("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
                        .header("Sec-WebSocket-Version", "13")
                        .header(GatewayConstants.SEC_WEBSOCKET_PROTOCOL, "bearer, eyJhbGciOiJIUzI1NiJ9.payload.sig, realtime.v1")
                        .build());
        ServerWebExchange passed1 = executeAndCaptureExchange(enabledFilter, ex1);
        assertEquals("bearer, realtime.v1",
                passed1.getRequest().getHeaders().getFirst(GatewayConstants.SEC_WEBSOCKET_PROTOCOL));

        // 格式 2："Bearer <token>, custom.v2" -> 仅剩 "custom.v2"
        MockServerWebExchange ex2 = MockServerWebExchange.from(
                MockServerHttpRequest.get("/ws/chat")
                        .header("Upgrade", "websocket")
                        .header("Connection", "Upgrade")
                        .header("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
                        .header("Sec-WebSocket-Version", "13")
                        .header(GatewayConstants.SEC_WEBSOCKET_PROTOCOL, "Bearer eyJhbGciOiJIUzI1NiJ9.payload.sig, custom.v2")
                        .build());
        ServerWebExchange passed2 = executeAndCaptureExchange(enabledFilter, ex2);
        assertEquals("custom.v2",
                passed2.getRequest().getHeaders().getFirst(GatewayConstants.SEC_WEBSOCKET_PROTOCOL));

        // 格式 3：仅包含 "Bearer.<token>" -> 剥离后列表为空，整行移除请求头
        MockServerWebExchange ex3 = MockServerWebExchange.from(
                MockServerHttpRequest.get("/ws/chat")
                        .header("Upgrade", "websocket")
                        .header("Connection", "Upgrade")
                        .header("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
                        .header("Sec-WebSocket-Version", "13")
                        .header(GatewayConstants.SEC_WEBSOCKET_PROTOCOL, "Bearer.eyJtoken")
                        .build());
        ServerWebExchange passed3 = executeAndCaptureExchange(enabledFilter, ex3);
        assertFalse(passed3.getRequest().getHeaders().containsKey(GatewayConstants.SEC_WEBSOCKET_PROTOCOL));

        // 边界 4：非 GET Upgrade 请求（如普通 HTTP POST）或伪造单头 Upgrade: websocket 均不触发剥离
        MockServerWebExchange nonWsEx = MockServerWebExchange.from(
                MockServerHttpRequest.method(HttpMethod.POST, "/ws/chat")
                        .header("Upgrade", "websocket")
                        .header("Connection", "Upgrade")
                        .header("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
                        .header("Sec-WebSocket-Version", "13")
                        .header(GatewayConstants.SEC_WEBSOCKET_PROTOCOL, "Bearer.eyJtoken, realtime.v1")
                        .build());
        ServerWebExchange passedNonWs = executeAndCaptureExchange(enabledFilter, nonWsEx);
        assertEquals("Bearer.eyJtoken, realtime.v1",
                passedNonWs.getRequest().getHeaders().getFirst(GatewayConstants.SEC_WEBSOCKET_PROTOCOL));

        // 边界 5：默认 stripSubprotocolBearer=false 时不清洗任何元素
        AtengGatewaySecurityProperties disabledProps = new AtengGatewaySecurityProperties();
        disabledProps.setSameTokenEnabled(false);
        disabledProps.setExcludePaths(List.of("/ws/**"));
        assertFalse(disabledProps.isStripSubprotocolBearer());
        SaTokenGatewayFilter disabledFilter = new SaTokenGatewayFilter(disabledProps);
        MockServerWebExchange untouchedEx = MockServerWebExchange.from(
                MockServerHttpRequest.get("/ws/chat")
                        .header("Upgrade", "websocket")
                        .header("Connection", "Upgrade")
                        .header("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
                        .header("Sec-WebSocket-Version", "13")
                        .header(GatewayConstants.SEC_WEBSOCKET_PROTOCOL, "bearer, secret.token, realtime.v1")
                        .build());
        ServerWebExchange passedUntouched = executeAndCaptureExchange(disabledFilter, untouchedEx);
        assertEquals("bearer, secret.token, realtime.v1",
                passedUntouched.getRequest().getHeaders().getFirst(GatewayConstants.SEC_WEBSOCKET_PROTOCOL));
    }

    private ServerWebExchange executeAndCaptureExchange(SaTokenGatewayFilter filter, MockServerWebExchange exchange) {
        AtomicReference<ServerWebExchange> captured = new AtomicReference<>();
        GatewayFilterChain chain = ex -> {
            captured.set(ex);
            return Mono.empty();
        };
        filter.filter(exchange, chain).block();
        return captured.get();
    }
}
