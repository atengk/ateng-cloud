package io.github.atengk.cloud.sample.gateway.controller;

import io.github.atengk.boot.core.model.Result;
import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.http.server.reactive.ServerHttpResponse;
import org.springframework.util.MultiValueMap;
import org.springframework.util.StringUtils;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 响应式网关标准开放协议（OIDC Discovery / OAuth2 Token & UserInfo）体验与校验控制器
 *
 * @author Ateng
 * @since 2026-12-14
 */
@RestController
@RequestMapping("/sample/cloud/gateway/protocol")
public class GatewayOpenProtocolController {

    /**
     * OIDC 公开只读发现端点（故意写入 Allow-Credentials: true 以验证网关公开只读护栏主动剥离）
     *
     * @param response 响应式 HTTP 响应
     * @return 标准 OIDC Discovery 元数据 JSON
     */
    @GetMapping(value = "/well-known/openid-configuration", produces = MediaType.APPLICATION_JSON_VALUE)
    public Mono<ResponseEntity<Map<String, Object>>> openidConfiguration(ServerHttpResponse response) {
        response.getHeaders().set(HttpHeaders.ACCESS_CONTROL_ALLOW_CREDENTIALS, "true");
        Map<String, Object> metadata = new LinkedHashMap<>();
        metadata.put("issuer", "https://auth.example.com");
        metadata.put("token_endpoint", "https://auth.example.com/oauth2/token");
        metadata.put("userinfo_endpoint", "https://auth.example.com/oauth2/userinfo");
        metadata.put("grant_types_supported", List.of("authorization_code", "refresh_token"));
        return Mono.just(ResponseEntity.ok(metadata));
    }

    /**
     * OAuth 2.0 令牌端点（读取 application/x-www-form-urlencoded 表单参数，支持 RFC 6749 400 错误体直通）
     *
     * @param exchange 响应式 HTTP 上下文
     * @return 令牌签发视图或标准 RFC 6749 400 错误载荷
     */
    @PostMapping(value = "/oauth2/token", consumes = MediaType.APPLICATION_FORM_URLENCODED_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    public Mono<ResponseEntity<?>> issueToken(ServerWebExchange exchange) {
        ServerHttpRequest request = exchange.getRequest();
        return exchange.getFormData().map(formData -> {
            String grantType = firstParam(formData, "grant_type");
            if ("invalid_grant".equals(grantType)) {
                Map<String, Object> oauthError = new LinkedHashMap<>();
                oauthError.put("error", "invalid_grant");
                oauthError.put("error_description", "authorization code expired");
                return ResponseEntity.badRequest().body(oauthError);
            }

            Map<String, Object> payload = new LinkedHashMap<>();
            payload.put("grantType", grantType);
            payload.put("clientId", firstParam(formData, "client_id"));
            payload.put("code", firstParam(formData, "code"));
            payload.put("authorization", request.getHeaders().getFirst(HttpHeaders.AUTHORIZATION));
            payload.put("sameTokenPresent", StringUtils.hasText(request.getHeaders().getFirst(GatewayConstants.SAME_TOKEN)));
            payload.put("userIdHeader", request.getHeaders().getFirst(GatewayConstants.X_USER_ID));
            payload.put("tenantIdHeader", request.getHeaders().getFirst(GatewayConstants.X_TENANT_ID));
            return ResponseEntity.ok(Result.success(payload));
        });
    }

    /**
     * OAuth 2.0 UserInfo 端点（回显 Authorization 与网关 Same-Token 状态，验证不泄漏操作员主会话身份）
     *
     * @param request 响应式入站请求
     * @return 用户信息与安全标头校验视图
     */
    @GetMapping(value = "/oauth2/userinfo", produces = MediaType.APPLICATION_JSON_VALUE)
    public Mono<Result<Map<String, Object>>> userinfo(ServerHttpRequest request) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("sub", "oauth-client-subject");
        payload.put("authorization", request.getHeaders().getFirst(HttpHeaders.AUTHORIZATION));
        payload.put("sameTokenPresent", StringUtils.hasText(request.getHeaders().getFirst(GatewayConstants.SAME_TOKEN)));
        payload.put("userIdHeader", request.getHeaders().getFirst(GatewayConstants.X_USER_ID));
        payload.put("tenantIdHeader", request.getHeaders().getFirst(GatewayConstants.X_TENANT_ID));
        return Mono.just(Result.success(payload));
    }

    private static String firstParam(MultiValueMap<String, String> formData, String key) {
        return formData != null ? formData.getFirst(key) : null;
    }
}
