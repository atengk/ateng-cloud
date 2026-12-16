package io.github.atengk.cloud.sample.gateway.controller;

import io.github.atengk.boot.core.model.Result;
import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import io.github.atengk.cloud.sample.gateway.model.SecureCheckoutDTO;
import io.github.atengk.cloud.sample.gateway.model.SecureCheckoutVO;
import io.github.atengk.cloud.sample.gateway.model.SpaProfileVO;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * 网关边缘 API 混合加解密与 Encrypt-then-Sign 端到端示例控制器（纯响应式）
 *
 * @author Ateng
 * @since 2026-11-27
 */
@RestController
@RequestMapping("/sample/cloud/gateway/crypto")
public class GatewayCryptoController {

    /**
     * 敏感结算接口（测试入站解密、加密头剥离与出站加密回签）
     *
     * @param bodyMono 解密后的请求 DTO
     * @param request  响应式请求对象
     * @return 加密前明文业务视图（网关在出站阶段按策略加密）
     */
    @PostMapping("/checkout")
    public Mono<Result<SecureCheckoutVO>> checkout(
            @RequestBody Mono<SecureCheckoutDTO> bodyMono,
            ServerHttpRequest request) {
        String appId = request.getHeaders().getFirst(GatewayConstants.X_APP_ID);
        boolean encryptHeaderVisible = request.getHeaders().containsKey(GatewayConstants.X_ENCRYPT_KEY)
                || request.getHeaders().containsKey(GatewayConstants.X_ENCRYPT_IV);
        return bodyMono.map(dto -> Result.success(new SecureCheckoutVO(
                dto.getOrderNo(),
                dto.getAmountCents(),
                appId,
                encryptHeaderVisible,
                "CHECKOUT_ACCEPTED"
        )));
    }

    /**
     * 浏览器 SPA 无静态私钥加密模式 GET 查询接口（通过请求头一次性会话密钥握手）
     *
     * @return 明文响应视图（由网关复用请求解封会话密钥并生成新随机 IV 加密）
     */
    @GetMapping("/spa/profile")
    public Mono<Result<SpaProfileVO>> spaProfile() {
        return Mono.just(Result.success(new SpaProfileVO(
                "Ateng-Architect",
                "138****8888",
                "SPA_SESSION_CRYPTO"
        )));
    }

    /**
     * SSE 流式接口放行验证（自动跳过整包加解密避免阻塞长连接流）
     *
     * @return SSE 事件流
     */
    @GetMapping(value = "/stream/events", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<ServerSentEvent<String>> streamEvents() {
        return Flux.just(
                ServerSentEvent.<String>builder().id("1").data("crypto-sse-bypass-1").build(),
                ServerSentEvent.<String>builder().id("2").data("crypto-sse-bypass-2").build()
        );
    }

    /**
     * POST SSE 流式对话场景放行与 JSON 错误回落验证
     *
     * @param bodyMono 可选请求体 DTO（解密后透传）
     * @return SSE 事件流或 429 JSON 错误
     */
    @PostMapping(value = "/stream/events")
    public Mono<ResponseEntity<Object>> postStreamEvents(
            @RequestBody(required = false) Mono<SecureCheckoutDTO> bodyMono) {
        Mono<SecureCheckoutDTO> safeBody = bodyMono != null ? bodyMono : Mono.empty();
        return safeBody
                .defaultIfEmpty(new SecureCheckoutDTO("CHAT-DEFAULT", 0L, null))
                .map(dto -> {
                    if ("BLOCK_429".equals(dto.getOrderNo())) {
                        return ResponseEntity.status(HttpStatus.TOO_MANY_REQUESTS)
                                .contentType(MediaType.APPLICATION_JSON)
                                .body(Result.fail(429, "触发流式对话限流"));
                    }
                    String tag = dto.getOrderNo() != null ? dto.getOrderNo() : "CHAT-DEFAULT";
                    Flux<ServerSentEvent<String>> events = Flux.just(
                            ServerSentEvent.<String>builder().id("1").data("post-sse-" + tag + "-1").build(),
                            ServerSentEvent.<String>builder().id("2").data("post-sse-" + tag + "-2").build()
                    );
                    return ResponseEntity.ok()
                            .contentType(MediaType.TEXT_EVENT_STREAM)
                            .body(events);
                });
    }

    /**
     * 内联静态图片预览放行验证（Content-Disposition: inline + image/png 自动零缓冲透传）
     *
     * @return PNG 示例字节流
     */
    @GetMapping(value = "/preview/image", produces = MediaType.IMAGE_PNG_VALUE)
    public Mono<ResponseEntity<byte[]>> previewImage() {
        byte[] pngSignature = new byte[]{(byte) 0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A};
        return Mono.just(ResponseEntity.ok()
                .contentType(MediaType.IMAGE_PNG)
                .header(HttpHeaders.CONTENT_DISPOSITION, "inline; filename=\"preview.png\"")
                .body(pngSignature));
    }
}
