package io.github.atengk.cloud.dubbo.spi;

import org.springframework.lang.Nullable;

/**
 * Dubbo 零信任内网防穿透 Same-Token 凭据提供器 SPI
 * <p>
 * 默认由 {@link SaTokenDubboSameTokenProvider} 桥接 Sa-Token {@code SaSameUtil} 实现；
 * 业务侧可通过声明自定义 Spring Bean 覆盖默认实现，接入企业统一内部签名或短期票据体系。
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public interface DubboSameTokenProvider {

    /**
     * 获取当前进程向内部下游微服务发起 RPC 调用时携带的受信 Same-Token 凭据
     *
     * @return 有效凭据字符串，无可用凭据时返回 {@code null}
     */
    @Nullable
    String getSameToken();

    /**
     * 校验服务端入站 RPC 请求携带的 Same-Token 凭据是否合法有效
     *
     * @param token 入站请求携带的凭据值
     * @return 合法返回 {@code true}，无效或过期返回 {@code false}
     */
    boolean isValidSameToken(String token);
}
