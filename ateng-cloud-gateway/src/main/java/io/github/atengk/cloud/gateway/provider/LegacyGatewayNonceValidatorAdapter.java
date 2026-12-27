package io.github.atengk.cloud.gateway.provider;

import io.github.atengk.cloud.gateway.spi.GatewayNonceValidator;
import io.github.atengk.cloud.gateway.spi.ReactiveGatewayNonceValidator;
import org.springframework.util.StringUtils;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.time.Duration;
import java.util.Objects;

/**
 * 旧版同步 {@link GatewayNonceValidator} 向 {@link ReactiveGatewayNonceValidator} 的兼容适配器
 *
 * <p>按 {@code appId} 命名空间隔离防重放键，并将同步 SPI 调度至有界弹性调度器（{@link Schedulers#boundedElastic()}）
 * 施加有界操作超时，防止自定义阻塞式 {@link GatewayNonceValidator} 实现占满 Netty EventLoop 线程或引发跨应用碰撞。</p>
 *
 * @author Ateng
 * @since 2026-11-27
 */
public class LegacyGatewayNonceValidatorAdapter implements ReactiveGatewayNonceValidator {

    private static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(3);

    private final GatewayNonceValidator delegate;
    private final Duration operationTimeout;

    public LegacyGatewayNonceValidatorAdapter(GatewayNonceValidator delegate) {
        this(delegate, DEFAULT_TIMEOUT);
    }

    public LegacyGatewayNonceValidatorAdapter(GatewayNonceValidator delegate, Duration operationTimeout) {
        this.delegate = Objects.requireNonNull(delegate, "GatewayNonceValidator 不能为空");
        this.operationTimeout = (operationTimeout != null && !operationTimeout.isNegative() && !operationTimeout.isZero())
                ? operationTimeout
                : DEFAULT_TIMEOUT;
    }

    @Override
    public Mono<Boolean> validateAndStore(String appId, String nonce, Duration ttl) {
        if (!StringUtils.hasText(nonce)) {
            return Mono.just(false);
        }
        String namespacedKey = RedisReactiveGatewayNonceValidator.buildNamespacedNonceKey(appId, nonce);
        return Mono.fromCallable(() -> delegate.validateAndStore(namespacedKey, ttl))
                .subscribeOn(Schedulers.boundedElastic())
                .timeout(operationTimeout);
    }
}
