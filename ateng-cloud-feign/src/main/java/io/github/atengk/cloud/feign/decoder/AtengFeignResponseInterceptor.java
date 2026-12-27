package io.github.atengk.cloud.feign.decoder;

import feign.InvocationContext;
import feign.ResponseInterceptor;
import feign.codec.DecodeException;
import io.github.atengk.boot.core.exception.BusinessException;

/**
 * Feign 响应阶段受管业务异常前置剥壳拦截器
 * <p>
 * 在响应解码链出口（进入 {@code SentinelInvocationHandler} 与各类自定义 {@code FallbackFactory} 之前），
 * 提前将 {@link DecodeException} 内嵌的 {@link BusinessException} 剥离还原为原始受管业务异常，
 * 使无论是原生 Feign 代理、{@code AtengFallbackFactory} 还是业务侧自定义 {@code FallbackFactory} 均能直接捕获真实业务异常。
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class AtengFeignResponseInterceptor implements ResponseInterceptor {

    @Override
    public Object intercept(InvocationContext invocationContext, Chain chain) throws Exception {
        try {
            return chain.next(invocationContext);
        } catch (DecodeException ex) {
            if (ex.getCause() instanceof BusinessException businessException) {
                throw businessException;
            }
            throw ex;
        }
    }
}
