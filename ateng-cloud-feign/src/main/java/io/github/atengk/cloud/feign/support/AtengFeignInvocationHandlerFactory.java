package io.github.atengk.cloud.feign.support;

import feign.Feign;
import feign.FeignException;
import feign.InvocationHandlerFactory;
import feign.Target;
import feign.codec.DecodeException;
import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.cloud.feign.properties.AtengFeignProperties;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.Map;

/**
 * Feign 动态代理调用异常治理工厂
 * <p>
 * 1. 始终剥离 {@link DecodeException} 内部承载的 {@link BusinessException} 直接向外抛出；
 * 2. 当开启 {@code ateng.cloud.feign.translate-network-exceptions=true} 时，
 * 将穿透重试器的 {@link feign.RetryableException} 与未转译 {@link FeignException}
 * 因果转译为携带原始异常作为 {@code cause} 的受管 {@link BusinessException}；
 * 默认保持原生 {@code RetryableException} 抛出以兼容下游熔断器统计；
 * 3. 完整维护 JDK 动态代理的 {@link Object#equals}、{@link Object#hashCode} 与 {@link Object#toString} 契约自反性。
 * </p>
 *
 * @author Ateng
 * @since 2026-11-12
 */
public class AtengFeignInvocationHandlerFactory implements InvocationHandlerFactory {

    private final InvocationHandlerFactory delegate = new InvocationHandlerFactory.Default();
    private final AtengFeignProperties properties;

    public AtengFeignInvocationHandlerFactory(AtengFeignProperties properties) {
        this.properties = properties;
    }

    @Override
    public InvocationHandler create(Target target, Map<Method, MethodHandler> dispatch) {
        InvocationHandler defaultHandler = delegate.create(target, dispatch);
        return new AtengFeignInvocationHandler(target, defaultHandler, properties);
    }

    /**
     * 统一执行 Feign 代理调用异常剥壳（{@link DecodeException} 还原为 {@link BusinessException}）
     * 与可选网络异常因果转译，供原生代理工厂与 SentinelFeign 兼容代理共用
     *
     * @param targetType Feign 接口类型（可为 {@code null}）
     * @param method     被调用方法
     * @param exception  捕获的 {@link FeignException}
     * @param properties Feign 配置属性
     * @return 处理后的受管异常或原异常
     */
    public static RuntimeException translateInvocationException(Class<?> targetType,
                                                               Method method,
                                                               FeignException exception,
                                                               AtengFeignProperties properties) {
        if (exception instanceof DecodeException && exception.getCause() instanceof BusinessException be) {
            return be;
        }
        if (properties != null && properties.isTranslateNetworkExceptions()) {
            return FeignErrorSupport.translateFeignException(formatMethodKey(targetType, method), exception);
        }
        return exception;
    }

    private static String formatMethodKey(Class<?> targetType, Method method) {
        if (targetType != null && method != null) {
            return Feign.configKey(targetType, method);
        }
        if (method != null) {
            return method.getDeclaringClass().getSimpleName() + "#" + method.getName() + "()";
        }
        return "unknown";
    }

    private static final class AtengFeignInvocationHandler implements InvocationHandler {

        private final Target<?> target;
        private final InvocationHandler defaultHandler;
        private final AtengFeignProperties properties;

        private AtengFeignInvocationHandler(Target<?> target,
                                            InvocationHandler defaultHandler,
                                            AtengFeignProperties properties) {
            this.target = target;
            this.defaultHandler = defaultHandler;
            this.properties = properties;
        }

        @Override
        public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
            if (method.getDeclaringClass() == Object.class) {
                return invokeObjectMethod(proxy, method, args);
            }
            try {
                return defaultHandler.invoke(proxy, method, args);
            } catch (FeignException e) {
                throw translateInvocationException(target != null ? target.type() : null, method, e, properties);
            }
        }

        private Object invokeObjectMethod(Object proxy, Method method, Object[] args) throws Throwable {
            String name = method.getName();
            if ("equals".equals(name) && args != null && args.length == 1) {
                Object other = args[0];
                if (other == proxy) {
                    return true;
                }
                if (other == null) {
                    return false;
                }
                if (Proxy.isProxyClass(other.getClass())
                        && Proxy.getInvocationHandler(other) instanceof AtengFeignInvocationHandler otherHandler) {
                    return defaultHandler.equals(otherHandler.defaultHandler);
                }
                return defaultHandler.equals(other);
            }
            if ("hashCode".equals(name)) {
                return defaultHandler.hashCode();
            }
            if ("toString".equals(name)) {
                return defaultHandler.toString();
            }
            return defaultHandler.invoke(proxy, method, args);
        }
    }
}
