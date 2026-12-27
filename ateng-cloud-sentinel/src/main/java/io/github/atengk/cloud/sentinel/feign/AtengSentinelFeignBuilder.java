package io.github.atengk.cloud.sentinel.feign;

import com.alibaba.cloud.sentinel.feign.SentinelContractHolder;
import feign.Contract;
import feign.Feign;
import feign.InvocationHandlerFactory;
import feign.MethodMetadata;
import feign.Target;
import io.github.atengk.cloud.sentinel.policy.SentinelTracePolicy;
import org.springframework.beans.BeansException;
import org.springframework.beans.factory.FactoryBean;
import org.springframework.beans.factory.config.BeanDefinition;
import org.springframework.cloud.openfeign.FallbackFactory;
import org.springframework.cloud.openfeign.FeignClientFactory;
import org.springframework.cloud.openfeign.FeignClientFactoryBean;
import org.springframework.context.ApplicationContext;
import org.springframework.context.ApplicationContextAware;
import org.springframework.context.support.GenericApplicationContext;
import org.springframework.util.ReflectionUtils;
import org.springframework.util.StringUtils;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 增强型 Sentinel OpenFeign {@link Feign.Builder}
 *
 * <p>在 {@code SentinelFeignAutoConfiguration} 之前通过 {@code @ConditionalOnMissingBean} 接管原型 {@link Feign.Builder}：
 * <ul>
 *     <li>接入统一 {@link SentinelTracePolicy}，在 Feign 入口自动豁免普通 {@code BusinessException} 与下游 4xx 客户端错误，
 *     根除业务异常污染 {@code DegradeRule} 熔断器的问题；</li>
 *     <li>优雅支持外部 {@link #invocationHandlerFactory(InvocationHandlerFactory)} 定制（不再抛出 {@code UnsupportedOperationException}），
 *     与 {@code ateng-cloud-feign} 的 {@code AtengFeignInvocationHandlerFactory} 无缝组合；</li>
 *     <li>内部使用线程安全 {@link ConcurrentHashMap} 缓存 {@link MethodMetadata}，同时镜像兼容 {@link SentinelContractHolder#METADATA_MAP}。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class AtengSentinelFeignBuilder extends Feign.Builder implements ApplicationContextAware {

    /**
     * 注意：OpenFeign {@code BaseBuilder.enrich()} 在挂载任何 {@code Capability}（如 Micrometer/Metrics）时
     * 会反射遍历当前类全部声明字段并尝试 {@code Field.set}；因此本类严禁声明 {@code static} 或 {@code final} 字段，
     * 静态常量与缓存统一收敛在内部持有类 {@link MetadataStore} 中。
     */
    private SentinelTracePolicy tracePolicy;

    private Contract contract = new Contract.Default();
    private InvocationHandlerFactory delegateInvocationHandlerFactory;
    private ApplicationContext applicationContext;
    private FeignClientFactory feignClientFactory;

    public AtengSentinelFeignBuilder(SentinelTracePolicy tracePolicy) {
        this.tracePolicy = tracePolicy != null ? tracePolicy : new SentinelTracePolicy(null);
    }

    /**
     * 优雅承接外层 {@link InvocationHandlerFactory}（如 {@code AtengFeignInvocationHandlerFactory}），
     * 避免如原生 {@code SentinelFeign.Builder} 般抛出 {@link UnsupportedOperationException}
     */
    @Override
    public Feign.Builder invocationHandlerFactory(InvocationHandlerFactory invocationHandlerFactory) {
        this.delegateInvocationHandlerFactory = invocationHandlerFactory;
        return this;
    }

    @Override
    public AtengSentinelFeignBuilder contract(Contract contract) {
        this.contract = contract != null ? contract : new Contract.Default();
        return this;
    }

    @Override
    public Feign internalBuild() {
        super.invocationHandlerFactory(new InvocationHandlerFactory() {
            @Override
            public InvocationHandler create(Target target, Map<Method, MethodHandler> dispatch) {
                FallbackFactory<?> fallbackFactory = resolveFallbackFactory(target);
                if (delegateInvocationHandlerFactory != null) {
                    Map<Method, MethodHandler> sentinelDispatch = AtengSentinelInvocationHandler.wrapDispatch(
                            target, dispatch, fallbackFactory, MetadataStore.SAFE_METADATA_MAP, tracePolicy);
                    return delegateInvocationHandlerFactory.create(target, sentinelDispatch);
                }
                return new AtengSentinelInvocationHandler(
                        target, dispatch, fallbackFactory, MetadataStore.SAFE_METADATA_MAP, tracePolicy);
            }
        });

        super.contract(new ThreadSafeSentinelContractHolder(this.contract));
        return super.internalBuild();
    }

    @SuppressWarnings({"rawtypes", "unchecked"})
    private FallbackFactory<?> resolveFallbackFactory(Target<?> target) {
        if (applicationContext == null || target == null) {
            return null;
        }
        FeignClientFactoryBean feignClientFactoryBean = resolveFeignClientFactoryBean(target);
        if (feignClientFactoryBean == null) {
            return null;
        }
        Class<?> fallback = feignClientFactoryBean.getFallback();
        Class<?> fallbackFactory = feignClientFactoryBean.getFallbackFactory();
        String contextId = feignClientFactoryBean.getContextId();
        if (!StringUtils.hasText(contextId)) {
            contextId = (String) getFieldValue(feignClientFactoryBean, "name");
        }
        if (fallback != null && void.class != fallback) {
            Object fallbackInstance = getFromContext(contextId, "fallback", fallback, target.type());
            return new FallbackFactory.Default(fallbackInstance);
        }
        if (fallbackFactory != null && void.class != fallbackFactory) {
            return (FallbackFactory<?>) getFromContext(
                    contextId, "fallbackFactory", fallbackFactory, FallbackFactory.class);
        }
        return null;
    }

    private FeignClientFactoryBean resolveFeignClientFactoryBean(Target<?> target) {
        String targetClassName = target.type().getName();
        Boolean isLazyInit = applicationContext.getEnvironment()
                .getProperty(MetadataStore.FEIGN_LAZY_ATTR_RESOLUTION, Boolean.class, Boolean.FALSE);
        if (Boolean.TRUE.equals(isLazyInit) && applicationContext instanceof GenericApplicationContext gctx) {
            if (!gctx.containsBeanDefinition(targetClassName)) {
                return null;
            }
            BeanDefinition def = gctx.getBeanDefinition(targetClassName);
            return (FeignClientFactoryBean) def.getAttribute("feignClientsRegistrarFactoryBean");
        }
        String factoryBeanName = "&" + targetClassName;
        if (!applicationContext.containsBean(factoryBeanName)) {
            return null;
        }
        return (FeignClientFactoryBean) applicationContext.getBean(factoryBeanName);
    }

    private Object getFromContext(String name, String type, Class<?> fallbackType, Class<?> targetType) {
        if (feignClientFactory == null && applicationContext != null) {
            feignClientFactory = applicationContext.getBeanProvider(FeignClientFactory.class).getIfAvailable();
        }
        if (feignClientFactory == null) {
            throw new IllegalStateException("No FeignClientFactory available in ApplicationContext for feign client " + name);
        }
        Object fallbackInstance = feignClientFactory.getInstance(name, fallbackType);
        if (fallbackInstance == null) {
            throw new IllegalStateException(String.format(
                    "No %s instance of type %s found for feign client %s", type, fallbackType, name));
        }
        Class<?> effectiveType = fallbackType;
        if (fallbackInstance instanceof FactoryBean<?> factoryBean) {
            try {
                fallbackInstance = factoryBean.getObject();
            } catch (Exception e) {
                throw new IllegalStateException(type + " create fail", e);
            }
            if (fallbackInstance == null) {
                throw new IllegalStateException(type + " FactoryBean returned null for feign client " + name);
            }
            effectiveType = fallbackInstance.getClass();
        }
        if (!targetType.isAssignableFrom(effectiveType)) {
            throw new IllegalStateException(String.format(
                    "Incompatible %s instance. Fallback/fallbackFactory of type %s is not assignable to %s for feign client %s",
                    type, effectiveType, targetType, name));
        }
        return fallbackInstance;
    }

    private static Object getFieldValue(Object instance, String fieldName) {
        Field field = ReflectionUtils.findField(instance.getClass(), fieldName);
        if (field == null) {
            return null;
        }
        field.setAccessible(true);
        try {
            return field.get(instance);
        } catch (IllegalAccessException e) {
            return null;
        }
    }

    @Override
    public void setApplicationContext(ApplicationContext applicationContext) throws BeansException {
        this.applicationContext = applicationContext;
        if (applicationContext != null) {
            this.feignClientFactory = applicationContext.getBeanProvider(FeignClientFactory.class).getIfAvailable();
        }
    }

    /**
     * 静态常量与并发安全元数据缓存隔离持有类，规避 OpenFeign {@code BaseBuilder.enrich()} 反射写 {@code static final} 字段失败
     */
    private static final class MetadataStore {

        private static final String FEIGN_LAZY_ATTR_RESOLUTION = "spring.cloud.openfeign.lazy-attributes-resolution";
        private static final Map<String, MethodMetadata> SAFE_METADATA_MAP = new ConcurrentHashMap<>();

        private MetadataStore() {
        }
    }

    /**
     * 线程安全合约元数据收集器：写入并发安全缓存并镜像同步至原生 {@link SentinelContractHolder#METADATA_MAP}
     */
    private static final class ThreadSafeSentinelContractHolder implements Contract {

        private final Contract delegate;

        private ThreadSafeSentinelContractHolder(Contract delegate) {
            this.delegate = delegate;
        }

        @Override
        public List<MethodMetadata> parseAndValidateMetadata(Class<?> targetType) {
            List<MethodMetadata> metadatas = delegate.parseAndValidateMetadata(targetType);
            for (MethodMetadata metadata : metadatas) {
                String key = targetType.getName() + metadata.configKey();
                MetadataStore.SAFE_METADATA_MAP.put(key, metadata);
                SentinelContractHolder.METADATA_MAP.put(key, metadata);
            }
            return metadatas;
        }
    }
}
