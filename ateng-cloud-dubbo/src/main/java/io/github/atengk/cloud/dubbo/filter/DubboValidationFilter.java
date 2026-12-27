package io.github.atengk.cloud.dubbo.filter;

import io.github.atengk.boot.core.code.CommonResultCode;
import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.boot.core.util.ValidatorUtil;
import io.github.atengk.cloud.dubbo.metrics.DubboMetricsManager;
import io.github.atengk.cloud.dubbo.properties.AtengDubboExceptionProperties;
import io.github.atengk.cloud.dubbo.properties.AtengDubboProperties;
import io.github.atengk.cloud.dubbo.properties.AtengDubboValidationProperties;
import io.github.atengk.cloud.dubbo.support.DubboAttachmentSupport;
import io.github.atengk.cloud.dubbo.support.DubboContextHeaderSupport;
import io.github.atengk.cloud.dubbo.support.DubboExceptionUtils;
import io.github.atengk.cloud.dubbo.support.DubboPropertiesHolder;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.ConstraintViolationException;
import jakarta.validation.Valid;
import jakarta.validation.Validator;
import org.apache.dubbo.common.constants.CommonConstants;
import org.apache.dubbo.common.extension.Activate;
import org.apache.dubbo.rpc.AsyncRpcResult;
import org.apache.dubbo.rpc.BaseFilter;
import org.apache.dubbo.rpc.Filter;
import org.apache.dubbo.rpc.Invocation;
import org.apache.dubbo.rpc.Invoker;
import org.apache.dubbo.rpc.Result;
import org.apache.dubbo.rpc.RpcException;
import org.apache.dubbo.rpc.model.ApplicationModel;
import org.apache.dubbo.rpc.model.ProviderModel;
import org.apache.dubbo.rpc.support.RpcUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.lang.Nullable;

import java.lang.reflect.Method;
import java.lang.reflect.Parameter;
import java.lang.reflect.Proxy;
import java.time.temporal.TemporalAccessor;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Date;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;

/**
 * Dubbo 单引擎 Jakarta Validation 3.0 参数格式快速失败防卫与转译过滤器
 * <p>
 * 彻底取代 Dubbo 原生 Javassist {@code JValidatorNew} 避免双重校验与动态字节码开销，单引擎覆盖全场景：
 * 1. 容器规模 DoS 熔断：前置统计入参集合/Map/对象数组总元素数，超过 {@code max-container-elements}（默认 1000）立即 400 Fail-Fast；
 * 2. 方法签名级可执行校验：基于 {@code Validator.forExecutables().validateParameters(...)} 校验方法形参上的
 *    {@code @NotNull}/{@code @NotBlank}/{@code @Min}/{@code @Size}/{@code @Valid} 等标量与容器约束；
 * 3. 无注解存量 DTO/集合递归级联校验：对未标 {@code @Valid} 的存量业务入参保持 100% 向后兼容并自动去重与防环；
 * 4. 支持 {@code exclude-interfaces} 排除清单与 {@code validate-on-consumer} 消费端前置校验，失败回填 {@code traceId} 并记指标；
 * 5. {@code onResponse} 拦截下游意外抛出的 {@link ConstraintViolationException} 时按 {@code sanitize-untrusted-cause} 安全剥离
 *    不可跨网序列化的 Hibernate 实现类，彻底杜绝 Fastjson2 反序列化异常。
 * </p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
@Activate(group = {CommonConstants.PROVIDER, CommonConstants.CONSUMER}, order = -9000)
public class DubboValidationFilter implements Filter, BaseFilter.Listener {

    private static final Logger log = LoggerFactory.getLogger(DubboValidationFilter.class);

    private static final int MAX_VALIDATION_DEPTH = 16;

    private static final Map<MethodCacheKey, Optional<Method>> METHOD_CACHE = new ConcurrentHashMap<>();
    private static final Map<Class<?>, Object> INTERFACE_PROXY_CACHE = new ConcurrentHashMap<>();

    @Override
    public Result invoke(Invoker<?> invoker, Invocation invocation) throws RpcException {
        AtengDubboProperties properties = DubboPropertiesHolder.get();
        AtengDubboValidationProperties validationProps = properties != null ? properties.getValidation() : null;
        if (!isValidationEnabled(properties, validationProps)) {
            return invoker.invoke(invocation);
        }

        if (DubboExceptionUtils.isGenericInvocation(invoker, invocation)
                || DubboExceptionUtils.isStreamInvocation(invocation)) {
            return invoker.invoke(invocation);
        }

        boolean consumerSide = DubboAttachmentSupport.isConsumerSide(invoker);
        if (consumerSide && (validationProps == null || !validationProps.isValidateOnConsumer())) {
            return invoker.invoke(invocation);
        }

        String interfaceName = DubboAttachmentSupport.resolveInterfaceName(invoker);
        if (validationProps != null
                && DubboContextHeaderSupport.matchesInterfacePattern(interfaceName, validationProps.getExcludeInterfaces())) {
            return invoker.invoke(invocation);
        }

        Object[] arguments = invocation != null ? invocation.getArguments() : null;
        if (arguments != null && arguments.length > 0) {
            int maxElements = validationProps != null ? validationProps.getMaxContainerElements() : 1000;
            String errorMsg = validateInvocationArguments(invoker, invocation, arguments, maxElements, consumerSide);
            if (errorMsg != null) {
                String serviceName = DubboAttachmentSupport.resolveServiceName(invoker);
                String methodName = DubboExceptionUtils.resolveMethodName(invocation);
                String side = consumerSide ? CommonConstants.CONSUMER_SIDE : CommonConstants.PROVIDER_SIDE;
                String traceId = DubboAttachmentSupport.resolveTraceIdOrNull(invocation, consumerSide);
                recordValidationRejected(side, serviceName, methodName);
                log.warn("[DUBBO-VALIDATION] {} 入参校验拦截: service={}, method={}, traceId={}, error={}",
                        side, serviceName, methodName, traceId != null ? traceId : "N/A", errorMsg);
                BusinessException businessException = new BusinessException(
                        CommonResultCode.BAD_REQUEST.getCode(),
                        errorMsg
                );
                if (traceId != null) {
                    businessException.withTraceId(traceId);
                }
                return AsyncRpcResult.newDefaultAsyncResult(businessException, invocation);
            }
        }

        return invoker.invoke(invocation);
    }

    @Nullable
    private String validateInvocationArguments(Invoker<?> invoker,
                                               Invocation invocation,
                                               Object[] arguments,
                                               int maxContainerElements,
                                               boolean consumerSide) {
        // 1. 容器总元素数前置 DoS 熔断（必须在调用 Hibernate Validator 之前执行，防止超大批量入参打爆 CPU）
        if (maxContainerElements > 0) {
            int[] counter = {0};
            Set<Object> countVisited = Collections.newSetFromMap(new IdentityHashMap<>());
            for (Object arg : arguments) {
                String overflowMsg = checkContainerElementLimit(arg, 0, maxContainerElements, counter, countVisited);
                if (overflowMsg != null) {
                    return overflowMsg;
                }
            }
        }

        // 2. 方法签名级可执行校验（覆盖 @NotNull / @NotBlank / @Min / @Size / @Valid 等形参约束）
        Method targetMethod = resolveInterfaceMethod(invoker, invocation);
        boolean executableValidated = false;
        if (targetMethod != null && targetMethod.getParameterCount() == arguments.length) {
            ExecutableValidationOutcome outcome = validateMethodParameters(invoker, targetMethod, arguments, consumerSide);
            if (outcome.errorMessage() != null) {
                return outcome.errorMessage();
            }
            // 仅当 ExecutableValidator 真实执行完毕且未发生异常降级时，才标记已执行以避免漏校 @Valid DTO
            executableValidated = outcome.executed();
        }

        // 3. 递归 Bean / 容器级联校验（兼容未标注 @Valid 的存量接口 DTO / List / Map / Array 入参，同时跳过已通过 @Valid 校验的顶层参数避免重复扫描）
        Parameter[] methodParams = targetMethod != null ? targetMethod.getParameters() : null;
        Set<Object> validatedBeans = Collections.newSetFromMap(new IdentityHashMap<>());
        for (int i = 0; i < arguments.length; i++) {
            Object arg = arguments[i];
            if (arg == null) {
                continue;
            }
            if (executableValidated && methodParams != null && i < methodParams.length
                    && methodParams[i].isAnnotationPresent(Valid.class)
                    && !isContainerType(arg)) {
                continue;
            }
            String failure = validateArgumentTree(arg, "", 0, null, validatedBeans);
            if (failure != null) {
                return failure;
            }
        }
        return null;
    }

    private ExecutableValidationOutcome validateMethodParameters(Invoker<?> invoker,
                                                                 Method interfaceMethod,
                                                                 Object[] arguments,
                                                                 boolean consumerSide) {
        try {
            Validator validator = ValidatorUtil.getValidator();
            if (validator == null) {
                return ExecutableValidationOutcome.SKIPPED;
            }
            Object target = resolveValidationTarget(invoker, consumerSide);
            if (target == null) {
                return ExecutableValidationOutcome.SKIPPED;
            }
            Set<ConstraintViolation<Object>> violations = validator.forExecutables()
                    .validateParameters(target, interfaceMethod, arguments);
            if (violations != null && !violations.isEmpty()) {
                return new ExecutableValidationOutcome(true, DubboExceptionUtils.formatConstraintViolations(violations));
            }
            return ExecutableValidationOutcome.PASSED;
        } catch (Throwable ex) {
            log.debug("[DUBBO-VALIDATION] 方法签名级可执行校验降级跳过，将继续由兜底树校验扫描: method={}, reason={}",
                    interfaceMethod.getName(), ex.getMessage());
            return ExecutableValidationOutcome.SKIPPED;
        }
    }

    private record ExecutableValidationOutcome(boolean executed, @Nullable String errorMessage) {
        private static final ExecutableValidationOutcome SKIPPED = new ExecutableValidationOutcome(false, null);
        private static final ExecutableValidationOutcome PASSED = new ExecutableValidationOutcome(true, null);
    }

    @Nullable
    private Object resolveValidationTarget(Invoker<?> invoker, boolean consumerSide) {
        if (invoker == null || invoker.getInterface() == null) {
            return null;
        }
        Class<?> iface = invoker.getInterface();
        if (!consumerSide) {
            Object serviceInstance = findProviderServiceInstance(invoker, iface);
            if (serviceInstance != null && iface.isInstance(serviceInstance)) {
                return serviceInstance;
            }
        }
        if (iface.isInterface()) {
            return INTERFACE_PROXY_CACHE.computeIfAbsent(iface, key ->
                    Proxy.newProxyInstance(key.getClassLoader(), new Class<?>[]{key}, (proxy, method, args) -> null));
        }
        return null;
    }

    @Nullable
    private Object findProviderServiceInstance(Invoker<?> invoker, Class<?> iface) {
        try {
            ApplicationModel appModel = ApplicationModel.defaultModel();
            if (appModel == null || appModel.isDestroyed()) {
                return null;
            }
            String serviceKey = invoker.getUrl() != null ? invoker.getUrl().getServiceKey() : null;
            Collection<ProviderModel> models = appModel.getApplicationServiceRepository().allProviderModels();
            if (models == null || models.isEmpty()) {
                return null;
            }
            for (ProviderModel model : models) {
                if (model == null) {
                    continue;
                }
                if (serviceKey != null && serviceKey.equals(model.getServiceKey())) {
                    return model.getServiceInstance();
                }
                if (iface.getName().equals(model.getServiceName())) {
                    return model.getServiceInstance();
                }
            }
        } catch (Throwable ignored) {
            // 离线单测未初始化 ProviderModel 时静默回退接口动态代理
        }
        return null;
    }

    @Nullable
    private Method resolveInterfaceMethod(Invoker<?> invoker, Invocation invocation) {
        if (invoker == null || invoker.getInterface() == null || invocation == null) {
            return null;
        }
        String methodName = RpcUtils.getMethodName(invocation);
        if (methodName == null || methodName.isEmpty() || methodName.startsWith("$")) {
            return null;
        }
        Class<?>[] paramTypes = invocation.getParameterTypes();
        MethodCacheKey key = new MethodCacheKey(invoker.getInterface(), methodName, paramTypes);
        return METHOD_CACHE.computeIfAbsent(key, k -> {
            try {
                return Optional.of(k.iface.getMethod(k.methodName, k.paramTypes));
            } catch (NoSuchMethodException e) {
                return Optional.empty();
            }
        }).orElse(null);
    }

    @Nullable
    private String checkContainerElementLimit(@Nullable Object target,
                                              int depth,
                                              int maxElements,
                                              int[] counter,
                                              Set<Object> visited) {
        if (target == null || depth >= MAX_VALIDATION_DEPTH) {
            return null;
        }
        Class<?> clazz = target.getClass();
        if (DubboExceptionUtils.isStreamObserver(clazz)) {
            return null;
        }
        if (target instanceof Iterable<?> iterable) {
            if (!visited.add(target)) {
                return null;
            }
            try {
                for (Object element : iterable) {
                    if (++counter[0] > maxElements) {
                        return "参数校验失败: 批量容器参数元素总数超过安全上限 (" + maxElements + ")";
                    }
                    String nested = checkContainerElementLimit(element, depth + 1, maxElements, counter, visited);
                    if (nested != null) {
                        return nested;
                    }
                }
            } finally {
                visited.remove(target);
            }
            return null;
        }
        if (target instanceof Map<?, ?> map) {
            if (!visited.add(target)) {
                return null;
            }
            try {
                for (Object value : map.values()) {
                    if (++counter[0] > maxElements) {
                        return "参数校验失败: 批量容器参数元素总数超过安全上限 (" + maxElements + ")";
                    }
                    String nested = checkContainerElementLimit(value, depth + 1, maxElements, counter, visited);
                    if (nested != null) {
                        return nested;
                    }
                }
            } finally {
                visited.remove(target);
            }
            return null;
        }
        if (clazz.isArray() && !clazz.getComponentType().isPrimitive()) {
            if (!visited.add(target)) {
                return null;
            }
            try {
                Object[] array = (Object[]) target;
                for (Object element : array) {
                    if (++counter[0] > maxElements) {
                        return "参数校验失败: 批量容器参数元素总数超过安全上限 (" + maxElements + ")";
                    }
                    String nested = checkContainerElementLimit(element, depth + 1, maxElements, counter, visited);
                    if (nested != null) {
                        return nested;
                    }
                }
            } finally {
                visited.remove(target);
            }
        }
        return null;
    }

    @Nullable
    private String validateArgumentTree(@Nullable Object target,
                                        String pathPrefix,
                                        int depth,
                                        @Nullable Set<Object> activeContainers,
                                        Set<Object> validatedBeans) {
        if (target == null || depth >= MAX_VALIDATION_DEPTH) {
            return null;
        }
        Class<?> clazz = target.getClass();
        if (DubboExceptionUtils.isStreamObserver(clazz)) {
            return null;
        }

        if (target instanceof Iterable<?> iterable) {
            return visitContainerWithCycleGuard(target, activeContainers, visited -> {
                int index = 0;
                for (Object element : iterable) {
                    String failure = validateArgumentTree(element, pathPrefix + "[" + index + "]", depth + 1, visited, validatedBeans);
                    if (failure != null) {
                        return failure;
                    }
                    index++;
                }
                return null;
            });
        }

        if (target instanceof Map<?, ?> map) {
            return visitContainerWithCycleGuard(target, activeContainers, visited -> {
                for (Map.Entry<?, ?> entry : map.entrySet()) {
                    String keyLabel = entry.getKey() != null ? String.valueOf(entry.getKey()) : "null";
                    String failure = validateArgumentTree(entry.getValue(), pathPrefix + "[" + keyLabel + "]", depth + 1, visited, validatedBeans);
                    if (failure != null) {
                        return failure;
                    }
                }
                return null;
            });
        }

        if (clazz.isArray()) {
            if (clazz.getComponentType().isPrimitive()) {
                return null;
            }
            Object[] array = (Object[]) target;
            return visitContainerWithCycleGuard(target, activeContainers, visited -> {
                for (int i = 0; i < array.length; i++) {
                    String failure = validateArgumentTree(array[i], pathPrefix + "[" + i + "]", depth + 1, visited, validatedBeans);
                    if (failure != null) {
                        return failure;
                    }
                }
                return null;
            });
        }

        if (isSkippableScalarType(clazz)) {
            return null;
        }
        if (!validatedBeans.add(target)) {
            return null;
        }
        return validateSingleBean(target, pathPrefix);
    }

    private String visitContainerWithCycleGuard(Object container, @Nullable Set<Object> visited, Function<Set<Object>, String> walker) {
        Set<Object> activeVisited = visited != null ? visited : Collections.newSetFromMap(new IdentityHashMap<>());
        if (!activeVisited.add(container)) {
            return null;
        }
        try {
            return walker.apply(activeVisited);
        } finally {
            activeVisited.remove(container);
        }
    }

    @Nullable
    private String validateSingleBean(Object target, String pathPrefix) {
        try {
            Set<ConstraintViolation<Object>> violations = ValidatorUtil.validateResult(target);
            if (violations != null && !violations.isEmpty()) {
                return DubboExceptionUtils.formatConstraintViolations(violations, pathPrefix);
            }
        } catch (Exception e) {
            log.debug("[DUBBO-VALIDATION] 执行参数校验异常: {}", e.getMessage());
        }
        return null;
    }

    private boolean isContainerType(Object target) {
        return target instanceof Iterable<?>
                || target instanceof Map<?, ?>
                || (target.getClass().isArray() && !target.getClass().getComponentType().isPrimitive());
    }

    private boolean isSkippableScalarType(Class<?> clazz) {
        return clazz.isPrimitive()
                || clazz.isEnum()
                || CharSequence.class.isAssignableFrom(clazz)
                || Number.class.isAssignableFrom(clazz)
                || Boolean.class == clazz
                || Character.class == clazz
                || TemporalAccessor.class.isAssignableFrom(clazz)
                || Date.class.isAssignableFrom(clazz)
                || clazz.getName().startsWith("java.lang.")
                || clazz.getName().startsWith("java.util.")
                || DubboExceptionUtils.isStreamObserver(clazz);
    }

    @Override
    public void onResponse(Result appResponse, Invoker<?> invoker, Invocation invocation) {
        AtengDubboProperties properties = DubboPropertiesHolder.get();
        AtengDubboValidationProperties validationProps = properties != null ? properties.getValidation() : null;
        if (!isValidationEnabled(properties, validationProps) || appResponse == null || !appResponse.hasException()) {
            return;
        }
        String interfaceName = DubboAttachmentSupport.resolveInterfaceName(invoker);
        if (validationProps != null
                && DubboContextHeaderSupport.matchesInterfacePattern(interfaceName, validationProps.getExcludeInterfaces())) {
            return;
        }

        Throwable exception = appResponse.getException();
        ConstraintViolationException cve = DubboExceptionUtils.findConstraintViolationException(exception);
        if (cve != null) {
            boolean consumerSide = DubboAttachmentSupport.isConsumerSide(invoker);
            String serviceName = DubboAttachmentSupport.resolveServiceName(invoker);
            String methodName = DubboExceptionUtils.resolveMethodName(invocation);
            String side = consumerSide ? CommonConstants.CONSUMER_SIDE : CommonConstants.PROVIDER_SIDE;
            String traceId = DubboAttachmentSupport.resolveTraceIdOrNull(invocation, consumerSide);
            String errorMessage = DubboExceptionUtils.formatConstraintViolations(cve.getConstraintViolations());
            recordValidationRejected(side, serviceName, methodName);
            log.warn("[DUBBO-VALIDATION] JSR-303 参数校验拦截: side={}, service={}, method={}, traceId={}, error={}",
                    side, serviceName, methodName, traceId != null ? traceId : "N/A", errorMessage, cve);

            AtengDubboExceptionProperties exceptionProps = properties != null ? properties.getException() : null;
            boolean sanitize = exceptionProps == null || exceptionProps.isSanitizeUntrustedCause();
            // 默认剥离 ConstraintViolationException 避免 Hibernate 内部实现类跨网 Fastjson2 反序列化崩溃
            BusinessException businessException = sanitize
                    ? new BusinessException(CommonResultCode.BAD_REQUEST.getCode(), errorMessage)
                    : new BusinessException(CommonResultCode.BAD_REQUEST.getCode(), errorMessage, cve);
            if (traceId != null) {
                businessException.withTraceId(traceId);
            }
            appResponse.setException(businessException);
            appResponse.setValue(null);
        }
    }

    @Override
    public void onError(Throwable t, Invoker<?> invoker, Invocation invocation) {
        // 异常由 onResponse 与基础异常过滤器统一调度
    }

    private static boolean isValidationEnabled(@Nullable AtengDubboProperties properties,
                                               @Nullable AtengDubboValidationProperties validationProps) {
        return properties == null
                || (properties.isEnabled() && (validationProps == null || validationProps.isEnabled()));
    }

    private static void recordValidationRejected(String side, String serviceName, String methodName) {
        DubboMetricsManager manager = DubboPropertiesHolder.getMetricsManager();
        if (manager == null) {
            manager = DubboMetricsManager.getActiveInstance();
        }
        if (manager != null) {
            manager.recordValidationRejected(side, serviceName, methodName);
        }
    }

    private static final class MethodCacheKey {
        private final Class<?> iface;
        private final String methodName;
        private final Class<?>[] paramTypes;
        private final int hashCode;

        private MethodCacheKey(Class<?> iface, String methodName, @Nullable Class<?>[] paramTypes) {
            this.iface = iface;
            this.methodName = methodName;
            this.paramTypes = paramTypes != null ? paramTypes : new Class<?>[0];
            this.hashCode = 31 * (31 * iface.hashCode() + methodName.hashCode()) + Arrays.hashCode(this.paramTypes);
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof MethodCacheKey other)) {
                return false;
            }
            return iface == other.iface
                    && methodName.equals(other.methodName)
                    && Arrays.equals(paramTypes, other.paramTypes);
        }

        @Override
        public int hashCode() {
            return hashCode;
        }
    }
}
