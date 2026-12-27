package io.github.atengk.cloud.sentinel.policy;

import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.cloud.sentinel.properties.AtengSentinelProperties;
import io.github.atengk.cloud.sentinel.util.SentinelServletUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.annotation.AnnotatedElementUtils;
import org.springframework.http.HttpStatus;
import org.springframework.util.ClassUtils;
import org.springframework.util.StringUtils;

import java.io.EOFException;
import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.UndeclaredThrowableException;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;

/**
 * 跨入口统一 Sentinel 异常追踪与对称豁免策略判定器（Symmetric Trace Exemption）
 *
 * <p>被 WebMVC（{@code SentinelExceptionTraceAdvice}）、{@code @SentinelResource}（{@code AtengSentinelResourceAspect}）、
 * OpenFeign（{@code AtengSentinelFeignBuilder}）、编程式门面（{@code AtengSentinelTemplate}）与
 * HTTP 客户端（{@code AtengSentinelHttpRequestInterceptor}）共同复用，保证全链路熔断异常统计口径完全一致：
 * <ul>
 *     <li>恒定豁免 Sentinel 自身 {@code BlockException} 及携带 {@code SentinelResultCode} 的阻断异常；</li>
 *     <li>默认豁免常规 {@link BusinessException}（含反射/代理/Feign {@code DecodeException}/异步包装），除非显式配置 {@code trace-business-exception=true}；</li>
 *     <li>默认豁免客户端 4xx 异常（严格保留 {@code 408 Request Timeout} 与 {@code 429 Too Many Requests} 计入熔断统计）；</li>
 *     <li>默认豁免客户端主动断连异常（{@code ClientAbortException}、{@code AsyncRequestNotUsableException}、{@code Broken pipe} 等）；</li>
 *     <li>支持通过 {@code ateng.cloud.sentinel.trace.ignore-exceptions} 扩展自定义豁免异常列表。</li>
 * </ul>
 * 对所有可选外部框架类（WebMVC、Feign、Jakarta Validation、Servlet 容器断连异常）均采用按类名/反射弱探测，确保在非 Web 或无 Feign 宿主中零 {@link NoClassDefFoundError}。
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class SentinelTracePolicy {

    private static final Logger log = LoggerFactory.getLogger(SentinelTracePolicy.class);

    private static final String FEIGN_DECODE_EXCEPTION_CLASS = "feign.codec.DecodeException";
    private static final String FEIGN_EXCEPTION_CLASS = "feign.FeignException";

    private static final Class<?> JAKARTA_VALIDATION_EXCEPTION_CLASS = resolveOptionalClass(
            "jakarta.validation.ValidationException");
    private static final Class<?> SPRING_ERROR_RESPONSE_CLASS = resolveOptionalClass(
            "org.springframework.web.ErrorResponse");
    private static final Class<?> SPRING_BIND_EXCEPTION_CLASS = resolveOptionalClass(
            "org.springframework.validation.BindException");
    private static final Class<?> SPRING_MESSAGE_NOT_READABLE_CLASS = resolveOptionalClass(
            "org.springframework.http.converter.HttpMessageNotReadableException");
    private static final Class<?> SPRING_TYPE_MISMATCH_CLASS = resolveOptionalClass(
            "org.springframework.web.method.annotation.MethodArgumentTypeMismatchException");
    private static final Class<?> SPRING_RESPONSE_STATUS_ANNOTATION = resolveOptionalClass(
            "org.springframework.web.bind.annotation.ResponseStatus");
    private static final Class<?> SPRING_REST_CLIENT_RESPONSE_EXCEPTION_CLASS = resolveOptionalClass(
            "org.springframework.web.client.RestClientResponseException");
    private static final Class<?> FEIGN_EXCEPTION_TYPE = resolveOptionalClass(FEIGN_EXCEPTION_CLASS);

    private static final Method ERROR_RESPONSE_GET_STATUS = resolveOptionalMethod(SPRING_ERROR_RESPONSE_CLASS, "getStatusCode");
    private static final Method STATUS_CODE_VALUE = resolveOptionalMethod(
            resolveOptionalClass("org.springframework.http.HttpStatusCode"), "value");
    private static final Method REST_CLIENT_GET_STATUS = resolveOptionalMethod(
            SPRING_REST_CLIENT_RESPONSE_EXCEPTION_CLASS, "getStatusCode");
    private static final Method FEIGN_STATUS_METHOD = resolveOptionalMethod(FEIGN_EXCEPTION_TYPE, "status");
    private static final Method RESPONSE_STATUS_CODE_METHOD = resolveOptionalMethod(SPRING_RESPONSE_STATUS_ANNOTATION, "code");

    private final AtengSentinelProperties properties;

    public SentinelTracePolicy(AtengSentinelProperties properties) {
        this.properties = properties != null ? properties : new AtengSentinelProperties();
    }

    /**
     * 判断指定异常是否应当被计入 Sentinel 异常比例/异常数熔断统计
     *
     * @param ex 捕获到的异常
     * @return {@code true} 表示属于服务端/下游真实故障应调用 {@code Tracer.trace}；{@code false} 表示豁免不计入
     */
    public boolean shouldTrace(Throwable ex) {
        return !shouldExempt(ex);
    }

    /**
     * 判断指定异常是否应当被豁免（不计入 Sentinel 异常熔断统计）
     *
     * @param ex 捕获到的异常
     * @return {@code true} 表示豁免；{@code false} 表示需要追踪
     */
    public boolean shouldExempt(Throwable ex) {
        if (ex == null) {
            return true;
        }
        AtengSentinelProperties.TraceProperties traceProps = properties.getTrace();

        // 1. Sentinel 自身阻断异常（含代理/反射包装）绝不计入业务系统故障率
        if (SentinelServletUtil.extractBlockException(ex) != null) {
            return true;
        }

        Throwable unwrapped = unwrapTransparentWrappers(ex);

        // 2. 常规业务异常按开关豁免，携带 SentinelResultCode 的阻断异常始终豁免；
        //    但若 BusinessException 因果链中包裹了下游 5xx / 408 / 429 或网络故障 FeignException（如 AtengFeignErrorDecoder 解码下游 500 响应），
        //    属于真实下游基础设施/服务端故障，仍需计入熔断统计！
        if (unwrapped instanceof BusinessException businessEx) {
            if (SentinelServletUtil.resolveSentinelResultCode(businessEx) != null) {
                return true;
            }
            if (!traceProps.isTraceBusinessException() && !hasServerOrTransportFeignFault(businessEx)) {
                return true;
            }
        }

        // 3. 客户端主动断连异常（避免弱网取消请求拖垮服务端熔断器）
        if (!traceProps.isTraceClientAbort()
                && (isClientAbortException(ex) || (unwrapped != ex && isClientAbortException(unwrapped)))) {
            return true;
        }

        // 4. 客户端 4xx 错误（排除 408 超时与 429 限流，因 408/429 反映过载或超时）
        if (!traceProps.isTraceClientError()
                && (isClient4xxException(ex) || (unwrapped != ex && isClient4xxException(unwrapped)))) {
            return true;
        }

        // 5. 用户通过配置显式声明豁免的异常类型列表
        List<Class<? extends Throwable>> ignoreExceptions = traceProps.getIgnoreExceptions();
        if (ignoreExceptions != null && !ignoreExceptions.isEmpty()) {
            for (Class<? extends Throwable> ignoreType : ignoreExceptions) {
                if (ignoreType != null && (ignoreType.isInstance(ex) || ignoreType.isInstance(unwrapped))) {
                    return true;
                }
            }
        }

        return false;
    }

    /**
     * 判断指定异常是否为“因默认策略被豁免的常规业务异常”（用于 {@code @SentinelResource} 决定是否同步跳过 fallback）
     *
     * @param ex 捕获到的异常
     * @return {@code true} 表示为被默认豁免的普通 {@link BusinessException}
     */
    public boolean isExemptBusinessException(Throwable ex) {
        if (ex == null || properties.getTrace().isTraceBusinessException()) {
            return false;
        }
        Throwable unwrapped = unwrapTransparentWrappers(ex);
        return unwrapped instanceof BusinessException businessEx
                && SentinelServletUtil.resolveSentinelResultCode(businessEx) == null
                && !hasServerOrTransportFeignFault(businessEx);
    }

    /**
     * 判断出站 HTTP 响应状态码是否应当记为下游故障（用于 {@code RestClient}/{@code RestTemplate} 非抛异常响应判定）
     *
     * @param statusCode HTTP 状态码
     * @return {@code true} 表示应计入异常统计（408、429、5xx，或开启 {@code traceClientError} 时的 4xx）
     */
    public boolean shouldTraceHttpStatus(int statusCode) {
        if (statusCode >= 500 || statusCode == 408 || statusCode == 429) {
            return true;
        }
        return properties.getTrace().isTraceClientError() && statusCode >= 400 && statusCode < 500;
    }

    /**
     * 剥离反射、动态代理、异步包装及 Feign {@code DecodeException(BusinessException)} 透明外壳（带环检测防死循环）
     *
     * @param throwable 原始异常
     * @return 解包后的核心业务或根因异常
     */
    public static Throwable unwrapTransparentWrappers(Throwable throwable) {
        if (throwable == null) {
            return null;
        }
        Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
        Throwable current = throwable;
        while (current != null && visited.add(current)) {
            if (current instanceof UndeclaredThrowableException ute && ute.getUndeclaredThrowable() != null) {
                current = ute.getUndeclaredThrowable();
                continue;
            }
            if (current instanceof InvocationTargetException ite && ite.getTargetException() != null) {
                current = ite.getTargetException();
                continue;
            }
            if ((current instanceof CompletionException || current instanceof ExecutionException)
                    && current.getCause() != null) {
                current = current.getCause();
                continue;
            }
            if (FEIGN_DECODE_EXCEPTION_CLASS.equals(current.getClass().getName())
                    && current.getCause() instanceof BusinessException be) {
                return be;
            }
            break;
        }
        return current;
    }

    /**
     * 判断异常（或其因果链）是否属于客户端主动断连异常
     */
    public static boolean isClientAbortException(Throwable ex) {
        if (ex == null) {
            return false;
        }
        Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
        Throwable current = ex;
        while (current != null && visited.add(current)) {
            String className = current.getClass().getName();
            String simpleName = current.getClass().getSimpleName();
            if ("ClientAbortException".equals(simpleName)
                    || "AsyncRequestNotUsableException".equals(simpleName)
                    || "EofException".equals(simpleName)
                    || className.endsWith(".ClientAbortException")
                    || className.endsWith(".AsyncRequestNotUsableException")) {
                return true;
            }
            if (current instanceof EOFException) {
                return true;
            }
            if (current instanceof IOException) {
                String msg = current.getMessage();
                if (StringUtils.hasText(msg)) {
                    String lower = msg.toLowerCase(Locale.ROOT);
                    if (lower.contains("broken pipe")
                            || lower.contains("connection reset by peer")
                            || lower.contains("an established connection was aborted")
                            || lower.contains("remotely closed")
                            || msg.contains("远程主机强迫关闭")
                            || msg.contains("你的主机中的软件中止了一个已建立的连接")) {
                        return true;
                    }
                }
            }
            current = current.getCause();
        }
        return false;
    }

    /**
     * 判断异常是否属于客户端 4xx 协议/校验错误（排除 408 Request Timeout 与 429 Too Many Requests）
     */
    @SuppressWarnings("unchecked")
    public static boolean isClient4xxException(Throwable ex) {
        if (ex == null) {
            return false;
        }
        // 1. OpenFeign FeignException（按状态码精准区分：400~499 且非 408/429 豁免；<=0 网络异常、408、429、5xx 保留追踪）
        if (FEIGN_EXCEPTION_TYPE != null && FEIGN_EXCEPTION_TYPE.isInstance(ex) && FEIGN_STATUS_METHOD != null) {
            Integer status = invokeIntQuietly(FEIGN_STATUS_METHOD, ex);
            if (status != null) {
                return isExemptClient4xxStatus(status);
            }
        }
        // 2. Spring RestClient / RestTemplate 响应异常
        if (SPRING_REST_CLIENT_RESPONSE_EXCEPTION_CLASS != null
                && SPRING_REST_CLIENT_RESPONSE_EXCEPTION_CLASS.isInstance(ex)
                && REST_CLIENT_GET_STATUS != null) {
            Integer status = extractHttpStatusCodeValue(REST_CLIENT_GET_STATUS, ex);
            if (status != null) {
                return isExemptClient4xxStatus(status);
            }
        }
        // 3. Spring 6 ErrorResponse（涵盖常见 WebMVC 4xx 异常，排除 408/429）
        if (SPRING_ERROR_RESPONSE_CLASS != null
                && SPRING_ERROR_RESPONSE_CLASS.isInstance(ex)
                && ERROR_RESPONSE_GET_STATUS != null) {
            Integer status = extractHttpStatusCodeValue(ERROR_RESPONSE_GET_STATUS, ex);
            if (status != null && isExemptClient4xxStatus(status)) {
                return true;
            }
        }
        // 4. Spring 参数绑定 / JSON 不可读 / 参数类型不匹配
        if ((SPRING_BIND_EXCEPTION_CLASS != null && SPRING_BIND_EXCEPTION_CLASS.isInstance(ex))
                || (SPRING_MESSAGE_NOT_READABLE_CLASS != null && SPRING_MESSAGE_NOT_READABLE_CLASS.isInstance(ex))
                || (SPRING_TYPE_MISMATCH_CLASS != null && SPRING_TYPE_MISMATCH_CLASS.isInstance(ex))) {
            return true;
        }
        // 5. Jakarta Bean Validation 校验异常
        if (JAKARTA_VALIDATION_EXCEPTION_CLASS != null && JAKARTA_VALIDATION_EXCEPTION_CLASS.isInstance(ex)) {
            return true;
        }
        // 6. 标注 @ResponseStatus(4xx) 的自定义异常（排除 408/429）
        if (SPRING_RESPONSE_STATUS_ANNOTATION != null && RESPONSE_STATUS_CODE_METHOD != null) {
            Object annotation = AnnotatedElementUtils.findMergedAnnotation(
                    ex.getClass(), (Class<? extends java.lang.annotation.Annotation>) SPRING_RESPONSE_STATUS_ANNOTATION);
            if (annotation != null) {
                try {
                    Object code = RESPONSE_STATUS_CODE_METHOD.invoke(annotation);
                    if (code instanceof HttpStatus httpStatus) {
                        return isExemptClient4xxStatus(httpStatus.value());
                    }
                } catch (Exception ignored) {
                    // 忽略反射异常
                }
            }
        }
        return false;
    }

    private static boolean isExemptClient4xxStatus(int status) {
        return status >= 400 && status < 500 && status != 408 && status != 429;
    }

    /**
     * 检查 {@link BusinessException} 因果链中是否包含下游 5xx / 408 / 429 或网络层（status <= 0）的 {@code FeignException}
     *（例如 {@code AtengFeignErrorDecoder} 将下游 HTTP 500 JSON 信封转译为 {@code BusinessException(500, msg, feignException)}）
     */
    private static boolean hasServerOrTransportFeignFault(BusinessException businessEx) {
        if (FEIGN_EXCEPTION_TYPE == null || FEIGN_STATUS_METHOD == null) {
            return false;
        }
        Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
        Throwable current = businessEx.getCause();
        while (current != null && visited.add(current)) {
            if (FEIGN_EXCEPTION_TYPE.isInstance(current)) {
                Integer status = invokeIntQuietly(FEIGN_STATUS_METHOD, current);
                if (status == null || status <= 0 || status >= 500 || status == 408 || status == 429) {
                    return true;
                }
                return false;
            }
            current = current.getCause();
        }
        return false;
    }

    private static Integer extractHttpStatusCodeValue(Method statusGetter, Object target) {
        try {
            Object statusObj = statusGetter.invoke(target);
            if (statusObj != null && STATUS_CODE_VALUE != null) {
                Object value = STATUS_CODE_VALUE.invoke(statusObj);
                if (value instanceof Integer code) {
                    return code;
                }
            }
        } catch (Exception ignored) {
            // 忽略反射读取异常
        }
        return null;
    }

    private static Integer invokeIntQuietly(Method method, Object target) {
        try {
            Object value = method.invoke(target);
            if (value instanceof Integer intVal) {
                return intVal;
            }
        } catch (Exception ignored) {
            // 忽略反射读取异常
        }
        return null;
    }

    private static Class<?> resolveOptionalClass(String className) {
        try {
            return ClassUtils.forName(className, SentinelTracePolicy.class.getClassLoader());
        } catch (ClassNotFoundException | LinkageError ex) {
            log.debug("Optional class '{}' not present on classpath: {}", className, ex.getMessage());
            return null;
        }
    }

    private static Method resolveOptionalMethod(Class<?> type, String methodName) {
        if (type == null) {
            return null;
        }
        try {
            return type.getMethod(methodName);
        } catch (NoSuchMethodException | LinkageError ex) {
            return null;
        }
    }
}
