package io.github.atengk.cloud.dubbo.filter;

import io.github.atengk.boot.core.code.CommonResultCode;
import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.cloud.dubbo.metrics.DubboMetricsManager;
import io.github.atengk.cloud.dubbo.overload.DubboOverloadFilter;
import io.github.atengk.cloud.dubbo.properties.AtengDubboExceptionProperties;
import io.github.atengk.cloud.dubbo.properties.AtengDubboProperties;
import io.github.atengk.cloud.dubbo.support.DubboAttachmentSupport;
import io.github.atengk.cloud.dubbo.support.DubboExceptionUtils;
import io.github.atengk.cloud.dubbo.support.DubboPropertiesHolder;
import jakarta.validation.ConstraintViolationException;
import org.apache.dubbo.common.constants.CommonConstants;
import org.apache.dubbo.common.extension.Activate;
import org.apache.dubbo.rpc.BaseFilter;
import org.apache.dubbo.rpc.Filter;
import org.apache.dubbo.rpc.Invocation;
import org.apache.dubbo.rpc.Invoker;
import org.apache.dubbo.rpc.Result;
import org.apache.dubbo.rpc.RpcException;
import org.apache.dubbo.rpc.support.RpcUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;

import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Dubbo 服务端因果异常保真与反序列化防御过滤器
 * <p>
 * 接管 Dubbo 默认 ExceptionFilter 的未受检异常抹平行为：
 * 1. 受管 {@link BusinessException}：按白名单校验 cause 链，剥离不可信 cause 时 100% 完整保留 {@code resultCode}/{@code messageKey}/{@code args}/{@code traceId}；
 * 2. JSR-303 {@link ConstraintViolationException}：记录完整日志后剥离 Hibernate 实现类 cause，安全转译 400；
 * 3. Sentinel {@code BlockException}：零依赖识别并剥离 Sentinel 异常类，{@code AuthorityException} 转 403、其余转 429；
 * 4. 线程池过载：协同 {@link DubboOverloadFilter#recordOverloadOnce} 单一记账并转译 429；
 * 5. 方法签名 {@code throws} 声明的受检异常优先按 {@code nestedOnly=true} 放行（修复先于通用受检异常被误杀的顺序缺陷）；
 * 6. JDK 标准异常、{@link RpcException} 与未声明第三方底层私有异常全部受可信序列化白名单守卫。
 * </p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
@Activate(group = CommonConstants.PROVIDER)
public class AtengDubboExceptionFilter implements Filter, BaseFilter.Listener {

    private static final Logger log = LoggerFactory.getLogger(AtengDubboExceptionFilter.class);

    private static final Class<?>[] EMPTY_EXCEPTION_TYPES = new Class<?>[0];
    private static final Map<MethodCacheKey, Class<?>[]> DECLARED_EXCEPTIONS_CACHE = new ConcurrentHashMap<>();

    @Override
    public Result invoke(Invoker<?> invoker, Invocation invocation) throws RpcException {
        return invoker.invoke(invocation);
    }

    @Override
    public void onResponse(Result appResponse, Invoker<?> invoker, Invocation invocation) {
        AtengDubboProperties properties = DubboPropertiesHolder.get();
        AtengDubboExceptionProperties exceptionProps = properties != null ? properties.getException() : null;
        if (properties != null && (!properties.isEnabled()
                || (exceptionProps != null && !exceptionProps.isEnabled()))) {
            return;
        }

        if (appResponse == null || !appResponse.hasException()
                || DubboExceptionUtils.isGenericInvocation(invoker, invocation)) {
            return;
        }

        Throwable exception = appResponse.getException();
        String traceId = DubboAttachmentSupport.resolveTraceIdOrNull(invocation, false);
        String serviceName = DubboAttachmentSupport.resolveServiceName(invoker);
        String methodName = DubboExceptionUtils.resolveMethodName(invocation);

        // 1. 受管 BusinessException：按开关校验 cause/suppressed 链并安全剥离不可信 cause，完整保留 resultCode/messageKey/args/traceId
        if (exception instanceof BusinessException be) {
            String effectiveTraceId = StringUtils.hasText(be.getTraceId()) ? be.getTraceId() : traceId;
            boolean sanitize = exceptionProps == null || exceptionProps.isSanitizeUntrustedCause();
            List<String> trustedPackages = exceptionProps != null ? exceptionProps.getTrustedCausePackages() : null;
            Throwable untrustedCause = sanitize ? DubboExceptionUtils.findFirstUntrustedCause(be, trustedPackages) : null;
            if (untrustedCause != null) {
                log.warn("[DUBBO] Provider BusinessException 携带非白名单 cause，已在出口安全剥离: service={}, method={}, traceId={}, causeClass={}, errorMsg={}",
                        serviceName, methodName, effectiveTraceId, untrustedCause.getClass().getName(), be.getMsg(), be);
                String baseMsg = StringUtils.hasText(be.getMsg()) ? be.getMsg() : be.getMessage();
                String sanitizedMsg = formatSanitizedCauseMessage(
                        StringUtils.hasText(baseMsg) ? baseMsg : "业务执行异常", untrustedCause);
                BusinessException sanitized = be.getResultCode() != null
                        ? new BusinessException(be.getResultCode(), sanitizedMsg)
                        : new BusinessException(
                                be.getCode() != null ? be.getCode() : CommonResultCode.INTERNAL_SERVER_ERROR.getCode(),
                                sanitizedMsg);
                copyBusinessExceptionMetadata(be, sanitized, effectiveTraceId);
                recordTranslated("untrusted_cause_sanitized");
                appResponse.setException(sanitized);
                return;
            }
            if (!StringUtils.hasText(be.getTraceId()) && StringUtils.hasText(traceId)) {
                be.withTraceId(traceId);
            }
            return;
        }

        // 2. JSR-303 参数校验异常：记全堆栈日志后默认剥离 cve cause，防止 Hibernate ConstraintViolationImpl 触发 Fastjson2 崩溃
        ConstraintViolationException cve = DubboExceptionUtils.findConstraintViolationException(exception);
        if (cve != null) {
            String errorMsg = DubboExceptionUtils.formatConstraintViolations(cve.getConstraintViolations());
            log.warn("[DUBBO] Provider 拦截 JSR-303 参数校验失败: service={}, method={}, traceId={}, error={}",
                    serviceName, methodName, traceId, errorMsg, cve);
            boolean sanitize = exceptionProps == null || exceptionProps.isSanitizeUntrustedCause();
            BusinessException translated = sanitize
                    ? new BusinessException(CommonResultCode.BAD_REQUEST.getCode(), errorMsg)
                    : new BusinessException(CommonResultCode.BAD_REQUEST.getCode(), errorMsg, cve);
            if (StringUtils.hasText(traceId)) {
                translated.withTraceId(traceId);
            }
            recordTranslated("validation_translated");
            appResponse.setException(translated);
            return;
        }

        // 3. Sentinel 限流/熔断/授权拦截异常（零依赖探测，剥离 Sentinel 异常类防消费端反序列化崩溃）
        Throwable sentinelBlock = DubboExceptionUtils.findSentinelBlockException(exception);
        if (sentinelBlock != null) {
            boolean isAuthority = DubboExceptionUtils.isSentinelAuthorityException(sentinelBlock);
            CommonResultCode code = isAuthority ? CommonResultCode.FORBIDDEN : CommonResultCode.TOO_MANY_REQUESTS;
            String message = isAuthority
                    ? "请求被 Sentinel 授权规则拦截，拒绝访问"
                    : "服务触发 Sentinel 限流或熔断保护，请稍后重试";
            log.warn("[DUBBO-SENTINEL] Provider 拦截 Sentinel BlockException 并安全转译为 {}: service={}, method={}, traceId={}, blockClass={}",
                    code.getCode(), serviceName, methodName, traceId, sentinelBlock.getClass().getName(), sentinelBlock);
            BusinessException translated = new BusinessException(code, message);
            if (StringUtils.hasText(traceId)) {
                translated.withTraceId(traceId);
            }
            recordTranslated("sentinel_block");
            appResponse.setException(translated);
            return;
        }

        // 4. 服务端线程池过载拒绝异常：幂等单一记账并转译为受管 BusinessException(TOO_MANY_REQUESTS)
        if (DubboExceptionUtils.isOverloadException(exception)) {
            DubboOverloadFilter.recordOverloadOnce(exception, invocation);
            log.warn("[DUBBO-OVERLOAD] Provider 拦截线程池耗尽过载异常: service={}, method={}, traceId={}, error={}",
                    serviceName, methodName, traceId, exception.getMessage(), exception);
            recordTranslated("overload_translated");
            appResponse.setException(buildTranslatedBusinessException(
                    CommonResultCode.TOO_MANY_REQUESTS.getCode(),
                    "服务端并发线程池已耗尽，触发过载保护限流",
                    exception,
                    exceptionProps,
                    traceId));
            return;
        }

        // 5. 方法签名 throws 中已显式声明的异常类型（必须排在通用受检异常之前）：仅校验嵌套 cause/suppressed 安全后放行
        if (isDeclaredInMethodThrows(invoker, invocation, exception)) {
            sanitizeWhitelistedIfUntrusted(exception, true, serviceName, methodName, appResponse, exceptionProps, traceId);
            return;
        }

        // 6. 其余未在 throws 声明的受检异常：若自身及因果链均在白名单内则直接放行，否则安全转译
        if (!(exception instanceof RuntimeException) && (exception instanceof Exception)) {
            sanitizeWhitelistedIfUntrusted(exception, false, serviceName, methodName, appResponse, exceptionProps, traceId);
            return;
        }

        // 7. JDK 标准核心异常 (java.*, javax.*, jakarta.*)：若因果链安全则直接放行
        String className = exception.getClass().getName();
        if (className.startsWith("java.") || className.startsWith("javax.") || className.startsWith("jakarta.")) {
            sanitizeWhitelistedIfUntrusted(exception, false, serviceName, methodName, appResponse, exceptionProps, traceId);
            return;
        }

        // 8. Dubbo 原生受管 RpcException：仅校验嵌套 cause/suppressed 安全后放行
        if (exception instanceof RpcException) {
            sanitizeWhitelistedIfUntrusted(exception, true, serviceName, methodName, appResponse, exceptionProps, traceId);
            return;
        }

        // 9. 未受检的第三方底层私有异常：服务端完整保留日志现场，按开关安全转译为受管 BusinessException
        translateUntrustedException(exception, serviceName, methodName, appResponse, exceptionProps, traceId);
    }

    private boolean isDeclaredInMethodThrows(Invoker<?> invoker, Invocation invocation, Throwable exception) {
        if (invoker == null || invoker.getInterface() == null || invocation == null) {
            return false;
        }
        String methodName = RpcUtils.getMethodName(invocation);
        if (!StringUtils.hasText(methodName) || methodName.startsWith("$")) {
            return false;
        }
        MethodCacheKey key = new MethodCacheKey(invoker.getInterface(), methodName, invocation.getParameterTypes());
        Class<?>[] exceptionClasses = DECLARED_EXCEPTIONS_CACHE.computeIfAbsent(key, k -> {
            try {
                Method method = k.iface.getMethod(k.methodName, k.paramTypes);
                return method.getExceptionTypes();
            } catch (NoSuchMethodException e) {
                log.debug("[DUBBO] Provider 未能在接口中定位目标方法签名: method={}, error={}", k.methodName, e.getMessage());
                return EMPTY_EXCEPTION_TYPES;
            }
        });
        for (Class<?> exceptionClass : exceptionClasses) {
            if (exceptionClass.isAssignableFrom(exception.getClass())) {
                return true;
            }
        }
        return false;
    }

    private void sanitizeWhitelistedIfUntrusted(Throwable exception,
                                                boolean nestedOnly,
                                                String serviceName,
                                                String methodName,
                                                Result appResponse,
                                                @Nullable AtengDubboExceptionProperties exceptionProps,
                                                @Nullable String traceId) {
        boolean sanitize = exceptionProps == null || exceptionProps.isSanitizeUntrustedCause();
        List<String> trustedPackages = exceptionProps != null ? exceptionProps.getTrustedCausePackages() : null;
        Throwable untrusted = null;
        if (sanitize) {
            untrusted = nestedOnly
                    ? DubboExceptionUtils.findUntrustedNestedCause(exception, trustedPackages)
                    : DubboExceptionUtils.findFirstUntrustedCause(exception, trustedPackages);
        }
        if (untrusted != null) {
            translateUntrustedException(exception, untrusted, serviceName, methodName, appResponse, traceId);
        }
    }

    private void translateUntrustedException(Throwable exception,
                                             String serviceName,
                                             String methodName,
                                             Result appResponse,
                                             @Nullable AtengDubboExceptionProperties exceptionProps,
                                             @Nullable String traceId) {
        boolean sanitize = exceptionProps == null || exceptionProps.isSanitizeUntrustedCause();
        List<String> trustedPackages = exceptionProps != null ? exceptionProps.getTrustedCausePackages() : null;
        Throwable untrustedCause = sanitize
                ? DubboExceptionUtils.findFirstUntrustedCause(exception, trustedPackages)
                : null;
        if (untrustedCause == null) {
            log.warn("[DUBBO] Provider 未声明未受检异常转译: service={}, method={}, traceId={}, errorClass={}, errorMsg={}",
                    serviceName, methodName, traceId, exception.getClass().getName(), exception.getMessage(), exception);
            String errorMsg = exception.getMessage() != null ? exception.getMessage() : exception.getClass().getSimpleName();
            BusinessException translated = new BusinessException(
                    CommonResultCode.INTERNAL_SERVER_ERROR.getCode(),
                    "RPC 底层调用未知异常: " + errorMsg,
                    exception);
            if (StringUtils.hasText(traceId)) {
                translated.withTraceId(traceId);
            }
            recordTranslated("unknown_translated");
            appResponse.setException(translated);
            return;
        }
        translateUntrustedException(exception, untrustedCause, serviceName, methodName, appResponse, traceId);
    }

    private void translateUntrustedException(Throwable exception,
                                             Throwable untrustedCause,
                                             String serviceName,
                                             String methodName,
                                             Result appResponse,
                                             @Nullable String traceId) {
        log.warn("[DUBBO] Provider 未声明或夹带非白名单 cause 异常转译: service={}, method={}, traceId={}, errorClass={}, untrustedCauseClass={}, errorMsg={}",
                serviceName, methodName, traceId, exception.getClass().getName(),
                untrustedCause.getClass().getName(), exception.getMessage(), exception);
        String errorMsg = exception.getMessage() != null ? exception.getMessage() : exception.getClass().getSimpleName();
        String sanitizedMsg = formatSanitizedCauseMessage("RPC 底层调用未知异常: " + errorMsg, untrustedCause);
        BusinessException translated = new BusinessException(
                CommonResultCode.INTERNAL_SERVER_ERROR.getCode(), sanitizedMsg);
        if (StringUtils.hasText(traceId)) {
            translated.withTraceId(traceId);
        }
        recordTranslated("unknown_translated");
        appResponse.setException(translated);
    }

    private BusinessException buildTranslatedBusinessException(int code,
                                                               String baseMessage,
                                                               Throwable originalException,
                                                               @Nullable AtengDubboExceptionProperties exceptionProps,
                                                               @Nullable String traceId) {
        boolean sanitize = exceptionProps == null || exceptionProps.isSanitizeUntrustedCause();
        List<String> trustedPackages = exceptionProps != null ? exceptionProps.getTrustedCausePackages() : null;
        Throwable untrustedCause = sanitize
                ? DubboExceptionUtils.findFirstUntrustedCause(originalException, trustedPackages)
                : null;
        BusinessException translated = untrustedCause == null
                ? new BusinessException(code, baseMessage, originalException)
                : new BusinessException(code, formatSanitizedCauseMessage(baseMessage, untrustedCause));
        return StringUtils.hasText(traceId) ? translated.withTraceId(traceId) : translated;
    }

    private static void copyBusinessExceptionMetadata(BusinessException source,
                                                      BusinessException target,
                                                      @Nullable String traceId) {
        if (StringUtils.hasText(traceId)) {
            target.withTraceId(traceId);
        }
        if (StringUtils.hasText(source.getMessageKey())) {
            target.withMessageKey(source.getMessageKey(), source.getArgs());
        } else if (source.getArgs() != null && source.getArgs().length > 0) {
            target.withArgs(source.getArgs());
        }
    }

    private static String formatSanitizedCauseMessage(String baseMessage, Throwable untrustedCause) {
        String simpleName = untrustedCause != null ? untrustedCause.getClass().getSimpleName() : "Unknown";
        return (baseMessage != null && baseMessage.contains(simpleName))
                ? baseMessage
                : baseMessage + " [cause=" + simpleName + "]";
    }

    private static void recordTranslated(String type) {
        DubboMetricsManager manager = DubboPropertiesHolder.getMetricsManager();
        if (manager == null) {
            manager = DubboMetricsManager.getActiveInstance();
        }
        if (manager != null) {
            manager.recordExceptionTranslated(CommonConstants.PROVIDER_SIDE, type);
        }
    }

    @Override
    public void onError(Throwable t, Invoker<?> invoker, Invocation invocation) {
        log.error("[DUBBO] Provider 执行发生系统调用错误: service={}, method={}, error={}",
                DubboAttachmentSupport.resolveServiceName(invoker),
                DubboExceptionUtils.resolveMethodName(invocation),
                t.getMessage(), t);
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
