package io.github.atengk.cloud.dubbo.support;

import io.github.atengk.boot.core.code.CommonResultCode;
import io.github.atengk.boot.core.code.IResultCode;
import io.github.atengk.boot.core.exception.BusinessException;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.ConstraintViolationException;
import org.apache.dubbo.common.URL;
import org.apache.dubbo.common.constants.CommonConstants;
import org.apache.dubbo.common.utils.ConfigUtils;
import org.apache.dubbo.remoting.http12.exception.HttpStatusException;
import org.apache.dubbo.remoting.transport.ExceedPayloadLimitException;
import org.apache.dubbo.rpc.Constants;
import org.apache.dubbo.rpc.Invocation;
import org.apache.dubbo.rpc.Invoker;
import org.apache.dubbo.rpc.RpcException;
import org.apache.dubbo.rpc.service.GenericService;
import org.apache.dubbo.rpc.support.RpcUtils;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;

import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.function.Predicate;
import java.util.stream.Collectors;

/**
 * Dubbo 异常研判、状态码精细映射、Sentinel 零依赖识别与格式化公共工具类
 *
 * @author Ateng
 * @since 2026-10-28
 */
public final class DubboExceptionUtils {

    /**
     * 网关/RPC 调用超时标准状态码 (504 GATEWAY_TIMEOUT)
     */
    public static final int GATEWAY_TIMEOUT_CODE = 504;

    /**
     * 兼容新版与发布态 {@code ateng-boot-core:1.2.2} 的扩展结果码解析常量
     */
    private static final IResultCode RESULT_GATEWAY_TIMEOUT = resolveResultCode("GATEWAY_TIMEOUT", 504, "RPC 调用超时");
    private static final IResultCode RESULT_PAYLOAD_TOO_LARGE = resolveResultCode("PAYLOAD_TOO_LARGE", 413, "请求或响应报文载荷超出上限");

    private static final String SENTINEL_BLOCK_EXCEPTION_CLASS = "com.alibaba.csp.sentinel.slots.block.BlockException";
    private static final String SENTINEL_AUTHORITY_EXCEPTION_CLASS = "com.alibaba.csp.sentinel.slots.block.authority.AuthorityException";

    private static final int MAX_CAUSE_DEPTH = 32;

    private DubboExceptionUtils() {
    }

    private static IResultCode resolveResultCode(String commonEnumName, int fallbackCode, String fallbackMsg) {
        try {
            return Enum.valueOf(CommonResultCode.class, commonEnumName);
        } catch (IllegalArgumentException ex) {
            return new DubboFallbackResultCode(fallbackCode, fallbackMsg);
        }
    }

    private record DubboFallbackResultCode(Integer code, String msg) implements IResultCode {
        @Override
        public Integer getCode() {
            return code;
        }

        @Override
        public String getMsg() {
            return msg;
        }
    }

    /**
     * 判断是否为线程池过载拒绝异常
     *
     * @param throwable 待检测的异常
     * @return 是否为过载异常
     */
    public static boolean isOverloadException(@Nullable Throwable throwable) {
        return hasCause(throwable, current -> {
            if (current instanceof RejectedExecutionException) {
                return true;
            }
            if (current instanceof HttpStatusException httpEx
                    && httpEx.getStatusCode() == CommonResultCode.TOO_MANY_REQUESTS.getCode()) {
                return true;
            }
            String message = current.getMessage();
            if (message != null) {
                String lower = message.toLowerCase(Locale.ROOT);
                return lower.contains("thread pool is exhausted")
                        || lower.contains("threadpool is exhausted")
                        || lower.contains("threads can not be used anymore")
                        || lower.contains("errorcode=429")
                        || lower.contains("status=429");
            }
            return false;
        });
    }

    /**
     * 判断异常因果链是否包含报文载荷超限异常 ({@link ExceedPayloadLimitException})
     *
     * @param throwable 待检测异常
     * @return 是否为载荷超限异常
     */
    public static boolean isPayloadTooLargeException(@Nullable Throwable throwable) {
        return hasCause(throwable, current -> {
            if (current instanceof ExceedPayloadLimitException) {
                return true;
            }
            String message = current.getMessage();
            if (message != null) {
                String lower = message.toLowerCase(Locale.ROOT);
                return lower.contains("data length too large")
                        || lower.contains("exceedpayloadlimitexception")
                        || lower.contains("exceed payload limit");
            }
            return false;
        });
    }

    /**
     * 零依赖探测异常因果链是否包含 Sentinel {@code BlockException}（限流 / 熔断 / 热点 / 系统保护 / 授权拦截）
     *
     * @param throwable 待检测异常
     * @return 首个命中的 Sentinel 限流异常节点，未命中返回 {@code null}
     */
    @Nullable
    public static Throwable findSentinelBlockException(@Nullable Throwable throwable) {
        return findCause(throwable, current -> isAssignableToClassName(current.getClass(), SENTINEL_BLOCK_EXCEPTION_CLASS));
    }

    /**
     * 零依赖判断指定 Sentinel 限流异常是否为授权拦截 ({@code AuthorityException})
     *
     * @param throwable Sentinel 异常节点
     * @return true 表示授权拦截（应映射为 403 FORBIDDEN）
     */
    public static boolean isSentinelAuthorityException(@Nullable Throwable throwable) {
        return throwable != null && isAssignableToClassName(throwable.getClass(), SENTINEL_AUTHORITY_EXCEPTION_CLASS);
    }

    private static boolean isAssignableToClassName(@Nullable Class<?> clazz, String targetClassName) {
        Class<?> current = clazz;
        while (current != null && current != Object.class) {
            if (targetClassName.equals(current.getName())) {
                return true;
            }
            current = current.getSuperclass();
        }
        return false;
    }

    /**
     * 沿着异常链路深度探测查找 {@link ConstraintViolationException}
     *
     * @param throwable 待检测的异常
     * @return ConstraintViolationException 实例，未找到返回 null
     */
    @Nullable
    public static ConstraintViolationException findConstraintViolationException(@Nullable Throwable throwable) {
        return (ConstraintViolationException) findCause(throwable, ConstraintViolationException.class::isInstance);
    }

    /**
     * 判断当前消费端 Invoker URL 是否配置了有效原生 mock 参数
     *
     * @param invoker    Dubbo 调用器
     * @param invocation 当前 RPC 调用元数据
     * @return true 表示已配置有效 mock（如 true、fail:...、force:...、自定义 Mock 类名），false 表示未配置或为 false/null/0/N/A
     */
    public static boolean hasEffectiveMock(@Nullable Invoker<?> invoker, @Nullable Invocation invocation) {
        if (invoker == null || invoker.getUrl() == null) {
            return false;
        }
        URL url = invoker.getUrl();
        String methodName = invocation != null ? RpcUtils.getMethodName(invocation) : null;
        String mockValue = StringUtils.hasText(methodName)
                ? url.getMethodParameter(methodName, Constants.MOCK_KEY, Boolean.FALSE.toString())
                : url.getParameter(Constants.MOCK_KEY, Boolean.FALSE.toString());
        return ConfigUtils.isNotEmpty(mockValue != null ? mockValue.trim() : null);
    }

    /**
     * 判断是否为消费端 RPC 调用超时异常（支持穿透 Triple {@code ExecutionException -> StatusRpcException} 因果链）
     *
     * @param exception Dubbo 原生 RpcException
     * @return true 表示超时异常
     */
    public static boolean isTimeoutRpcException(@Nullable RpcException exception) {
        if (exception == null) {
            return false;
        }
        return hasCause(exception, current -> current instanceof TimeoutException
                || current instanceof org.apache.dubbo.remoting.TimeoutException
                || (current instanceof RpcException nested
                && (nested.isTimeout() || nested.getCode() == RpcException.TIMEOUT_TERMINATE)));
    }

    /**
     * 判断是否为无可用提供者或路由拒绝类 RPC 异常
     *
     * @param exception Dubbo 原生 RpcException
     * @return true 表示无可用提供者/禁止访问
     */
    public static boolean isNoProviderAvailableException(@Nullable RpcException exception) {
        if (exception == null) {
            return false;
        }
        return hasCause(exception, current -> current instanceof RpcException nested
                && (nested.isForbidden()
                || nested.isNoInvokerAvailableAfterFilter()
                || containsNoProviderMessage(nested.getMessage())));
    }

    /**
     * 判断是否为消费端网络不可达或传输层连接失败异常
     *
     * @param exception Dubbo 原生 RpcException
     * @return true 表示网络异常
     */
    public static boolean isNetworkRpcException(@Nullable RpcException exception) {
        if (exception == null) {
            return false;
        }
        return hasCause(exception, current -> current instanceof RpcException nested && nested.isNetwork());
    }

    private static boolean containsNoProviderMessage(@Nullable String message) {
        if (!StringUtils.hasText(message)) {
            return false;
        }
        String lower = message.toLowerCase(Locale.ROOT);
        return lower.contains("no provider available")
                || lower.contains("no invoker available")
                || (lower.contains("upstream") && lower.contains("is unavailable"));
    }

    /**
     * 将消费端未开启 mock 的原生 {@link RpcException} 因果转译为受管 {@link BusinessException}
     *
     * @param exception Dubbo 原生 RpcException
     * @return 携带原始因果链的受管 BusinessException
     */
    public static BusinessException translateConsumerRpcException(@Nullable RpcException exception) {
        return translateConsumerRpcException(exception, null);
    }

    /**
     * 将消费端未开启 mock 的原生 {@link RpcException} 精细因果转译为受管 {@link BusinessException} 并回填 {@code traceId}
     * <p>
     * 状态码映射契约：
     * 1. 线程池过载 / {@code LIMIT_EXCEED_EXCEPTION} -> {@code 429 TOO_MANY_REQUESTS}；
     * 2. 载荷超限 ({@code ExceedPayloadLimitException}) -> {@code 413 PAYLOAD_TOO_LARGE}；
     * 3. 权限拒绝 ({@code AUTHORIZATION_EXCEPTION}) -> {@code 403 FORBIDDEN}；
     * 4. 方法不存在 ({@code METHOD_NOT_FOUND}) -> {@code 404 NOT_FOUND}；
     * 5. 超时异常 ({@code TIMEOUT_EXCEPTION} / {@code TIMEOUT_TERMINATE}) -> {@code 504 GATEWAY_TIMEOUT}；
     * 6. 网络异常 / 禁止访问 / 无可用提供者 -> {@code 503 SERVICE_UNAVAILABLE}；
     * 7. 其他未知 {@link RpcException} -> {@code 500 INTERNAL_SERVER_ERROR}；
     * 100% 保留原始 {@link RpcException} 作为直接 {@code cause}。
     * </p>
     *
     * @param exception Dubbo 原生 RpcException
     * @param traceId   当前调用链路追踪号（可空）
     * @return 携带原始因果链与 traceId 的受管 BusinessException
     */
    public static BusinessException translateConsumerRpcException(@Nullable RpcException exception,
                                                                  @Nullable String traceId) {
        String cleanTraceId = DubboContextHeaderSupport.normalize(traceId);
        if (exception == null) {
            return new BusinessException(CommonResultCode.INTERNAL_SERVER_ERROR, "RPC 消费端调用发生未知异常")
                    .withTraceId(cleanTraceId);
        }
        String detail = StringUtils.hasText(exception.getMessage())
                ? exception.getMessage()
                : exception.getClass().getSimpleName();
        BusinessException translated;
        if (isOverloadException(exception)) {
            translated = new BusinessException(
                    CommonResultCode.TOO_MANY_REQUESTS,
                    "服务端并发线程池已耗尽，触发过载保护限流",
                    exception
            );
        } else if (isPayloadTooLargeException(exception)) {
            translated = new BusinessException(
                    RESULT_PAYLOAD_TOO_LARGE,
                    "RPC 报文载荷超出安全上限 (PAYLOAD_TOO_LARGE): " + detail,
                    exception
            );
        } else if (exception.isLimitExceed() || exception.getCode() == RpcException.LIMIT_EXCEEDED_EXCEPTION) {
            translated = new BusinessException(
                    CommonResultCode.TOO_MANY_REQUESTS,
                    "RPC 触发限流并发上限 (TOO_MANY_REQUESTS): " + detail,
                    exception
            );
        } else if (exception.isAuthorization() || exception.getCode() == RpcException.AUTHORIZATION_EXCEPTION) {
            translated = new BusinessException(
                    CommonResultCode.FORBIDDEN,
                    "RPC 调用鉴权拒绝 (FORBIDDEN): " + detail,
                    exception
            );
        } else if (exception.getCode() == RpcException.METHOD_NOT_FOUND) {
            translated = new BusinessException(
                    CommonResultCode.NOT_FOUND,
                    "RPC 目标方法不存在 (NOT_FOUND): " + detail,
                    exception
            );
        } else if (isTimeoutRpcException(exception)) {
            translated = new BusinessException(
                    RESULT_GATEWAY_TIMEOUT,
                    "RPC 调用超时 (GATEWAY_TIMEOUT): " + detail,
                    exception
            );
        } else if (isNetworkRpcException(exception) || isNoProviderAvailableException(exception)) {
            translated = new BusinessException(
                    CommonResultCode.SERVICE_UNAVAILABLE,
                    "RPC 下游服务不可用: " + detail,
                    exception
            );
        } else {
            translated = new BusinessException(
                    CommonResultCode.INTERNAL_SERVER_ERROR,
                    "RPC 消费端调用异常: " + detail,
                    exception
            );
        }
        return cleanTraceId != null ? translated.withTraceId(cleanTraceId) : translated;
    }

    /**
     * 沿异常因果链匹配指定断言条件（内置环路防卫上限，避免自引用循环导致死循环）
     *
     * @param throwable 起始异常
     * @param predicate 匹配断言
     * @return 因果链上任意节点满足断言则返回 true
     */
    public static boolean hasCause(@Nullable Throwable throwable, @Nullable Predicate<Throwable> predicate) {
        return findCause(throwable, predicate) != null;
    }

    @Nullable
    private static Throwable findCause(@Nullable Throwable throwable, @Nullable Predicate<Throwable> predicate) {
        if (throwable == null || predicate == null) {
            return null;
        }
        Throwable current = throwable;
        for (int depth = 0; current != null && depth < MAX_CAUSE_DEPTH; depth++) {
            if (predicate.test(current)) {
                return current;
            }
            Throwable next = current.getCause();
            if (next == current) {
                break;
            }
            current = next;
        }
        return null;
    }

    /**
     * 安全提取 RPC 调用方法名（空值或空白时回落为 {@code "unknown"}）
     *
     * @param invocation RPC 调用元数据
     * @return 非空方法名
     */
    public static String resolveMethodName(@Nullable Invocation invocation) {
        if (invocation == null) {
            return "unknown";
        }
        String methodName = RpcUtils.getMethodName(invocation);
        return StringUtils.hasText(methodName) ? methodName : "unknown";
    }

    /**
     * 格式化 JSR-303 参数校验违规集合为结构化文本
     *
     * @param violations 校验违规集合
     * @return 格式化后的错误描述
     */
    public static String formatConstraintViolations(@Nullable Set<? extends ConstraintViolation<?>> violations) {
        return formatConstraintViolations(violations, null);
    }

    /**
     * 格式化 JSR-303 参数校验违规集合为结构化文本（支持前置集合/数组索引或 Map 键路径）
     *
     * @param violations 校验违规集合
     * @param pathPrefix 所属容器元素路径前缀（如 {@code "[1]"} 或 {@code "[vip]"}，可为空）
     * @return 格式化后的错误描述
     */
    public static String formatConstraintViolations(@Nullable Set<? extends ConstraintViolation<?>> violations,
                                                    @Nullable String pathPrefix) {
        if (violations == null || violations.isEmpty()) {
            return "参数校验失败";
        }
        String normalizedPrefix = StringUtils.hasText(pathPrefix) ? pathPrefix.trim() : "";
        return violations.stream()
                .map(v -> {
                    String path = v.getPropertyPath() != null ? v.getPropertyPath().toString() : "";
                    int dotIdx = path.lastIndexOf('.');
                    String field = dotIdx >= 0 ? path.substring(dotIdx + 1) : path;
                    String fullPath = normalizedPrefix.isEmpty()
                            ? field
                            : (StringUtils.hasText(field) ? normalizedPrefix + "." + field : normalizedPrefix);
                    return StringUtils.hasText(fullPath) ? fullPath + " " + v.getMessage() : v.getMessage();
                })
                .distinct()
                .collect(Collectors.joining("; ", "参数校验失败: ", ""));
    }

    /**
     * 判断指定类型是否为 Dubbo StreamObserver 流式观察者
     *
     * @param clazz 类对象
     * @return 是否为 StreamObserver
     */
    public static boolean isStreamObserver(@Nullable Class<?> clazz) {
        if (clazz == null) {
            return false;
        }
        return "org.apache.dubbo.common.stream.StreamObserver".equals(clazz.getName())
                || "org.apache.dubbo.rpc.protocol.tri.observer.CallStreamObserver".equals(clazz.getName())
                || clazz.getName().contains("StreamObserver");
    }

    /**
     * 判断当前 RPC 调用是否为泛化调用 ({@link GenericService} 接口或 {@code $invoke}/{@code $invokeAsync} 方法)
     *
     * @param invoker    Dubbo 调用器
     * @param invocation RPC 调用元数据
     * @return true 表示为泛化调用
     */
    public static boolean isGenericInvocation(@Nullable Invoker<?> invoker, @Nullable Invocation invocation) {
        if (invoker != null && invoker.getInterface() != null
                && GenericService.class.isAssignableFrom(invoker.getInterface())) {
            return true;
        }
        if (invocation == null) {
            return false;
        }
        String methodName = RpcUtils.getMethodName(invocation);
        return CommonConstants.$INVOKE.equals(methodName)
                || CommonConstants.$INVOKE_ASYNC.equals(methodName);
    }

    /**
     * 判断当前 RPC 调用是否为 Triple 流式通信调用 (入参或返回值包含 StreamObserver)
     *
     * @param invocation RPC 调用元数据
     * @return 是否为流式通信调用
     */
    public static boolean isStreamInvocation(@Nullable Invocation invocation) {
        if (invocation == null) {
            return false;
        }
        Class<?>[] parameterTypes = invocation.getParameterTypes();
        if (parameterTypes != null) {
            for (Class<?> paramType : parameterTypes) {
                if (isStreamObserver(paramType)) {
                    return true;
                }
            }
        }
        Class<?> returnType = RpcUtils.getReturnType(invocation);
        return isStreamObserver(returnType);
    }

    /**
     * 校验异常及其整个因果链（含 suppressed 异常）是否全部属于可信序列化白名单包前缀
     *
     * @param throwable            待校验异常
     * @param extraTrustedPackages 额外配置的可信包前缀列表
     * @return true 表示因果链全部可信
     */
    public static boolean isTrustedCauseChain(@Nullable Throwable throwable, @Nullable List<String> extraTrustedPackages) {
        return findFirstUntrustedCause(throwable, extraTrustedPackages) == null;
    }

    /**
     * 在异常自身的嵌套因果（{@code getCause()} 与 {@code getSuppressed()}）中查找首个非白名单第三方包异常
     *
     * @param throwable            待检外层异常
     * @param extraTrustedPackages 额外配置的可信包前缀列表
     * @return 首个非白名单嵌套异常；若无则返回 {@code null}
     */
    @Nullable
    public static Throwable findUntrustedNestedCause(@Nullable Throwable throwable,
                                                     @Nullable List<String> extraTrustedPackages) {
        if (throwable == null) {
            return null;
        }
        Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
        visited.add(throwable);
        if (throwable.getCause() != null) {
            Throwable nestedUntrusted = findUntrustedNodeRecursive(throwable.getCause(), extraTrustedPackages, visited, 1);
            if (nestedUntrusted != null) {
                return nestedUntrusted;
            }
        }
        for (Throwable suppressed : throwable.getSuppressed()) {
            Throwable suppressedUntrusted = findUntrustedNodeRecursive(suppressed, extraTrustedPackages, visited, 1);
            if (suppressedUntrusted != null) {
                return suppressedUntrusted;
            }
        }
        return null;
    }

    /**
     * 在异常因果链（含 suppressed 异常）中查找首个非白名单第三方包异常实例
     *
     * @param throwable            待检异常
     * @param extraTrustedPackages 额外配置的可信包前缀列表
     * @return 首个非白名单异常实例；若整条链路全部可信或入参为 {@code null} 则返回 {@code null}
     */
    @Nullable
    public static Throwable findFirstUntrustedCause(@Nullable Throwable throwable,
                                                    @Nullable List<String> extraTrustedPackages) {
        if (throwable == null) {
            return null;
        }
        Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
        return findUntrustedNodeRecursive(throwable, extraTrustedPackages, visited, 0);
    }

    @Nullable
    private static Throwable findUntrustedNodeRecursive(@Nullable Throwable node,
                                                        @Nullable List<String> extraTrustedPackages,
                                                        Set<Throwable> visited,
                                                        int depth) {
        if (node == null) {
            return null;
        }
        if (depth >= MAX_CAUSE_DEPTH) {
            return node;
        }
        if (!visited.add(node)) {
            return null;
        }
        if (!isTrustedExceptionClass(node.getClass(), extraTrustedPackages)) {
            return node;
        }
        if (node.getCause() != null) {
            Throwable nestedUntrusted = findUntrustedNodeRecursive(node.getCause(), extraTrustedPackages, visited, depth + 1);
            if (nestedUntrusted != null) {
                return nestedUntrusted;
            }
        }
        for (Throwable suppressed : node.getSuppressed()) {
            Throwable suppressedUntrusted = findUntrustedNodeRecursive(suppressed, extraTrustedPackages, visited, depth + 1);
            if (suppressedUntrusted != null) {
                return suppressedUntrusted;
            }
        }
        return null;
    }

    private static boolean isTrustedExceptionClass(@Nullable Class<?> clazz, @Nullable List<String> extraTrustedPackages) {
        if (clazz == null) {
            return true;
        }
        String className = clazz.getName();
        if (className.startsWith("java.")
                || className.startsWith("javax.")
                || className.startsWith("jakarta.")
                || className.startsWith("io.github.atengk.")) {
            return true;
        }
        if (extraTrustedPackages != null) {
            for (String rawPrefix : extraTrustedPackages) {
                if (!StringUtils.hasText(rawPrefix)) {
                    continue;
                }
                String prefix = rawPrefix.trim();
                String prefixWithDot = prefix.endsWith(".") ? prefix : prefix + ".";
                if (className.equals(prefix) || className.startsWith(prefixWithDot)) {
                    return true;
                }
            }
        }
        return false;
    }
}
