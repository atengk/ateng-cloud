package io.github.atengk.cloud.traffic.aspect;

import io.github.atengk.cloud.traffic.annotation.TrafficTag;
import io.github.atengk.cloud.traffic.constant.TrafficConstants;
import io.github.atengk.cloud.traffic.context.TrafficContext;
import io.github.atengk.cloud.traffic.context.TrafficContextHolder;
import io.github.atengk.cloud.traffic.util.TrafficSanitizer;
import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.annotation.Around;
import org.aspectj.lang.annotation.Aspect;
import org.aspectj.lang.reflect.MethodSignature;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.aop.support.AopUtils;
import org.springframework.context.EmbeddedValueResolverAware;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.AnnotatedElementUtils;
import org.springframework.core.env.Environment;
import org.springframework.lang.Nullable;
import org.springframework.util.ClassUtils;
import org.springframework.util.StringUtils;
import org.springframework.util.StringValueResolver;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.lang.reflect.Method;

/**
 * 声明式流量染色与泳道绑定切面（同步阻塞与 Reactor {@code Mono}/{@code Flux} 双栈支持）
 *
 * <p>遵循微服务流量治理铁律：
 * <ol>
 *     <li>自动拦截标注了 {@link TrafficTag} 的方法或类，方法级注解优先级高于类级注解；</li>
 *     <li>纳秒级轻量解析静态字符串或 {@code ${...}} 属性占位符，坚决杜绝 SpEL 防范 RCE；</li>
 *     <li>支持基线保留字（{@code baseline}/{@code default}/{@code none}）在当前作用域内临时清空灰度染色，
 *     对非基线标签执行安全字符集校验（开发者注解免受公网白名单阻断）；</li>
 *     <li>通过 {@link TrafficContextHolder#captureSnapshot()} 与 {@link TrafficContextHolder#restoreSnapshot}
 *     在 {@code finally} 中确定性还原全部三元组与三键 MDC；</li>
 *     <li>借助 {@link ClassUtils#isPresent} 与静态内部辅助类隔离 Reactor 类型，对返回 {@code Mono}/{@code Flux} 的
 *     响应式方法自动挂载 {@code contextWrite} 跨线程透传，同时在无 Reactor 环境下零类加载依赖。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-31
 */
@Aspect
public class TrafficTagAspect implements EmbeddedValueResolverAware, Ordered {

    private static final Logger log = LoggerFactory.getLogger(TrafficTagAspect.class);

    private static final boolean REACTOR_PRESENT = ClassUtils.isPresent(
            "reactor.core.publisher.Mono", TrafficTagAspect.class.getClassLoader());

    private final Environment environment;
    private StringValueResolver valueResolver;
    private final int order;

    public TrafficTagAspect() {
        this(null, Ordered.HIGHEST_PRECEDENCE + 50);
    }

    public TrafficTagAspect(Environment environment) {
        this(environment, Ordered.HIGHEST_PRECEDENCE + 50);
    }

    public TrafficTagAspect(Environment environment, int order) {
        this.environment = environment;
        this.order = order;
    }

    @Override
    public void setEmbeddedValueResolver(StringValueResolver resolver) {
        this.valueResolver = resolver;
    }

    @Override
    public int getOrder() {
        return order;
    }

    /**
     * 环绕拦截带有 {@link TrafficTag} 注解的方法与类
     *
     * @param joinPoint 连接点
     * @return 方法执行结果
     * @throws Throwable 业务异常
     */
    @Around("@annotation(io.github.atengk.cloud.traffic.annotation.TrafficTag) || @within(io.github.atengk.cloud.traffic.annotation.TrafficTag)")
    public Object around(ProceedingJoinPoint joinPoint) throws Throwable {
        if (!(joinPoint.getSignature() instanceof MethodSignature methodSignature)) {
            return joinPoint.proceed();
        }

        Method method = methodSignature.getMethod();
        Class<?> targetClass = (joinPoint.getTarget() != null)
                ? joinPoint.getTarget().getClass()
                : joinPoint.getSignature().getDeclaringType();

        Method specificMethod = AopUtils.getMostSpecificMethod(method, targetClass);

        // 1. 优先读取方法级注解，缺失时回退至类级注解（方法级优先）
        TrafficTag annotation = AnnotatedElementUtils.findMergedAnnotation(specificMethod, TrafficTag.class);
        if (annotation == null && targetClass != null) {
            annotation = AnnotatedElementUtils.findMergedAnnotation(targetClass, TrafficTag.class);
        }
        if (annotation == null) {
            return joinPoint.proceed();
        }

        // 2. 提取并安全解析标签与可选泳道名（支持静态文本与 ${...} 属性占位符）
        String rawTag = StringUtils.hasText(annotation.tag()) ? annotation.tag() : annotation.value();
        String resolvedTag = resolvePlaceholder(rawTag);
        if (!StringUtils.hasText(resolvedTag)) {
            return joinPoint.proceed();
        }

        boolean baselineClear = TrafficSanitizer.isBaselineTag(resolvedTag);
        TrafficContext targetContext = null;
        if (!baselineClear) {
            if (!TrafficSanitizer.isValidTagFormat(resolvedTag)) {
                log.warn("[TrafficAspect] @TrafficTag 标签格式非法，跳过绑定 [tag='{}', method='{}']",
                        TrafficSanitizer.sanitizeForLog(resolvedTag, 64), specificMethod.getName());
                return joinPoint.proceed();
            }
            String resolvedLane = resolvePlaceholder(annotation.lane());
            String sanitizedLane = TrafficSanitizer.sanitizeMetadataValue(resolvedLane);
            targetContext = TrafficContext.of(resolvedTag.trim(), sanitizedLane, null);
        }

        boolean reactiveReturn = REACTOR_PRESENT && ReactiveTrafficTagHelper.isReactiveReturnType(specificMethod.getReturnType());
        if (reactiveReturn) {
            return proceedReactive(joinPoint, specificMethod, targetContext, baselineClear, annotation.override());
        }

        return proceedBlocking(joinPoint, specificMethod, targetContext, baselineClear, annotation.override());
    }

    private Object proceedBlocking(ProceedingJoinPoint joinPoint,
                                   Method specificMethod,
                                   @Nullable TrafficContext targetContext,
                                   boolean baselineClear,
                                   boolean override) throws Throwable {
        String currentTag = TrafficContextHolder.getTag();
        boolean hasCurrentTag = StringUtils.hasText(currentTag);

        // 3. 判定继承与覆盖语义：override=false 且当前已有有效标签时，保留继承原标签
        if (!override && hasCurrentTag) {
            if (log.isDebugEnabled()) {
                log.debug("[TrafficAspect] 当前已有流量标签且 override=false，继承上级标签 [currentTag='{}', method='{}']",
                        currentTag, specificMethod.getName());
            }
            return joinPoint.proceed();
        }

        // 4. 捕获完整三元组与三键 MDC 快照，并在 finally 确定性还原
        TrafficContextHolder.TrafficSnapshot previousSnapshot = TrafficContextHolder.captureSnapshot();
        try {
            if (baselineClear) {
                TrafficContextHolder.clear();
            } else if (targetContext != null) {
                TrafficContextHolder.setContext(targetContext);
            }
            return joinPoint.proceed();
        } finally {
            TrafficContextHolder.restoreSnapshot(previousSnapshot);
        }
    }

    private Object proceedReactive(ProceedingJoinPoint joinPoint,
                                   Method specificMethod,
                                   @Nullable TrafficContext targetContext,
                                   boolean baselineClear,
                                   boolean override) throws Throwable {
        // 同步组装阶段同样短暂保护 ThreadLocal（供同步部分读取），退出组装立即还原，订阅期由 Reactor Context 接管
        TrafficContextHolder.TrafficSnapshot previousSnapshot = TrafficContextHolder.captureSnapshot();
        Object result;
        try {
            if (override || !StringUtils.hasText(TrafficContextHolder.getTag())) {
                if (baselineClear) {
                    TrafficContextHolder.clear();
                } else if (targetContext != null) {
                    TrafficContextHolder.setContext(targetContext);
                }
            }
            result = joinPoint.proceed();
        } finally {
            TrafficContextHolder.restoreSnapshot(previousSnapshot);
        }
        return ReactiveTrafficTagHelper.wrapReactiveResult(result, targetContext, baselineClear, override);
    }

    /**
     * 安全解析占位符文本，严格禁止未解析的 {@code ${...}} 占位符或 {@code "null"} 脏字面量穿透
     */
    @Nullable
    private String resolvePlaceholder(@Nullable String rawValue) {
        if (!StringUtils.hasText(rawValue)) {
            return null;
        }
        String trimmed = rawValue.trim();
        String resolved = trimmed;
        if (valueResolver != null) {
            try {
                String val = valueResolver.resolveStringValue(trimmed);
                if (StringUtils.hasText(val)) {
                    resolved = val.trim();
                }
            } catch (Exception ex) {
                log.warn("[TrafficAspect] 解析 @TrafficTag 占位符异常，回退原始值 [value='{}', cause='{}']",
                        TrafficSanitizer.sanitizeForLog(trimmed, 64),
                        TrafficSanitizer.sanitizeForLog(ex.getMessage(), 128));
            }
        } else if (environment != null) {
            try {
                String val = environment.resolvePlaceholders(trimmed);
                if (StringUtils.hasText(val)) {
                    resolved = val.trim();
                }
            } catch (Exception ex) {
                log.warn("[TrafficAspect] 通过 Environment 解析 @TrafficTag 占位符异常 [value='{}', cause='{}']",
                        TrafficSanitizer.sanitizeForLog(trimmed, 64),
                        TrafficSanitizer.sanitizeForLog(ex.getMessage(), 128));
            }
        }

        if (resolved.contains("${") && resolved.contains("}")) {
            log.warn("[TrafficAspect] @TrafficTag 包含未解析的环境占位符，跳过绑定 [raw='{}']",
                    TrafficSanitizer.sanitizeForLog(trimmed, 64));
            return null;
        }
        if ("null".equalsIgnoreCase(resolved)) {
            return null;
        }
        return resolved;
    }

    /**
     * 静态内部类隔离 Reactor {@link Mono}/{@link Flux} 字节码依赖，确保纯 Servlet 环境零类加载风险
     */
    private static final class ReactiveTrafficTagHelper {

        static boolean isReactiveReturnType(Class<?> returnType) {
            return Mono.class.isAssignableFrom(returnType) || Flux.class.isAssignableFrom(returnType);
        }

        static Object wrapReactiveResult(@Nullable Object result,
                                         @Nullable TrafficContext targetContext,
                                         boolean baselineClear,
                                         boolean override) {
            if (result instanceof Mono<?> mono) {
                return mono.contextWrite(ctx -> mutateContext(ctx, targetContext, baselineClear, override));
            }
            if (result instanceof Flux<?> flux) {
                return flux.contextWrite(ctx -> mutateContext(ctx, targetContext, baselineClear, override));
            }
            return result;
        }

        private static reactor.util.context.Context mutateContext(reactor.util.context.Context ctx,
                                                                  @Nullable TrafficContext targetContext,
                                                                  boolean baselineClear,
                                                                  boolean override) {
            boolean hasExisting = hasExistingReactiveTag(ctx);
            if (!override && hasExisting) {
                return ctx;
            }
            if (baselineClear) {
                return ctx.delete(TrafficContext.class).delete(TrafficConstants.GATEWAY_TRAFFIC_TAG_CONTEXT_KEY);
            }
            if (targetContext != null && targetContext.hasTag()) {
                return ctx.put(TrafficContext.class, targetContext)
                        .delete(TrafficConstants.GATEWAY_TRAFFIC_TAG_CONTEXT_KEY);
            }
            return ctx;
        }

        private static boolean hasExistingReactiveTag(reactor.util.context.Context ctx) {
            if (ctx.hasKey(TrafficContext.class)) {
                TrafficContext existing = ctx.get(TrafficContext.class);
                if (existing != null && existing.hasTag()) {
                    return true;
                }
            }
            if (ctx.hasKey(TrafficConstants.GATEWAY_TRAFFIC_TAG_CONTEXT_KEY)) {
                Object gwTag = ctx.get(TrafficConstants.GATEWAY_TRAFFIC_TAG_CONTEXT_KEY);
                return gwTag instanceof String s && StringUtils.hasText(s);
            }
            return false;
        }
    }
}
