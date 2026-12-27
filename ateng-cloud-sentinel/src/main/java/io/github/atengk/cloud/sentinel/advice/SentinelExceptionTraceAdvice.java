package io.github.atengk.cloud.sentinel.advice;

import com.alibaba.csp.sentinel.Tracer;
import io.github.atengk.cloud.sentinel.policy.SentinelTracePolicy;
import io.github.atengk.cloud.sentinel.properties.AtengSentinelProperties;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.core.Ordered;
import org.springframework.web.servlet.HandlerExceptionResolver;
import org.springframework.web.servlet.ModelAndView;

/**
 * Web 异常 Sentinel 熔断追踪自动桥接器（Exception Trace Bridge）
 *
 * <p>在全局 {@code @RestControllerAdvice}（如 {@code GlobalExceptionHandler}）消化未受检异常之前，
 * 依托统一 {@link SentinelTracePolicy} 自动对非豁免的服务端故障异常执行单次请求幂等的 {@link Tracer#trace(Throwable)}，
 * 根治 Web 接口异常比例与异常数熔断器因全局异常切面吞噬异常而静默失效的问题，同时默认豁免普通业务异常、
 * 客户端 4xx 参数/协议异常（不含 408/429）与客户端主动断连异常。</p>
 *
 * @author Ateng
 * @since 2026-11-13
 */
public class SentinelExceptionTraceAdvice implements HandlerExceptionResolver, Ordered {

    /**
     * 用于在当前 {@link HttpServletRequest} 中标记异常已被追踪过的请求属性键（保障单次请求幂等）
     */
    public static final String TRACE_RECORDED_ATTRIBUTE = SentinelExceptionTraceAdvice.class.getName() + ".TRACE_RECORDED";

    private final AtengSentinelProperties properties;
    private final SentinelTracePolicy tracePolicy;

    /**
     * 构造 Web 异常 Sentinel 熔断追踪桥接器
     *
     * @param properties Sentinel 配置属性
     */
    public SentinelExceptionTraceAdvice(AtengSentinelProperties properties) {
        this(properties, null);
    }

    /**
     * 使用共享统一策略判定器构造 Web 异常 Sentinel 熔断追踪桥接器
     *
     * @param properties  Sentinel 配置属性
     * @param tracePolicy 统一异常追踪豁免策略判定器
     */
    public SentinelExceptionTraceAdvice(AtengSentinelProperties properties, SentinelTracePolicy tracePolicy) {
        this.properties = properties != null ? properties : new AtengSentinelProperties();
        this.tracePolicy = tracePolicy != null ? tracePolicy : new SentinelTracePolicy(this.properties);
    }

    /**
     * 高优先级运行于 {@code ExceptionHandlerExceptionResolver}(order=0) 及
     * {@link SentinelBlockExceptionAdvice} 之前，仅负责向当前活跃 Sentinel 上下文桥接异常计数，
     * 恒返回 {@code null} 以无缝放行至后续全局异常响应渲染。
     *
     * @return 优先级值 {@code Ordered.HIGHEST_PRECEDENCE + 50}
     */
    @Override
    public int getOrder() {
        return Ordered.HIGHEST_PRECEDENCE + 50;
    }

    @Override
    public ModelAndView resolveException(
            HttpServletRequest request,
            HttpServletResponse response,
            Object handler,
            Exception ex) {
        if (!properties.getTrace().isEnabled() || ex == null) {
            return null;
        }
        if (request != null && Boolean.TRUE.equals(request.getAttribute(TRACE_RECORDED_ATTRIBUTE))) {
            return null;
        }
        if (tracePolicy.shouldExempt(ex)) {
            return null;
        }
        if (request != null) {
            request.setAttribute(TRACE_RECORDED_ATTRIBUTE, Boolean.TRUE);
        }
        Tracer.trace(ex);
        return null;
    }
}
