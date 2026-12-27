package io.github.atengk.cloud.gateway.filter;

import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.core.Ordered;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.lang.Nullable;
import org.springframework.util.ClassUtils;
import org.springframework.util.StringUtils;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

import java.util.Locale;
import java.util.UUID;

/**
 * 响应式无锁全链路追踪 Trace 边缘 WebFilter
 *
 * <p>升阶至 {@link WebFilter} 最前沿（{@link GatewayConstants#ORDER_TRACE}），覆盖所有请求（含动态 CORS、OpenAPI、
 * Actuator、404 未匹配路由及全部 GlobalFilter 链路）：
 * <ul>
 *     <li>优先协同 Micrometer Tracing / OpenTelemetry 当前激活 Span 的 {@code traceId}（类隔离零强依赖），消除双 TraceId 分裂；</li>
 *     <li>其次解析符合严格契约的入站 {@code X-Trace-Id}（拒绝 {@code "null"} 脏字面量）或严格 4 段 W3C {@code traceparent}
 *     （{@code <2hex-version(!=ff)>-<32hex-traceId(!=全0)>-<16hex-parentId(!=全0)>-<2hex-flags>}），丢弃并剥离非法入站 {@code traceparent}；</li>
 *     <li>写入 {@link GatewayConstants#ATTR_TRACE_ID}、Reactor Context（含 {@code traceId} 键）与出站 {@code X-Trace-Id} 单值归一响应头；</li>
 *     <li>全程无锁且严格在同步入口/退出不常驻污染 EventLoop 线程静态 ThreadLocal。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class GatewayTraceFilter implements WebFilter, Ordered {

    private static final Logger log = LoggerFactory.getLogger(GatewayTraceFilter.class);

    /**
     * 合法入站 TraceId 最大长度上限（与下游 Feign / Dubbo / Web TraceFilter 严格对齐）
     */
    public static final int MAX_TRACE_ID_LENGTH = 64;

    private static final boolean MICROMETER_TRACING_PRESENT = ClassUtils.isPresent(
            "io.micrometer.tracing.Tracer", GatewayTraceFilter.class.getClassLoader());

    @Nullable
    private final Object tracer;

    public GatewayTraceFilter() {
        this(null);
    }

    /**
     * 构造支持可选 Micrometer {@code Tracer} 协同的追踪过滤器（参数类型声明为 {@link Object} 保障绝对类隔离）
     *
     * @param tracer 可选 Micrometer {@code Tracer} 实例
     */
    public GatewayTraceFilter(@Nullable Object tracer) {
        this.tracer = tracer;
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        // 1. 解析或生成权威安全 traceId，并判定入站 traceparent 是否非法需剥离
        TraceResolution resolution = resolveTrace(exchange.getRequest());
        String traceId = resolution.traceId();

        // 2. 存入 Exchange 属性供网关异常处理器、限流、CORS 与审计日志统一读取
        exchange.getAttributes().put(GatewayConstants.ATTR_TRACE_ID, traceId);

        // 3. 注册响应提交前钩子，无条件将出站 X-Trace-Id 归一为网关权威单值，避免与下游响应头追加叠加
        exchange.getResponse().beforeCommit(() -> {
            exchange.getResponse().getHeaders().set(GatewayConstants.X_TRACE_ID, traceId);
            return Mono.empty();
        });

        // 4. 重写下游请求头：单值覆写 X-Trace-Id，若入站 traceparent 非法则物理剥离防污染下游
        ServerHttpRequest mutatedRequest = exchange.getRequest().mutate()
                .headers(headers -> {
                    headers.set(GatewayConstants.X_TRACE_ID, traceId);
                    if (resolution.stripMalformedTraceparent()) {
                        headers.remove(GatewayConstants.W3C_TRACEPARENT);
                    }
                })
                .build();

        // 5. 注入 Reactor 响应式 Context（同时兼容 ATTR_TRACE_ID / X_TRACE_ID / 标准 MDC 键 traceId）并安全桥接同步入口 MDC
        String previousMdc = MDC.get(GatewayConstants.MDC_TRACE_ID);
        MDC.put(GatewayConstants.MDC_TRACE_ID, traceId);
        try {
            return chain.filter(exchange.mutate().request(mutatedRequest).build())
                    .contextWrite(context -> context
                            .put(GatewayConstants.ATTR_TRACE_ID, traceId)
                            .put(GatewayConstants.X_TRACE_ID, traceId)
                            .put(GatewayConstants.MDC_TRACE_ID, traceId));
        } finally {
            if (previousMdc != null) {
                MDC.put(GatewayConstants.MDC_TRACE_ID, previousMdc);
            } else {
                MDC.remove(GatewayConstants.MDC_TRACE_ID);
            }
        }
    }

    /**
     * 解析权威 TraceId 并检测非法 traceparent
     */
    private TraceResolution resolveTrace(ServerHttpRequest request) {
        String rawTraceparent = request.getHeaders().getFirst(GatewayConstants.W3C_TRACEPARENT);
        boolean hasRawTraceparent = StringUtils.hasText(rawTraceparent);
        String parsedTraceparentId = hasRawTraceparent ? parseValidTraceparent(rawTraceparent) : null;
        boolean stripMalformedTraceparent = hasRawTraceparent && parsedTraceparentId == null;
        if (stripMalformedTraceparent) {
            log.debug("[GatewayTrace] 丢弃并剥离非法入站 traceparent 标头");
        }

        // 优先级 1：当前激活的 Micrometer / OTel Span traceId（消除与 ateng-boot-observability 双轨分裂）
        String activeSpanTraceId = resolveActiveTracerTraceId();
        if (isValidTraceId(activeSpanTraceId)) {
            return new TraceResolution(activeSpanTraceId, stripMalformedTraceparent);
        }

        // 优先级 2：合法入站 X-Trace-Id（拒绝含首尾空白等非法字符的入站标头，严格按安全字符集校验）
        String inboundTraceId = request.getHeaders().getFirst(GatewayConstants.X_TRACE_ID);
        if (StringUtils.hasText(inboundTraceId)) {
            if (isValidTraceId(inboundTraceId)) {
                return new TraceResolution(inboundTraceId, stripMalformedTraceparent);
            }
            log.debug("[GatewayTrace] 丢弃非法入站 X-Trace-Id 标头，将降级解析 traceparent 或重新生成安全链路号");
        }

        // 优先级 3：合法严格 4 段 W3C traceparent
        if (parsedTraceparentId != null) {
            return new TraceResolution(parsedTraceparentId, false);
        }

        // 优先级 4：兜底生成紧凑 32 位小写无中划线 UUID
        return new TraceResolution(UUID.randomUUID().toString().replace("-", ""), stripMalformedTraceparent);
    }

    @Nullable
    private String resolveActiveTracerTraceId() {
        if (!MICROMETER_TRACING_PRESENT || tracer == null) {
            return null;
        }
        try {
            return TracerBridge.currentTraceId(tracer);
        } catch (Throwable ignored) {
            return null;
        }
    }

    /**
     * 严格按 W3C Trace Context Level 1 规范解析并提取 {@code traceparent} 中的 32 位十六进制 {@code traceId}
     *
     * <p>校验规则（与 {@code ateng-cloud-feign} / {@code ateng-cloud-dubbo} 100% 对齐）：
     * <ul>
     *     <li>必须恰好由 {@code "-"} 拆分为 4 段：{@code version-traceId-parentId-flags}；</li>
     *     <li>{@code version} 为 2 位小写十六进制且不得为保留非法值 {@code ff}；</li>
     *     <li>{@code traceId} 为 32 位十六进制且不得全为 {@code 0}；</li>
     *     <li>{@code parentId} 为 16 位十六进制且不得全为 {@code 0}；</li>
     *     <li>{@code flags} 为 2 位十六进制。</li>
     * </ul>
     * </p>
     *
     * @param traceparent 入站 W3C {@code traceparent} 标头值
     * @return 合法的 32 位小写十六进制 {@code traceId}；格式非法时返回 {@code null}
     */
    @Nullable
    public static String parseValidTraceparent(@Nullable String traceparent) {
        if (!StringUtils.hasText(traceparent)) {
            return null;
        }
        String trimmed = traceparent.trim();
        // 严格 W3C traceparent 长度恒为 55 字符 (2 + 1 + 32 + 1 + 16 + 1 + 2)
        if (trimmed.length() != 55) {
            return null;
        }
        if (trimmed.charAt(2) != '-' || trimmed.charAt(35) != '-' || trimmed.charAt(52) != '-') {
            return null;
        }
        String version = trimmed.substring(0, 2).toLowerCase(Locale.ROOT);
        String traceId = trimmed.substring(3, 35).toLowerCase(Locale.ROOT);
        String parentId = trimmed.substring(36, 52).toLowerCase(Locale.ROOT);
        String flags = trimmed.substring(53, 55).toLowerCase(Locale.ROOT);

        if (!isLowerHex(version) || "ff".equals(version)) {
            return null;
        }
        if (!isLowerHex(traceId) || isAllZero(traceId)) {
            return null;
        }
        if (!isLowerHex(parentId) || isAllZero(parentId)) {
            return null;
        }
        if (!isLowerHex(flags)) {
            return null;
        }
        return traceId;
    }

    /**
     * 校验入站链路追踪号是否符合安全契约（非空、非 {@code "null"} 脏字面量、总长度不超过 64 且仅含 {@code [a-zA-Z0-9\-_.:]}）
     *
     * @param traceId 待校验的链路追踪标识
     * @return 合法返回 {@code true}，否则返回 {@code false}
     */
    public static boolean isValidTraceId(@Nullable String traceId) {
        if (traceId == null || traceId.isEmpty() || traceId.length() > MAX_TRACE_ID_LENGTH) {
            return false;
        }
        if ("null".equalsIgnoreCase(traceId)) {
            return false;
        }
        for (int i = 0; i < traceId.length(); i++) {
            char ch = traceId.charAt(i);
            boolean allowed = (ch >= 'a' && ch <= 'z')
                    || (ch >= 'A' && ch <= 'Z')
                    || (ch >= '0' && ch <= '9')
                    || ch == '-'
                    || ch == '_'
                    || ch == '.'
                    || ch == ':';
            if (!allowed) {
                return false;
            }
        }
        return true;
    }

    private static boolean isLowerHex(String value) {
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'))) {
                return false;
            }
        }
        return !value.isEmpty();
    }

    private static boolean isAllZero(String value) {
        for (int i = 0; i < value.length(); i++) {
            if (value.charAt(i) != '0') {
                return false;
            }
        }
        return true;
    }

    private record TraceResolution(String traceId, boolean stripMalformedTraceparent) {
    }

    private static final class TracerBridge {
        @Nullable
        static String currentTraceId(Object tracerObj) {
            if (tracerObj == null) {
                return null;
            }
            try {
                java.lang.reflect.Method currentSpanMethod = tracerObj.getClass().getMethod("currentSpan");
                Object span = currentSpanMethod.invoke(tracerObj);
                if (span == null) {
                    return null;
                }
                java.lang.reflect.Method contextMethod = span.getClass().getMethod("context");
                Object spanContext = contextMethod.invoke(span);
                if (spanContext == null) {
                    return null;
                }
                java.lang.reflect.Method traceIdMethod = spanContext.getClass().getMethod("traceId");
                Object traceId = traceIdMethod.invoke(spanContext);
                return traceId instanceof String s ? s : null;
            } catch (Throwable ignored) {
                return null;
            }
        }
    }

    @Override
    public int getOrder() {
        return GatewayConstants.ORDER_TRACE;
    }
}
