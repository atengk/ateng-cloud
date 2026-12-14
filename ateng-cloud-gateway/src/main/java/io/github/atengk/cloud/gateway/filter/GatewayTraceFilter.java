package io.github.atengk.cloud.gateway.filter;

import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.core.Ordered;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.util.StringUtils;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.util.UUID;

/**
 * 响应式无锁全链路追踪 Trace 过滤器
 *
 * <p>置于网关入站高优先级管道（{@link GatewayConstants#ORDER_TRACE}）：
 * <ul>
 *     <li>优先继承符合长度与安全字符集契约的上游入站 {@code X-Trace-Id} 或 W3C {@code traceparent} 标识，非法值安全丢弃并兜底生成高熵 32 位 UUID；</li>
 *     <li>绑定至当前 Exchange 上下文属性（{@link GatewayConstants#ATTR_TRACE_ID}）与 Reactor {@link reactor.util.context.ContextView}；</li>
 *     <li>向下游微服务请求注入规范标头 {@code X-Trace-Id}，并在 {@code beforeCommit} 阶段无条件归一为单值回传客户端，杜绝与下游服务双写重复叠加；</li>
 *     <li>全程纯响应式无锁实现，彻底杜绝静态 ThreadLocal 在 Netty EventLoop 线程池引发的跨请求脏读与内存泄漏。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class GatewayTraceFilter implements GlobalFilter, Ordered {

    private static final Logger log = LoggerFactory.getLogger(GatewayTraceFilter.class);

    /**
     * 合法入站 TraceId 最大长度上限（与下游 {@code ateng-boot-web} {@code TraceFilter} 严格对齐）
     */
    public static final int MAX_TRACE_ID_LENGTH = 64;

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, GatewayFilterChain chain) {
        // 1. 提取或生成唯一 traceId
        String traceId = resolveTraceId(exchange.getRequest());

        // 2. 存入 Exchange 属性供网关异常处理器、限流与审计日志统一读取
        exchange.getAttributes().put(GatewayConstants.ATTR_TRACE_ID, traceId);

        // 3. 注册响应提交前钩子，无条件将出站 X-Trace-Id 归一为网关权威单值，避免与下游响应头追加叠加
        exchange.getResponse().beforeCommit(() -> {
            exchange.getResponse().getHeaders().set(GatewayConstants.X_TRACE_ID, traceId);
            return Mono.empty();
        });

        // 4. 重写入站下游请求头（单值覆写，确保多值或非法入站头被规范化清洗）
        ServerHttpRequest mutatedRequest = exchange.getRequest().mutate()
                .headers(headers -> headers.set(GatewayConstants.X_TRACE_ID, traceId))
                .build();

        // 5. 将 traceId 注入 Reactor 响应式 Context 并执行下游过滤器链
        return chain.filter(exchange.mutate().request(mutatedRequest).build())
                .contextWrite(context -> context.put(GatewayConstants.ATTR_TRACE_ID, traceId)
                        .put(GatewayConstants.X_TRACE_ID, traceId));
    }

    /**
     * 解析或生成符合下游长度与字符集契约的安全 TraceId
     */
    private String resolveTraceId(ServerHttpRequest request) {
        // 优先读取 X-Trace-Id
        String traceId = request.getHeaders().getFirst(GatewayConstants.X_TRACE_ID);
        if (traceId != null && !traceId.isEmpty()) {
            if (isValidTraceId(traceId)) {
                return traceId;
            }
            log.debug("[GatewayTrace] 丢弃非法入站 X-Trace-Id 标头，将降级解析或重新生成安全链路号");
        }

        // 尝试从 W3C traceparent 格式解析: 00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01
        String traceparent = request.getHeaders().getFirst("traceparent");
        if (StringUtils.hasText(traceparent) && traceparent.indexOf('\r') < 0 && traceparent.indexOf('\n') < 0) {
            String[] parts = traceparent.split("-");
            if (parts.length >= 2 && isValidTraceId(parts[1])) {
                return parts[1];
            }
            log.debug("[GatewayTrace] 丢弃非法入站 traceparent 标头，将重新生成安全链路号");
        }

        // 兜底生成紧凑 32 位无中划线 UUID
        return UUID.randomUUID().toString().replace("-", "");
    }

    /**
     * 校验入站链路追踪号是否符合安全契约（非空、总长度不超过 64 且仅含 {@code [a-zA-Z0-9\-_.:]}）
     *
     * @param traceId 待校验的链路追踪标识
     * @return 合法返回 {@code true}，否则返回 {@code false}
     */
    public static boolean isValidTraceId(String traceId) {
        if (traceId == null || traceId.isEmpty() || traceId.length() > MAX_TRACE_ID_LENGTH) {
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

    @Override
    public int getOrder() {
        return GatewayConstants.ORDER_TRACE;
    }
}
