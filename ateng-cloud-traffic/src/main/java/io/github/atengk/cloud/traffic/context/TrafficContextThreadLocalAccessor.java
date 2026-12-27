package io.github.atengk.cloud.traffic.context;

import io.micrometer.context.ThreadLocalAccessor;
import org.springframework.lang.Nullable;

/**
 * Micrometer Context Propagation 流量上下文桥接访问器
 *
 * <p>仅当应用类路径存在 {@code io.micrometer:context-propagation} 时由自动装配注册至全局 {@code ContextRegistry}，
 * 并在 Spring 容器销毁时按字符串键 {@link #KEY} 对称注销。用于 Spring Boot 3.3 {@code spring.reactor.context-propagation=auto}
 * 等场景下自动完成 Reactor Context 与 {@link TrafficContextHolder}（TTL + 三元组 MDC）之间的双向同步与还原。</p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class TrafficContextThreadLocalAccessor implements ThreadLocalAccessor<TrafficContext> {

    /**
     * 在 Micrometer {@code ContextRegistry} 中使用的标准字符串键（对齐 {@code removeThreadLocalAccessor(String)} 对称注销契约）
     */
    public static final String KEY = TrafficContext.class.getName();

    @Override
    public Object key() {
        return KEY;
    }

    @Override
    @Nullable
    public TrafficContext getValue() {
        return TrafficContextHolder.getExplicitContext();
    }

    @Override
    public void setValue(TrafficContext value) {
        TrafficContextHolder.setContext(value);
    }

    @Override
    public void setValue() {
        TrafficContextHolder.clear();
    }
}
