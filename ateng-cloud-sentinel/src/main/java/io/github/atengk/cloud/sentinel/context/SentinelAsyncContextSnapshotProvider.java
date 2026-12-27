package io.github.atengk.cloud.sentinel.context;

import com.alibaba.csp.sentinel.Constants;
import com.alibaba.csp.sentinel.context.Context;
import com.alibaba.csp.sentinel.context.ContextUtil;
import com.alibaba.csp.sentinel.context.NullContext;
import io.github.atengk.boot.core.context.AsyncContextSnapshotProvider;
import org.springframework.util.StringUtils;

/**
 * Sentinel 异步全链路上下文透传 SPI 实现（接入 {@code ateng-boot-core} {@link AsyncContextSnapshotProvider}）
 *
 * <p>在受管线程池（{@code @Async} / {@code ContextCopyingTaskDecorator} / {@code AsyncContext}）跨线程派发任务时，
 * 捕获父线程的 Sentinel {@code (contextName, origin)} 并在工作线程中安全重建独立的 {@link Context}：
 * <ul>
 *     <li>绝不跨线程共享父线程的 {@link Context} 对象引用，彻底杜绝多线程并发读写 {@code curEntry} 导致的链错乱与退出异常；</li>
 *     <li>若工作线程执行前已存在独立活跃上下文（如 CallerRuns 同步回退场景），自动保留原上下文不覆盖、不误清理；</li>
 *     <li>任务结束时在 {@code finally} 中对称执行 {@link ContextUtil#exit()}，确保线程池零上下文残留。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class SentinelAsyncContextSnapshotProvider implements AsyncContextSnapshotProvider {

    private static final String ASYNC_FALLBACK_CONTEXT_NAME = "ateng_sentinel_async_context";

    @Override
    public Object capture() {
        Context context = ContextUtil.getContext();
        if (context == null || context instanceof NullContext) {
            return null;
        }
        String name = context.getName();
        String origin = context.getOrigin();
        if (!StringUtils.hasText(name) && !StringUtils.hasText(origin)) {
            return null;
        }
        return new SentinelContextSnapshot(name, origin);
    }

    @Override
    public Object capturePrevious() {
        // 记录工作线程原本是否已存在上下文，避免在 CallerRuns 或嵌套场景下误清调用方上下文
        return ContextUtil.getContext() != null ? Boolean.TRUE : Boolean.FALSE;
    }

    @Override
    public void apply(Object snapshot) {
        if (!(snapshot instanceof SentinelContextSnapshot ctxSnapshot)) {
            return;
        }
        if (ContextUtil.getContext() != null) {
            return;
        }
        String targetName = ctxSnapshot.contextName();
        if (!StringUtils.hasText(targetName) || Constants.CONTEXT_DEFAULT_NAME.equals(targetName)) {
            targetName = ASYNC_FALLBACK_CONTEXT_NAME;
        }
        String targetOrigin = ctxSnapshot.origin() != null ? ctxSnapshot.origin() : "";
        ContextUtil.enter(targetName, targetOrigin);
    }

    @Override
    public void restore(Object previous) {
        if (Boolean.TRUE.equals(previous)) {
            return;
        }
        ContextUtil.exit();
    }

    /**
     * 不可变 Sentinel 上下文快照载体（仅保留 contextName 与 origin 标量，避免跨线程共享可变 Context 对象）
     */
    public record SentinelContextSnapshot(String contextName, String origin) {
    }
}
