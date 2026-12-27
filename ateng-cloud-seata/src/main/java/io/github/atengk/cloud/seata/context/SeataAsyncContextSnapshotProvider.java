package io.github.atengk.cloud.seata.context;

import io.github.atengk.boot.core.context.AsyncContextSnapshotProvider;
import io.github.atengk.cloud.seata.constant.SeataConstants;
import org.apache.seata.core.context.GlobalLockConfigHolder;
import org.apache.seata.core.context.RootContext;
import org.apache.seata.core.model.BranchType;
import org.apache.seata.core.model.GlobalLockConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;

/**
 * Seata 全局事务五维异步任务上下文快照提供者
 * <p>
 * 深度接入 {@code ateng-boot-core} 的异步线程池装饰器设施（{@code ContextCopyingTaskDecorator} / {@code AsyncContext}），
 * 在跨线程调度时完整捕获、应用并 LIFO 精确还原五维事务上下文：
 * <ol>
 *     <li>全局事务 {@code XID}（{@link RootContext#getXID()}）</li>
 *     <li>显式分支类型 {@code BranchType}（AT / TCC / XA / SAGA）</li>
 *     <li>全局排他锁标记 {@code GlobalLockFlag}（{@link RootContext#requireGlobalLock()}）</li>
 *     <li>全局锁重试参数 {@link GlobalLockConfig}（{@link GlobalLockConfigHolder}）</li>
 *     <li>日志追踪黄金关联 {@code MDC[xid]}</li>
 * </ol>
 * 任务结束后 100% 确定性还原工作线程原有五维上下文，彻底杜绝线程池复用串染与嵌套上下文丢失。
 * </p>
 *
 * @author Ateng
 * @since 2026-10-29
 */
public class SeataAsyncContextSnapshotProvider implements AsyncContextSnapshotProvider {

    private static final Logger log = LoggerFactory.getLogger(SeataAsyncContextSnapshotProvider.class);

    @Override
    public Object capture() {
        return new SeataContextSnapshot(
                RootContext.getXID(),
                SeataContextPropagationSupport.getExplicitBranchType(),
                RootContext.requireGlobalLock(),
                copyGlobalLockConfig(GlobalLockConfigHolder.getCurrentGlobalLockConfig()),
                MDC.get(SeataConstants.MDC_KEY_XID)
        );
    }

    @Override
    public void apply(Object snapshot) {
        applySnapshot(snapshot, true);
    }

    @Override
    public void restore(Object previous) {
        applySnapshot(previous, false);
    }

    private void applySnapshot(@Nullable Object rawSnapshot, boolean linkMdcFromXid) {
        if (rawSnapshot instanceof SeataContextSnapshot snapshot) {
            // 1. 恢复或解绑 XID
            if (StringUtils.hasText(snapshot.xid())) {
                RootContext.bind(snapshot.xid());
            } else {
                RootContext.unbind();
            }

            // 2. 恢复或解绑显式 BranchType
            if (snapshot.explicitBranchType() != null) {
                RootContext.bindBranchType(snapshot.explicitBranchType());
            } else {
                RootContext.unbindBranchType();
            }

            // 3. 恢复或解绑 GlobalLockFlag
            if (snapshot.globalLockRequired()) {
                RootContext.bindGlobalLockFlag();
            } else {
                RootContext.unbindGlobalLockFlag();
            }

            // 4. 恢复或清理 GlobalLockConfig
            if (snapshot.globalLockConfig() != null) {
                GlobalLockConfigHolder.setAndReturnPrevious(copyGlobalLockConfig(snapshot.globalLockConfig()));
            } else {
                GlobalLockConfigHolder.remove();
            }

            // 5. 恢复 MDC[xid]：apply 时若原 MDC 为空则联动填充 xid，restore 时严格按原值保真还原
            String targetMdcXid = StringUtils.hasText(snapshot.mdcXid())
                    ? snapshot.mdcXid()
                    : (linkMdcFromXid ? snapshot.xid() : null);
            if (StringUtils.hasText(targetMdcXid)) {
                MDC.put(SeataConstants.MDC_KEY_XID, targetMdcXid);
                log.trace("异步子线程恢复 Seata 五维上下文: xid=[{}], branchType=[{}], globalLock=[{}]",
                        snapshot.xid(), snapshot.explicitBranchType(), snapshot.globalLockRequired());
            } else {
                MDC.remove(SeataConstants.MDC_KEY_XID);
            }
            return;
        }

        // 兼容历史仅传递 String XID 或 null 的调用方式
        if (rawSnapshot instanceof String xid && StringUtils.hasText(xid)) {
            RootContext.bind(xid);
            RootContext.unbindBranchType();
            RootContext.unbindGlobalLockFlag();
            GlobalLockConfigHolder.remove();
            MDC.put(SeataConstants.MDC_KEY_XID, xid);
        } else {
            RootContext.unbind();
            RootContext.unbindBranchType();
            RootContext.unbindGlobalLockFlag();
            GlobalLockConfigHolder.remove();
            MDC.remove(SeataConstants.MDC_KEY_XID);
        }
    }

    @Nullable
    private static GlobalLockConfig copyGlobalLockConfig(@Nullable GlobalLockConfig source) {
        if (source == null) {
            return null;
        }
        GlobalLockConfig copy = new GlobalLockConfig();
        copy.setLockRetryInterval(source.getLockRetryInterval());
        copy.setLockRetryTimes(source.getLockRetryTimes());
        copy.setLockStrategyMode(source.getLockStrategyMode());
        return copy;
    }

    /**
     * Seata 五维异步上下文不可变快照
     *
     * @param xid                全局事务 XID（可空）
     * @param explicitBranchType 显式绑定的分支类型（可空）
     * @param globalLockRequired 是否持有全局锁标记
     * @param globalLockConfig   全局锁配置副本（可空）
     * @param mdcXid             SLF4J MDC 中的 xid 原值（可空）
     */
    public record SeataContextSnapshot(
            @Nullable String xid,
            @Nullable BranchType explicitBranchType,
            boolean globalLockRequired,
            @Nullable GlobalLockConfig globalLockConfig,
            @Nullable String mdcXid) {
    }
}
