package io.github.atengk.cloud.seata.context;

import io.github.atengk.boot.core.context.AsyncContext;
import io.github.atengk.cloud.seata.constant.SeataConstants;
import org.apache.seata.core.context.GlobalLockConfigHolder;
import org.apache.seata.core.context.RootContext;
import org.apache.seata.core.model.BranchType;
import org.apache.seata.core.model.GlobalLockConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Seata 五维异步任务快照提供者单元测试
 *
 * @author Ateng
 * @since 2026-10-29
 */
@DisplayName("SeataAsyncContextSnapshotProvider 五维异步上下文透传单测")
class SeataAsyncContextSnapshotProviderTest {

    private final SeataAsyncContextSnapshotProvider provider = new SeataAsyncContextSnapshotProvider();

    @BeforeEach
    @AfterEach
    void cleanContext() {
        RootContext.unbind();
        RootContext.unbindBranchType();
        RootContext.unbindGlobalLockFlag();
        GlobalLockConfigHolder.remove();
        MDC.remove(SeataConstants.MDC_KEY_XID);
    }

    @Test
    @DisplayName("测试手动捕获、应用与还原五维事务快照（XID/BranchType/GlobalLockFlag/GlobalLockConfig/MDC）")
    void testCaptureApplyAndRestoreFiveDimensions() {
        String testXid = "192.168.1.50:8091:77777777";
        RootContext.bind(testXid);
        RootContext.bindBranchType(BranchType.TCC);
        RootContext.bindGlobalLockFlag();
        GlobalLockConfig lockConfig = new GlobalLockConfig();
        lockConfig.setLockRetryInterval(80);
        lockConfig.setLockRetryTimes(12);
        GlobalLockConfigHolder.setAndReturnPrevious(lockConfig);
        MDC.put(SeataConstants.MDC_KEY_XID, testXid);

        Object snapshot = provider.capture();
        assertThat(snapshot).isInstanceOf(SeataAsyncContextSnapshotProvider.SeataContextSnapshot.class);
        SeataAsyncContextSnapshotProvider.SeataContextSnapshot typed =
                (SeataAsyncContextSnapshotProvider.SeataContextSnapshot) snapshot;
        assertThat(typed.xid()).isEqualTo(testXid);
        assertThat(typed.explicitBranchType()).isEqualTo(BranchType.TCC);
        assertThat(typed.globalLockRequired()).isTrue();
        assertThat(typed.globalLockConfig()).isNotNull();
        assertThat(typed.globalLockConfig().getLockRetryInterval()).isEqualTo(80);
        assertThat(typed.globalLockConfig().getLockRetryTimes()).isEqualTo(12);
        assertThat(typed.mdcXid()).isEqualTo(testXid);

        // 模拟工作线程初始已有另一套旧上下文（验证 LIFO 保真还原）
        cleanContext();
        String workerOldXid = "10.0.0.2:8091:old";
        RootContext.bind(workerOldXid);
        RootContext.bindBranchType(BranchType.XA);
        MDC.put(SeataConstants.MDC_KEY_XID, workerOldXid);
        Object previous = provider.capture();

        // 子线程执行前应用五维快照
        provider.apply(snapshot);
        assertThat(RootContext.getXID()).isEqualTo(testXid);
        assertThat(SeataContextPropagationSupport.getExplicitBranchType()).isEqualTo(BranchType.TCC);
        assertThat(RootContext.requireGlobalLock()).isTrue();
        assertThat(GlobalLockConfigHolder.getCurrentGlobalLockConfig().getLockRetryInterval()).isEqualTo(80);
        assertThat(GlobalLockConfigHolder.getCurrentGlobalLockConfig().getLockRetryTimes()).isEqualTo(12);
        assertThat(MDC.get(SeataConstants.MDC_KEY_XID)).isEqualTo(testXid);

        // 任务完成后保真还原工作线程原五维上下文
        provider.restore(previous);
        assertThat(RootContext.getXID()).isEqualTo(workerOldXid);
        assertThat(SeataContextPropagationSupport.getExplicitBranchType()).isEqualTo(BranchType.XA);
        assertThat(RootContext.requireGlobalLock()).isFalse();
        assertThat(GlobalLockConfigHolder.getCurrentGlobalLockConfig()).isNull();
        assertThat(MDC.get(SeataConstants.MDC_KEY_XID)).isEqualTo(workerOldXid);

        // 还原空快照时彻底清理
        provider.restore(null);
        assertThat(RootContext.getXID()).isNull();
        assertThat(SeataContextPropagationSupport.getExplicitBranchType()).isNull();
        assertThat(RootContext.requireGlobalLock()).isFalse();
        assertThat(GlobalLockConfigHolder.getCurrentGlobalLockConfig()).isNull();
        assertThat(MDC.get(SeataConstants.MDC_KEY_XID)).isNull();
    }

    @Test
    @DisplayName("测试与 AsyncContext.wrap 跨线程透传基础设施无缝集成，五维上下文同步穿透")
    void testIntegrationWithAsyncContextWrap() throws ExecutionException, InterruptedException {
        String testXid = "192.168.1.50:8091:99999999";
        RootContext.bind(testXid);
        RootContext.bindBranchType(BranchType.XA);
        RootContext.bindGlobalLockFlag();

        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            CompletableFuture<Object[]> future = new CompletableFuture<>();

            Runnable wrappedTask = AsyncContext.wrap(() -> {
                future.complete(new Object[]{
                        RootContext.getXID(),
                        MDC.get(SeataConstants.MDC_KEY_XID),
                        SeataContextPropagationSupport.getExplicitBranchType(),
                        RootContext.requireGlobalLock()
                });
            });

            cleanContext();
            executor.submit(wrappedTask);

            Object[] inWorker = future.get();
            assertThat(inWorker[0]).isEqualTo(testXid);
            assertThat(inWorker[1]).isEqualTo(testXid);
            assertThat(inWorker[2]).isEqualTo(BranchType.XA);
            assertThat(inWorker[3]).isEqualTo(Boolean.TRUE);
        } finally {
            executor.shutdownNow();
        }
    }
}
