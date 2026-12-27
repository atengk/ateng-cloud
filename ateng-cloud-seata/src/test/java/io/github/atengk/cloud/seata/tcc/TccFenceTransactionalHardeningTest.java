package io.github.atengk.cloud.seata.tcc;

import io.github.atengk.cloud.seata.metrics.SeataMetricsManager;
import io.github.atengk.cloud.seata.properties.SeataProperties;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.seata.core.context.RootContext;
import org.apache.seata.core.model.BranchType;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * TCC 防卫屏障事务原子性、并发行锁与 AT 代理隔离加固单测
 *
 * @author Ateng
 * @since 2026-12-27
 */
@DisplayName("TccFenceBarrier 事务原子性与 AT 隔离加固单测")
class TccFenceTransactionalHardeningTest {

    private JdbcDataSource dataSource;
    private DataSourceTransactionManager txManager;
    private JdbcTccFenceRepository repository;
    private SimpleMeterRegistry meterRegistry;
    private SeataMetricsManager metricsManager;
    private TccFenceBarrier transactionalBarrier;

    @BeforeEach
    void setUp() {
        dataSource = new JdbcDataSource();
        dataSource.setURL("jdbc:h2:mem:tcc_hard_" + UUID.randomUUID().toString().replace("-", "") + ";DB_CLOSE_DELAY=-1");
        dataSource.setUser("sa");
        dataSource.setPassword("");

        SeataProperties props = new SeataProperties();
        props.getTcc().setAutoInitTable(true);
        new TccFenceTableInitializer(dataSource, props).initializeTable();

        txManager = new DataSourceTransactionManager(dataSource);
        repository = new JdbcTccFenceRepository(dataSource);
        meterRegistry = new SimpleMeterRegistry();
        metricsManager = new SeataMetricsManager(meterRegistry, true, 20);
        transactionalBarrier = new TccFenceBarrier(repository, txManager, metricsManager);
    }

    @AfterEach
    void tearDown() {
        RootContext.unbind();
        RootContext.unbindBranchType();
        RootContext.unbindGlobalLockFlag();
    }

    @Test
    @DisplayName("JDBC 本地事务模式下 Try 业务抛异常必须整体回滚，杜绝孤儿 TRIED 记录残留")
    void shouldRollbackTriedRecordWhenTryThrowsInTransactionalMode() {
        assertThat(transactionalBarrier.isTransactionalMode()).isTrue();
        String xid = "xid-tx-try-fail";
        Long branchId = 301L;

        assertThatThrownBy(() -> transactionalBarrier.prepareFence(xid, branchId, "deduct", () -> {
            throw new IllegalStateException("模拟库存冻结失败");
        })).isInstanceOf(IllegalStateException.class);

        // 本地事务已回滚，防卫表无任何孤儿 TRIED 记录
        assertThat(repository.findByXidAndBranchId(xid, branchId)).isEmpty();
    }

    @Test
    @DisplayName("JDBC 本地事务模式下 Confirm 返回 false 或抛异常应回滚状态至 TRIED，支持 TC 重试成功")
    void shouldRollbackCommitStatusWhenConfirmReturnsFalseOrThrows() throws Throwable {
        String xid = "xid-tx-confirm-retry";
        Long branchId = 302L;
        transactionalBarrier.prepareFence(xid, branchId, "deduct", () -> "TRIED");

        // 第一次 Confirm 返回 false
        assertThat(transactionalBarrier.commitFence(xid, branchId, () -> false)).isFalse();
        assertThat(repository.findByXidAndBranchId(xid, branchId).orElseThrow().getStatus())
                .isEqualTo(TccFenceStatus.TRIED);

        // 第二次 Confirm 抛异常
        assertThatThrownBy(() -> transactionalBarrier.commitFence(xid, branchId, () -> {
            throw new RuntimeException("短暂超时");
        })).isInstanceOf(RuntimeException.class);
        assertThat(repository.findByXidAndBranchId(xid, branchId).orElseThrow().getStatus())
                .isEqualTo(TccFenceStatus.TRIED);

        // 第三次重试成功
        assertThat(transactionalBarrier.commitFence(xid, branchId, () -> true)).isTrue();
        assertThat(repository.findByXidAndBranchId(xid, branchId).orElseThrow().getStatus())
                .isEqualTo(TccFenceStatus.COMMITTED);
    }

    @Test
    @DisplayName("8 线程并发重试 Confirm 在本地事务 + SELECT FOR UPDATE 保护下业务回调有且仅执行一次")
    void shouldExecuteConfirmCallbackExactlyOnceUnderConcurrentRetries() throws Throwable {
        String xid = "xid-concurrent-confirm";
        Long branchId = 303L;
        transactionalBarrier.prepareFence(xid, branchId, "deduct", () -> "TRIED");

        int threads = 8;
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch start = new CountDownLatch(1);
        AtomicInteger callbackExecutions = new AtomicInteger(0);

        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            List<Future<Boolean>> futures = new ArrayList<>();
            for (int i = 0; i < threads; i++) {
                futures.add(pool.submit(() -> {
                    ready.countDown();
                    start.await();
                    try {
                        return transactionalBarrier.commitFence(xid, branchId, () -> {
                            callbackExecutions.incrementAndGet();
                            Thread.sleep(20);
                            return true;
                        });
                    } catch (Throwable t) {
                        throw new RuntimeException(t);
                    }
                }));
            }
            ready.await();
            start.countDown();
            for (Future<Boolean> f : futures) {
                assertThat(f.get()).isTrue();
            }
        } finally {
            pool.shutdownNow();
        }

        assertThat(callbackExecutions.get()).isEqualTo(1);
        assertThat(repository.findByXidAndBranchId(xid, branchId).orElseThrow().getStatus())
                .isEqualTo(TccFenceStatus.COMMITTED);
    }

    @Test
    @DisplayName("活跃全局事务内执行编程式 TCC 屏障时临时切换为 BranchType.TCC 并解绑 GlobalLockFlag，出口精确还原")
    void shouldTemporarilySwitchBranchTypeToTccAndRestoreInFinally() throws Throwable {
        RootContext.bind("127.0.0.1:8091:at-outer-tx");
        RootContext.bindBranchType(BranchType.AT);
        RootContext.bindGlobalLockFlag();

        AtomicReference<BranchType> insideBranchType = new AtomicReference<>();
        AtomicBoolean insideGlobalLock = new AtomicBoolean(true);

        transactionalBarrier.prepareFence("127.0.0.1:8091:at-outer-tx", 304L, "tcc-step", () -> {
            insideBranchType.set(RootContext.getBranchType());
            insideGlobalLock.set(RootContext.requireGlobalLock());
            return "OK";
        });

        assertThat(insideBranchType.get()).isEqualTo(BranchType.TCC);
        assertThat(insideGlobalLock.get()).isFalse();
        // 出口严格对称还原
        assertThat(RootContext.getBranchType()).isEqualTo(BranchType.AT);
        assertThat(RootContext.requireGlobalLock()).isTrue();
    }

    @Test
    @DisplayName("非事务模式 Try 业务异常应自动补偿删除孤儿 TRIED 记录")
    void shouldCompensateTriedRecordInNonTransactionalMode() {
        InMemoryTccFenceRepository memRepo = new InMemoryTccFenceRepository();
        TccFenceBarrier memBarrier = new TccFenceBarrier(memRepo);

        assertThatThrownBy(() -> memBarrier.prepareFence("xid-mem-1", 401L, "act", () -> {
            throw new IllegalArgumentException("参数无效");
        })).isInstanceOf(IllegalArgumentException.class);

        assertThat(memRepo.findByXidAndBranchId("xid-mem-1", 401L)).isEmpty();
    }

    @Test
    @DisplayName("精确主键冲突检测仅匹配各库唯一约束码，严禁吞咽 NOT NULL (23502) 或外键 (23503) 约束异常")
    void shouldPreciselyDetectDuplicateKeyWithoutSwallowingOtherIntegrityErrors() {
        assertThat(JdbcTccFenceRepository.isDuplicateKeyException(new SQLException("dup", "23000", 1062))).isTrue();
        assertThat(JdbcTccFenceRepository.isDuplicateKeyException(new SQLException("dup", "23505", 0))).isTrue();
        assertThat(JdbcTccFenceRepository.isDuplicateKeyException(new SQLException("ora", "23000", 1))).isTrue();
        assertThat(JdbcTccFenceRepository.isDuplicateKeyException(new SQLException("mssql", "23000", 2627))).isTrue();
        assertThat(JdbcTccFenceRepository.isDuplicateKeyException(new SQLException("dm8", "23000", -6602))).isTrue();

        assertThat(JdbcTccFenceRepository.isDuplicateKeyException(new SQLException("not null", "23502", 0))).isFalse();
        assertThat(JdbcTccFenceRepository.isDuplicateKeyException(new SQLException("fk", "23503", 0))).isFalse();
        assertThat(JdbcTccFenceRepository.isDuplicateKeyException(new SQLException("check", "23514", 0))).isFalse();
    }
}
