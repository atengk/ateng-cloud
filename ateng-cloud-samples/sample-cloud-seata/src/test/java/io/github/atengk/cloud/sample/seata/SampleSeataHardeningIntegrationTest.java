package io.github.atengk.cloud.sample.seata;

import com.baomidou.dynamic.datasource.DynamicRoutingDataSource;
import com.baomidou.dynamic.datasource.toolkit.DynamicDataSourceContextHolder;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.cloud.sample.seata.service.AccountService;
import io.github.atengk.cloud.sample.seata.service.DeclarativeTccAccountAction;
import io.github.atengk.cloud.sample.seata.service.OrderService;
import io.github.atengk.cloud.sample.seata.service.SampleSeataFailureAlertListener;
import io.github.atengk.cloud.sample.seata.service.StorageService;
import io.github.atengk.cloud.seata.code.SeataResultCode;
import io.github.atengk.cloud.seata.constant.SeataConstants;
import io.github.atengk.cloud.seata.datasource.SeataDynamicDataSourceCoordinator;
import io.github.atengk.cloud.seata.datasource.UndoLogTableInitializer;
import io.github.atengk.cloud.seata.endpoint.SeataPanoramaEndpoint;
import io.github.atengk.cloud.seata.endpoint.SeataPanoramaReport;
import io.github.atengk.cloud.seata.failure.AtengSeataFailureHandler;
import io.github.atengk.cloud.seata.failure.SeataFailureStage;
import io.github.atengk.cloud.seata.health.AtengSeataHealthIndicator;
import io.github.atengk.cloud.seata.http.SeataClientHttpRequestInterceptor;
import io.github.atengk.cloud.seata.lock.SeataGlobalLockTemplate;
import io.github.atengk.cloud.seata.properties.SeataProperties;
import io.github.atengk.cloud.seata.tx.SeataTransactionOptions;
import io.github.atengk.cloud.seata.tx.SeataTransactionTemplate;
import org.apache.seata.core.context.RootContext;
import org.apache.seata.core.model.BranchType;
import org.apache.seata.core.model.GlobalLockConfig;
import org.apache.seata.core.model.GlobalStatus;
import org.apache.seata.tm.api.GlobalTransaction;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.actuate.health.Status;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.core.env.Environment;
import org.springframework.core.env.Profiles;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.mock.http.client.MockClientHttpRequest;
import org.springframework.mock.http.client.MockClientHttpResponse;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.context.WebApplicationContext;

import java.net.URI;
import java.nio.charset.StandardCharsets;

import java.util.Collections;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Seata 2.5.0 加固能力双模端到端集成测试（兼容离线 H2 沙箱与 {@code local} 真实 MariaDB + Seata TC 集群）
 * <p>
 * 复用主 {@code @SpringBootTest} 上下文（规避 Seata {@code GlobalTransactionScanner.PROXYED_SET} 静态去重导致多上下文跳过代理），
 * 覆盖：
 * <ol>
 *     <li>Actuator {@code /actuator/health} 与 {@code /actuator/atengSeata} 只读全景自省；</li>
 *     <li>真实 {@code local} Profile 下 {@code @GlobalTransactional} 两阶段 AT 提交与真实 {@code undo_log} 补偿回滚；</li>
 *     <li>真实 {@code local} Profile 下 {@code SeataTransactionTemplate} + {@code afterCommit}/{@code afterRollback} 钩子与声明式 {@code @LocalTCC(useTCCFence = true)} 两阶段闭环；</li>
 *     <li>真实 {@code local} Profile 下跨线程 {@code @GlobalLock} / {@code SeataGlobalLockTemplate} 锁冲突精准转译为 {@code 5102}；</li>
 *     <li>真实 {@code local} Profile 下跨双物理库（{@code ateng_seata} + {@code ateng_seata_2}）动态多数据源 AT 原子提交与跨库 {@code undo_log} 补偿回滚。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
@SpringBootTest(classes = SampleSeataApplication.class)
@DisplayName("Seata 2.5.0 加固特性与双模真实 TC 端到端集成测试")
class SampleSeataHardeningIntegrationTest {

    private static final String USER_ID = "u-hardening-01";
    private static final String COMMODITY_CODE = "c-hardening-01";

    @Autowired
    private WebApplicationContext webApplicationContext;

    private MockMvc mockMvc;

    @Autowired
    private Environment environment;

    @Autowired
    private OrderService orderService;

    @Autowired
    private StorageService storageService;

    @Autowired
    private AccountService accountService;

    @Autowired
    private DeclarativeTccAccountAction declarativeTccAction;

    @Autowired
    private SeataTransactionTemplate seataTransactionTemplate;

    @Autowired
    private SeataGlobalLockTemplate seataGlobalLockTemplate;

    @Autowired
    private PlatformTransactionManager transactionManager;

    @Autowired
    private AtengSeataFailureHandler failureHandler;

    @Autowired
    private SampleSeataFailureAlertListener failureAlertListener;

    @Autowired
    private SeataClientHttpRequestInterceptor httpRequestInterceptor;

    @Autowired
    private AtengSeataHealthIndicator healthIndicator;

    @Autowired
    private SeataPanoramaEndpoint panoramaEndpoint;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @BeforeEach
    void initTestData() {
        this.mockMvc = MockMvcBuilders.webAppContextSetup(webApplicationContext).build();
        storageService.initStock(COMMODITY_CODE, 100);
        accountService.initAccount(USER_ID, 1000);
        orderService.cleanOrders();
        failureAlertListener.clearCapturedEvents();
        jdbcTemplate.update("DELETE FROM tcc_fence_log WHERE xid LIKE 'local-%' OR action_name = 'sampleDeclarativeTccDebit'");
    }

    @AfterEach
    void cleanupTestData() {
        RootContext.unbind();
        RootContext.unbindBranchType();
        DynamicDataSourceContextHolder.clear();
        orderService.cleanOrders();
        failureAlertListener.clearCapturedEvents();
        jdbcTemplate.update("DELETE FROM storage_tbl WHERE commodity_code = ?", COMMODITY_CODE);
        jdbcTemplate.update("DELETE FROM account_tbl WHERE user_id = ?", USER_ID);
        jdbcTemplate.update("DELETE FROM tcc_fence_log WHERE xid LIKE 'local-%' OR action_name = 'sampleDeclarativeTccDebit'");
    }

    @Test
    @DisplayName("验证 SeataFailureListener 业务告警 SPI 与 RestTemplate/RestClient 出站透传拦截器闭环")
    void shouldVerifyFailureListenerSpiAndHttpClientPropagation() throws Exception {
        // 1. 验证 AtengSeataFailureHandler 自动派发故障事件至 SampleSeataFailureAlertListener
        GlobalTransaction mockTx = Mockito.mock(GlobalTransaction.class);
        Mockito.when(mockTx.getXid()).thenReturn("127.0.0.1:8091:sample-failure-01");
        Mockito.when(mockTx.getLocalStatus()).thenReturn(GlobalStatus.CommitFailed);
        failureHandler.onCommitFailure(mockTx, new IllegalStateException("模拟二阶段提交协调超时"));

        assertThat(failureAlertListener.getCapturedEvents()).hasSize(1);
        assertThat(failureAlertListener.getCapturedEvents().get(0).getStage()).isEqualTo(SeataFailureStage.COMMIT);
        assertThat(failureAlertListener.getCapturedEvents().get(0).getXid()).isEqualTo("127.0.0.1:8091:sample-failure-01");

        // 2. 验证 SeataClientHttpRequestInterceptor 为 RestTemplate / RestClient 出站自动注入 TX_XID 与 TX_BRANCH_TYPE
        RootContext.bind("127.0.0.1:8091:http-client-01");
        RootContext.bindBranchType(BranchType.TCC);
        MockClientHttpRequest request = new MockClientHttpRequest(HttpMethod.POST, URI.create("http://inventory-service/deduct"));
        httpRequestInterceptor.intercept(request, new byte[0], (req, body) ->
                new MockClientHttpResponse("ok".getBytes(StandardCharsets.UTF_8), HttpStatus.OK));

        assertThat(request.getHeaders().getFirst(SeataConstants.TX_XID)).isEqualTo("127.0.0.1:8091:http-client-01");
        assertThat(request.getHeaders().getFirst(SeataConstants.TX_BRANCH_TYPE)).isEqualTo("TCC");
    }

    @Test
    @DisplayName("验证 /actuator/health、/actuator/atengSeata 与业务全景端点在线输出脱敏状态")
    void shouldExposeActuatorHealthAndPanoramaEndpoints() throws Exception {
        assertThat(failureHandler).isNotNull();
        assertThat(healthIndicator.health().getStatus()).isEqualTo(Status.UP);
        assertThat(healthIndicator.health().getDetails()).containsEntry("nonBlocking", true);

        SeataPanoramaReport report = panoramaEndpoint.panorama();
        assertThat(report.applicationId()).isEqualTo("sample-cloud-seata");
        assertThat(report.config().tccJsonParserType()).isEqualTo("jackson");
        assertThat(report.config().tccDisableNativeCleanTask()).isTrue();

        mockMvc.perform(get("/actuator/atengSeata").accept(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.applicationId").value("sample-cloud-seata"))
                .andExpect(jsonPath("$.config.tccJsonParserType").value("jackson"));

        mockMvc.perform(get("/sample/cloud/seata/observability/panorama").accept(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.code").value(200))
                .andExpect(jsonPath("$.data.applicationId").value("sample-cloud-seata"));
    }

    @Test
    @DisplayName("双模实测：@GlobalTransactional AT 两阶段提交与真实 undo_log 补偿回滚（local 模式直连真实 Seata TC）")
    void shouldVerifyRealGlobalAtCommitAndUndoLogRollbackInLocalProfile() {
        boolean isLocal = environment.acceptsProfiles(Profiles.of("local"));
        if (!isLocal) {
            Long orderId = orderService.createOrder(USER_ID, COMMODITY_CODE, 2, false);
            assertThat(orderId).isPositive();
            assertThat(storageService.getStock(COMMODITY_CODE)).isEqualTo(98);
            assertThat(accountService.getBalance(USER_ID)).isEqualTo(800);
            return;
        }

        // 1. 真实 Seata 2.5.0 TC + MariaDB：验证 AT 全局事务正常提交
        Long committedOrderId = orderService.createOrderGlobalAt(USER_ID, COMMODITY_CODE, 2, false);
        assertThat(committedOrderId).isPositive();
        assertThat(storageService.getStock(COMMODITY_CODE)).isEqualTo(98);
        assertThat(accountService.getBalance(USER_ID)).isEqualTo(800);
        assertThat(orderService.getOrderCount(USER_ID)).isEqualTo(1);

        // 2. 真实 Seata 2.5.0 TC + MariaDB：各分支先独立提交本地事务写 undo_log，末步抛异常触发 TC 二阶段 undo_log 真实回滚
        assertThatThrownBy(() -> orderService.createOrderGlobalAt(USER_ID, COMMODITY_CODE, 3, true))
                .isInstanceOf(BusinessException.class)
                .satisfies(ex -> assertThat(((BusinessException) ex).getCode())
                        .isEqualTo(SeataResultCode.SEATA_TRANSACTION_FAILED.getCode()));

        // 核心断言：库存、余额与订单数必须被 Seata TC 依据 undo_log 100% 回滚还原至提交后状态
        assertThat(storageService.getStock(COMMODITY_CODE)).isEqualTo(98);
        assertThat(accountService.getBalance(USER_ID)).isEqualTo(800);
        assertThat(orderService.getOrderCount(USER_ID)).isEqualTo(1);
    }

    @Test
    @DisplayName("双模实测：编程式 SeataTransactionTemplate + 生命周期钩子与声明式 @LocalTCC 两阶段闭环")
    void shouldVerifyProgrammaticTemplateAndDeclarativeLocalTccInLocalProfile() {
        boolean isLocal = environment.acceptsProfiles(Profiles.of("local"));
        if (!isLocal) {
            return;
        }

        // 1. 编程式全局事务正常提交 + afterCommit 钩子触发
        AtomicBoolean afterCommitFired = new AtomicBoolean(false);
        AtomicBoolean afterRollbackFired = new AtomicBoolean(false);
        Long progOrderId = orderService.createOrderProgrammatic(
                USER_ID, COMMODITY_CODE, 1, false,
                () -> afterCommitFired.set(true),
                () -> afterRollbackFired.set(true)
        );
        assertThat(progOrderId).isPositive();
        assertThat(afterCommitFired.get()).isTrue();
        assertThat(afterRollbackFired.get()).isFalse();
        assertThat(storageService.getStock(COMMODITY_CODE)).isEqualTo(99);
        assertThat(accountService.getBalance(USER_ID)).isEqualTo(900);

        // 2. 编程式全局事务异常回滚 + afterRollback 钩子触发
        AtomicBoolean rbCommitFired = new AtomicBoolean(false);
        AtomicBoolean rbRollbackFired = new AtomicBoolean(false);
        assertThatThrownBy(() -> orderService.createOrderProgrammatic(
                USER_ID, COMMODITY_CODE, 2, true,
                () -> rbCommitFired.set(true),
                () -> rbRollbackFired.set(true)
        )).isInstanceOf(BusinessException.class);
        assertThat(rbCommitFired.get()).isFalse();
        assertThat(rbRollbackFired.get()).isTrue();
        assertThat(storageService.getStock(COMMODITY_CODE)).isEqualTo(99);
        assertThat(accountService.getBalance(USER_ID)).isEqualTo(900);

        // 3. 声明式 @LocalTCC + @TwoPhaseBusinessAction(useTCCFence = true) 二阶段提交实测
        seataTransactionTemplate.execute(SeataTransactionOptions.named("local-tcc-commit"), () -> {
            assertThat(RootContext.inGlobalTransaction()).isTrue();
            boolean ok = declarativeTccAction.prepareDebit(null, USER_ID, 150);
            assertThat(ok).isTrue();
            return true;
        });
        assertThat(accountService.getBalance(USER_ID)).isEqualTo(750);

        // 4. 声明式 @LocalTCC + @TwoPhaseBusinessAction(useTCCFence = true) 二阶段 Cancel 回滚实测
        assertThatThrownBy(() -> seataTransactionTemplate.execute(
                SeataTransactionOptions.named("local-tcc-rollback"), () -> {
                    declarativeTccAction.prepareDebit(null, USER_ID, 250);
                    throw new IllegalStateException("模拟下游故障触发声明式 TCC Cancel 补偿");
                }
        )).isInstanceOf(IllegalStateException.class);
        // Cancel 已将预扣的 250 元完整补回
        assertThat(accountService.getBalance(USER_ID)).isEqualTo(750);

        // 校验全景诊断端点已探测到真实注册的 AT + TCC 资源
        SeataPanoramaReport report = panoramaEndpoint.panorama();
        assertThat(report.scannerActive()).isTrue();
        assertThat(report.resources()).anyMatch(r -> "AT".equals(r.branchType()));
        assertThat(report.resources()).anyMatch(r -> "TCC".equals(r.branchType()));
    }

    @Test
    @DisplayName("双模实测：真实 Seata TC 跨线程全局行锁冲突触发 5102 (SEATA_LOCK_CONFLICT)")
    void shouldDetectRealGlobalLockConflictInLocalProfile() throws Exception {
        if (!environment.acceptsProfiles(Profiles.of("local"))) {
            return;
        }

        CountDownLatch lockAcquired = new CountDownLatch(1);
        CountDownLatch releaseHolder = new CountDownLatch(1);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            // 线程 A：开启真实全局事务扣减库存（一阶段提交并在 TC 持有 storage_tbl 全局行锁）后阻塞等待释放信号
            Future<?> holderFuture = executor.submit(() -> seataTransactionTemplate.execute(
                    SeataTransactionOptions.named("local-lock-holder"), () -> {
                        storageService.deduct(COMMODITY_CODE, 1);
                        lockAcquired.countDown();
                        try {
                            releaseHolder.await(10, TimeUnit.SECONDS);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                        return true;
                    }
            ));

            assertThat(lockAcquired.await(5, TimeUnit.SECONDS)).isTrue();

            // 主线程：以短重试窗口执行 GlobalLock + SELECT FOR UPDATE，触发真实 TC 锁冲突 -> 转译 5102
            GlobalLockConfig fastConflictConfig = new GlobalLockConfig();
            fastConflictConfig.setLockRetryInterval(50);
            fastConflictConfig.setLockRetryTimes(2);
            TransactionTemplate localTx = new TransactionTemplate(transactionManager);

            assertThatThrownBy(() -> seataGlobalLockTemplate.execute(fastConflictConfig, () ->
                    localTx.execute(status -> jdbcTemplate.queryForObject(
                            "SELECT count FROM storage_tbl WHERE commodity_code = ? FOR UPDATE",
                            Integer.class,
                            COMMODITY_CODE
                    ))
            ))
                    .isInstanceOf(BusinessException.class)
                    .satisfies(ex -> assertThat(((BusinessException) ex).getCode())
                            .isEqualTo(SeataResultCode.SEATA_LOCK_CONFLICT.getCode()));

            releaseHolder.countDown();
            holderFuture.get(10, TimeUnit.SECONDS);
            assertThat(storageService.getStock(COMMODITY_CODE)).isEqualTo(99);
        } finally {
            releaseHolder.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    @DisplayName("双模实测：跨双物理库 (ateng_seata_2 + ateng_seata_3) 动态多数据源 AT 原子提交与跨库 undo_log 补偿回滚")
    void shouldVerifyCrossDatabaseDynamicDatasourceAtCommitAndRollbackInLocalProfile() {
        if (!environment.acceptsProfiles(Profiles.of("local"))) {
            return;
        }

        String primaryUrl = environment.getProperty("spring.datasource.url");
        String username = environment.getProperty("spring.datasource.username");
        String password = environment.getProperty("spring.datasource.password");
        if (primaryUrl == null || !primaryUrl.contains("/ateng_seata")) {
            return;
        }

        // 在独立双物理库 ateng_seata_2 / ateng_seata_3 上验证跨库动态数据源，避免覆盖主库 resourceId 缓存
        jdbcTemplate.execute("CREATE DATABASE IF NOT EXISTS ateng_seata_2");
        jdbcTemplate.execute("CREATE DATABASE IF NOT EXISTS ateng_seata_3");

        String db2Url = primaryUrl.replace("/ateng_seata", "/ateng_seata_2");
        String db3Url = primaryUrl.replace("/ateng_seata", "/ateng_seata_3");

        HikariDataSource ds1 = createHikariPool("seata-multi-db2", db2Url, username, password);
        HikariDataSource ds2 = createHikariPool("seata-multi-db3", db3Url, username, password);
        try {
            DynamicRoutingDataSource routingDs = new DynamicRoutingDataSource(Collections.emptyList());
            routingDs.addDataSource("order_1", ds1);
            routingDs.addDataSource("ledger_1", ds2);
            routingDs.setPrimary("order_1");

            // 1. 通过 UndoLogTableInitializer 跨双库自动初始化 undo_log
            SeataProperties props = new SeataProperties();
            props.getTx().setAutoInitUndoLog(true);
            new UndoLogTableInitializer(routingDs, props, "undo_log").initializeTables();

            // 2. 初始化双物理库业务表
            JdbcTemplate rawJdbc1 = new JdbcTemplate(ds1);
            rawJdbc1.execute("CREATE TABLE IF NOT EXISTS stock_sub_tbl (id BIGINT AUTO_INCREMENT PRIMARY KEY, sku VARCHAR(64) NOT NULL UNIQUE, qty INT NOT NULL)");
            rawJdbc1.update("DELETE FROM stock_sub_tbl WHERE sku = 'sku-cross-01'");
            rawJdbc1.update("INSERT INTO stock_sub_tbl (sku, qty) VALUES ('sku-cross-01', 100)");

            JdbcTemplate rawJdbc2 = new JdbcTemplate(ds2);
            rawJdbc2.execute("CREATE TABLE IF NOT EXISTS ledger_tbl (id BIGINT AUTO_INCREMENT PRIMARY KEY, biz_key VARCHAR(64) NOT NULL UNIQUE, amount INT NOT NULL)");
            rawJdbc2.update("DELETE FROM ledger_tbl WHERE biz_key = 'cross-db-01'");
            rawJdbc2.update("INSERT INTO ledger_tbl (biz_key, amount) VALUES ('cross-db-01', 500)");

            // 3. 通过 SeataDynamicDataSourceCoordinator 为双物理池无损就地包装 Seata AT 代理（不关闭底层 HikariPool）
            SeataDynamicDataSourceCoordinator coordinator = new SeataDynamicDataSourceCoordinator(props);
            coordinator.ensureDataSourcesProxied("crossDbRoutingDs", routingDs);
            assertThat(ds1.isClosed()).isFalse();
            assertThat(ds2.isClosed()).isFalse();
            assertThat(coordinator.isSeataProxied(routingDs.getDataSource("order_1"))).isTrue();
            assertThat(coordinator.isSeataProxied(routingDs.getDataSource("ledger_1"))).isTrue();

            JdbcTemplate routingJdbc = new JdbcTemplate(routingDs);
            TransactionTemplate txDb1 = new TransactionTemplate(new DataSourceTransactionManager(routingDs.getDataSource("order_1")));
            TransactionTemplate txDb2 = new TransactionTemplate(new DataSourceTransactionManager(routingDs.getDataSource("ledger_1")));

            // 4. 跨双库全局事务正常提交
            seataTransactionTemplate.execute(SeataTransactionOptions.named("local-cross-db-at-commit"), () -> {
                DynamicDataSourceContextHolder.push("order_1");
                try {
                    txDb1.executeWithoutResult(s -> routingJdbc.update(
                            "UPDATE stock_sub_tbl SET qty = qty - 10 WHERE sku = 'sku-cross-01'"));
                } finally {
                    DynamicDataSourceContextHolder.poll();
                }

                DynamicDataSourceContextHolder.push("ledger_1");
                try {
                    txDb2.executeWithoutResult(s -> routingJdbc.update(
                            "UPDATE ledger_tbl SET amount = amount + 100 WHERE biz_key = 'cross-db-01'"));
                } finally {
                    DynamicDataSourceContextHolder.poll();
                }
                return true;
            });
            assertThat(rawJdbc1.queryForObject("SELECT qty FROM stock_sub_tbl WHERE sku = 'sku-cross-01'", Integer.class))
                    .isEqualTo(90);
            assertThat(rawJdbc2.queryForObject("SELECT amount FROM ledger_tbl WHERE biz_key = 'cross-db-01'", Integer.class))
                    .isEqualTo(600);

            // 5. 跨双库全局事务异常回滚：修改双库并一阶段提交后抛异常，验证 Seata TC 跨双库 undo_log 同步回滚
            assertThatThrownBy(() -> seataTransactionTemplate.execute(
                    SeataTransactionOptions.named("local-cross-db-at-rollback"), () -> {
                        DynamicDataSourceContextHolder.push("order_1");
                        try {
                            txDb1.executeWithoutResult(s -> routingJdbc.update(
                                    "UPDATE stock_sub_tbl SET qty = qty - 7 WHERE sku = 'sku-cross-01'"));
                        } finally {
                            DynamicDataSourceContextHolder.poll();
                        }

                        DynamicDataSourceContextHolder.push("ledger_1");
                        try {
                            txDb2.executeWithoutResult(s -> routingJdbc.update(
                                    "UPDATE ledger_tbl SET amount = amount + 700 WHERE biz_key = 'cross-db-01'"));
                        } finally {
                            DynamicDataSourceContextHolder.poll();
                        }

                        throw new BusinessException(SeataResultCode.SEATA_TRANSACTION_FAILED, "模拟跨库二阶段原子回滚");
                    }
            )).isInstanceOf(BusinessException.class);

            // 双库数据 100% 原子回滚还原至提交后基线 (90 / 600)
            assertThat(rawJdbc1.queryForObject("SELECT qty FROM stock_sub_tbl WHERE sku = 'sku-cross-01'", Integer.class))
                    .isEqualTo(90);
            assertThat(rawJdbc2.queryForObject("SELECT amount FROM ledger_tbl WHERE biz_key = 'cross-db-01'", Integer.class))
                    .isEqualTo(600);
        } finally {
            DynamicDataSourceContextHolder.clear();
            try {
                new JdbcTemplate(ds1).update("DELETE FROM stock_sub_tbl WHERE sku = 'sku-cross-01'");
            } catch (Exception ignored) {
                // 清理兜底
            }
            try {
                new JdbcTemplate(ds2).update("DELETE FROM ledger_tbl WHERE biz_key = 'cross-db-01'");
            } catch (Exception ignored) {
                // 清理兜底
            }
            ds1.close();
            ds2.close();
        }
    }

    @Test
    @DisplayName("双模实测：真实 Seata 2.5.0 TC + MariaDB 强一致 XA 模式两阶段提交与回滚")
    void shouldVerifyRealXaModeCommitAndRollbackInLocalProfile() {
        if (!environment.acceptsProfiles(Profiles.of("local"))) {
            return;
        }
        String primaryUrl = environment.getProperty("spring.datasource.url");
        String username = environment.getProperty("spring.datasource.username");
        String password = environment.getProperty("spring.datasource.password");
        if (primaryUrl == null || !primaryUrl.contains("/ateng_seata")) {
            return;
        }

        jdbcTemplate.execute("CREATE DATABASE IF NOT EXISTS ateng_seata_xa");
        String xaUrl = primaryUrl.replace("/ateng_seata", "/ateng_seata_xa");
        HikariDataSource xaPool = createHikariPool("seata-xa-db", xaUrl, username, password);
        try {
            JdbcTemplate rawXaJdbc = new JdbcTemplate(xaPool);
            rawXaJdbc.execute("CREATE TABLE IF NOT EXISTS xa_account_tbl (id BIGINT AUTO_INCREMENT PRIMARY KEY, acct_no VARCHAR(64) NOT NULL UNIQUE, balance INT NOT NULL)");
            rawXaJdbc.update("DELETE FROM xa_account_tbl WHERE acct_no = 'xa-acct-01'");
            rawXaJdbc.update("INSERT INTO xa_account_tbl (acct_no, balance) VALUES ('xa-acct-01', 1000)");

            DynamicRoutingDataSource xaRouting = new DynamicRoutingDataSource(Collections.emptyList());
            xaRouting.addDataSource("xa_master", xaPool);
            xaRouting.setPrimary("xa_master");

            SeataProperties xaProps = new SeataProperties();
            xaProps.getDynamicDatasource().setMode("XA");
            SeataDynamicDataSourceCoordinator xaCoordinator = new SeataDynamicDataSourceCoordinator(xaProps);
            xaCoordinator.ensureDataSourcesProxied("xaRoutingDs", xaRouting);
            assertThat(xaPool.isClosed()).isFalse();
            assertThat(xaCoordinator.isSeataProxied(xaRouting.getDataSource("xa_master"))).isTrue();

            JdbcTemplate xaJdbc = new JdbcTemplate(xaRouting.getDataSource("xa_master"));
            TransactionTemplate xaTx = new TransactionTemplate(new DataSourceTransactionManager(xaRouting.getDataSource("xa_master")));

            // 1. XA 模式两阶段正常提交
            seataTransactionTemplate.execute(SeataTransactionOptions.named("local-xa-commit"), () -> {
                xaTx.executeWithoutResult(s -> xaJdbc.update(
                        "UPDATE xa_account_tbl SET balance = balance - 200 WHERE acct_no = 'xa-acct-01'"));
                return true;
            });
            assertThat(rawXaJdbc.queryForObject("SELECT balance FROM xa_account_tbl WHERE acct_no = 'xa-acct-01'", Integer.class))
                    .isEqualTo(800);

            // 2. XA 模式两阶段异常回滚（XA PREPARE 后由 TC 协调 XA ROLLBACK，无需 undo_log）
            assertThatThrownBy(() -> seataTransactionTemplate.execute(
                    SeataTransactionOptions.named("local-xa-rollback"), () -> {
                        xaTx.executeWithoutResult(s -> xaJdbc.update(
                                "UPDATE xa_account_tbl SET balance = balance - 350 WHERE acct_no = 'xa-acct-01'"));
                        throw new BusinessException(SeataResultCode.SEATA_TRANSACTION_FAILED, "模拟 XA 两阶段强一致回滚");
                    }
            )).isInstanceOf(BusinessException.class);
            assertThat(rawXaJdbc.queryForObject("SELECT balance FROM xa_account_tbl WHERE acct_no = 'xa-acct-01'", Integer.class))
                    .isEqualTo(800);
        } finally {
            // DataSourceProxyXA.init() 会全局改写 RootContext.DEFAULT_BRANCH_TYPE 为 XA，测试退出必须恢复 AT
            RootContext.setDefaultBranchType(BranchType.AT);
            try {
                new JdbcTemplate(xaPool).update("DELETE FROM xa_account_tbl WHERE acct_no = 'xa-acct-01'");
            } catch (Exception ignored) {
                // 清理兜底
            }
            xaPool.close();
        }
    }

    private static HikariDataSource createHikariPool(String name, String url, String user, String pass) {
        HikariConfig cfg = new HikariConfig();
        cfg.setPoolName(name);
        cfg.setJdbcUrl(url);
        cfg.setUsername(user);
        cfg.setPassword(pass);
        cfg.setDriverClassName("com.mysql.cj.jdbc.Driver");
        cfg.setMaximumPoolSize(4);
        return new HikariDataSource(cfg);
    }
}
