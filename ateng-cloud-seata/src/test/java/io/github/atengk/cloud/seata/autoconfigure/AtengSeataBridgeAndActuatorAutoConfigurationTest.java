package io.github.atengk.cloud.seata.autoconfigure;

import com.baomidou.dynamic.datasource.spring.boot.autoconfigure.DynamicDataSourceAutoConfiguration;
import io.github.atengk.boot.core.spi.TenantIgnoreTableProvider;
import io.github.atengk.boot.datasource.config.AtengDatasourceAutoConfiguration;
import io.github.atengk.boot.datasource.guard.DynamicDatasourceGuard;
import io.github.atengk.cloud.seata.aspect.SeataDynamicDatasourceGuardAspect;
import io.github.atengk.cloud.seata.constant.SeataConstants;
import io.github.atengk.cloud.seata.datasource.SeataAutoProxyExcludePostProcessor;
import io.github.atengk.cloud.seata.datasource.UndoLogTableInitializer;
import io.github.atengk.cloud.seata.datasource.guard.SeataAwareDynamicDatasourceGuard;
import io.github.atengk.cloud.seata.endpoint.SeataPanoramaEndpoint;
import io.github.atengk.cloud.seata.failure.AtengSeataFailureHandler;
import io.github.atengk.cloud.seata.health.AtengSeataHealthIndicator;
import io.github.atengk.cloud.seata.http.SeataClientHttpRequestInterceptor;
import io.github.atengk.cloud.seata.http.SeataWebClientExchangeFilterFunction;
import io.github.atengk.cloud.seata.metrics.SeataMetricsManager;
import io.github.atengk.cloud.seata.tcc.JdbcTccFenceRepository;
import io.github.atengk.cloud.seata.tcc.TccFenceRepository;
import io.github.atengk.cloud.seata.tx.SeataTransactionTemplate;
import org.apache.seata.integration.tx.api.fence.store.db.CommonFenceStoreDataBaseDAO;
import org.apache.seata.rm.fence.SpringFenceConfig;
import org.apache.seata.tm.api.FailureHandler;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.actuate.endpoint.EndpointId;
import org.springframework.boot.actuate.endpoint.web.PathMapper;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.FilteredClassLoader;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.PlatformTransactionManager;

import javax.sql.DataSource;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 三大自动装配类协同、原生 Fence 同步、Actuator 路径映射与 Fail-Fast 校验集成单测
 *
 * @author Ateng
 * @since 2026-12-27
 */
@DisplayName("Seata 三大自动装配协同与条件守卫集成单测")
class AtengSeataBridgeAndActuatorAutoConfigurationTest {

    private final ApplicationContextRunner fullRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                    AtengSeataDatasourceBridgeAutoConfiguration.class,
                    AtengSeataAutoConfiguration.class,
                    AtengSeataActuatorAutoConfiguration.class
            ));

    @Test
    @DisplayName("全量装配注册 FailureHandler、事务模板、遥测、多协议透传、多租户 SPI、健康探针与全景端点")
    void shouldRegisterAllEnhancedComponents() {
        fullRunner
                .withPropertyValues("ateng.cloud.seata.endpoint.hyphenated-path=true")
                .run(context -> {
                    assertThat(context).hasSingleBean(SeataMetricsManager.class);
                    assertThat(context).hasSingleBean(FailureHandler.class);
                    assertThat(context.containsBean(org.apache.seata.common.Constants.BEAN_NAME_FAILURE_HANDLER)).isTrue();
                    assertThat(context.getBean(FailureHandler.class)).isInstanceOf(AtengSeataFailureHandler.class);
                    assertThat(context).hasSingleBean(SeataTransactionTemplate.class);
                    assertThat(context).hasSingleBean(TenantIgnoreTableProvider.class);
                    assertThat(context).hasSingleBean(SeataClientHttpRequestInterceptor.class);
                    assertThat(context).hasSingleBean(SeataWebClientExchangeFilterFunction.class);
                    assertThat(context).hasSingleBean(SeataAutoProxyExcludePostProcessor.class);
                    assertThat(context).hasSingleBean(SeataPanoramaEndpoint.class);
                    assertThat(context).hasSingleBean(AtengSeataHealthIndicator.class);

                    PathMapper pathMapper = context.getBean("atengSeataEndpointPathMapper", PathMapper.class);
                    assertThat(pathMapper.getRootPath(EndpointId.of(SeataConstants.ENDPOINT_ID)))
                            .isEqualTo(SeataConstants.ENDPOINT_HYPHENATED_PATH);
                });
    }

    @Test
    @DisplayName("用户显式配置 management.endpoints.web.path-mapping 时 PathMapper 必须退让尊重用户配置")
    void shouldYieldPathMapperWhenUserExplicitlyMapped() {
        fullRunner
                .withPropertyValues(
                        "ateng.cloud.seata.endpoint.hyphenated-path=true",
                        "management.endpoints.web.path-mapping.atengSeata=custom-tx"
                )
                .run(context -> {
                    PathMapper pathMapper = context.getBean("atengSeataEndpointPathMapper", PathMapper.class);
                    assertThat(pathMapper.getRootPath(EndpointId.of(SeataConstants.ENDPOINT_ID))).isNull();
                });
    }

    @Test
    @DisplayName("开启原生 seata.client.tm.degrade-check=true 且未显式放行时容器启动应 Fail-Fast 失败")
    void shouldFailContextStartupWhenDegradeCheckEnabledWithoutOptIn() {
        fullRunner
                .withPropertyValues("seata.client.tm.degrade-check=true")
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure()).hasRootCauseInstanceOf(IllegalArgumentException.class);
                });
    }

    @Test
    @DisplayName("装配 SpringFenceConfig 时同步自定义表名至 CommonFenceStoreDataBaseDAO 并遵从专属 @Qualifier 数据源")
    void shouldSyncCustomFenceTableNameAndHonorQualifierDataSource() {
        JdbcDataSource primaryDs = new JdbcDataSource();
        primaryDs.setURL("jdbc:h2:mem:primary_" + UUID.randomUUID().toString().replace("-", "") + ";DB_CLOSE_DELAY=-1");
        primaryDs.setUser("sa");
        primaryDs.setPassword("");

        JdbcDataSource fenceDs = new JdbcDataSource();
        fenceDs.setURL("jdbc:h2:mem:fence_" + UUID.randomUUID().toString().replace("-", "") + ";DB_CLOSE_DELAY=-1");
        fenceDs.setUser("sa");
        fenceDs.setPassword("");

        DataSourceTransactionManager fenceTm = new DataSourceTransactionManager(fenceDs);

        try {
            fullRunner
                    .withPropertyValues(
                            "ateng.cloud.seata.tcc.table-name=custom_spring_fence_tbl",
                            "ateng.cloud.seata.tx.auto-init-undo-log=true"
                    )
                    .withBean("dataSource", DataSource.class, () -> primaryDs, bd -> bd.setPrimary(true))
                    .withBean(SeataConstants.SPRING_FENCE_DATA_SOURCE_BEAN_NAME, DataSource.class, () -> fenceDs)
                    .withBean(SeataConstants.SPRING_FENCE_TRANSACTION_MANAGER_BEAN_NAME, PlatformTransactionManager.class, () -> fenceTm)
                    .run(context -> {
                        assertThat(context).hasSingleBean(SpringFenceConfig.class);
                        assertThat(context).hasSingleBean(UndoLogTableInitializer.class);
                        JdbcTccFenceRepository repo = (JdbcTccFenceRepository) context.getBean(TccFenceRepository.class);
                        assertThat(repo.getDataSource()).isSameAs(fenceDs);
                        assertThat(repo.getTableName()).isEqualTo("custom_spring_fence_tbl");
                        assertThat(org.springframework.test.util.ReflectionTestUtils.getField(
                                CommonFenceStoreDataBaseDAO.getInstance(), "logTableName"))
                                .isEqualTo("custom_spring_fence_tbl");
                    });
        } finally {
            CommonFenceStoreDataBaseDAO.getInstance().setLogTableName(SeataConstants.DEFAULT_TCC_FENCE_TABLE_NAME);
        }
    }

    @Test
    @DisplayName("桥接装配位于 AtengDatasourceAutoConfiguration 之前时，自动注册 SeataAwareDynamicDatasourceGuard 并退让重复切面")
    void shouldBridgeAtengBootDatasourceGuardWithoutDuplicateAspect() {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(
                        AtengSeataDatasourceBridgeAutoConfiguration.class,
                        AtengDatasourceAutoConfiguration.class,
                        DynamicDataSourceAutoConfiguration.class,
                        AtengSeataAutoConfiguration.class
                ))
                .withPropertyValues(
                        "spring.datasource.dynamic.primary=master",
                        "spring.datasource.dynamic.datasource.master.url=jdbc:h2:mem:bridge_test;DB_CLOSE_DELAY=-1",
                        "spring.datasource.dynamic.datasource.master.driver-class-name=org.h2.Driver",
                        "spring.datasource.dynamic.datasource.master.username=sa",
                        "spring.datasource.dynamic.datasource.master.password=",
                        "ateng.cloud.seata.dynamic-datasource.auto-proxy=false"
                )
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(DynamicDatasourceGuard.class);
                    assertThat(context.getBean(DynamicDatasourceGuard.class))
                            .isInstanceOf(SeataAwareDynamicDatasourceGuard.class);
                    // 已由 ateng-boot-datasource 拦截器统一调用 SeataAwareDynamicDatasourceGuard，跳过重复切面
                    assertThat(context).doesNotHaveBean(SeataDynamicDatasourceGuardAspect.class);
                });
    }

    @Test
    @DisplayName("缺省 MyBatis-Plus、Micrometer 与 dynamic-datasource 可选依赖时三大自动装配零 ClassNotFound 安全启动")
    void shouldStartCleanlyWithoutOptionalDependencies() {
        new ApplicationContextRunner()
                .withClassLoader(new FilteredClassLoader(
                        "com.baomidou.mybatisplus",
                        "io.micrometer",
                        "com.baomidou.dynamic.datasource"
                ))
                .withConfiguration(AutoConfigurations.of(
                        AtengSeataDatasourceBridgeAutoConfiguration.class,
                        AtengSeataAutoConfiguration.class,
                        AtengSeataActuatorAutoConfiguration.class
                ))
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(SeataMetricsManager.class);
                    assertThat(context.getBean(SeataMetricsManager.class).isMicrometerActive()).isFalse();
                    assertThat(context).hasSingleBean(TenantIgnoreTableProvider.class);
                    assertThat(context.getBean(TenantIgnoreTableProvider.class).getIgnoreTables())
                            .contains("undo_log", "tcc_fence_log");
                    assertThat(context).doesNotHaveBean("seataDynamicDatasourceGuard");
                    assertThat(context).doesNotHaveBean(SeataDynamicDatasourceGuardAspect.class);
                });
    }

    @Test
    @DisplayName("动态多数据源配合 auto-init-undo-log=true 启动时不因未初始化路由池抛异常且能自动建表")
    void shouldAutoInitUndoLogSafelyWithDynamicRoutingDataSource() {
        String dbName = "dyn_undo_" + UUID.randomUUID().toString().replace("-", "");
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(
                        AtengSeataDatasourceBridgeAutoConfiguration.class,
                        DynamicDataSourceAutoConfiguration.class,
                        AtengSeataAutoConfiguration.class
                ))
                .withPropertyValues(
                        "spring.datasource.dynamic.primary=master",
                        "spring.datasource.dynamic.datasource.master.url=jdbc:h2:mem:" + dbName + ";DB_CLOSE_DELAY=-1;MODE=MySQL",
                        "spring.datasource.dynamic.datasource.master.driver-class-name=org.h2.Driver",
                        "spring.datasource.dynamic.datasource.master.username=sa",
                        "spring.datasource.dynamic.datasource.master.password=",
                        "ateng.cloud.seata.dynamic-datasource.auto-proxy=false",
                        "ateng.cloud.seata.tx.auto-init-undo-log=true"
                )
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    DataSource ds = context.getBean(DataSource.class);
                    Integer count = new JdbcTemplate(ds).queryForObject("SELECT COUNT(*) FROM undo_log", Integer.class);
                    assertThat(count).isZero();
                });
    }
}
