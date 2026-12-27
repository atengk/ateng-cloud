package io.github.atengk.cloud.seata.env;

import io.github.atengk.cloud.seata.constant.SeataConstants;
import io.github.atengk.cloud.seata.properties.SeataProperties;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.env.EnvironmentPostProcessor;
import org.springframework.core.Ordered;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.env.MutablePropertySources;
import org.springframework.util.ClassUtils;
import org.springframework.util.StringUtils;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Seata 强类型配置向原生 {@code seata.*} 属性低优先级安全桥接器（Seata Environment Bridge）
 * <p>
 * 在应用启动早期读取 {@code ateng.cloud.seata.*} 配置，并以最低优先级（{@code addLast}）同步映射至
 * Apache Seata 2.5.0 原生配置属性，实现“所配即所得”且绝对尊重用户显式配置的 {@code seata.*}：
 * <ol>
 *     <li>全局事务默认超时：{@code tx.default-timeout} → {@code seata.client.tm.default-global-transaction-timeout}（毫秒）；</li>
 *     <li>全局锁重试参数：{@code lock.retry-interval/times} → {@code seata.client.rm.lock.retry-interval/times}；</li>
 *     <li>TCC 上下文序列化：{@code tcc.context-json-parser-type} → {@code seata.tcc.context-json-parser-type}（默认 {@code jackson}）；</li>
 *     <li>TCC Fence 表名与原生清理协调：{@code tcc.table-name} → {@code seata.tcc.fence.log-table-name}，
 *     并在 {@code disable-native-clean-task=true} 时将 {@code seata.tcc.fence.clean-period} 置为 {@code PT0S}；</li>
 *     <li>关闭原生无所有权 HTTP 拦截器：{@code seata.client.http.interceptor-enabled=false}，统一由 {@code SeataWebHandlerInterceptor} 治理；</li>
 *     <li>动态路由数据源防双层代理：探测到 {@code DynamicRoutingDataSource} 时默认将路由数据源类名纳入 {@code seata.excludes-for-auto-proxying}。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class AtengSeataEnvironmentPostProcessor implements EnvironmentPostProcessor, Ordered {

    public static final String PROPERTY_SOURCE_NAME = "atengSeataBridgeDefaultProperties";

    public static final String DYNAMIC_ROUTING_DS_CLASS = "com.baomidou.dynamic.datasource.DynamicRoutingDataSource";
    public static final String ATENG_DYNAMIC_ROUTING_DS_CLASS = "io.github.atengk.boot.datasource.routing.AtengDynamicRoutingDataSource";

    public static final String NATIVE_DEFAULT_TIMEOUT = "seata.client.tm.default-global-transaction-timeout";
    public static final String NATIVE_DEGRADE_CHECK = "seata.client.tm.degrade-check";
    public static final String NATIVE_LOCK_RETRY_INTERVAL = "seata.client.rm.lock.retry-interval";
    public static final String NATIVE_LOCK_RETRY_TIMES = "seata.client.rm.lock.retry-times";
    public static final String NATIVE_TCC_JSON_PARSER = "seata.tcc.context-json-parser-type";
    public static final String NATIVE_TCC_FENCE_TABLE = "seata.tcc.fence.log-table-name";
    public static final String NATIVE_TCC_FENCE_CLEAN_PERIOD = "seata.tcc.fence.clean-period";
    public static final String NATIVE_HTTP_INTERCEPTOR_ENABLED = "seata.client.http.interceptor-enabled";
    public static final String NATIVE_EXCLUDES_AUTO_PROXY = "seata.excludes-for-auto-proxying";

    @Override
    public void postProcessEnvironment(ConfigurableEnvironment environment, SpringApplication application) {
        if (environment == null) {
            return;
        }
        SeataProperties props = Binder.get(environment)
                .bind(SeataConstants.PROPERTIES_PREFIX, SeataProperties.class)
                .orElseGet(SeataProperties::new);

        if (!props.isEnabled() || props.getTx() == null || !props.getTx().isSyncNativeProperties()) {
            return;
        }

        ClassLoader classLoader = (application != null && application.getClassLoader() != null)
                ? application.getClassLoader()
                : ClassUtils.getDefaultClassLoader();

        Map<String, Object> defaults = new LinkedHashMap<>();

        // 1. 桥接全局事务默认超时（仅正数且在 int 毫秒范围内写入，非法值留待启动校验器 Fail-Fast 报错）
        Duration defaultTimeout = props.getTx().getDefaultTimeout();
        if (defaultTimeout != null && !defaultTimeout.isZero() && !defaultTimeout.isNegative()
                && defaultTimeout.toMillis() <= Integer.MAX_VALUE
                && !containsAny(environment, NATIVE_DEFAULT_TIMEOUT, "seata.client.tm.defaultGlobalTransactionTimeout")) {
            defaults.put(NATIVE_DEFAULT_TIMEOUT, String.valueOf((int) defaultTimeout.toMillis()));
        }
        if (!containsAny(environment, NATIVE_DEGRADE_CHECK, "seata.client.tm.degradeCheck")) {
            defaults.put(NATIVE_DEGRADE_CHECK, "false");
        }

        // 2. 桥接全局锁重试间隔与重试次数
        if (props.getLock() != null) {
            Duration retryInterval = props.getLock().getRetryInterval();
            if (retryInterval != null && !retryInterval.isZero() && !retryInterval.isNegative()
                    && retryInterval.toMillis() <= Integer.MAX_VALUE
                    && !containsAny(environment, NATIVE_LOCK_RETRY_INTERVAL, "seata.client.rm.lock.retryInterval")) {
                defaults.put(NATIVE_LOCK_RETRY_INTERVAL, String.valueOf((int) retryInterval.toMillis()));
            }
            int retryTimes = props.getLock().getRetryTimes();
            if (retryTimes >= 0
                    && !containsAny(environment, NATIVE_LOCK_RETRY_TIMES, "seata.client.rm.lock.retryTimes")) {
                defaults.put(NATIVE_LOCK_RETRY_TIMES, String.valueOf(retryTimes));
            }
        }

        // 3. 桥接 TCC JSON 解析器（默认 jackson）、自定义表名与原生粗清理关闭
        if (props.getTcc() != null) {
            String parserType = props.getTcc().getContextJsonParserType();
            if (StringUtils.hasText(parserType)
                    && !containsAny(environment, NATIVE_TCC_JSON_PARSER, "seata.tcc.contextJsonParserType")) {
                defaults.put(NATIVE_TCC_JSON_PARSER, parserType.trim());
            }
            String tableName = props.getTcc().getTableName();
            if (StringUtils.hasText(tableName)
                    && !containsAny(environment, NATIVE_TCC_FENCE_TABLE, "seata.tcc.fence.logTableName")) {
                defaults.put(NATIVE_TCC_FENCE_TABLE, tableName.trim());
            }
            if (props.getTcc().isDisableNativeCleanTask()
                    && !containsAny(environment, NATIVE_TCC_FENCE_CLEAN_PERIOD, "seata.tcc.fence.cleanPeriod")) {
                defaults.put(NATIVE_TCC_FENCE_CLEAN_PERIOD, "PT0S");
            }
        }

        // 4. 默认关闭 Seata 原生无所有权 HTTP 拦截器，避免与 SeataWebHandlerInterceptor / FeignContextWebFilter 冲突提前解绑
        if (props.getPropagation() != null && props.getPropagation().isEnabled()
                && !containsAny(environment, NATIVE_HTTP_INTERCEPTOR_ENABLED, "seata.client.http.interceptorEnabled")) {
            defaults.put(NATIVE_HTTP_INTERCEPTOR_ENABLED, "false");
        }

        // 5. 探测到 Baomidou 动态数据源时，默认将动态路由数据源排除在 Seata 自动代理之外，杜绝双层 DataSourceProxy 冲突
        if (props.getDynamicDatasource() != null
                && props.getDynamicDatasource().isEnabled()
                && props.getDynamicDatasource().isExcludeRoutingFromSeataAutoProxy()
                && ClassUtils.isPresent(DYNAMIC_ROUTING_DS_CLASS, classLoader)
                && !hasExplicitAutoProxyExcludes(environment)) {
            defaults.put(NATIVE_EXCLUDES_AUTO_PROXY,
                    DYNAMIC_ROUTING_DS_CLASS + "," + ATENG_DYNAMIC_ROUTING_DS_CLASS);
        }

        if (!defaults.isEmpty()) {
            MutablePropertySources propertySources = environment.getPropertySources();
            MapPropertySource source = new MapPropertySource(PROPERTY_SOURCE_NAME, defaults);
            if (propertySources.contains(PROPERTY_SOURCE_NAME)) {
                propertySources.replace(PROPERTY_SOURCE_NAME, source);
            } else {
                propertySources.addLast(source);
            }
        }
    }

    private static boolean containsAny(ConfigurableEnvironment environment, String... keys) {
        for (String key : keys) {
            if (environment.containsProperty(key)) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasExplicitAutoProxyExcludes(ConfigurableEnvironment environment) {
        return containsAny(environment,
                NATIVE_EXCLUDES_AUTO_PROXY,
                NATIVE_EXCLUDES_AUTO_PROXY + "[0]",
                "seata.excludesForAutoProxying",
                "seata.excludesForAutoProxying[0]");
    }

    @Override
    public int getOrder() {
        // 晚于 SeataClientEnvironmentPostProcessor (HIGHEST_PRECEDENCE) 执行，且 PropertySource 以 addLast 最低优先级挂载
        return Ordered.LOWEST_PRECEDENCE;
    }
}
