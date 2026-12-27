package io.github.atengk.cloud.dubbo.support;

import io.github.atengk.cloud.dubbo.metrics.DubboMetricsManager;
import io.github.atengk.cloud.dubbo.properties.AtengDubboProperties;
import io.github.atengk.cloud.dubbo.spi.DubboSameTokenProvider;
import org.springframework.core.env.Environment;
import org.springframework.lang.Nullable;

/**
 * Dubbo 配置属性与运行时治理基础设施上下文持有者 (供 SPI 过滤器及协议处理器等组件安全读取)
 * <p>
 * 同步承载：
 * <ul>
 *     <li>{@link AtengDubboProperties}：支持 {@code ateng.cloud.dubbo.enabled=false} 时彻底关闭全部 SPI 增强；</li>
 *     <li>{@link Environment}：用于对齐 {@code spring.application.name} 及 {@code ateng.cloud.traffic.*} 跨模块配置；</li>
 *     <li>{@link DubboSameTokenProvider}：支持 SPI 替换默认 Sa-Token 凭据提供器；</li>
 *     <li>{@link DubboMetricsManager}：统一指标与治理事件计数记录入口。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
public final class DubboPropertiesHolder {

    private static volatile AtengDubboProperties properties = new AtengDubboProperties();
    @Nullable
    private static volatile Environment environment;
    @Nullable
    private static volatile DubboSameTokenProvider sameTokenProvider;
    @Nullable
    private static volatile DubboMetricsManager metricsManager;

    private DubboPropertiesHolder() {
    }

    /**
     * 获取当前生效的 Dubbo 配置属性
     *
     * @return Dubbo 配置属性
     */
    public static AtengDubboProperties get() {
        return properties;
    }

    /**
     * 设置生效的 Dubbo 配置属性
     *
     * @param props Dubbo 配置属性
     */
    public static void set(AtengDubboProperties props) {
        if (props != null) {
            properties = props;
        }
    }

    /**
     * 当外部配置 {@code ateng.cloud.dubbo.enabled=false} 时同步将全局持有状态标记为禁用，
     * 防止非 Spring 托管的 Dubbo SPI Filter / ClusterFilter / ExceptionHandler 逃逸执行
     */
    public static void setDisabled() {
        AtengDubboProperties disabled = new AtengDubboProperties();
        disabled.setEnabled(false);
        properties = disabled;
    }

    /**
     * 获取当前关联的 Spring 环境对象（离线单测未绑定时可为 null）
     *
     * @return Spring Environment 或 null
     */
    @Nullable
    public static Environment getEnvironment() {
        return environment;
    }

    /**
     * 绑定当前 Spring 环境对象
     *
     * @param env Spring Environment
     */
    public static void setEnvironment(@Nullable Environment env) {
        environment = env;
    }

    /**
     * 获取当前受管的零信任 Same-Token 凭据提供器
     *
     * @return DubboSameTokenProvider 或 null
     */
    @Nullable
    public static DubboSameTokenProvider getSameTokenProvider() {
        return sameTokenProvider;
    }

    /**
     * 绑定受管的零信任 Same-Token 凭据提供器
     *
     * @param provider DubboSameTokenProvider 实现
     */
    public static void setSameTokenProvider(@Nullable DubboSameTokenProvider provider) {
        sameTokenProvider = provider;
    }

    /**
     * 获取当前受管的 Dubbo 指标管理器
     *
     * @return DubboMetricsManager 或 null
     */
    @Nullable
    public static DubboMetricsManager getMetricsManager() {
        return metricsManager;
    }

    /**
     * 绑定受管的 Dubbo 指标管理器
     *
     * @param manager DubboMetricsManager 实例
     */
    public static void setMetricsManager(@Nullable DubboMetricsManager manager) {
        metricsManager = manager;
    }

    /**
     * 重置全部全局持有状态为默认值（供单元测试隔离清理）
     */
    public static void reset() {
        properties = new AtengDubboProperties();
        environment = null;
        sameTokenProvider = null;
        metricsManager = null;
    }
}
