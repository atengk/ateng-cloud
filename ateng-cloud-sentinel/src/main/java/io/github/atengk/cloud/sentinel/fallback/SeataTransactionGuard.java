package io.github.atengk.cloud.sentinel.fallback;

import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.cloud.sentinel.code.SentinelResultCode;
import io.github.atengk.cloud.sentinel.util.SentinelMaskingUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.util.ClassUtils;
import org.springframework.util.StringUtils;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;

/**
 * 零硬依赖 Seata 活跃分布式事务柔性降级防卫器（Transactional Fallback Guard）
 *
 * <p>通过按类名反射弱探测兼容 {@code org.apache.seata.core.context.RootContext}（Seata 2.x）与
 * {@code io.seata.core.context.RootContext}（Seata 1.x）：
 * <ul>
 *     <li>无 Seata 依赖时保持零 {@link NoClassDefFoundError}、零额外运行时开销；</li>
 *     <li>当检测到当前线程存在活跃 Seata 全局事务 {@code XID} 且柔性降级准备返回正常值/空容器时，
 *     优先零依赖委托 {@code io.github.atengk.cloud.seata.fallback.SeataFallbackDefense#failOnActiveTransaction}
 *     抛出统一 {@code 5104 SEATA_DEGRADE_BLOCKED} 异常，否则退回抛出携带原始因果链的 {@code 4202 DEGRADE} 异常，
 *     强制驱动外层 {@code @GlobalTransactional} 回滚，杜绝假提交与脏写。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public final class SeataTransactionGuard {

    private static final Logger log = LoggerFactory.getLogger(SeataTransactionGuard.class);

    private static final Method APACHE_SEATA_GET_XID = resolveStaticNoArgMethod(
            "org.apache.seata.core.context.RootContext", "getXID");
    private static final Method IO_SEATA_GET_XID = resolveStaticNoArgMethod(
            "io.seata.core.context.RootContext", "getXID");
    private static final Method ATENG_SEATA_FAIL_ON_ACTIVE = resolveAtengSeataDefenseMethod();

    private static volatile boolean globalDefenseEnabled = true;

    /**
     * 可选测试/扩展注入的 XID 提供器（默认 null 使用反射探测的真实 Seata RootContext）
     */
    private static volatile java.util.function.Supplier<String> xidSupplierOverride;

    private SeataTransactionGuard() {
    }

    /**
     * 设置全局 Seata 活跃事务柔性降级防卫开关（由自动装配按配置同步）
     *
     * @param enabled 是否默认开启防卫
     */
    public static void setGlobalDefenseEnabled(boolean enabled) {
        globalDefenseEnabled = enabled;
    }

    /**
     * 获取当前全局 Seata 防卫开关状态
     *
     * @return true 表示已开启
     */
    public static boolean isGlobalDefenseEnabled() {
        return globalDefenseEnabled;
    }

    /**
     * 供单元测试或高级扩展覆盖 XID 探测来源（测试结束后务必传入 {@code null} 恢复）
     *
     * @param supplier 自定义 XID 提供器（传入 {@code null} 恢复默认反射探测）
     */
    public static void setXidSupplierOverride(java.util.function.Supplier<String> supplier) {
        xidSupplierOverride = supplier;
    }

    /**
     * 解析当前线程活跃的 Seata 全局事务 XID
     *
     * @return 活跃 XID，无活跃全局事务或未引入 Seata 时返回 {@code null}
     */
    public static String resolveActiveXid() {
        java.util.function.Supplier<String> override = xidSupplierOverride;
        if (override != null) {
            String xid = override.get();
            return StringUtils.hasText(xid) ? xid.trim() : null;
        }
        String xid = invokeGetXid(APACHE_SEATA_GET_XID);
        if (StringUtils.hasText(xid)) {
            return xid.trim();
        }
        xid = invokeGetXid(IO_SEATA_GET_XID);
        return StringUtils.hasText(xid) ? xid.trim() : null;
    }

    /**
     * 判断当前线程是否处于活跃的 Seata 全局事务中
     *
     * @return true 表示存在活跃全局事务 XID
     */
    public static boolean hasActiveTransaction() {
        return StringUtils.hasText(resolveActiveXid());
    }

    /**
     * 当全局防卫开启且当前线程存在活跃 Seata 全局事务时，强制抛出受管降级阻断异常驱动全局回滚
     *
     * @param actionDesc 下游调用动作描述（如 {@code InventoryClient#deduct}）
     * @param cause      原始触发降级的异常原因
     */
    public static void failOnActiveTransactionIfPresent(String actionDesc, Throwable cause) {
        failOnActiveTransactionIfPresent(actionDesc, cause, globalDefenseEnabled);
    }

    /**
     * 按调用方显式防卫开关核验当前线程是否存在活跃 Seata 全局事务（避免实例级配置被静态全局开关短路）
     *
     * @param actionDesc     下游调用动作描述
     * @param cause          原始触发降级的异常原因
     * @param defenseEnabled 当前调用点是否启用活跃事务防卫
     */
    public static void failOnActiveTransactionIfPresent(String actionDesc, Throwable cause, boolean defenseEnabled) {
        if (!defenseEnabled) {
            return;
        }
        String xid = resolveActiveXid();
        if (!StringUtils.hasText(xid)) {
            return;
        }

        // 1. 当使用真实 RootContext 且 classpath 存在 ateng-cloud-seata 时，优先委托 SeataFallbackDefense 统一输出 5104
        if (xidSupplierOverride == null && ATENG_SEATA_FAIL_ON_ACTIVE != null) {
            try {
                ATENG_SEATA_FAIL_ON_ACTIVE.invoke(null, actionDesc, cause);
            } catch (InvocationTargetException ite) {
                Throwable target = ite.getTargetException();
                if (target instanceof RuntimeException runtimeException) {
                    throw runtimeException;
                }
                if (target instanceof Error error) {
                    throw error;
                }
                throw new BusinessException(SentinelResultCode.DEGRADE, buildMessage(actionDesc, xid), target);
            } catch (Exception ex) {
                log.debug("Failed to delegate to SeataFallbackDefense, fallback to Sentinel DEGRADE code: {}",
                        SentinelMaskingUtil.sanitizeForLog(ex.getMessage(), 256));
            }
        }

        // 2. 未引入 ateng-cloud-seata（仅原生 Seata 或测试桩）时，抛出保留完整因果链的受管 BusinessException(4202)
        String message = buildMessage(actionDesc, xid);
        log.warn("[ATENG-SENTINEL-SEATA-GUARD] 活跃分布式事务内拦截柔性降级返回并强制阻断回滚: {}",
                SentinelMaskingUtil.sanitizeForLog(message, 256));
        throw new BusinessException(SentinelResultCode.DEGRADE, message, cause);
    }

    private static String buildMessage(String actionDesc, String xid) {
        String safeXid = SentinelMaskingUtil.sanitizeForLog(xid, 128);
        if (StringUtils.hasText(actionDesc)) {
            return "下游调用 [" + SentinelMaskingUtil.sanitizeForLog(actionDesc, 128)
                    + "] 触发熔断降级，全局事务 [" + safeXid + "] 强制阻断回滚";
        }
        return "下游调用触发熔断降级，全局事务 [" + safeXid + "] 强制阻断回滚";
    }

    private static String invokeGetXid(Method method) {
        if (method == null) {
            return null;
        }
        try {
            Object val = method.invoke(null);
            return val instanceof String s ? s : null;
        } catch (Throwable ex) {
            return null;
        }
    }

    private static Method resolveStaticNoArgMethod(String className, String methodName) {
        try {
            Class<?> clazz = ClassUtils.forName(className, SeataTransactionGuard.class.getClassLoader());
            return clazz.getMethod(methodName);
        } catch (ClassNotFoundException | NoSuchMethodException | LinkageError ex) {
            return null;
        }
    }

    private static Method resolveAtengSeataDefenseMethod() {
        try {
            Class<?> clazz = ClassUtils.forName(
                    "io.github.atengk.cloud.seata.fallback.SeataFallbackDefense",
                    SeataTransactionGuard.class.getClassLoader());
            return clazz.getMethod("failOnActiveTransaction", String.class, Throwable.class);
        } catch (ClassNotFoundException | NoSuchMethodException | LinkageError ex) {
            return null;
        }
    }
}
