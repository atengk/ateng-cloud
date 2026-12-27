package io.github.atengk.cloud.dubbo.support;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.lang.Nullable;
import org.springframework.util.ClassUtils;

import java.lang.reflect.Method;

/**
 * Dubbo 与 Seata 分布式事务全局 XID 透传平滑适配桥梁
 * <p>
 * 基于反射与 ClassUtils 条件探测，提供对 Seata {@code RootContext}（兼容 {@code org.apache.seata} 与 {@code io.seata}）的解耦支持：
 * 1. 零强依赖：类路径缺失 Seata 时平滑回退读取/传递 SLF4J MDC {@code xid}，绝不抛出 {@link ClassNotFoundException}；
 * 2. 状态对称保护：通过 {@link BindSnapshot} 记录本次是否实际绑定 {@code RootContext} 以及入站前 MDC {@code xid} 快照，
 *    出口 {@code finally} 块严格对称解绑与无损恢复，绝不误清外层既有全局事务或 MDC。
 * </p>
 *
 * @author Ateng
 * @since 2026-10-31
 */
public final class DubboSeataPropagationSupport {

    private static final Logger log = LoggerFactory.getLogger(DubboSeataPropagationSupport.class);

    /**
     * Seata 全局分布式事务 XID 标准请求头与 RPC Attachment 键名
     */
    public static final String TX_XID = "TX_XID";

    /**
     * 小写兼容性键名
     */
    public static final String TX_XID_LOWERCASE = "tx_xid";

    /**
     * SLF4J MDC 全链路 XID 黄金关联标准键名
     */
    public static final String MDC_KEY_XID = "xid";

    private static final boolean SEATA_AVAILABLE;
    private static final Method GET_XID_METHOD;
    private static final Method BIND_METHOD;
    private static final Method UNBIND_METHOD;

    static {
        boolean available = false;
        Method getXid = null;
        Method bind = null;
        Method unbind = null;

        ClassLoader classLoader = DubboSeataPropagationSupport.class.getClassLoader();
        Class<?> rootContextClass = resolveRootContextClass(classLoader);
        if (rootContextClass != null) {
            try {
                getXid = rootContextClass.getMethod("getXID");
                bind = rootContextClass.getMethod("bind", String.class);
                unbind = rootContextClass.getMethod("unbind");
                available = true;
            } catch (Throwable t) {
                log.debug("[DUBBO-SEATA] 初始化 Seata RootContext 反射方法失败，降级为 MDC 模式: {}", t.getMessage());
            }
        }

        SEATA_AVAILABLE = available;
        GET_XID_METHOD = getXid;
        BIND_METHOD = bind;
        UNBIND_METHOD = unbind;
    }

    private DubboSeataPropagationSupport() {
    }

    @Nullable
    private static Class<?> resolveRootContextClass(ClassLoader classLoader) {
        String[] candidates = {
                "org.apache.seata.core.context.RootContext",
                "io.seata.core.context.RootContext"
        };
        for (String className : candidates) {
            if (ClassUtils.isPresent(className, classLoader)) {
                try {
                    return ClassUtils.forName(className, classLoader);
                } catch (Throwable t) {
                    log.debug("[DUBBO-SEATA] 加载 {} 失败: {}", className, t.getMessage());
                }
            }
        }
        return null;
    }

    /**
     * 判断当前运行环境类路径中是否存在可用的 Seata RootContext
     *
     * @return true 表示存在可用 Seata 环境，false 表示不存在
     */
    public static boolean isSeataAvailable() {
        return SEATA_AVAILABLE;
    }

    /**
     * 提取当前线程绑定的 Seata 全局事务 ID (XID)；优先读取 {@code RootContext}，为空或未引入 Seata 时平滑回退 MDC
     *
     * @return 当前事务 XID，若无事务则返回 null
     */
    @Nullable
    public static String getXID() {
        if (SEATA_AVAILABLE && GET_XID_METHOD != null) {
            try {
                String xid = DubboContextHeaderSupport.normalizeBounded(
                        (String) GET_XID_METHOD.invoke(null), DubboContextHeaderSupport.MAX_HEADER_VALUE_LENGTH);
                if (xid != null) {
                    return xid;
                }
            } catch (Throwable t) {
                log.debug("[DUBBO-SEATA] 读取当前线程 Seata XID 异常: {}", t.getMessage());
            }
        }
        return DubboContextHeaderSupport.firstValidMdcValue(MDC_KEY_XID, TX_XID);
    }

    /**
     * 入站绑定远端 RPC 传入的全局事务 XID，并返回携带入站前 MDC 状态的对称快照
     *
     * @param rpcXid 远端透传的全局事务 XID
     * @return 用于 {@code finally} 对称解绑与恢复的 {@link BindSnapshot}
     */
    public static BindSnapshot bindSnapshot(@Nullable String rpcXid) {
        String previousMdcXid = MDC.get(MDC_KEY_XID);
        String trimmedXid = DubboContextHeaderSupport.normalizeBounded(
                rpcXid, DubboContextHeaderSupport.MAX_HEADER_VALUE_LENGTH);
        if (trimmedXid == null) {
            return new BindSnapshot(false, previousMdcXid);
        }

        boolean boundRoot = false;
        boolean shouldSetMdc = !SEATA_AVAILABLE;
        if (SEATA_AVAILABLE && GET_XID_METHOD != null && BIND_METHOD != null) {
            try {
                String currentXid = DubboContextHeaderSupport.normalize((String) GET_XID_METHOD.invoke(null));
                if (currentXid == null) {
                    BIND_METHOD.invoke(null, trimmedXid);
                    boundRoot = true;
                    shouldSetMdc = true;
                    if (log.isDebugEnabled()) {
                        log.debug("[DUBBO-SEATA] 成功为当前线程绑定全局事务 XID 与 MDC 黄金关联: [{}]", trimmedXid);
                    }
                } else if (trimmedXid.equalsIgnoreCase(currentXid)) {
                    shouldSetMdc = true;
                } else {
                    log.warn("[DUBBO-SEATA] 入站请求携带 XID [{}] 与当前线程已绑定 XID [{}] 冲突，跳过重新绑定",
                            trimmedXid, currentXid);
                }
            } catch (Throwable t) {
                log.warn("[DUBBO-SEATA] 绑定 Seata 全局事务 XID 异常: {}", t.getMessage());
            }
        }

        if (shouldSetMdc) {
            MDC.put(MDC_KEY_XID, trimmedXid);
        }
        return new BindSnapshot(boundRoot, previousMdcXid);
    }

    /**
     * 依据入站绑定快照执行对称解绑并无损恢复入站前 MDC {@code xid}
     *
     * @param snapshot 入站绑定返回的快照
     */
    public static void unbind(@Nullable BindSnapshot snapshot) {
        if (snapshot == null) {
            return;
        }
        try {
            if (snapshot.boundRootContext() && SEATA_AVAILABLE && UNBIND_METHOD != null) {
                UNBIND_METHOD.invoke(null);
                if (log.isDebugEnabled()) {
                    log.debug("[DUBBO-SEATA] 成功对称解绑当前线程全局事务 XID");
                }
            }
        } catch (Throwable t) {
            log.warn("[DUBBO-SEATA] 对称解绑 Seata 全局事务 XID 异常: {}", t.getMessage());
        } finally {
            if (snapshot.previousMdcXid() != null) {
                MDC.put(MDC_KEY_XID, snapshot.previousMdcXid());
            } else {
                MDC.remove(MDC_KEY_XID);
            }
        }
    }

    /**
     * 将远端 RPC 传入的全局事务 XID 绑定至当前线程 RootContext（向后兼容旧签名）
     *
     * @param rpcXid 远端透传的全局事务 XID
     * @return true 表示本次调用成功绑定了 RootContext XID
     */
    public static boolean bind(@Nullable String rpcXid) {
        return bindSnapshot(rpcXid).boundRootContext();
    }

    /**
     * 依据绑定状态执行对称解绑（向后兼容旧签名）
     *
     * @param bound 当前线程是否在本次入站中成功执行了 bind
     */
    public static void unbind(boolean bound) {
        if (!bound) {
            return;
        }
        unbind(new BindSnapshot(true, null));
    }

    /**
     * Seata 全局事务 XID 入站绑定状态快照
     *
     * @param boundRootContext 本次入站是否实际向 RootContext 执行了 bind
     * @param previousMdcXid   入站前 MDC 中原有的 xid 值
     */
    public record BindSnapshot(boolean boundRootContext, @Nullable String previousMdcXid) {
    }
}
