package io.github.atengk.cloud.seata.interceptor;

import io.github.atengk.cloud.seata.constant.SeataConstants;
import io.github.atengk.cloud.seata.context.SeataContextPropagationSupport;
import io.github.atengk.cloud.seata.properties.SeataProperties;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.apache.seata.core.context.RootContext;
import org.apache.seata.core.model.BranchType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;
import org.springframework.web.servlet.HandlerInterceptor;

/**
 * Web 入站请求 Seata 全局事务上下文生命周期拦截器
 * <p>
 * 在微服务入站请求处理前从请求头解析并校验全局事务 {@code XID}（兼容 {@code TX_XID}/{@code TX-XID}/{@code RootContext.KEY_XID}）
 * 与 {@code TX_BRANCH_TYPE}，并与 SLF4J {@code MDC[xid]} 联动绑定至当前线程；
 * 若外层过滤器（如 {@code FeignContextWebFilter}）已绑定相同 XID 则激活自适应幂等防卫，不抢占解绑所有权；
 * 在请求生命周期彻底结束（{@code afterCompletion}）时执行 100% 确定性解绑与原值保真恢复，杜绝 Web 容器线程池污染。
 * </p>
 *
 * @author Ateng
 * @since 2026-10-29
 */
public class SeataWebHandlerInterceptor implements HandlerInterceptor {

    private static final Logger log = LoggerFactory.getLogger(SeataWebHandlerInterceptor.class);

    /**
     * 当前请求是否由当前拦截器绑定 XID 的上下文属性标识
     */
    public static final String BIND_XID_ATTRIBUTE = "ATENG_SEATA_BOUND_XID";

    /**
     * 入站前 MDC 原有 XID 上下文属性标识（用于请求结束时保真恢复）
     */
    public static final String PREVIOUS_MDC_XID_ATTRIBUTE = "ATENG_SEATA_PREVIOUS_MDC_XID";

    /**
     * 入站绑定完整快照属性标识（包含 XID、BranchType 与 MDC 所有权状态）
     */
    public static final String BIND_SNAPSHOT_ATTRIBUTE = "ATENG_SEATA_BIND_SNAPSHOT";

    private final SeataProperties seataProperties;

    public SeataWebHandlerInterceptor() {
        this(null);
    }

    public SeataWebHandlerInterceptor(@Nullable SeataProperties seataProperties) {
        this.seataProperties = seataProperties != null ? seataProperties : new SeataProperties();
    }

    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) {
        if (!seataProperties.getPropagation().isEnabled()) {
            return true;
        }
        int maxLen = seataProperties.getPropagation().getMaxXidLength();
        String rpcXid = SeataContextPropagationSupport.extractInboundXid(request, maxLen);
        if (rpcXid == null) {
            return true;
        }

        BranchType incomingBranchType = seataProperties.getPropagation().isPropagateBranchType()
                ? SeataContextPropagationSupport.extractInboundBranchType(request)
                : null;

        SeataContextPropagationSupport.BindSnapshot snapshot = SeataContextPropagationSupport.bindInbound(
                rpcXid,
                incomingBranchType != null ? incomingBranchType.name() : null,
                maxLen,
                seataProperties.getPropagation().isPropagateBranchType()
        );

        if (snapshot.hasAnyMutation()) {
            request.setAttribute(BIND_SNAPSHOT_ATTRIBUTE, snapshot);
            if (snapshot.xidOwned()) {
                request.setAttribute(BIND_XID_ATTRIBUTE, snapshot.xid());
            }
            if (snapshot.mdcModified() && snapshot.previousMdcXid() != null) {
                request.setAttribute(PREVIOUS_MDC_XID_ATTRIBUTE, snapshot.previousMdcXid());
            }
            log.debug("Seata Web 入站请求成功绑定全局事务上下文: xid=[{}], branchType=[{}], owned=[{}] (URI: [{}])",
                    snapshot.xid(), incomingBranchType, snapshot.xidOwned(), request.getRequestURI());
        }
        return true;
    }

    @Override
    public void afterCompletion(HttpServletRequest request, HttpServletResponse response, Object handler, Exception ex) {
        Object rawSnapshot = request.getAttribute(BIND_SNAPSHOT_ATTRIBUTE);
        if (rawSnapshot instanceof SeataContextPropagationSupport.BindSnapshot snapshot) {
            try {
                SeataContextPropagationSupport.unbindInbound(snapshot);
            } finally {
                request.removeAttribute(BIND_SNAPSHOT_ATTRIBUTE);
                request.removeAttribute(BIND_XID_ATTRIBUTE);
                request.removeAttribute(PREVIOUS_MDC_XID_ATTRIBUTE);
            }
            return;
        }

        // 兼容外部仅设置 BIND_XID_ATTRIBUTE 的历史调用或测试场景
        String boundXid = (String) request.getAttribute(BIND_XID_ATTRIBUTE);
        if (StringUtils.hasText(boundXid)) {
            try {
                String currentXid = RootContext.getXID();
                if (boundXid.equals(currentXid)) {
                    log.debug("Seata Web 请求结束确定性解绑全局事务 XID: [{}]", boundXid);
                } else {
                    log.warn("Seata Web 请求结束时当前 XID [{}] 与入站绑定的 XID [{}] 不一致，执行强制安全解绑",
                            currentXid, boundXid);
                }
            } finally {
                RootContext.unbind();
                String previousMdc = (String) request.getAttribute(PREVIOUS_MDC_XID_ATTRIBUTE);
                if (previousMdc != null) {
                    MDC.put(SeataConstants.MDC_KEY_XID, previousMdc);
                } else {
                    MDC.remove(SeataConstants.MDC_KEY_XID);
                }
                request.removeAttribute(BIND_XID_ATTRIBUTE);
                request.removeAttribute(PREVIOUS_MDC_XID_ATTRIBUTE);
            }
        }
    }
}
