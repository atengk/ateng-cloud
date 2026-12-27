package io.github.atengk.cloud.seata.dubbo;

import io.github.atengk.cloud.seata.constant.SeataConstants;
import io.github.atengk.cloud.seata.context.SeataContextPropagationSupport;
import org.apache.dubbo.common.constants.CommonConstants;
import org.apache.dubbo.common.extension.Activate;
import org.apache.dubbo.rpc.BaseFilter;
import org.apache.dubbo.rpc.Filter;
import org.apache.dubbo.rpc.Invocation;
import org.apache.dubbo.rpc.Invoker;
import org.apache.dubbo.rpc.Result;
import org.apache.dubbo.rpc.RpcContext;
import org.apache.dubbo.rpc.RpcException;
import org.apache.dubbo.rpc.RpcInvocation;
import org.apache.seata.core.context.RootContext;
import org.apache.seata.core.model.BranchType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.util.StringUtils;

/**
 * Dubbo 3.3 RPC 全局事务 XID 与分支类型透明透传及自适应幂等防卫过滤器
 * <p>
 * 遵循全链路跨进程透明穿透与对称清理契约：
 * <ol>
 *     <li><b>消费端出站</b>：提取并校验当前线程的 Seata {@code TX_XID} 与显式 {@code TX_BRANCH_TYPE}，
 *         注入 RPC Attachment；并在实现 {@link BaseFilter.Listener} 的 {@code onResponse}/{@code onError}
 *         中对称清理消费端 {@code ClientAttachment}，杜绝复用线程串染下游无关 RPC；</li>
 *     <li><b>服务端入站</b>：依托 {@link SeataContextPropagationSupport} 校验并还原 {@code TX_XID}（兼容小写 {@code tx_xid}）
 *         与 {@code TX_BRANCH_TYPE}，联动 SLF4J {@code MDC[xid]}；</li>
 *     <li><b>自适应幂等防卫</b>：若外部过滤器（如 {@code DubboContextPropagationFilter}）已绑定相同 XID，
 *         静默放行且不抢占所有权，杜绝多 Filter 并存时二次提前解绑；</li>
 *     <li><b>确定性生命周期清理</b>：在服务端出口 {@code finally} 块中依据 {@code BindSnapshot} 100% 确定性还原。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-31
 */
@Activate(group = {CommonConstants.CONSUMER, CommonConstants.PROVIDER}, order = -9000)
public class SeataDubboFilter implements Filter, BaseFilter.Listener {

    private static final Logger log = LoggerFactory.getLogger(SeataDubboFilter.class);

    private static final String CONSUMER_INJECTED_FLAG = "_ateng_seata_consumer_injected";

    @Override
    public Result invoke(Invoker<?> invoker, Invocation invocation) throws RpcException {
        // 本地短路调用 (injvm 进程内内存直接调用) 上下文天然共享，直接执行
        if (invoker != null && invoker.getUrl() != null
                && "injvm".equalsIgnoreCase(invoker.getUrl().getProtocol())) {
            return invoker.invoke(invocation);
        }

        boolean isConsumer = isConsumerSide(invoker);
        if (isConsumer) {
            ConsumerAttachmentSnapshot snapshot = handleConsumer(invocation);
            try {
                return invoker.invoke(invocation);
            } finally {
                restoreConsumerAttachment(snapshot);
            }
        } else {
            SeataContextPropagationSupport.BindSnapshot snapshot = handleProvider(invocation);
            try {
                return invoker.invoke(invocation);
            } finally {
                SeataContextPropagationSupport.unbindInbound(snapshot);
            }
        }
    }

    @Override
    public void onResponse(Result appResponse, Invoker<?> invoker, Invocation invocation) {
        cleanConsumerAttachmentIfNeeded(invoker, invocation);
    }

    @Override
    public void onError(Throwable t, Invoker<?> invoker, Invocation invocation) {
        cleanConsumerAttachmentIfNeeded(invoker, invocation);
    }

    private boolean isConsumerSide(Invoker<?> invoker) {
        if (invoker != null && invoker.getUrl() != null) {
            String side = invoker.getUrl().getParameter(CommonConstants.SIDE_KEY);
            if (CommonConstants.CONSUMER_SIDE.equalsIgnoreCase(side)) {
                return true;
            }
            if (CommonConstants.PROVIDER_SIDE.equalsIgnoreCase(side)) {
                return false;
            }
        }
        return RpcContext.getContext().isConsumerSide();
    }

    private ConsumerAttachmentSnapshot handleConsumer(Invocation invocation) {
        String xid = SeataContextPropagationSupport.normalizeXid(
                RootContext.getXID(), SeataConstants.DEFAULT_MAX_XID_LENGTH);
        if (xid == null) {
            return ConsumerAttachmentSnapshot.NONE;
        }
        BranchType branchType = SeataContextPropagationSupport.getExplicitBranchType();
        if (invocation instanceof RpcInvocation rpcInvocation) {
            rpcInvocation.setAttachment(SeataConstants.TX_XID, xid);
            if (branchType != null) {
                rpcInvocation.setAttachment(SeataConstants.TX_BRANCH_TYPE, branchType.name());
            }
            rpcInvocation.put(CONSUMER_INJECTED_FLAG, Boolean.TRUE);
        }

        var clientAttachment = RpcContext.getClientAttachment();
        String previousXid = clientAttachment.getAttachment(SeataConstants.TX_XID);
        String previousBranchType = clientAttachment.getAttachment(SeataConstants.TX_BRANCH_TYPE);
        clientAttachment.setAttachment(SeataConstants.TX_XID, xid);
        boolean branchTypeInjected = false;
        if (branchType != null) {
            clientAttachment.setAttachment(SeataConstants.TX_BRANCH_TYPE, branchType.name());
            branchTypeInjected = true;
        }
        if (log.isDebugEnabled()) {
            log.debug("[SEATA-DUBBO] 消费端成功注入全局事务 XID: [{}], branchType: [{}]", xid, branchType);
        }
        return new ConsumerAttachmentSnapshot(true, previousXid, branchTypeInjected, previousBranchType);
    }

    private void restoreConsumerAttachment(ConsumerAttachmentSnapshot snapshot) {
        if (snapshot == null || !snapshot.injected()) {
            return;
        }
        var clientAttachment = RpcContext.getClientAttachment();
        if (snapshot.previousXid() != null) {
            clientAttachment.setAttachment(SeataConstants.TX_XID, snapshot.previousXid());
        } else {
            clientAttachment.removeAttachment(SeataConstants.TX_XID);
        }
        if (snapshot.branchTypeInjected()) {
            if (snapshot.previousBranchType() != null) {
                clientAttachment.setAttachment(SeataConstants.TX_BRANCH_TYPE, snapshot.previousBranchType());
            } else {
                clientAttachment.removeAttachment(SeataConstants.TX_BRANCH_TYPE);
            }
        }
    }

    private void cleanConsumerAttachmentIfNeeded(Invoker<?> invoker, Invocation invocation) {
        if (!isConsumerSide(invoker)) {
            return;
        }
        if (invocation instanceof RpcInvocation rpcInvocation
                && Boolean.TRUE.equals(rpcInvocation.get(CONSUMER_INJECTED_FLAG))) {
            rpcInvocation.put(CONSUMER_INJECTED_FLAG, null);
        }
    }

    private record ConsumerAttachmentSnapshot(
            boolean injected,
            String previousXid,
            boolean branchTypeInjected,
            String previousBranchType) {
        private static final ConsumerAttachmentSnapshot NONE = new ConsumerAttachmentSnapshot(false, null, false, null);
    }

    private SeataContextPropagationSupport.BindSnapshot handleProvider(Invocation invocation) {
        String rpcXid = getAttachment(invocation, SeataConstants.TX_XID);
        if (!StringUtils.hasText(rpcXid)) {
            rpcXid = getAttachment(invocation, SeataConstants.TX_XID_LOWERCASE);
        }
        if (!StringUtils.hasText(rpcXid)) {
            return SeataContextPropagationSupport.BindSnapshot.NONE;
        }

        String rpcBranchType = getAttachment(invocation, SeataConstants.TX_BRANCH_TYPE);
        if (!StringUtils.hasText(rpcBranchType)) {
            rpcBranchType = getAttachment(invocation, SeataConstants.TX_BRANCH_TYPE_LOWERCASE);
        }

        SeataContextPropagationSupport.BindSnapshot snapshot = SeataContextPropagationSupport.bindInbound(
                rpcXid, rpcBranchType, SeataConstants.DEFAULT_MAX_XID_LENGTH, true);
        if (snapshot.hasAnyMutation() && log.isDebugEnabled()) {
            log.debug("[SEATA-DUBBO] 服务端绑定全局事务上下文: xid=[{}], owned=[{}], branchType=[{}]",
                    snapshot.xid(), snapshot.xidOwned(), rpcBranchType);
        }
        return snapshot;
    }

    private String getAttachment(Invocation invocation, String key) {
        if (invocation == null || key == null) {
            return null;
        }
        String value = invocation.getAttachment(key);
        if (StringUtils.hasText(value)) {
            return value;
        }
        var serverAttachment = RpcContext.getServerAttachment();
        if (serverAttachment != null) {
            value = serverAttachment.getAttachment(key);
            if (StringUtils.hasText(value)) {
                return value;
            }
        }
        return null;
    }
}
