package io.github.atengk.cloud.seata.context;

import io.github.atengk.cloud.seata.constant.SeataConstants;
import io.github.atengk.cloud.seata.util.SeataMaskingUtil;
import jakarta.servlet.http.HttpServletRequest;
import org.apache.seata.core.context.RootContext;
import org.apache.seata.core.model.BranchType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;

import java.util.Locale;

/**
 * Seata 跨进程上下文（{@code TX_XID} + {@code TX_BRANCH_TYPE} + {@code MDC[xid]}）统一校验、绑定与对称清理原语
 * <p>
 * 被 OpenFeign、Servlet Web、Dubbo 3.3、RestTemplate、RestClient 与 WebClient 拦截器共同复用：
 * <ul>
 *     <li>严格清洗并校验入站/出站 {@code XID}（拒绝空白、字面量 {@code "null"}、CRLF 控制字符与超长恶意标头）；</li>
 *     <li>兼容 {@code TX_XID}、{@code TX-XID}、{@code tx_xid} 与 {@code TX_BRANCH_TYPE}/{@code tx_branch_type} 多写法；</li>
 *     <li>自适应幂等防卫：当外层过滤器（如 {@code FeignContextWebFilter} 或 {@code DubboContextPropagationFilter}）
 *         已绑定相同 XID 时不抢占所有权，避免二次解绑提前破坏外层事务上下文；</li>
 *     <li>出口依据 {@link BindSnapshot} 执行 100% 确定性对称还原，彻底杜绝线程池污染。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public final class SeataContextPropagationSupport {

    private static final Logger log = LoggerFactory.getLogger(SeataContextPropagationSupport.class);

    private SeataContextPropagationSupport() {
    }

    /**
     * 校验并规范化全局事务 XID（拦截空白、字面量 "null"、控制字符与超长畸形值）
     *
     * @param raw       原始 XID 字符串
     * @param maxLength 允许的最大长度
     * @return 合法的 trim 后 XID，非法时返回 null
     */
    @Nullable
    public static String normalizeXid(@Nullable String raw, int maxLength) {
        if (!StringUtils.hasText(raw)) {
            return null;
        }
        String trimmed = raw.trim();
        if ("null".equalsIgnoreCase(trimmed)) {
            return null;
        }
        int effectiveMax = maxLength > 0 ? maxLength : SeataConstants.DEFAULT_MAX_XID_LENGTH;
        if (trimmed.length() > effectiveMax) {
            log.warn("检测到超长 Seata TX_XID 标头（长度 {} > 上限 {}），已安全丢弃", trimmed.length(), effectiveMax);
            return null;
        }
        for (int i = 0; i < trimmed.length(); i++) {
            char ch = trimmed.charAt(i);
            if (ch < 0x20 || ch == 0x7F) {
                log.warn("检测到含控制字符的非法 Seata TX_XID 标头，已安全丢弃");
                return null;
            }
        }
        return trimmed;
    }

    /**
     * 解析全局事务分支类型（兼容大小写：AT / TCC / XA / SAGA）
     *
     * @param raw 原始分支类型字符串
     * @return 合法的 {@link BranchType}，无效或为空时返回 null
     */
    @Nullable
    public static BranchType parseBranchType(@Nullable String raw) {
        if (!StringUtils.hasText(raw)) {
            return null;
        }
        String normalized = raw.trim().toUpperCase(Locale.ROOT);
        for (BranchType candidate : BranchType.values()) {
            if (candidate.name().equals(normalized)) {
                return candidate;
            }
        }
        log.debug("忽略无法识别的 Seata TX_BRANCH_TYPE 标头值: {}", SeataMaskingUtil.sanitizeForLog(raw, 32));
        return null;
    }

    /**
     * 提取当前线程显式绑定的分支类型（仅当 {@link RootContext} 显式存在 {@code KEY_BRANCH_TYPE} 时返回）
     *
     * @return 当前线程显式分支类型，未显式绑定返回 null
     */
    @Nullable
    public static BranchType getExplicitBranchType() {
        Object raw = RootContext.entries().get(RootContext.KEY_BRANCH_TYPE);
        if (raw instanceof BranchType bt) {
            return bt;
        }
        if (raw instanceof String str) {
            return parseBranchType(str);
        }
        return null;
    }

    /**
     * 从 Servlet HTTP 请求头中按优先级提取入站 XID（依次检查 {@code TX_XID}、{@code TX-XID}、{@code RootContext.KEY_XID}）
     *
     * @param request   HTTP 入站请求
     * @param maxLength 允许的最大 XID 长度
     * @return 校验后的合法 XID，不存在或非法返回 null
     */
    @Nullable
    public static String extractInboundXid(@Nullable HttpServletRequest request, int maxLength) {
        if (request == null) {
            return null;
        }
        String raw = request.getHeader(SeataConstants.TX_XID_HEADER);
        if (!StringUtils.hasText(raw)) {
            raw = request.getHeader(SeataConstants.TX_XID_HYPHEN);
        }
        if (!StringUtils.hasText(raw)) {
            raw = request.getHeader(RootContext.KEY_XID);
        }
        return normalizeXid(raw, maxLength);
    }

    /**
     * 从 Servlet HTTP 请求头中提取入站分支类型（依次检查 {@code TX_BRANCH_TYPE}、{@code RootContext.KEY_BRANCH_TYPE}）
     *
     * @param request HTTP 入站请求
     * @return 合法的 {@link BranchType}，未携带或非法返回 null
     */
    @Nullable
    public static BranchType extractInboundBranchType(@Nullable HttpServletRequest request) {
        if (request == null) {
            return null;
        }
        String raw = request.getHeader(SeataConstants.TX_BRANCH_TYPE);
        if (!StringUtils.hasText(raw)) {
            raw = request.getHeader(RootContext.KEY_BRANCH_TYPE);
        }
        return parseBranchType(raw);
    }

    /**
     * 执行入站全局事务上下文安全绑定（含 XID、BranchType 与 MDC 黄金关联）
     *
     * @param rawXid              原始入站 XID
     * @param rawBranchType       原始入站分支类型（可选）
     * @param maxXidLength        XID 最大合法长度
     * @param propagateBranchType 是否开启分支类型还原
     * @return 绑定快照，供出口 {@link #unbindInbound(BindSnapshot)} 确定性还原
     */
    public static BindSnapshot bindInbound(
            @Nullable String rawXid,
            @Nullable String rawBranchType,
            int maxXidLength,
            boolean propagateBranchType) {
        String validXid = normalizeXid(rawXid, maxXidLength);
        if (validXid == null) {
            return BindSnapshot.NONE;
        }

        String previousMdcXid = MDC.get(SeataConstants.MDC_KEY_XID);
        BranchType incomingBranchType = propagateBranchType ? parseBranchType(rawBranchType) : null;
        BranchType previousExplicitBranchType = getExplicitBranchType();
        String currentXid = RootContext.getXID();

        // 1. 当前线程尚未绑定 XID：由本次入站接管绑定所有权
        if (currentXid == null) {
            RootContext.bind(validXid);
            boolean boundBranchType = false;
            if (incomingBranchType != null) {
                RootContext.bindBranchType(incomingBranchType);
                boundBranchType = true;
            }
            MDC.put(SeataConstants.MDC_KEY_XID, validXid);
            return new BindSnapshot(
                    true,
                    validXid,
                    boundBranchType,
                    previousExplicitBranchType,
                    true,
                    previousMdcXid
            );
        }

        // 2. 自适应幂等防卫：外层过滤器已绑定相同 XID，不抢占 XID 所有权，仅按需补齐缺失的 MDC 与 BranchType
        if (validXid.equals(currentXid)) {
            boolean mdcModified = false;
            if (!StringUtils.hasText(previousMdcXid)) {
                MDC.put(SeataConstants.MDC_KEY_XID, validXid);
                mdcModified = true;
            }
            boolean boundBranchType = false;
            if (incomingBranchType != null && previousExplicitBranchType == null) {
                RootContext.bindBranchType(incomingBranchType);
                boundBranchType = true;
            }
            return new BindSnapshot(
                    false,
                    validXid,
                    boundBranchType,
                    previousExplicitBranchType,
                    mdcModified,
                    previousMdcXid
            );
        }

        // 3. 冲突保护：当前线程已存在不同 XID，严禁覆盖既有事务上下文
        log.warn("入站请求携带 XID [{}] 与当前线程已绑定 XID [{}] 不一致，跳过重新绑定",
                SeataMaskingUtil.sanitizeForLog(validXid, 128),
                SeataMaskingUtil.sanitizeForLog(currentXid, 128));
        return BindSnapshot.NONE;
    }

    /**
     * 依据入站绑定快照执行 100% 确定性出口清理与上下文保真还原
     *
     * @param snapshot 入站绑定返回的快照对象
     */
    public static void unbindInbound(@Nullable BindSnapshot snapshot) {
        if (snapshot == null || !snapshot.hasAnyMutation()) {
            return;
        }
        try {
            if (snapshot.xidOwned()) {
                String currentXid = RootContext.getXID();
                if (currentXid != null && !snapshot.xid().equals(currentXid)) {
                    log.warn("出口清理时当前线程 XID [{}] 与入站绑定 XID [{}] 不一致，执行强制安全解绑",
                            SeataMaskingUtil.sanitizeForLog(currentXid, 128),
                            SeataMaskingUtil.sanitizeForLog(snapshot.xid(), 128));
                }
                RootContext.unbind();
            }
        } catch (Throwable t) {
            log.warn("出口解绑 Seata 全局事务 XID 异常: {}", t.getMessage());
        } finally {
            if (snapshot.branchTypeModified()) {
                if (snapshot.previousExplicitBranchType() != null) {
                    RootContext.bindBranchType(snapshot.previousExplicitBranchType());
                } else {
                    RootContext.unbindBranchType();
                }
            }
            if (snapshot.mdcModified()) {
                if (snapshot.previousMdcXid() != null) {
                    MDC.put(SeataConstants.MDC_KEY_XID, snapshot.previousMdcXid());
                } else {
                    MDC.remove(SeataConstants.MDC_KEY_XID);
                }
            }
        }
    }

    /**
     * 入站上下文绑定快照（不可变记录）
     *
     * @param xidOwned                   本次入站是否拥有 XID 绑定所有权
     * @param xid                        合法的入站 XID
     * @param branchTypeModified         本次入站是否修改了 BranchType
     * @param previousExplicitBranchType 入站前显式绑定的 BranchType（可空）
     * @param mdcModified                本次入站是否修改了 MDC[xid]
     * @param previousMdcXid             入站前 MDC[xid] 原值（可空）
     */
    public record BindSnapshot(
            boolean xidOwned,
            @Nullable String xid,
            boolean branchTypeModified,
            @Nullable BranchType previousExplicitBranchType,
            boolean mdcModified,
            @Nullable String previousMdcXid) {

        public static final BindSnapshot NONE = new BindSnapshot(false, null, false, null, false, null);

        public boolean hasAnyMutation() {
            return xidOwned || branchTypeModified || mdcModified;
        }
    }
}
