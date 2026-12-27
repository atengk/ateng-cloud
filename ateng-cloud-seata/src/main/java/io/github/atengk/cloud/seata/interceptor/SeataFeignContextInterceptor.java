package io.github.atengk.cloud.seata.interceptor;

import feign.RequestInterceptor;
import feign.RequestTemplate;
import io.github.atengk.cloud.seata.constant.SeataConstants;
import io.github.atengk.cloud.seata.context.SeataContextPropagationSupport;
import io.github.atengk.cloud.seata.properties.SeataProperties;
import org.apache.seata.core.context.RootContext;
import org.apache.seata.core.model.BranchType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.lang.Nullable;

import java.util.Collection;
import java.util.Map;

/**
 * Feign 客户端 Seata 全局事务 XID 与分支类型透明透传拦截器
 * <p>
 * 在发起微服务跨进程声明式 HTTP 调用时，自动感知当前线程绑定的 Seata 全局事务 ID（{@code TX_XID}）
 * 与显式分支类型（{@code TX_BRANCH_TYPE}），以大小写无关去重方式透明注入出站请求头，
 * 确保下游微服务准确加入同一全局事务且不与 {@code ateng-cloud-feign} 透传拦截器重复注入。
 * </p>
 *
 * @author Ateng
 * @since 2026-10-29
 */
public class SeataFeignContextInterceptor implements RequestInterceptor {

    private static final Logger log = LoggerFactory.getLogger(SeataFeignContextInterceptor.class);

    private final SeataProperties seataProperties;

    public SeataFeignContextInterceptor() {
        this(null);
    }

    public SeataFeignContextInterceptor(@Nullable SeataProperties seataProperties) {
        this.seataProperties = seataProperties != null ? seataProperties : new SeataProperties();
    }

    @Override
    public void apply(RequestTemplate template) {
        if (template == null || !seataProperties.getPropagation().isEnabled()) {
            return;
        }
        String xid = SeataContextPropagationSupport.normalizeXid(
                RootContext.getXID(), seataProperties.getPropagation().getMaxXidLength());
        if (xid == null) {
            return;
        }

        // 防御性大小写无关去重：若出站模板尚未包含 TX_XID 标头则透明注入
        if (!hasHeaderIgnoreCase(template.headers(), SeataConstants.TX_XID_HEADER)) {
            template.header(SeataConstants.TX_XID_HEADER, xid);
            log.debug("Seata Feign 出站调用透明注入全局事务 XID 标头: [{}] -> [{}]", xid, template.url());
        }

        if (seataProperties.getPropagation().isPropagateBranchType()) {
            BranchType branchType = SeataContextPropagationSupport.getExplicitBranchType();
            if (branchType != null && !hasHeaderIgnoreCase(template.headers(), SeataConstants.TX_BRANCH_TYPE)) {
                template.header(SeataConstants.TX_BRANCH_TYPE, branchType.name());
            }
        }
    }

    private static boolean hasHeaderIgnoreCase(Map<String, Collection<String>> headers, String targetName) {
        if (headers == null || headers.isEmpty()) {
            return false;
        }
        for (String key : headers.keySet()) {
            if (targetName.equalsIgnoreCase(key)) {
                return true;
            }
        }
        return false;
    }
}
