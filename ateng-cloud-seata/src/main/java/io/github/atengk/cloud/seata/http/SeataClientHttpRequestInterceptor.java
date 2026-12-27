package io.github.atengk.cloud.seata.http;

import io.github.atengk.cloud.seata.constant.SeataConstants;
import io.github.atengk.cloud.seata.context.SeataContextPropagationSupport;
import io.github.atengk.cloud.seata.properties.SeataProperties;
import org.apache.seata.core.context.RootContext;
import org.apache.seata.core.model.BranchType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpRequest;
import org.springframework.http.client.ClientHttpRequestExecution;
import org.springframework.http.client.ClientHttpRequestInterceptor;
import org.springframework.http.client.ClientHttpResponse;
import org.springframework.lang.Nullable;

import java.io.IOException;

/**
 * Spring {@code RestTemplate} 与 Spring 6 {@code RestClient} 统一出站 Seata 全局事务透传拦截器
 * <p>
 * 自动感知当前线程活跃的 Seata {@code TX_XID} 与显式 {@code TX_BRANCH_TYPE}，
 * 在目标请求头尚未携带同名标头（大小写无关）时透明注入，补齐原生 Seata 客户端在 Spring 6 {@code RestClient}
 * 下无内置透传器的短板。
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class SeataClientHttpRequestInterceptor implements ClientHttpRequestInterceptor {

    private static final Logger log = LoggerFactory.getLogger(SeataClientHttpRequestInterceptor.class);

    private final SeataProperties seataProperties;

    public SeataClientHttpRequestInterceptor() {
        this(null);
    }

    public SeataClientHttpRequestInterceptor(@Nullable SeataProperties seataProperties) {
        this.seataProperties = seataProperties != null ? seataProperties : new SeataProperties();
    }

    @Override
    public ClientHttpResponse intercept(
            HttpRequest request,
            byte[] body,
            ClientHttpRequestExecution execution) throws IOException {
        if (seataProperties.getPropagation().isEnabled()) {
            String xid = SeataContextPropagationSupport.normalizeXid(
                    RootContext.getXID(), seataProperties.getPropagation().getMaxXidLength());
            if (xid != null) {
                HttpHeaders headers = request.getHeaders();
                if (!headers.containsKey(SeataConstants.TX_XID_HEADER)) {
                    headers.set(SeataConstants.TX_XID_HEADER, xid);
                    log.debug("Seata HTTP Client 出站调用注入 TX_XID: [{}] -> [{}]", xid, request.getURI());
                }
                if (seataProperties.getPropagation().isPropagateBranchType()) {
                    BranchType branchType = SeataContextPropagationSupport.getExplicitBranchType();
                    if (branchType != null && !headers.containsKey(SeataConstants.TX_BRANCH_TYPE)) {
                        headers.set(SeataConstants.TX_BRANCH_TYPE, branchType.name());
                    }
                }
            }
        }
        return execution.execute(request, body);
    }
}
