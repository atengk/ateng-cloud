package io.github.atengk.cloud.seata.http;

import io.github.atengk.cloud.seata.constant.SeataConstants;
import io.github.atengk.cloud.seata.context.SeataContextPropagationSupport;
import io.github.atengk.cloud.seata.properties.SeataProperties;
import org.apache.seata.core.context.RootContext;
import org.apache.seata.core.model.BranchType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.lang.Nullable;
import org.springframework.web.reactive.function.client.ClientRequest;
import org.springframework.web.reactive.function.client.ClientResponse;
import org.springframework.web.reactive.function.client.ExchangeFilterFunction;
import org.springframework.web.reactive.function.client.ExchangeFunction;
import reactor.core.publisher.Mono;

/**
 * Spring WebFlux {@code WebClient} 出站 Seata 全局事务 XID 与分支类型透传过滤器
 * <p>
 * 仅在类路径存在 {@code spring-webflux} 时按需装配（保持 Servlet 与 WebFlux 物理隔离），
 * 在订阅前从当前线程安全捕获活跃 {@code TX_XID} 与显式 {@code TX_BRANCH_TYPE}，并透明注入出站 {@link ClientRequest} 标头。
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class SeataWebClientExchangeFilterFunction implements ExchangeFilterFunction {

    private static final Logger log = LoggerFactory.getLogger(SeataWebClientExchangeFilterFunction.class);

    private final SeataProperties seataProperties;

    public SeataWebClientExchangeFilterFunction() {
        this(null);
    }

    public SeataWebClientExchangeFilterFunction(@Nullable SeataProperties seataProperties) {
        this.seataProperties = seataProperties != null ? seataProperties : new SeataProperties();
    }

    @Override
    public Mono<ClientResponse> filter(ClientRequest request, ExchangeFunction next) {
        if (!seataProperties.getPropagation().isEnabled()) {
            return next.exchange(request);
        }
        String xid = SeataContextPropagationSupport.normalizeXid(
                RootContext.getXID(), seataProperties.getPropagation().getMaxXidLength());
        if (xid == null) {
            return next.exchange(request);
        }

        boolean needXid = !request.headers().containsKey(SeataConstants.TX_XID_HEADER);
        BranchType branchType = seataProperties.getPropagation().isPropagateBranchType()
                ? SeataContextPropagationSupport.getExplicitBranchType()
                : null;
        boolean needBranchType = branchType != null && !request.headers().containsKey(SeataConstants.TX_BRANCH_TYPE);

        if (!needXid && !needBranchType) {
            return next.exchange(request);
        }

        ClientRequest mutated = ClientRequest.from(request)
                .headers(headers -> {
                    if (needXid) {
                        headers.set(SeataConstants.TX_XID_HEADER, xid);
                    }
                    if (needBranchType) {
                        headers.set(SeataConstants.TX_BRANCH_TYPE, branchType.name());
                    }
                })
                .build();
        log.debug("Seata WebClient 出站调用注入 TX_XID: [{}] -> [{}]", xid, request.url());
        return next.exchange(mutated);
    }
}
