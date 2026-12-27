package io.github.atengk.cloud.dubbo.handler;

import io.github.atengk.boot.core.code.CommonResultCode;
import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.cloud.dubbo.overload.DubboOverloadFilter;
import io.github.atengk.cloud.dubbo.properties.AtengDubboExceptionProperties;
import io.github.atengk.cloud.dubbo.properties.AtengDubboProperties;
import io.github.atengk.cloud.dubbo.support.DubboExceptionUtils;
import io.github.atengk.cloud.dubbo.support.DubboPropertiesHolder;
import org.apache.dubbo.common.extension.Activate;
import org.apache.dubbo.remoting.http12.HttpResult;
import org.apache.dubbo.remoting.http12.RequestMetadata;
import org.apache.dubbo.rpc.model.MethodDescriptor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.util.StringUtils;

import java.util.List;
import java.util.concurrent.RejectedExecutionException;

/**
 * Dubbo Triple 协议 {@link RejectedExecutionException} 线程池过载保护处理器
 * <p>
 * 在 Triple (gRPC/HTTP2) 传输层拦截线程池过载拒绝异常：
 * 1. 受总开关与 {@code ateng.cloud.dubbo.overload.enabled} 双重门控；
 * 2. 通过 {@link DubboOverloadFilter#recordOverloadOnce} 实现幂等单一记账，杜绝与 {@code DubboOverloadHandler} 双重累加；
 * 3. 安全转译为标准受管 429 {@link BusinessException}，按配置剥离不可信 cause 并回填 {@code traceId}。
 * </p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
@Activate(order = -490)
public class DubboOverloadExceptionHandler extends AbstractDubboTripleExceptionHandler<RejectedExecutionException> {

    private static final Logger log = LoggerFactory.getLogger(DubboOverloadExceptionHandler.class);

    @Override
    protected boolean isFeatureEnabled(AtengDubboProperties properties) {
        return properties.getOverload() == null || properties.getOverload().isEnabled();
    }

    @Override
    protected Object doHandleGrpc(RejectedExecutionException throwable, RequestMetadata metadata, MethodDescriptor descriptor) {
        DubboOverloadFilter.recordOverloadOnce(throwable, null);
        String traceId = resolveTraceId(metadata);
        log.warn("[DUBBO-OVERLOAD] Triple 传输层捕获线程池过载拒绝异常，安全转译为 TOO_MANY_REQUESTS: traceId={}, error={}",
                traceId != null ? traceId : "N/A", throwable.getMessage());

        AtengDubboProperties properties = DubboPropertiesHolder.get();
        AtengDubboExceptionProperties exceptionProps = properties != null ? properties.getException() : null;
        boolean sanitize = exceptionProps == null || exceptionProps.isSanitizeUntrustedCause();
        List<String> trustedPackages = exceptionProps != null ? exceptionProps.getTrustedCausePackages() : null;
        Throwable untrusted = sanitize ? DubboExceptionUtils.findFirstUntrustedCause(throwable, trustedPackages) : null;

        BusinessException businessException = untrusted == null
                ? new BusinessException(CommonResultCode.TOO_MANY_REQUESTS, "服务端并发线程池已耗尽，触发过载保护限流", throwable)
                : new BusinessException(CommonResultCode.TOO_MANY_REQUESTS, "服务端并发线程池已耗尽，触发过载保护限流");
        if (StringUtils.hasText(traceId)) {
            businessException.withTraceId(traceId);
        }
        return HttpResult.of(businessException);
    }
}
