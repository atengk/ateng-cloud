package io.github.atengk.cloud.dubbo.handler;

import io.github.atengk.boot.core.code.CommonResultCode;
import io.github.atengk.boot.core.exception.BusinessException;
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

/**
 * Dubbo Triple 协议 {@link BusinessException} 受管业务异常保真与传输层最后一道安全防线处理器
 * <p>
 * 在 Triple (gRPC/HTTP2) 传输层：
 * 1. 受总开关与 {@code ateng.cloud.dubbo.exception.enabled} 双重门控；
 * 2. 显式标记 {@code grpc-status=0}，确保客户端不被底层 gRPC 传输层 UNKNOWN 错误中断；
 * 3. 即使异常绕过 Filter 链路，仍按 {@code sanitizeUntrustedCause} 剥离不可信 cause 并保留 {@code resultCode}/{@code messageKey}/{@code args}/{@code traceId}。
 * </p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
@Activate(order = -500)
public class DubboBusinessExceptionHandler extends AbstractDubboTripleExceptionHandler<BusinessException> {

    private static final Logger log = LoggerFactory.getLogger(DubboBusinessExceptionHandler.class);

    @Override
    protected boolean isFeatureEnabled(AtengDubboProperties properties) {
        return properties.getException() == null || properties.getException().isEnabled();
    }

    @Override
    protected Object doHandleGrpc(BusinessException throwable, RequestMetadata metadata, MethodDescriptor descriptor) {
        String traceId = StringUtils.hasText(throwable.getTraceId())
                ? throwable.getTraceId()
                : resolveTraceId(metadata);
        BusinessException safeException = sanitizeBusinessExceptionIfNeeded(throwable, traceId);
        if (log.isDebugEnabled()) {
            log.debug("[DUBBO] DubboBusinessExceptionHandler handleGrpc: code={}, traceId={}, msg={}",
                    safeException.getCode(), safeException.getTraceId(), safeException.getMessage());
        }
        return HttpResult.of(safeException);
    }

    private BusinessException sanitizeBusinessExceptionIfNeeded(BusinessException be, String traceId) {
        AtengDubboProperties properties = DubboPropertiesHolder.get();
        AtengDubboExceptionProperties exceptionProps = properties != null ? properties.getException() : null;
        boolean sanitize = exceptionProps == null || exceptionProps.isSanitizeUntrustedCause();
        List<String> trustedPackages = exceptionProps != null ? exceptionProps.getTrustedCausePackages() : null;

        Throwable untrustedCause = sanitize ? DubboExceptionUtils.findFirstUntrustedCause(be, trustedPackages) : null;
        if (untrustedCause != null) {
            log.warn("[DUBBO] Triple 传输层拦截到携带非白名单 cause 的 BusinessException，已安全剥离: traceId={}, causeClass={}, msg={}",
                    traceId != null ? traceId : "N/A", untrustedCause.getClass().getName(), be.getMsg(), be);
            String baseMsg = StringUtils.hasText(be.getMsg()) ? be.getMsg() : be.getMessage();
            String safeBase = StringUtils.hasText(baseMsg) ? baseMsg : "业务执行异常";
            String simpleName = untrustedCause.getClass().getSimpleName();
            String sanitizedMsg = safeBase.contains(simpleName) ? safeBase : safeBase + " [cause=" + simpleName + "]";
            BusinessException rebuilt = be.getResultCode() != null
                    ? new BusinessException(be.getResultCode(), sanitizedMsg)
                    : new BusinessException(
                            be.getCode() != null ? be.getCode() : CommonResultCode.INTERNAL_SERVER_ERROR.getCode(),
                            sanitizedMsg);
            copyMetadata(be, rebuilt, traceId);
            return rebuilt;
        }
        if (!StringUtils.hasText(be.getTraceId()) && StringUtils.hasText(traceId)) {
            be.withTraceId(traceId);
        }
        return be;
    }

    private static void copyMetadata(BusinessException source, BusinessException target, String traceId) {
        if (StringUtils.hasText(traceId)) {
            target.withTraceId(traceId);
        }
        if (StringUtils.hasText(source.getMessageKey())) {
            target.withMessageKey(source.getMessageKey(), source.getArgs());
        } else if (source.getArgs() != null && source.getArgs().length > 0) {
            target.withArgs(source.getArgs());
        }
    }
}
