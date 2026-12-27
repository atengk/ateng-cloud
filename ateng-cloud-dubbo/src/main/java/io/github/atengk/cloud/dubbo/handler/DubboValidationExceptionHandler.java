package io.github.atengk.cloud.dubbo.handler;

import io.github.atengk.boot.core.code.CommonResultCode;
import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.cloud.dubbo.properties.AtengDubboExceptionProperties;
import io.github.atengk.cloud.dubbo.properties.AtengDubboProperties;
import io.github.atengk.cloud.dubbo.support.DubboExceptionUtils;
import io.github.atengk.cloud.dubbo.support.DubboPropertiesHolder;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.ConstraintViolationException;
import org.apache.dubbo.common.extension.Activate;
import org.apache.dubbo.remoting.http12.HttpResult;
import org.apache.dubbo.remoting.http12.RequestMetadata;
import org.apache.dubbo.rpc.model.MethodDescriptor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.util.StringUtils;

import java.util.Set;

/**
 * Dubbo Triple 协议 {@link ConstraintViolationException} 参数校验保真处理器
 * <p>
 * 在 Triple (gRPC/HTTP2) 传输层拦截 JSR-303 参数校验失败异常：
 * 1. 受总开关与 {@code ateng.cloud.dubbo.validation.enabled} 双重门控；
 * 2. 提取具体违规字段并格式化为清晰错误描述，在服务端记录完整现场日志后主动剥离不可跨网序列化的
 *    {@link ConstraintViolationException} cause（防 Hibernate {@code ConstraintViolationImpl} 触发 Fastjson2 崩溃）；
 * 3. 封装为标准受管 400 {@link BusinessException} 并回填 {@code traceId}。
 * </p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
@Activate(order = -480)
public class DubboValidationExceptionHandler extends AbstractDubboTripleExceptionHandler<ConstraintViolationException> {

    private static final Logger log = LoggerFactory.getLogger(DubboValidationExceptionHandler.class);

    @Override
    protected boolean isFeatureEnabled(AtengDubboProperties properties) {
        return properties.getValidation() == null || properties.getValidation().isEnabled();
    }

    @Override
    protected Object doHandleGrpc(ConstraintViolationException throwable, RequestMetadata metadata, MethodDescriptor descriptor) {
        Set<ConstraintViolation<?>> violations = throwable.getConstraintViolations();
        String errorMsg = (violations == null || violations.isEmpty())
                ? (throwable.getMessage() != null ? throwable.getMessage() : "参数校验失败")
                : DubboExceptionUtils.formatConstraintViolations(violations);
        String traceId = resolveTraceId(metadata);
        log.warn("[DUBBO-VALIDATION] Triple 传输层捕获参数校验异常，安全转译为 BAD_REQUEST: traceId={}, error={}",
                traceId != null ? traceId : "N/A", errorMsg, throwable);

        AtengDubboProperties properties = DubboPropertiesHolder.get();
        AtengDubboExceptionProperties exceptionProps = properties != null ? properties.getException() : null;
        boolean sanitize = exceptionProps == null || exceptionProps.isSanitizeUntrustedCause();

        // 默认剥离 ConstraintViolationException 避免 Hibernate Validator 内部实现类跨网 Fastjson2 反序列化崩溃
        BusinessException businessException = sanitize
                ? new BusinessException(CommonResultCode.BAD_REQUEST, errorMsg)
                : new BusinessException(CommonResultCode.BAD_REQUEST, errorMsg, throwable);
        if (StringUtils.hasText(traceId)) {
            businessException.withTraceId(traceId);
        }
        return HttpResult.of(businessException);
    }
}
