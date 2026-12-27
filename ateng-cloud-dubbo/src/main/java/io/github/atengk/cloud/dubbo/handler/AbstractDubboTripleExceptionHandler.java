package io.github.atengk.cloud.dubbo.handler;

import io.github.atengk.boot.core.constant.MessageHeaderConstants;
import io.github.atengk.cloud.dubbo.properties.AtengDubboProperties;
import io.github.atengk.cloud.dubbo.support.DubboAttachmentSupport;
import io.github.atengk.cloud.dubbo.support.DubboContextHeaderSupport;
import io.github.atengk.cloud.dubbo.support.DubboPropertiesHolder;
import org.apache.dubbo.remoting.http12.ExceptionHandler;
import org.apache.dubbo.remoting.http12.HttpHeaders;
import org.apache.dubbo.remoting.http12.RequestMetadata;
import org.apache.dubbo.rpc.model.MethodDescriptor;
import org.apache.dubbo.rpc.protocol.tri.h12.grpc.GrpcHeaderNames;
import org.springframework.lang.Nullable;

/**
 * Dubbo Triple 协议异常处理公共基类
 * <p>
 * 统一收敛 Triple 传输层总开关/子开关门控、异常状态码解析、{@code traceId} 安全提取与响应体包装流程：
 * 1. 受控门控：当 {@code ateng.cloud.dubbo.enabled=false} 或子类特性开关关闭时零介入退让至 Dubbo 原生通道；
 * 2. 自动豁免流式调用 (非 UNARY 请求放行至 Triple 原生流式通道，确保客户端正常触发 onError 回调)；
 * 3. 对 UNARY 一元调用统一将 {@code grpc-status} 标记为 {@code 0 (OK)}，杜绝传输层因 UNKNOWN 直接断连；
 * 4. 模板方法 {@link #doHandleGrpc} 由子类实现具体的受管业务异常包装与不可信 cause 防卫逻辑。
 * </p>
 *
 * @param <T> 异常类型
 * @author Ateng
 * @since 2026-10-28
 */
public abstract class AbstractDubboTripleExceptionHandler<T extends Throwable> implements ExceptionHandler<T, Object> {

    @Override
    public boolean resolveGrpcStatus(
            T throwable, HttpHeaders headers, RequestMetadata metadata, MethodDescriptor descriptor) {
        if (!isHandlerEnabled() || isStreamingCall(descriptor)) {
            return false;
        }
        headers.set(GrpcHeaderNames.GRPC_STATUS.getName(), "0");
        return true;
    }

    @Override
    public Object handleGrpc(T throwable, RequestMetadata metadata, MethodDescriptor descriptor) {
        if (!isHandlerEnabled() || isStreamingCall(descriptor)) {
            return null;
        }
        return doHandleGrpc(throwable, metadata, descriptor);
    }

    /**
     * 判断当前 Triple 异常处理器是否处于开启状态（同时受总开关 {@code ateng.cloud.dubbo.enabled} 与子类特性开关控制）
     *
     * @return 开启返回 {@code true}
     */
    protected boolean isHandlerEnabled() {
        AtengDubboProperties properties = DubboPropertiesHolder.get();
        if (properties == null) {
            return true;
        }
        if (!properties.isEnabled()) {
            return false;
        }
        return isFeatureEnabled(properties);
    }

    /**
     * 子类可覆写以绑定各自细粒度治理子开关
     *
     * @param properties 当前生效配置属性
     * @return 子特性启用返回 {@code true}
     */
    protected boolean isFeatureEnabled(AtengDubboProperties properties) {
        return true;
    }

    /**
     * 判断当前调用是否为流式调用 (非 UNARY)
     *
     * @param descriptor 方法描述符
     * @return 是否为流式调用
     */
    protected boolean isStreamingCall(MethodDescriptor descriptor) {
        return descriptor != null && descriptor.getRpcType() != MethodDescriptor.RpcType.UNARY;
    }

    /**
     * 从 MDC 或 Triple 入站 {@link RequestMetadata} 安全提取合法 {@code traceId}（含 W3C {@code traceparent} 回退）
     *
     * @param metadata Triple 请求元数据（可空）
     * @return 合法 traceId，无有效值返回 {@code null}
     */
    @Nullable
    protected String resolveTraceId(@Nullable RequestMetadata metadata) {
        String mdcTraceId = DubboAttachmentSupport.resolveMdcTraceId();
        if (mdcTraceId != null) {
            return mdcTraceId;
        }
        if (metadata == null || metadata.headers() == null) {
            return null;
        }
        HttpHeaders headers = metadata.headers();
        String[] candidates = {
                MessageHeaderConstants.TRACE_ID,
                MessageHeaderConstants.TRACE_ID.toLowerCase(),
                "traceId",
                "traceid"
        };
        for (String key : candidates) {
            String value = DubboContextHeaderSupport.normalize(headers.getFirst(key));
            if (DubboContextHeaderSupport.isValidTraceId(value)) {
                return value;
            }
        }
        String traceparent = headers.getFirst(DubboContextHeaderSupport.W3C_TRACEPARENT);
        return DubboContextHeaderSupport.extractTraceIdFromTraceparent(traceparent);
    }

    /**
     * 执行具体的 gRPC 异常响应载荷封装
     *
     * @param throwable  异常实例
     * @param metadata   请求元数据
     * @param descriptor 方法描述符
     * @return 响应结果对象
     */
    protected abstract Object doHandleGrpc(T throwable, RequestMetadata metadata, MethodDescriptor descriptor);
}
