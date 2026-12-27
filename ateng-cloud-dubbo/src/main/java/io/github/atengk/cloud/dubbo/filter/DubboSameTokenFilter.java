package io.github.atengk.cloud.dubbo.filter;

import io.github.atengk.boot.core.code.CommonResultCode;
import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.cloud.dubbo.metrics.DubboMetricsManager;
import io.github.atengk.cloud.dubbo.properties.AtengDubboProperties;
import io.github.atengk.cloud.dubbo.properties.AtengDubboSameTokenProperties;
import io.github.atengk.cloud.dubbo.spi.DubboSameTokenProvider;
import io.github.atengk.cloud.dubbo.spi.SaTokenDubboSameTokenProvider;
import io.github.atengk.cloud.dubbo.support.DubboAttachmentSupport;
import io.github.atengk.cloud.dubbo.support.DubboContextHeaderSupport;
import io.github.atengk.cloud.dubbo.support.DubboMaskingSupport;
import io.github.atengk.cloud.dubbo.support.DubboPropertiesHolder;
import org.apache.dubbo.common.constants.CommonConstants;
import org.apache.dubbo.common.extension.Activate;
import org.apache.dubbo.rpc.AsyncRpcResult;
import org.apache.dubbo.rpc.BaseFilter;
import org.apache.dubbo.rpc.Filter;
import org.apache.dubbo.rpc.Invocation;
import org.apache.dubbo.rpc.Invoker;
import org.apache.dubbo.rpc.Result;
import org.apache.dubbo.rpc.RpcContext;
import org.apache.dubbo.rpc.RpcException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;

import java.util.Map;

/**
 * Dubbo 零信任内网防穿透与 Same-Token 校验过滤器
 * <p>
 * 位于所有业务与上下文过滤器之前（{@code order = -10100}），实现零信任纵深防卫闭环：
 * 1. 消费端出站：支持 {@link DubboSameTokenProvider} SPI 扩展与默认 Sa-Token 桥接，
 *    支持 {@code exclude-outbound-interfaces} 防内网凭据外泄，兼容三标头（{@code Same-Token}/{@code SA-SAME-TOKEN}/{@code SAME_TOKEN}），
 *    在 {@code onResponse}/{@code onError} 对称清理并自动识别旧轮换凭据残留防止轮换失效；
 * 2. 服务端入站：强制校验三标头受信凭据，验真通过后仅在 JVM 本地写入 {@link #SAME_TOKEN_VERIFIED_ATTR}
 *    供下游 {@link DubboContextPropagationFilter} 门控入站 {@code X-Ignore-Tenant} 越权；
 *    拒绝日志 100% 掩码脱敏，绝不打印明文凭据；
 * 3. 缺失提供器策略：默认启动告警并平滑降级，开启 {@code fail-closed-on-missing-provider=true} 时强阻断返回 401。
 * </p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
@Activate(group = {CommonConstants.CONSUMER, CommonConstants.PROVIDER}, order = -10100)
public class DubboSameTokenFilter implements Filter, BaseFilter.Listener {

    private static final Logger log = LoggerFactory.getLogger(DubboSameTokenFilter.class);

    public static final String SAME_TOKEN_KEY = "Same-Token";
    public static final String SA_SAME_TOKEN_KEY = "SA-SAME-TOKEN";
    public static final String SAME_TOKEN_UNDERSCORE_KEY = "SAME_TOKEN";

    /**
     * 仅存于当前 JVM 进程内存 {@link Invocation#get(Object)} 的入站验真成功标记（绝不走网络传输，彻底防客户端伪造）
     */
    public static final String SAME_TOKEN_VERIFIED_ATTR = DubboSameTokenFilter.class.getName() + ".VERIFIED";

    private static final String AUTO_INJECTED_ATTR = DubboSameTokenFilter.class.getName() + ".AUTO_INJECTED";

    private static final String[] ALL_SAME_TOKEN_KEYS = {
            SAME_TOKEN_KEY,
            SA_SAME_TOKEN_KEY,
            SAME_TOKEN_UNDERSCORE_KEY
    };

    private static final DubboSameTokenProvider DEFAULT_SA_TOKEN_PROVIDER =
            SaTokenDubboSameTokenProvider.isSaTokenPresent() ? new SaTokenDubboSameTokenProvider() : null;

    /**
     * 记录当前调用线程最近一次由框架自动注入的 Same-Token 值，用于在异步回调跨线程清理未覆盖本地线程时，
     * 精准区分“陈旧自动注入值（须刷新轮换新凭据）”与“调用方显式指定值（须尊重）”
     */
    private static final ThreadLocal<String> LAST_AUTO_INJECTED_TOKEN = new ThreadLocal<>();

    @Override
    public Result invoke(Invoker<?> invoker, Invocation invocation) throws RpcException {
        AtengDubboProperties properties = DubboPropertiesHolder.get();
        if (!isSameTokenEnabled(properties)) {
            return invoker.invoke(invocation);
        }

        // 本地短路调用 (injvm 进程内内存直接调用，未暴露任何物理网络端口) 豁免零信任防穿透拦截
        if (DubboAttachmentSupport.isInjvmProtocol(invoker)) {
            return invoker.invoke(invocation);
        }

        boolean isConsumer = DubboAttachmentSupport.isConsumerSide(invoker);
        if (isConsumer) {
            handleConsumer(invoker, invocation, properties);
            try {
                Result result = invoker.invoke(invocation);
                // 异步 RPC 回调将在 Netty 线程执行，提前释放调用线程 ThreadLocal 彻底杜绝泄漏
                if (result instanceof AsyncRpcResult asyncResult
                        && asyncResult.getResponseFuture() != null
                        && !asyncResult.getResponseFuture().isDone()) {
                    LAST_AUTO_INJECTED_TOKEN.remove();
                }
                return result;
            } catch (Throwable ex) {
                // 同步调用异常不会触发 onResponse/onError，必须立即对称清理调用线程状态
                cleanupConsumerToken(invoker, invocation);
                throw ex;
            }
        } else {
            handleProvider(invoker, invocation, properties);
            return invoker.invoke(invocation);
        }
    }

    @Override
    public void onResponse(Result appResponse, Invoker<?> invoker, Invocation invocation) {
        cleanupConsumerToken(invoker, invocation);
    }

    @Override
    public void onError(Throwable t, Invoker<?> invoker, Invocation invocation) {
        cleanupConsumerToken(invoker, invocation);
    }

    private void handleConsumer(Invoker<?> invoker, Invocation invocation, @Nullable AtengDubboProperties properties) {
        AtengDubboSameTokenProperties sameTokenProps = properties != null ? properties.getSameToken() : null;
        String interfaceName = DubboAttachmentSupport.resolveInterfaceName(invoker);
        if (sameTokenProps != null
                && DubboContextHeaderSupport.matchesInterfacePattern(interfaceName, sameTokenProps.getExcludeOutboundInterfaces())) {
            clearAutoInjectedToken(invocation);
            if (log.isDebugEnabled()) {
                log.debug("[DUBBO-ZERO-TRUST] 消费端出站接口命中 excludeOutboundInterfaces，已跳过 Same-Token 注入防凭据外泄: interface={}",
                        interfaceName);
            }
            return;
        }

        DubboSameTokenProvider provider = resolveProvider();
        if (provider == null) {
            return;
        }

        try {
            // 若调用方显式指定了非框架残留的 Same-Token 标头键（包括显式设为空串模拟未授权直连），服从调用方意志不覆写
            if (hasExplicitUserSameToken(invocation)) {
                return;
            }

            String token = DubboContextHeaderSupport.normalize(provider.getSameToken());
            if (token != null) {
                DubboAttachmentSupport.setOutboundAttachment(invocation, SAME_TOKEN_KEY, token);
                DubboAttachmentSupport.setOutboundAttachment(invocation, SA_SAME_TOKEN_KEY, token);
                DubboAttachmentSupport.setOutboundAttachment(invocation, SAME_TOKEN_UNDERSCORE_KEY, token);
                LAST_AUTO_INJECTED_TOKEN.set(token);
                if (invocation != null) {
                    invocation.put(AUTO_INJECTED_ATTR, Boolean.TRUE);
                }
            } else {
                clearAutoInjectedToken(invocation);
            }
        } catch (Throwable t) {
            log.warn("[DUBBO-ZERO-TRUST] 消费端提取 Same-Token 受信凭据异常: {}", t.getMessage(), t);
        }
    }

    private boolean hasExplicitUserSameToken(@Nullable Invocation invocation) {
        String lastAuto = LAST_AUTO_INJECTED_TOKEN.get();
        if (invocation != null && invocation.getAttachments() != null) {
            Map<String, String> invAttachments = invocation.getAttachments();
            for (String key : ALL_SAME_TOKEN_KEYS) {
                if (invAttachments.containsKey(key)) {
                    String val = invAttachments.get(key);
                    if (lastAuto == null || !lastAuto.equals(val)) {
                        return true;
                    }
                }
            }
        }
        Map<String, Object> clientAttachments = RpcContext.getClientAttachment().getObjectAttachments();
        if (clientAttachments != null) {
            for (String key : ALL_SAME_TOKEN_KEYS) {
                if (clientAttachments.containsKey(key)) {
                    Object val = clientAttachments.get(key);
                    if (lastAuto == null || !lastAuto.equals(val)) {
                        return true;
                    }
                }
            }
        }
        return false;
    }

    private void clearAutoInjectedToken(@Nullable Invocation invocation) {
        String lastAuto = LAST_AUTO_INJECTED_TOKEN.get();
        if (lastAuto != null) {
            if (invocation != null && invocation.getAttachments() != null) {
                for (String key : ALL_SAME_TOKEN_KEYS) {
                    if (lastAuto.equals(invocation.getAttachment(key))) {
                        DubboAttachmentSupport.removeOutboundAttachment(invocation, key);
                    }
                }
            }
            Map<String, Object> clientAttachments = RpcContext.getClientAttachment().getObjectAttachments();
            if (clientAttachments != null) {
                for (String key : ALL_SAME_TOKEN_KEYS) {
                    if (lastAuto.equals(clientAttachments.get(key))) {
                        DubboAttachmentSupport.removeClientAttachments(key);
                    }
                }
            }
            LAST_AUTO_INJECTED_TOKEN.remove();
        }
    }

    private void cleanupConsumerToken(Invoker<?> invoker, @Nullable Invocation invocation) {
        if (!isSameTokenEnabled(DubboPropertiesHolder.get()) || DubboAttachmentSupport.isInjvmProtocol(invoker)) {
            return;
        }
        if (!DubboAttachmentSupport.isConsumerSide(invoker)) {
            return;
        }
        if (invocation != null && Boolean.TRUE.equals(invocation.get(AUTO_INJECTED_ATTR))) {
            DubboAttachmentSupport.removeClientAttachments(ALL_SAME_TOKEN_KEYS);
            LAST_AUTO_INJECTED_TOKEN.remove();
        }
    }

    private void handleProvider(Invoker<?> invoker, Invocation invocation, @Nullable AtengDubboProperties properties) {
        AtengDubboSameTokenProperties sameTokenProps = properties != null ? properties.getSameToken() : null;
        if (sameTokenProps != null && !sameTokenProps.isCheck()) {
            return;
        }

        String interfaceName = DubboAttachmentSupport.resolveInterfaceName(invoker);
        String displayInterfaceName = StringUtils.hasText(interfaceName) ? interfaceName : "UnknownService";
        if (sameTokenProps != null
                && DubboContextHeaderSupport.matchesInterfacePattern(interfaceName, sameTokenProps.getExcludeInterfaces())) {
            if (log.isDebugEnabled()) {
                log.debug("[DUBBO-ZERO-TRUST] 零信任白名单放行: 接口 [{}.{}] 命中 excludeInterfaces，豁免 Same-Token 校验",
                        displayInterfaceName, invocation.getMethodName());
            }
            return;
        }

        DubboSameTokenProvider provider = resolveProvider();
        String traceId = DubboAttachmentSupport.resolveTraceIdOrNull(invocation, false);
        if (provider == null) {
            if (sameTokenProps != null && sameTokenProps.isFailClosedOnMissingProvider()) {
                recordRejectedMetric("no_provider");
                log.warn("[DUBBO-ZERO-TRUST] 零信任强阻断拦截: 接口 [{}.{}] 未配置可用 Same-Token 提供器且 fail-closed-on-missing-provider=true, traceId={}",
                        displayInterfaceName, invocation.getMethodName(), traceId != null ? traceId : "N/A");
                throw buildUnauthorizedException(
                        "微服务内部调用零信任提供器未就绪，已触发强阻断保护", traceId);
            }
            return;
        }

        String rawToken = resolveInboundSameToken(invocation);
        String normalizedToken = DubboContextHeaderSupport.normalize(rawToken);
        if (normalizedToken == null) {
            recordRejectedMetric("missing");
            log.warn("[DUBBO-ZERO-TRUST] 零信任防穿透拦截: 接口 [{}.{}] 未携带合法 Same-Token 受信凭据，阻断直连访问, traceId={}",
                    displayInterfaceName, invocation.getMethodName(), traceId != null ? traceId : "N/A");
            throw buildUnauthorizedException(
                    "微服务内部调用未携带合法 Same-Token 受信凭据，拒绝非法访问", traceId);
        }

        boolean valid;
        try {
            valid = provider.isValidSameToken(normalizedToken);
        } catch (Throwable t) {
            recordRejectedMetric("provider_error");
            log.warn("[DUBBO-ZERO-TRUST] 零信任 Same-Token 校验执行异常: interface={}.{}, token={}, traceId={}, error={}",
                    displayInterfaceName, invocation.getMethodName(),
                    DubboMaskingSupport.maskToken(normalizedToken),
                    traceId != null ? traceId : "N/A",
                    t.getMessage(), t);
            throw buildUnauthorizedException(
                    "微服务内部调用 Same-Token 凭据校验执行失败，拒绝非法访问", traceId);
        }

        if (!valid) {
            recordRejectedMetric("invalid");
            log.warn("[DUBBO-ZERO-TRUST] 零信任防穿透拦截: 接口 [{}.{}] 携带的 Same-Token 凭据校验无效或已过期: token={}, traceId={}",
                    displayInterfaceName, invocation.getMethodName(),
                    DubboMaskingSupport.maskToken(normalizedToken),
                    traceId != null ? traceId : "N/A");
            throw buildUnauthorizedException(
                    "微服务内部调用 Same-Token 凭据校验无效或已过期，拒绝非法访问", traceId);
        }

        // 仅在 JVM 进程内本地标记本次入站已通过零信任验真，绝不进入网络附件
        if (invocation != null) {
            invocation.put(SAME_TOKEN_VERIFIED_ATTR, Boolean.TRUE);
        }
    }

    @Nullable
    private String resolveInboundSameToken(Invocation invocation) {
        for (String key : ALL_SAME_TOKEN_KEYS) {
            String value = DubboAttachmentSupport.getInboundAttachment(invocation, key);
            if (StringUtils.hasText(value)) {
                return value;
            }
        }
        return null;
    }

    @Nullable
    private static DubboSameTokenProvider resolveProvider() {
        DubboSameTokenProvider configured = DubboPropertiesHolder.getSameTokenProvider();
        if (configured != null) {
            return configured;
        }
        return DEFAULT_SA_TOKEN_PROVIDER;
    }

    private static boolean isSameTokenEnabled(@Nullable AtengDubboProperties properties) {
        return properties == null
                || (properties.isEnabled()
                && (properties.getSameToken() == null || properties.getSameToken().isEnabled()));
    }

    private static BusinessException buildUnauthorizedException(String message, @Nullable String traceId) {
        BusinessException ex = new BusinessException(CommonResultCode.UNAUTHORIZED.getCode(), message);
        return traceId != null ? ex.withTraceId(traceId) : ex;
    }

    private static void recordRejectedMetric(String reason) {
        DubboMetricsManager manager = DubboPropertiesHolder.getMetricsManager();
        if (manager == null) {
            manager = DubboMetricsManager.getActiveInstance();
        }
        if (manager != null) {
            manager.recordSameTokenRejected(reason);
        }
    }

    /**
     * 清理当前线程自动注入记录（仅供单元测试隔离清理）
     */
    public static void clearThreadLocalState() {
        LAST_AUTO_INJECTED_TOKEN.remove();
    }
}
