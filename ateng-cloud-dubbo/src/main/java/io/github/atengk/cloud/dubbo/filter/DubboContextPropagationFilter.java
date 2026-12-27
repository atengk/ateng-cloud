package io.github.atengk.cloud.dubbo.filter;

import io.github.atengk.boot.core.code.CommonResultCode;
import io.github.atengk.boot.core.constant.MessageHeaderConstants;
import io.github.atengk.boot.core.context.TenantContextHolder;
import io.github.atengk.boot.core.context.UserContextHolder;
import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.cloud.dubbo.properties.AtengDubboContextProperties;
import io.github.atengk.cloud.dubbo.properties.AtengDubboProperties;
import io.github.atengk.cloud.dubbo.support.DubboAttachmentSupport;
import io.github.atengk.cloud.dubbo.support.DubboContextHeaderSupport;
import io.github.atengk.cloud.dubbo.support.DubboPropertiesHolder;
import io.github.atengk.cloud.dubbo.support.DubboSeataPropagationSupport;
import io.github.atengk.cloud.dubbo.support.DubboTrafficPropagationSupport;
import org.apache.dubbo.common.constants.CommonConstants;
import org.apache.dubbo.common.extension.Activate;
import org.apache.dubbo.rpc.BaseFilter;
import org.apache.dubbo.rpc.Filter;
import org.apache.dubbo.rpc.Invocation;
import org.apache.dubbo.rpc.Invoker;
import org.apache.dubbo.rpc.Result;
import org.apache.dubbo.rpc.RpcContext;
import org.apache.dubbo.rpc.RpcException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.context.i18n.LocaleContext;
import org.springframework.context.i18n.LocaleContextHolder;
import org.springframework.core.env.Environment;
import org.springframework.lang.Nullable;
import org.springframework.util.ClassUtils;
import org.springframework.util.StringUtils;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Dubbo 全链路四维上下文透传、零信任边界防卫与无损快照恢复过滤器
 * <p>
 * 位于 {@link DubboSameTokenFilter}（{@code -10100}）之后执行（{@code order = -10000}），保障：
 * 1. 消费端出站：对称提取四维上下文快照、对齐 {@code ateng.cloud.traffic.*} 的灰度三元组、Seata {@code TX_XID}、
 *    {@code Accept-Language}、{@code X-Origin-Service} 及白名单 {@code passthrough-attachments}（带安全硬黑名单与出站接口排除清单）；
 * 2. 服务端入站：严格校验 {@code X-Tenant-Id}（非法格式 Fail-Fast 400）、校验 {@code X-Trace-Id}（支持严格 W3C {@code traceparent} 回退）、
 *    强制三态 {@code allow-inbound-ignore-tenant} 门控（默认仅 {@code Same-Token} 验真通过放行防跨租户越权）；
 * 3. 无损对称恢复：入站前捕获 7 维线程快照并在 {@code finally} 块 100% 精准还原，彻底消除线程池复用污染与 RunAs 外层上下文破坏。
 * </p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
@Activate(group = {CommonConstants.CONSUMER, CommonConstants.PROVIDER}, order = -10000)
public class DubboContextPropagationFilter implements Filter, BaseFilter.Listener {

    private static final Logger log = LoggerFactory.getLogger(DubboContextPropagationFilter.class);

    public static final String TRAFFIC_TAG = DubboTrafficPropagationSupport.TRAFFIC_TAG;
    public static final String ACCEPT_LANGUAGE = "Accept-Language";
    public static final String ORIGIN_SERVICE = DubboContextHeaderSupport.ORIGIN_SERVICE;

    private static final String PASSTHROUGH_CLEANUP_KEYS_ATTR = DubboContextPropagationFilter.class.getName() + ".PASSTHROUGH_KEYS";
    private static final String DYNAMIC_TRAFFIC_HEADER_ATTR = DubboContextPropagationFilter.class.getName() + ".TRAFFIC_HEADER";
    private static final Pattern VALID_TRAFFIC_TAG_PATTERN = Pattern.compile("^[A-Za-z0-9._-]{1,64}$");

    private static final String[] CONSUMER_MANAGED_ATTACHMENT_KEYS = {
            MessageHeaderConstants.TRACE_ID,
            MessageHeaderConstants.USER_ID,
            MessageHeaderConstants.TENANT_ID,
            MessageHeaderConstants.IGNORE_TENANT,
            TRAFFIC_TAG,
            DubboTrafficPropagationSupport.TRAFFIC_LANE,
            DubboTrafficPropagationSupport.TRAFFIC_RULE,
            DubboSeataPropagationSupport.TX_XID,
            DubboSeataPropagationSupport.TX_XID_LOWERCASE,
            ACCEPT_LANGUAGE,
            ORIGIN_SERVICE
    };

    /**
     * 禁止进入 {@code passthrough-attachments} 的敏感凭据、特权控制头与 HTTP 逐跳标头硬黑名单（小写）
     */
    private static final Set<String> FORBIDDEN_PASSTHROUGH_KEYS = Set.of(
            "same-token",
            "sa-same-token",
            "same_token",
            "x-ignore-tenant",
            "tx_xid",
            "authorization",
            "proxy-authorization",
            "cookie",
            "set-cookie",
            "host",
            "connection",
            "keep-alive",
            "transfer-encoding",
            "content-length",
            "te",
            "trailer",
            "upgrade"
    );

    private static final boolean SERVLET_REQUEST_BRIDGE_AVAILABLE =
            ClassUtils.isPresent("org.springframework.web.context.request.RequestContextHolder",
                    DubboContextPropagationFilter.class.getClassLoader())
                    && ClassUtils.isPresent("org.springframework.web.context.request.ServletRequestAttributes",
                    DubboContextPropagationFilter.class.getClassLoader())
                    && ClassUtils.isPresent("jakarta.servlet.http.HttpServletRequest",
                    DubboContextPropagationFilter.class.getClassLoader());

    @Override
    public Result invoke(Invoker<?> invoker, Invocation invocation) throws RpcException {
        AtengDubboProperties properties = DubboPropertiesHolder.get();
        if (!isContextEnabled(properties) || DubboAttachmentSupport.isInjvmProtocol(invoker)) {
            return invoker.invoke(invocation);
        }

        boolean isConsumer = DubboAttachmentSupport.isConsumerSide(invoker);
        if (isConsumer) {
            handleConsumer(invoker, invocation, properties);
            return invoker.invoke(invocation);
        } else {
            return handleProviderAndInvoke(invoker, invocation, properties);
        }
    }

    private boolean isContextEnabled(@Nullable AtengDubboProperties properties) {
        return properties == null
                || (properties.isEnabled() && (properties.getContext() == null || properties.getContext().isEnabled()));
    }

    private boolean isLocalePropagationEnabled(@Nullable AtengDubboProperties properties) {
        return properties == null
                || properties.getContext() == null
                || properties.getContext().isPropagateLocale();
    }

    private boolean isOriginServicePropagationEnabled(@Nullable AtengDubboProperties properties) {
        return properties == null
                || properties.getContext() == null
                || properties.getContext().isPropagateOriginService();
    }

    private void handleConsumer(Invoker<?> invoker, Invocation invocation, @Nullable AtengDubboProperties properties) {
        AtengDubboContextProperties contextProps = properties != null ? properties.getContext() : null;
        Environment environment = DubboPropertiesHolder.getEnvironment();
        String trafficHeaderName = DubboTrafficPropagationSupport.resolveTrafficHeaderName(
                environment, properties != null ? properties.getTraffic() : null);

        // 0. 消费端出站接口排除清单：清理全部受管上下文防敏感身份/租户/事务标头外泄至外部接口
        String interfaceName = DubboAttachmentSupport.resolveInterfaceName(invoker);
        if (contextProps != null
                && DubboContextHeaderSupport.matchesInterfacePattern(interfaceName, contextProps.getExcludeInterfaces())) {
            DubboAttachmentSupport.removeOutboundAttachments(invocation, CONSUMER_MANAGED_ATTACHMENT_KEYS);
            if (!TRAFFIC_TAG.equals(trafficHeaderName)) {
                DubboAttachmentSupport.removeOutboundAttachment(invocation, trafficHeaderName);
            }
            removePassthroughAttachments(invocation, contextProps.getPassthroughAttachments());
            if (log.isDebugEnabled()) {
                log.debug("[DUBBO-CONTEXT] 消费端接口命中 context.excludeInterfaces，已跳过并清洗上下文透传: interface={}", interfaceName);
            }
            return;
        }

        // 1. 对称对齐分布式链路追踪 Trace ID
        String traceId = DubboAttachmentSupport.resolveMdcTraceId();
        DubboAttachmentSupport.reconcileOutboundAttachment(invocation, MessageHeaderConstants.TRACE_ID, traceId);

        // 2. 对称对齐当前登录用户 ID 与当前租户 ID（有界清洗）
        String userId = DubboContextHeaderSupport.normalizeBounded(
                UserContextHolder.getUserId(), DubboContextHeaderSupport.MAX_HEADER_VALUE_LENGTH);
        String tenantId = DubboContextHeaderSupport.normalizeBounded(
                TenantContextHolder.getTenantId(), DubboContextHeaderSupport.MAX_TENANT_ID_LENGTH);
        DubboAttachmentSupport.reconcileOutboundAttachment(invocation, MessageHeaderConstants.USER_ID, userId);
        DubboAttachmentSupport.reconcileOutboundAttachment(invocation, MessageHeaderConstants.TENANT_ID, tenantId);

        // 3. 对称对齐忽略租户标记 (未开启时必须主动清除前次或预填残留)
        String ignoreTenant = TenantContextHolder.isIgnoreTenant() ? Boolean.TRUE.toString() : null;
        DubboAttachmentSupport.reconcileOutboundAttachment(invocation, MessageHeaderConstants.IGNORE_TENANT, ignoreTenant);

        // 4. 对称对齐金丝雀流量染色标记与泳道上下文快照（与 ateng.cloud.traffic.enabled / lane-continuity / header-name 对齐）
        if (invocation != null && !TRAFFIC_TAG.equals(trafficHeaderName)) {
            invocation.put(DYNAMIC_TRAFFIC_HEADER_ATTR, trafficHeaderName);
        }
        if (DubboTrafficPropagationSupport.isTrafficPropagationEnabled(environment)) {
            var trafficSnapshot = DubboTrafficPropagationSupport.getSnapshot(trafficHeaderName);
            String trafficTag = (trafficSnapshot != null && trafficSnapshot.hasTag()) ? trafficSnapshot.tag() : null;
            String trafficLane = (trafficSnapshot != null && trafficSnapshot.hasLane()) ? trafficSnapshot.laneName() : null;
            String trafficRule = (trafficSnapshot != null && trafficSnapshot.isValid()) ? trafficSnapshot.matchedRule() : null;
            if (DubboAttachmentSupport.isValidAttachmentValue(trafficTag)) {
                String cleanTag = trafficTag.trim();
                DubboAttachmentSupport.setOutboundAttachment(invocation, TRAFFIC_TAG, cleanTag);
                if (!TRAFFIC_TAG.equals(trafficHeaderName)) {
                    DubboAttachmentSupport.setOutboundAttachment(invocation, trafficHeaderName, cleanTag);
                }
            } else {
                reconcileEmptyTrafficHeader(invocation, TRAFFIC_TAG);
                if (!TRAFFIC_TAG.equals(trafficHeaderName)) {
                    reconcileEmptyTrafficHeader(invocation, trafficHeaderName);
                }
            }
            DubboAttachmentSupport.reconcileOutboundAttachment(
                    invocation, DubboTrafficPropagationSupport.TRAFFIC_LANE, trafficLane);
            DubboAttachmentSupport.reconcileOutboundAttachment(
                    invocation, DubboTrafficPropagationSupport.TRAFFIC_RULE, trafficRule);
        } else {
            DubboAttachmentSupport.removeOutboundAttachments(
                    invocation, TRAFFIC_TAG, DubboTrafficPropagationSupport.TRAFFIC_LANE, DubboTrafficPropagationSupport.TRAFFIC_RULE);
            if (!TRAFFIC_TAG.equals(trafficHeaderName)) {
                DubboAttachmentSupport.removeOutboundAttachment(invocation, trafficHeaderName);
            }
        }

        // 5. 对称对齐 Seata 全局分布式事务 XID（出站统一收敛至规范键 TX_XID 并无条件清洗小写兼容键）
        String xid = DubboSeataPropagationSupport.getXID();
        DubboAttachmentSupport.reconcileOutboundAttachment(invocation, DubboSeataPropagationSupport.TX_XID, xid);
        DubboAttachmentSupport.removeOutboundAttachment(invocation, DubboSeataPropagationSupport.TX_XID_LOWERCASE);

        // 6. 可选对齐 Spring LocaleContextHolder 语种上下文（禁用时零介入）
        if (isLocalePropagationEnabled(properties)) {
            DubboAttachmentSupport.reconcileOutboundAttachment(
                    invocation, ACCEPT_LANGUAGE, DubboContextHeaderSupport.resolveCurrentLocaleTag());
        }

        // 7. 可选注入直接上游源服务标识 X-Origin-Service
        if (isOriginServicePropagationEnabled(properties)) {
            String originService = resolveLocalServiceName(environment);
            DubboAttachmentSupport.reconcileOutboundAttachment(invocation, ORIGIN_SERVICE, originService);
        } else {
            DubboAttachmentSupport.removeOutboundAttachment(invocation, ORIGIN_SERVICE);
        }

        // 8. 白名单业务自定义附件多跳续传（优先级：本次显式 Invocation > 上游 Dubbo ServerAttachment > 当前 Servlet Header）
        if (contextProps != null && !contextProps.getPassthroughAttachments().isEmpty()) {
            propagatePassthroughAttachments(invocation, contextProps.getPassthroughAttachments());
        }
    }

    private void reconcileEmptyTrafficHeader(Invocation invocation, String key) {
        boolean echoedFromClient = DubboAttachmentSupport.isEchoedClientAttachment(invocation, key);
        DubboAttachmentSupport.removeClientAttachments(key);
        String invTrafficTag = invocation != null ? invocation.getAttachment(key) : null;
        if (echoedFromClient
                || (invTrafficTag != null && !DubboAttachmentSupport.isValidAttachmentValue(invTrafficTag))) {
            DubboAttachmentSupport.removeOutboundAttachment(invocation, key);
        }
    }

    private void propagatePassthroughAttachments(Invocation invocation, List<String> whitelistKeys) {
        List<String> managedKeys = new ArrayList<>();
        for (String rawKey : whitelistKeys) {
            String key = DubboContextHeaderSupport.normalizeBounded(rawKey, 128);
            if (key == null || isForbiddenPassthroughKey(key)) {
                continue;
            }
            managedKeys.add(key);
            // 优先保留调用方在本次 Invocation 显式传入的非镜像值
            String explicit = readNonEchoedInvocationAttachment(invocation, key);
            if (explicit != null) {
                DubboAttachmentSupport.setOutboundAttachment(invocation, key, explicit);
                continue;
            }
            // 次优读取上游入站 Dubbo ServerAttachment
            String fromServer = readServerAttachmentBounded(key);
            if (fromServer != null) {
                DubboAttachmentSupport.setOutboundAttachment(invocation, key, fromServer);
                continue;
            }
            // 再次读取当前 Servlet 请求头（类隔离，WebFlux/无 Servlet 环境静默返回 null）
            String fromServlet = readServletHeaderBounded(key);
            DubboAttachmentSupport.reconcileOutboundAttachment(invocation, key, fromServlet);
        }
        if (invocation != null && !managedKeys.isEmpty()) {
            invocation.put(PASSTHROUGH_CLEANUP_KEYS_ATTR, managedKeys);
        }
    }

    private void removePassthroughAttachments(Invocation invocation, List<String> whitelistKeys) {
        if (whitelistKeys == null || whitelistKeys.isEmpty()) {
            return;
        }
        for (String rawKey : whitelistKeys) {
            String key = DubboContextHeaderSupport.normalizeBounded(rawKey, 128);
            if (key != null && !isForbiddenPassthroughKey(key)) {
                DubboAttachmentSupport.removeOutboundAttachment(invocation, key);
            }
        }
    }

    static boolean isForbiddenPassthroughKey(String key) {
        String lower = key.toLowerCase(Locale.ROOT);
        return FORBIDDEN_PASSTHROUGH_KEYS.contains(lower) || lower.startsWith("dubbo.");
    }

    @Nullable
    private String readNonEchoedInvocationAttachment(@Nullable Invocation invocation, String key) {
        if (invocation == null) {
            return null;
        }
        String invVal = invocation.getAttachment(key);
        if (invVal == null) {
            return null;
        }
        if (DubboAttachmentSupport.isEchoedClientAttachment(invocation, key)) {
            return null;
        }
        return DubboContextHeaderSupport.normalizeBounded(invVal, DubboContextHeaderSupport.MAX_HEADER_VALUE_LENGTH);
    }

    @Nullable
    private String readServerAttachmentBounded(String key) {
        var serverAttachment = RpcContext.getServerAttachment();
        if (serverAttachment == null) {
            return null;
        }
        String val = serverAttachment.getAttachment(key);
        if (!StringUtils.hasText(val)) {
            val = serverAttachment.getAttachment(key.toLowerCase(Locale.ROOT));
        }
        return DubboContextHeaderSupport.normalizeBounded(val, DubboContextHeaderSupport.MAX_HEADER_VALUE_LENGTH);
    }

    @Nullable
    private String readServletHeaderBounded(String key) {
        if (!SERVLET_REQUEST_BRIDGE_AVAILABLE) {
            return null;
        }
        try {
            return DubboContextHeaderSupport.normalizeBounded(
                    ServletHeaderBridge.getHeader(key), DubboContextHeaderSupport.MAX_HEADER_VALUE_LENGTH);
        } catch (Throwable ignored) {
            return null;
        }
    }

    @Nullable
    private String resolveLocalServiceName(@Nullable Environment environment) {
        if (environment == null) {
            return null;
        }
        String appName = DubboContextHeaderSupport.normalizeBounded(
                environment.getProperty("spring.application.name"), 128);
        if (appName != null) {
            return appName;
        }
        return DubboContextHeaderSupport.normalizeBounded(
                environment.getProperty("dubbo.application.name"), 128);
    }

    private Result handleProviderAndInvoke(Invoker<?> invoker, Invocation invocation, @Nullable AtengDubboProperties properties) {
        Environment environment = DubboPropertiesHolder.getEnvironment();
        String trafficHeaderName = DubboTrafficPropagationSupport.resolveTrafficHeaderName(
                environment, properties != null ? properties.getTraffic() : null);

        // 0. 入站前严格校验 X-Tenant-Id 安全格式（非法字符/路径穿越/控制字符/超长立即 400 Fail-Fast）
        String rawTenantId = DubboAttachmentSupport.getInboundAttachment(invocation, MessageHeaderConstants.TENANT_ID);
        String validatedTenantId = validateInboundTenantIdOrThrow(rawTenantId, invocation);

        // 1. 入站前捕获全部 7 维线程上下文快照，保障嵌套调用与 RunAs 场景下出口无损恢复
        UserContextHolder.UserSnapshot previousUser = UserContextHolder.capturePrevious();
        TenantContextHolder.TenantSnapshot previousTenant = TenantContextHolder.capturePrevious();
        DubboTrafficPropagationSupport.InboundTrafficSnapshot previousTraffic =
                DubboTrafficPropagationSupport.captureInboundSnapshot(trafficHeaderName);
        String previousMdcTraceId = MDC.get("traceId");
        String previousMdcHeaderTraceId = MDC.get(MessageHeaderConstants.TRACE_ID);
        String previousMdcOrigin = MDC.get(ORIGIN_SERVICE);
        ProviderLocaleSnapshot localeSnapshot = ProviderLocaleSnapshot.noChange();
        DubboSeataPropagationSupport.BindSnapshot seataSnapshot = null;

        try {
            localeSnapshot = handleProviderLocale(invocation, properties);
            seataSnapshot = bindProviderContexts(
                    invoker, invocation, properties, environment, trafficHeaderName, validatedTenantId, previousMdcTraceId);
            return invoker.invoke(invocation);
        } finally {
            DubboSeataPropagationSupport.unbind(seataSnapshot);
            DubboTrafficPropagationSupport.restoreInboundSnapshot(previousTraffic);
            UserContextHolder.restore(previousUser);
            TenantContextHolder.restore(previousTenant);
            restoreMdcKey("traceId", previousMdcTraceId);
            restoreMdcKey(MessageHeaderConstants.TRACE_ID, previousMdcHeaderTraceId);
            restoreMdcKey(ORIGIN_SERVICE, previousMdcOrigin);
            if (localeSnapshot.overridden()) {
                restoreLocaleContext(localeSnapshot.previous());
            }
        }
    }

    @Nullable
    private String validateInboundTenantIdOrThrow(@Nullable String rawTenantId, Invocation invocation) {
        if (rawTenantId == null || rawTenantId.isBlank()) {
            return null;
        }
        String trimmed = rawTenantId.trim();
        if ("null".equalsIgnoreCase(trimmed)) {
            return null;
        }
        if (DubboContextHeaderSupport.containsControlChars(rawTenantId)
                || !DubboContextHeaderSupport.isValidTenantId(trimmed)) {
            String safeTraceId = resolveSafeInboundTraceId(invocation, DubboAttachmentSupport.resolveMdcTraceId());
            log.warn("[DUBBO-CONTEXT] 拦截非法入站 X-Tenant-Id 格式，已 Fail-Fast 阻断: length={}, traceId={}",
                    rawTenantId.length(), safeTraceId != null ? safeTraceId : "N/A");
            BusinessException ex = new BusinessException(
                    CommonResultCode.BAD_REQUEST.getCode(),
                    "非法多租户标识 (X-Tenant-Id) 格式，拒绝访问"
            );
            throw safeTraceId != null ? ex.withTraceId(safeTraceId) : ex;
        }
        return trimmed;
    }

    private DubboSeataPropagationSupport.BindSnapshot bindProviderContexts(
            Invoker<?> invoker,
            Invocation invocation,
            @Nullable AtengDubboProperties properties,
            @Nullable Environment environment,
            String trafficHeaderName,
            @Nullable String validatedTenantId,
            @Nullable String previousMdcTraceId) {

        // 1. 还原分布式调用链 Trace ID（严格 64 字符白名单，支持 W3C traceparent 回退且不覆盖已有 OTel Trace）
        String safeTraceId = resolveSafeInboundTraceId(invocation, previousMdcTraceId);
        if (safeTraceId != null) {
            MDC.put("traceId", safeTraceId);
            MDC.put(MessageHeaderConstants.TRACE_ID, safeTraceId);
        }

        // 2. 还原当前登录用户 ID（入站缺失时显式隔离外层线程既有态，出口 finally 仍精准恢复原快照）
        String userId = DubboContextHeaderSupport.normalizeBounded(
                DubboAttachmentSupport.getInboundAttachment(invocation, MessageHeaderConstants.USER_ID),
                DubboContextHeaderSupport.MAX_HEADER_VALUE_LENGTH);
        if (userId != null) {
            UserContextHolder.setUserId(userId);
        } else {
            UserContextHolder.clear();
        }

        // 3. 还原已通过格式校验的多租户 ID（先清空外层线程残留，再按入站值绑定，出口 finally 恢复原快照）
        TenantContextHolder.clear();
        if (validatedTenantId != null) {
            TenantContextHolder.setTenantId(validatedTenantId);
        }

        // 4. 三态纵深门控还原忽略租户标记 (null=需 Same-Token 验真通过 / true=放行 / false=强制拒绝)
        String ignoreTenant = DubboAttachmentSupport.getInboundAttachment(invocation, MessageHeaderConstants.IGNORE_TENANT);
        if ("true".equalsIgnoreCase(ignoreTenant != null ? ignoreTenant.trim() : null)) {
            if (isInboundIgnoreTenantPermitted(invocation, properties)) {
                TenantContextHolder.setIgnoreTenant(true);
            } else {
                log.warn("[DUBBO-CONTEXT] 拒绝未授权的入站 X-Ignore-Tenant=true 越权提权请求: service={}, method={}, traceId={}",
                        DubboAttachmentSupport.resolveServiceName(invoker),
                        invocation != null ? invocation.getMethodName() : "unknown",
                        safeTraceId != null ? safeTraceId : "N/A");
            }
        }

        // 5. 还原流量染色路由标记与泳道上下文（对齐 ateng.cloud.traffic.enabled 与 header-name，同步基线归一化与防伪消毒）
        if (DubboTrafficPropagationSupport.isTrafficPropagationEnabled(environment)) {
            String trafficTag = resolveInboundTrafficTag(invocation, trafficHeaderName);
            if (trafficTag != null) {
                String trafficLane = DubboAttachmentSupport.getInboundAttachment(invocation, DubboTrafficPropagationSupport.TRAFFIC_LANE);
                String trafficRule = DubboAttachmentSupport.getInboundAttachment(invocation, DubboTrafficPropagationSupport.TRAFFIC_RULE);
                DubboTrafficPropagationSupport.restore(trafficTag, trafficLane, trafficRule, trafficHeaderName);
            } else {
                DubboTrafficPropagationSupport.clear();
            }
        }

        // 6. 还原直接上游源服务标识 X-Origin-Service 至 MDC（入站缺失时清空外层残留，出口 finally 精准恢复）
        if (isOriginServicePropagationEnabled(properties)) {
            String originService = DubboContextHeaderSupport.normalizeBounded(
                    DubboAttachmentSupport.getInboundAttachment(invocation, ORIGIN_SERVICE), 128);
            if (originService != null) {
                MDC.put(ORIGIN_SERVICE, originService);
            } else {
                MDC.remove(ORIGIN_SERVICE);
            }
        }

        // 7. 还原 Seata 分布式事务 XID 并执行无损安全绑定
        String xid = DubboAttachmentSupport.getInboundAttachment(invocation, DubboSeataPropagationSupport.TX_XID);
        if (!StringUtils.hasText(xid)) {
            xid = DubboAttachmentSupport.getInboundAttachment(invocation, DubboSeataPropagationSupport.TX_XID_LOWERCASE);
        }
        return DubboSeataPropagationSupport.bindSnapshot(xid);
    }

    private boolean isInboundIgnoreTenantPermitted(@Nullable Invocation invocation, @Nullable AtengDubboProperties properties) {
        AtengDubboContextProperties contextProps = properties != null ? properties.getContext() : null;
        Boolean allow = contextProps != null ? contextProps.getAllowInboundIgnoreTenant() : null;
        if (Boolean.TRUE.equals(allow)) {
            return true;
        }
        if (Boolean.FALSE.equals(allow)) {
            return false;
        }
        // 默认安全态 (null)：仅当前置 DubboSameTokenFilter 验真通过并写入 JVM 本地标记时放行
        return invocation != null && Boolean.TRUE.equals(invocation.get(DubboSameTokenFilter.SAME_TOKEN_VERIFIED_ATTR));
    }

    @Nullable
    private String resolveSafeInboundTraceId(Invocation invocation, @Nullable String previousMdcTraceId) {
        String rawTraceId = DubboAttachmentSupport.getInboundAttachment(invocation, MessageHeaderConstants.TRACE_ID);
        if (!StringUtils.hasText(rawTraceId)) {
            rawTraceId = DubboAttachmentSupport.getInboundAttachment(invocation, "traceId");
        }
        if (StringUtils.hasText(rawTraceId)) {
            String normalized = DubboContextHeaderSupport.normalize(rawTraceId);
            if (DubboContextHeaderSupport.isValidTraceId(normalized)) {
                return normalized;
            }
            if (log.isDebugEnabled()) {
                log.debug("[DUBBO-CONTEXT] 忽略非法格式的入站 X-Trace-Id，已安全丢弃");
            }
        }
        // 仅当前线程尚未绑定已有链路 TraceId 时，尝试从标准 W3C traceparent 严格解析回退
        if (!StringUtils.hasText(previousMdcTraceId)) {
            String traceparent = DubboAttachmentSupport.getInboundAttachment(
                    invocation, DubboContextHeaderSupport.W3C_TRACEPARENT);
            return DubboContextHeaderSupport.extractTraceIdFromTraceparent(traceparent);
        }
        return null;
    }

    @Nullable
    private String resolveInboundTrafficTag(Invocation invocation, String trafficHeaderName) {
        String rawTag = null;
        if (StringUtils.hasText(trafficHeaderName) && !TRAFFIC_TAG.equals(trafficHeaderName)) {
            rawTag = DubboAttachmentSupport.getInboundAttachment(invocation, trafficHeaderName);
        }
        if (!StringUtils.hasText(rawTag)) {
            rawTag = DubboAttachmentSupport.getInboundAttachment(invocation, TRAFFIC_TAG);
        }
        if (!StringUtils.hasText(rawTag)) {
            rawTag = DubboAttachmentSupport.getInboundAttachment(invocation, "trafficTag");
        }
        if (!StringUtils.hasText(rawTag)) {
            rawTag = DubboAttachmentSupport.getInboundAttachment(invocation, CommonConstants.TAG_KEY);
        }
        return sanitizeInboundTrafficTag(rawTag);
    }

    @Nullable
    static String sanitizeInboundTrafficTag(@Nullable String rawTag) {
        if (!StringUtils.hasText(rawTag) || DubboContextHeaderSupport.containsControlChars(rawTag)) {
            return null;
        }
        String trimmed = rawTag.trim();
        if ("null".equalsIgnoreCase(trimmed)
                || "default".equalsIgnoreCase(trimmed)
                || "baseline".equalsIgnoreCase(trimmed)
                || "none".equalsIgnoreCase(trimmed)) {
            return null;
        }
        if (!VALID_TRAFFIC_TAG_PATTERN.matcher(trimmed).matches()) {
            log.debug("[DUBBO-CONTEXT] 忽略非法格式的入站流量染色标签，已归一化丢弃");
            return null;
        }
        return trimmed;
    }

    private ProviderLocaleSnapshot handleProviderLocale(Invocation invocation, @Nullable AtengDubboProperties properties) {
        if (!isLocalePropagationEnabled(properties)) {
            return ProviderLocaleSnapshot.noChange();
        }
        String rawLocale = DubboAttachmentSupport.getInboundAttachment(invocation, ACCEPT_LANGUAGE);
        Locale resolvedLocale = DubboContextHeaderSupport.parseLocale(rawLocale);
        if (resolvedLocale == null) {
            return ProviderLocaleSnapshot.noChange();
        }
        LocaleContext previous = LocaleContextHolder.getLocaleContext();
        LocaleContextHolder.setLocale(resolvedLocale);
        return new ProviderLocaleSnapshot(true, previous);
    }

    private static void restoreLocaleContext(@Nullable LocaleContext previous) {
        if (previous != null) {
            LocaleContextHolder.setLocaleContext(previous);
        } else {
            LocaleContextHolder.resetLocaleContext();
        }
    }

    private static void restoreMdcKey(String key, @Nullable String previousValue) {
        if (previousValue != null) {
            MDC.put(key, previousValue);
        } else {
            MDC.remove(key);
        }
    }

    private record ProviderLocaleSnapshot(boolean overridden, @Nullable LocaleContext previous) {
        private static ProviderLocaleSnapshot noChange() {
            return new ProviderLocaleSnapshot(false, null);
        }
    }

    @Override
    public void onResponse(Result appResponse, Invoker<?> invoker, Invocation invocation) {
        cleanupConsumerCallback(invoker, invocation);
    }

    @Override
    public void onError(Throwable t, Invoker<?> invoker, Invocation invocation) {
        cleanupConsumerCallback(invoker, invocation);
    }

    /**
     * 仅在 Consumer 侧对称清理受管出站附件；Provider 侧生命周期已完全由 {@code invoke} 的 {@code finally} 无损恢复，
     * 避免异步 Netty 回调线程误清无关上下文
     */
    @SuppressWarnings("unchecked")
    private void cleanupConsumerCallback(Invoker<?> invoker, @Nullable Invocation invocation) {
        if (!isContextEnabled(DubboPropertiesHolder.get()) || DubboAttachmentSupport.isInjvmProtocol(invoker)) {
            return;
        }
        if (!DubboAttachmentSupport.isConsumerSide(invoker)) {
            return;
        }
        DubboAttachmentSupport.removeClientAttachments(CONSUMER_MANAGED_ATTACHMENT_KEYS);
        if (invocation != null) {
            Object dynamicTrafficHeader = invocation.get(DYNAMIC_TRAFFIC_HEADER_ATTR);
            if (dynamicTrafficHeader instanceof String header && StringUtils.hasText(header)) {
                DubboAttachmentSupport.removeClientAttachments(header);
            }
            Object passthroughKeys = invocation.get(PASSTHROUGH_CLEANUP_KEYS_ATTR);
            if (passthroughKeys instanceof List<?> keys && !keys.isEmpty()) {
                for (Object item : keys) {
                    if (item instanceof String key) {
                        DubboAttachmentSupport.removeClientAttachments(key);
                    }
                }
            }
        }
    }

    /**
     * Servlet 请求头纯反射类隔离读取桥梁（零编译期 spring-web / jakarta.servlet 依赖，防 WebFlux 环境类加载异常）
     */
    private static final class ServletHeaderBridge {
        @Nullable
        private static final java.lang.reflect.Method GET_REQUEST_ATTRIBUTES;
        @Nullable
        private static final Class<?> SERVLET_REQUEST_ATTRIBUTES_CLASS;
        @Nullable
        private static final java.lang.reflect.Method GET_REQUEST;
        @Nullable
        private static final java.lang.reflect.Method GET_HEADER;

        static {
            java.lang.reflect.Method getAttrs = null;
            Class<?> servletAttrsClass = null;
            java.lang.reflect.Method getReq = null;
            java.lang.reflect.Method getHeader = null;
            try {
                ClassLoader cl = ServletHeaderBridge.class.getClassLoader();
                Class<?> holderClass = ClassUtils.forName(
                        "org.springframework.web.context.request.RequestContextHolder", cl);
                servletAttrsClass = ClassUtils.forName(
                        "org.springframework.web.context.request.ServletRequestAttributes", cl);
                Class<?> httpReqClass = ClassUtils.forName("jakarta.servlet.http.HttpServletRequest", cl);
                getAttrs = holderClass.getMethod("getRequestAttributes");
                getReq = servletAttrsClass.getMethod("getRequest");
                getHeader = httpReqClass.getMethod("getHeader", String.class);
            } catch (Throwable ignored) {
                // 非 Servlet 运行时静默降级
            }
            GET_REQUEST_ATTRIBUTES = getAttrs;
            SERVLET_REQUEST_ATTRIBUTES_CLASS = servletAttrsClass;
            GET_REQUEST = getReq;
            GET_HEADER = getHeader;
        }

        @Nullable
        private static String getHeader(String headerName) {
            if (GET_REQUEST_ATTRIBUTES == null || SERVLET_REQUEST_ATTRIBUTES_CLASS == null
                    || GET_REQUEST == null || GET_HEADER == null) {
                return null;
            }
            try {
                Object attrs = GET_REQUEST_ATTRIBUTES.invoke(null);
                if (attrs != null && SERVLET_REQUEST_ATTRIBUTES_CLASS.isInstance(attrs)) {
                    Object request = GET_REQUEST.invoke(attrs);
                    if (request != null) {
                        Object headerVal = GET_HEADER.invoke(request, headerName);
                        return headerVal instanceof String s ? s : null;
                    }
                }
            } catch (Throwable ignored) {
                return null;
            }
            return null;
        }
    }
}
