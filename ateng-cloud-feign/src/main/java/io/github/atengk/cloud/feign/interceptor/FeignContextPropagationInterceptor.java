package io.github.atengk.cloud.feign.interceptor;

import feign.RequestInterceptor;
import feign.RequestTemplate;
import io.github.atengk.boot.core.context.TenantContextHolder;
import io.github.atengk.boot.core.context.UserContextHolder;
import io.github.atengk.cloud.feign.constant.FeignHeaderConstants;
import io.github.atengk.cloud.feign.properties.AtengFeignContextProperties;
import io.github.atengk.cloud.feign.properties.AtengFeignProperties;
import io.github.atengk.cloud.feign.spi.SameTokenProvider;
import io.github.atengk.cloud.feign.support.FeignContextHeaderSupport;
import io.github.atengk.cloud.feign.support.FeignSeataPropagationSupport;
import io.github.atengk.cloud.feign.support.FeignTargetSupport;
import io.github.atengk.cloud.feign.support.FeignTrafficPropagationSupport;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.Ordered;
import org.springframework.core.env.Environment;
import org.springframework.lang.Nullable;
import org.springframework.util.ClassUtils;
import org.springframework.util.StringUtils;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Feign 出站全链路上下文透传、零信任防外泄与白名单标头传播拦截器
 * <p>
 * 1. 按 {@code Ordered.HIGHEST_PRECEDENCE} 第一顺位执行，仅清洗受管上下文标头的 {@code "null"}/空白/控制字符脏值，绝不误伤非受管业务头；
 * 2. 支持单 Client 级 {@code propagate-context} / {@code propagate-same-token} 与 {@code context.exclude-clients} 隔离，彻底阻断向公网第三方 API 泄露内网 {@code Same-Token} 与内部上下文；
 * 3. 对称透传四维上下文（traceId、userId、tenantId、ignoreTenant）、与 {@code ateng-cloud-traffic} 配置对齐的灰度三元组、Seata XID、Spring {@code LocaleContextHolder}/{@code Accept-Language}、直接上游调用源 {@code X-Origin-Service} 以及受控白名单业务标头（内置 Hop-by-Hop 传输头硬黑名单）。
 * </p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class FeignContextPropagationInterceptor implements RequestInterceptor, Ordered {

    private static final Logger log = LoggerFactory.getLogger(FeignContextPropagationInterceptor.class);

    /**
     * 延迟探测当前运行期是否存在 Servlet API 与 Spring Web 上下文（保障无 jakarta.servlet-api 的非 Servlet 宿主安全启动）
     */
    private static final boolean SERVLET_API_PRESENT = ClassUtils.isPresent(
            "jakarta.servlet.http.HttpServletRequest", FeignContextPropagationInterceptor.class.getClassLoader())
            && ClassUtils.isPresent(
            "org.springframework.web.context.request.ServletRequestAttributes", FeignContextPropagationInterceptor.class.getClassLoader());

    /**
     * 严禁通过 {@code passthrough-headers} 透传的 Hop-by-Hop 与传输协议头硬黑名单（防 HTTP 请求走私与报文破坏）
     */
    private static final Set<String> FORBIDDEN_PASSTHROUGH_HEADERS = Set.of(
            "host",
            "content-length",
            "transfer-encoding",
            "connection",
            "keep-alive",
            "proxy-authenticate",
            "proxy-authorization",
            "te",
            "trailer",
            "upgrade",
            "content-encoding",
            "content-type",
            "accept-encoding",
            "expect"
    );

    private final SameTokenProvider sameTokenProvider;
    @Nullable
    private final AtengFeignProperties properties;
    @Nullable
    private final Environment environment;

    public FeignContextPropagationInterceptor() {
        this(null, null, null);
    }

    public FeignContextPropagationInterceptor(SameTokenProvider sameTokenProvider) {
        this(sameTokenProvider, null, null);
    }

    public FeignContextPropagationInterceptor(@Nullable SameTokenProvider sameTokenProvider,
                                              @Nullable AtengFeignProperties properties,
                                              @Nullable Environment environment) {
        this.sameTokenProvider = sameTokenProvider;
        this.properties = properties;
        this.environment = environment;
    }

    @Override
    public int getOrder() {
        return Ordered.HIGHEST_PRECEDENCE;
    }

    @Override
    public void apply(RequestTemplate template) {
        if (template == null) {
            return;
        }

        List<String> candidateNames = FeignTargetSupport.resolveCandidateNames(template);
        boolean propagateContext = FeignTargetSupport.resolveClientPropagateContext(properties, candidateNames);
        boolean propagateSameToken = FeignTargetSupport.resolveClientPropagateSameToken(properties, candidateNames);
        if (!propagateContext && !propagateSameToken) {
            return;
        }

        AtengFeignContextProperties contextProps = resolveContextProperties();
        String trafficHeaderName = FeignTrafficPropagationSupport.resolveTrafficHeaderName(environment);

        // 1. 仅清洗本次受管上下文标头中的 "null"、空白与控制字符脏值，保护非受管自定义业务头不被误删
        Set<String> managedHeaders = buildManagedHeaderSet(trafficHeaderName, contextProps);
        sanitizeManagedHeaders(template, managedHeaders);

        if (propagateContext) {
            // 2. 提取并透传分布式链路 Trace ID
            String traceId = resolveTraceId();
            addHeaderIfValid(template, FeignHeaderConstants.TRACE_ID, traceId, FeignContextHeaderSupport.MAX_TRACE_ID_LENGTH);

            // 3. 提取并透传当前登录用户 ID
            String userId = UserContextHolder.getUserId();
            addHeaderIfValid(template, FeignHeaderConstants.USER_ID, userId, FeignContextHeaderSupport.MAX_HEADER_VALUE_LENGTH);

            // 4. 提取并透传当前多租户 ID
            String tenantId = TenantContextHolder.getTenantId();
            addHeaderIfValid(template, FeignHeaderConstants.TENANT_ID, tenantId, FeignContextHeaderSupport.MAX_TENANT_ID_LENGTH);

            // 5. 提取并透传忽略租户标记 (仅当为 true 时显式透传，杜绝传递 false 或空值)
            if (TenantContextHolder.isIgnoreTenant()) {
                addHeaderIfValid(template, FeignHeaderConstants.IGNORE_TENANT, Boolean.TRUE.toString(), 16);
            }

            // 6. 对齐 ateng-cloud-traffic 配置（enabled/lane-continuity/header-name）透传灰度三元组
            if (FeignTrafficPropagationSupport.isTrafficPropagationEnabled(environment)) {
                FeignTrafficPropagationSupport.TrafficSnapshot trafficSnapshot = FeignTrafficPropagationSupport.getSnapshot();
                if (trafficSnapshot != null && trafficSnapshot.isValid()) {
                    addHeaderIfValid(template, trafficHeaderName, trafficSnapshot.tag(), FeignContextHeaderSupport.MAX_HEADER_VALUE_LENGTH);
                    addHeaderIfValid(template, FeignHeaderConstants.TRAFFIC_LANE, trafficSnapshot.laneName(), FeignContextHeaderSupport.MAX_HEADER_VALUE_LENGTH);
                    addHeaderIfValid(template, FeignHeaderConstants.TRAFFIC_RULE, trafficSnapshot.matchedRule(), FeignContextHeaderSupport.MAX_HEADER_VALUE_LENGTH);
                }
            }

            // 7. 提取并透传 Seata 全局事务 XID (优先 RootContext，平滑回退 MDC)
            String xid = FeignSeataPropagationSupport.getXID();
            addHeaderIfValid(template, FeignHeaderConstants.TX_XID, xid, FeignContextHeaderSupport.MAX_HEADER_VALUE_LENGTH);

            // 8. 双向语种透传（Spring LocaleContextHolder -> Accept-Language）
            if (contextProps.isPropagateLocale()) {
                String localeTag = FeignContextHeaderSupport.resolveCurrentLocaleTag();
                addHeaderIfValid(template, FeignHeaderConstants.ACCEPT_LANGUAGE, localeTag, FeignContextHeaderSupport.MAX_HEADER_VALUE_LENGTH);
            }

            // 9. 自动注入直接上游调用源服务名（X-Origin-Service -> 联动 Sentinel AtengRequestOriginParser）
            if (contextProps.isPropagateOriginService() && environment != null) {
                String appName = environment.getProperty("spring.application.name");
                addHeaderIfValid(template, FeignHeaderConstants.ORIGIN_SERVICE, appName, FeignContextHeaderSupport.MAX_HEADER_VALUE_LENGTH);
            }

            // 10. 按白名单从当前 Servlet 入站请求透传受控业务标头
            propagateWhitelistedRequestHeaders(template, contextProps.getPassthroughHeaders());
        }

        // 11. 提取并透传微服务零信任受信凭据 (Same-Token + SA-SAME-TOKEN)，受单 Client propagateSameToken 保护防外泄
        if (propagateSameToken && sameTokenProvider != null && !hasAnySameTokenHeader(template)) {
            String sameToken = sameTokenProvider.getSameToken();
            addHeaderIfValid(template, FeignHeaderConstants.SAME_TOKEN, sameToken, FeignContextHeaderSupport.MAX_HEADER_VALUE_LENGTH);
            addHeaderIfValid(template, FeignHeaderConstants.SA_SAME_TOKEN, sameToken, FeignContextHeaderSupport.MAX_HEADER_VALUE_LENGTH);
        }
    }

    private void propagateWhitelistedRequestHeaders(RequestTemplate template, List<String> passthroughHeaders) {
        if (!SERVLET_API_PRESENT || passthroughHeaders == null || passthroughHeaders.isEmpty()) {
            return;
        }
        ServletHeaderPassthroughHelper.propagate(template, passthroughHeaders, FORBIDDEN_PASSTHROUGH_HEADERS);
    }

    /**
     * 仅在 Servlet API 可用时才会按需加载的私有静态内部类，彻底隔离外层类签名对 {@code jakarta.servlet.*} 的硬引用
     */
    private static final class ServletHeaderPassthroughHelper {

        private ServletHeaderPassthroughHelper() {
        }

        private static void propagate(RequestTemplate template,
                                      List<String> passthroughHeaders,
                                      Set<String> forbiddenHeaders) {
            jakarta.servlet.http.HttpServletRequest currentRequest = resolveCurrentServletRequest();
            if (currentRequest == null) {
                return;
            }
            for (String rawHeaderName : passthroughHeaders) {
                String headerName = FeignContextHeaderSupport.normalizeBounded(rawHeaderName, 128);
                if (headerName == null) {
                    continue;
                }
                if (forbiddenHeaders.contains(headerName.toLowerCase(Locale.ROOT))) {
                    log.debug("[FEIGN-CONTEXT] 跳过受保护 Hop-by-Hop 传输标头透传: {}", headerName);
                    continue;
                }
                if (hasHeaderIgnoreCaseStatic(template, headerName)) {
                    continue;
                }
                java.util.Enumeration<String> headerValues = currentRequest.getHeaders(headerName);
                if (headerValues == null) {
                    continue;
                }
                List<String> validValues = new ArrayList<>();
                while (headerValues.hasMoreElements()) {
                    String cleanVal = FeignContextHeaderSupport.normalizeBounded(
                            headerValues.nextElement(), FeignContextHeaderSupport.MAX_HEADER_VALUE_LENGTH);
                    if (cleanVal != null) {
                        validValues.add(cleanVal);
                    }
                }
                if (!validValues.isEmpty()) {
                    template.header(headerName, validValues);
                }
            }
        }

        @Nullable
        private static jakarta.servlet.http.HttpServletRequest resolveCurrentServletRequest() {
            try {
                if (org.springframework.web.context.request.RequestContextHolder.getRequestAttributes()
                        instanceof org.springframework.web.context.request.ServletRequestAttributes attrs) {
                    return attrs.getRequest();
                }
            } catch (IllegalStateException | LinkageError ex) {
                log.debug("[FEIGN-CONTEXT] 当前线程无可用 ServletRequestAttributes，跳过白名单头透传: {}", ex.getMessage());
            }
            return null;
        }

        private static boolean hasHeaderIgnoreCaseStatic(RequestTemplate template, String headerName) {
            for (String key : template.headers().keySet()) {
                if (headerName.equalsIgnoreCase(key)) {
                    return true;
                }
            }
            return false;
        }
    }

    private Set<String> buildManagedHeaderSet(String trafficHeaderName, AtengFeignContextProperties contextProps) {
        Set<String> managed = new HashSet<>(16);
        managed.add(FeignHeaderConstants.TRACE_ID.toLowerCase(Locale.ROOT));
        managed.add(FeignHeaderConstants.USER_ID.toLowerCase(Locale.ROOT));
        managed.add(FeignHeaderConstants.TENANT_ID.toLowerCase(Locale.ROOT));
        managed.add(FeignHeaderConstants.IGNORE_TENANT.toLowerCase(Locale.ROOT));
        managed.add(trafficHeaderName.toLowerCase(Locale.ROOT));
        managed.add(FeignHeaderConstants.TRAFFIC_TAG.toLowerCase(Locale.ROOT));
        managed.add(FeignHeaderConstants.TRAFFIC_LANE.toLowerCase(Locale.ROOT));
        managed.add(FeignHeaderConstants.TRAFFIC_RULE.toLowerCase(Locale.ROOT));
        managed.add(FeignHeaderConstants.TX_XID.toLowerCase(Locale.ROOT));
        managed.add(FeignHeaderConstants.SAME_TOKEN.toLowerCase(Locale.ROOT));
        managed.add(FeignHeaderConstants.SA_SAME_TOKEN.toLowerCase(Locale.ROOT));
        managed.add(FeignHeaderConstants.SAME_TOKEN_UPPER.toLowerCase(Locale.ROOT));
        managed.add(FeignHeaderConstants.ACCEPT_LANGUAGE.toLowerCase(Locale.ROOT));
        managed.add(FeignHeaderConstants.ORIGIN_SERVICE.toLowerCase(Locale.ROOT));
        if (contextProps.getPassthroughHeaders() != null) {
            for (String h : contextProps.getPassthroughHeaders()) {
                if (StringUtils.hasText(h)) {
                    String lower = h.trim().toLowerCase(Locale.ROOT);
                    if (!FORBIDDEN_PASSTHROUGH_HEADERS.contains(lower)) {
                        managed.add(lower);
                    }
                }
            }
        }
        return managed;
    }

    private AtengFeignContextProperties resolveContextProperties() {
        return properties != null && properties.getContext() != null
                ? properties.getContext()
                : new AtengFeignContextProperties();
    }

    private String resolveTraceId() {
        return FeignContextHeaderSupport.firstValidMdcValue(
                FeignHeaderConstants.MDC_TRACE_ID,
                FeignHeaderConstants.TRACE_ID
        );
    }

    private boolean hasAnySameTokenHeader(RequestTemplate template) {
        return hasHeaderIgnoreCase(template, FeignHeaderConstants.SAME_TOKEN)
                || hasHeaderIgnoreCase(template, FeignHeaderConstants.SA_SAME_TOKEN)
                || hasHeaderIgnoreCase(template, FeignHeaderConstants.SAME_TOKEN_UPPER);
    }

    private boolean hasHeaderIgnoreCase(RequestTemplate template, String headerName) {
        for (String key : template.headers().keySet()) {
            if (headerName.equalsIgnoreCase(key)) {
                return true;
            }
        }
        return false;
    }

    private void addHeaderIfValid(RequestTemplate template, String headerName, String headerValue, int maxLength) {
        String cleanValue = FeignContextHeaderSupport.normalizeBounded(headerValue, maxLength);
        if (cleanValue == null) {
            return;
        }
        // 如果调用方已在当前请求中显式指定有效同名标头（忽略大小写），则不予覆盖
        if (hasHeaderIgnoreCase(template, headerName)) {
            return;
        }
        template.header(headerName, cleanValue);
    }

    private void sanitizeManagedHeaders(RequestTemplate template, Set<String> managedHeaders) {
        Map<String, Collection<String>> headers = template.headers();
        List<String> keys = new ArrayList<>(headers.keySet());
        for (String key : keys) {
            if (key == null || !managedHeaders.contains(key.toLowerCase(Locale.ROOT))) {
                continue;
            }
            Collection<String> values = headers.get(key);
            if (values == null || values.isEmpty()) {
                continue;
            }
            List<String> validValues = new ArrayList<>(values.size());
            boolean needsRewrite = false;
            for (String val : values) {
                String clean = FeignContextHeaderSupport.normalize(val);
                if (clean != null) {
                    validValues.add(clean);
                    if (!clean.equals(val)) {
                        needsRewrite = true;
                    }
                } else {
                    needsRewrite = true;
                }
            }
            if (needsRewrite) {
                template.removeHeader(key);
                if (!validValues.isEmpty()) {
                    template.header(key, validValues);
                }
            }
        }
    }
}
