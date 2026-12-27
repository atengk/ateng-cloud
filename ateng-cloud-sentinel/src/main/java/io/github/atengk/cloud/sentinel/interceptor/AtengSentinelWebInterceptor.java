package io.github.atengk.cloud.sentinel.interceptor;

import com.alibaba.csp.sentinel.Constants;
import com.alibaba.csp.sentinel.adapter.spring.webmvc_v6x.SentinelWebInterceptor;
import com.alibaba.csp.sentinel.adapter.spring.webmvc_v6x.config.SentinelWebMvcConfig;
import com.alibaba.csp.sentinel.adapter.web.common.UrlCleaner;
import com.alibaba.csp.sentinel.context.ContextUtil;
import com.alibaba.csp.sentinel.util.StringUtil;
import io.github.atengk.cloud.sentinel.properties.AtengSentinelProperties;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.util.StringUtils;
import org.springframework.web.servlet.HandlerMapping;

import java.util.Locale;

/**
 * 增强型 Sentinel Spring WebMVC 拦截器（修复 Sentinel 1.8.8 {@code webmvc_v6x} 上游缺陷）
 *
 * <p>在不改变 Sentinel WebMVC 核心执行模型的前提下，精准修复以下上游问题：
 * <ol>
 *     <li><b>修复 {@code httpMethodSpecify} 失效缺陷</b>：当 {@code SentinelWebMvcConfig#isHttpMethodSpecify()} 为 {@code true} 时，
 *     按 {@code HTTP_METHOD:resourcePath}（如 {@code GET:/orders/{id}}）补齐方法前缀，使同路径不同 HTTP 动词可独立限流；</li>
 *     <li><b>修复 {@code context-path} 击穿白名单缺陷</b>：当 {@link UrlCleaner#clean(String)} 返回空字符串（表示命中 {@code excludePatterns} 放行）时，
 *     立即返回空串而不再无条件拼接 {@code request.getContextPath()}，杜绝产生伪资源并击穿白名单；</li>
 *     <li><b>修复泛化通配匹配（{@code /**} / {@code /*}）</b>：命中通配处理器时回退实际请求路径参与白名单判定与动态 ID 收敛；</li>
 *     <li><b>消除重复清洗与上下文冲突</b>：{@code webContextUnify=false} 时复用单次解析结果避免重复调用 {@link UrlCleaner}，
 *     并防止资源名意外撞车 {@code sentinel_default_context} 引发 {@code ContextNameDefineException}；</li>
 *     <li><b>异常路径上下文确定性清理</b>：捕获 {@code preHandle} 意外非 {@code BlockException} 时兜底清理已进入的 {@link ContextUtil}。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class AtengSentinelWebInterceptor extends SentinelWebInterceptor {

    private static final String RESOLVED_RESOURCE_ATTR = AtengSentinelWebInterceptor.class.getName() + ".RESOLVED_RESOURCE";

    private final SentinelWebMvcConfig webMvcConfig;
    private final AtengSentinelProperties.WebInterceptorProperties interceptorProps;

    public AtengSentinelWebInterceptor(SentinelWebMvcConfig config, AtengSentinelProperties properties) {
        super(config != null ? config : new SentinelWebMvcConfig());
        this.webMvcConfig = config != null ? config : new SentinelWebMvcConfig();
        AtengSentinelProperties safeProps = properties != null ? properties : new AtengSentinelProperties();
        this.interceptorProps = safeProps.getWebInterceptor();
    }

    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) throws Exception {
        boolean hadContextBefore = ContextUtil.getContext() != null;
        try {
            return super.preHandle(request, response, handler);
        } catch (Throwable ex) {
            // 若 preHandle 在进入 ContextUtil 后、返回 true 前意外抛出非 BlockException，确保线程上下文不泄漏
            if (!hadContextBefore && ContextUtil.getContext() != null) {
                ContextUtil.exit();
            }
            if (ex instanceof Exception exception) {
                throw exception;
            }
            throw ex;
        }
    }

    @Override
    protected String getResourceName(HttpServletRequest request) {
        if (request == null) {
            return null;
        }
        Object cached = request.getAttribute(RESOLVED_RESOURCE_ATTR);
        if (cached instanceof String cachedResource) {
            return cachedResource;
        }

        Object resourceNameObject = request.getAttribute(HandlerMapping.BEST_MATCHING_PATTERN_ATTRIBUTE);
        if (!(resourceNameObject instanceof String rawPattern)) {
            return null;
        }

        // 1. 泛化通配匹配（/** 或 /*）时回退实际请求路径，确保白名单放行与动态 ID 清洗生效
        String candidate = resolveWildcardFallback(rawPattern, request);

        // 2. 执行 UrlCleaner 归一化与白名单放行判定
        UrlCleaner urlCleaner = webMvcConfig.getUrlCleaner();
        String resourceName = urlCleaner != null ? urlCleaner.clean(candidate) : candidate;

        // 3. 修复上游 Bug：UrlCleaner 返回空串表示命中白名单放行，严禁再拼接 contextPath 或 HTTP 方法前缀
        if (StringUtil.isEmpty(resourceName)) {
            if (interceptorProps.isFixContextPathExclude()) {
                request.setAttribute(RESOLVED_RESOURCE_ATTR, "");
                return "";
            }
            if (webMvcConfig.isContextPathSpecify() && request.getContextPath() != null) {
                resourceName = request.getContextPath();
            }
            request.setAttribute(RESOLVED_RESOURCE_ATTR, resourceName);
            return resourceName;
        }

        // 4. 仅在非空放行资源上按需拼接 contextPath（按路径段边界判重，防止 "/api" 误判 "/api-v2/orders"）
        if (webMvcConfig.isContextPathSpecify() && StringUtils.hasText(request.getContextPath())) {
            String contextPath = request.getContextPath();
            if (!hasContextPathPrefix(resourceName, contextPath)) {
                resourceName = contextPath + resourceName;
            }
        }

        // 5. 修复上游 Bug：webmvc_v6x 遗漏的 httpMethodSpecify 前缀拼接
        if (interceptorProps.isFixHttpMethodSpecify()
                && webMvcConfig.isHttpMethodSpecify()
                && StringUtils.hasText(request.getMethod())) {
            String methodPrefix = request.getMethod().trim().toUpperCase(Locale.ROOT) + ":";
            if (!resourceName.startsWith(methodPrefix)) {
                resourceName = methodPrefix + resourceName;
            }
        }

        request.setAttribute(RESOLVED_RESOURCE_ATTR, resourceName);
        return resourceName;
    }

    @Override
    protected String getContextName(HttpServletRequest request) {
        if (webMvcConfig.isWebContextUnify()) {
            return super.getContextName(request);
        }
        String resourceName = getResourceName(request);
        if (!StringUtils.hasText(resourceName) || Constants.CONTEXT_DEFAULT_NAME.equals(resourceName)) {
            return SENTINEL_SPRING_WEB_CONTEXT_NAME;
        }
        return resourceName;
    }

    @Override
    public void afterCompletion(
            HttpServletRequest request,
            HttpServletResponse response,
            Object handler,
            Exception ex) throws Exception {
        try {
            super.afterCompletion(request, response, handler, ex);
        } finally {
            if (request != null) {
                request.removeAttribute(RESOLVED_RESOURCE_ATTR);
            }
        }
    }

    private String resolveWildcardFallback(String rawPattern, HttpServletRequest request) {
        String trimmed = rawPattern.trim();
        if (!"/**".equals(trimmed) && !"/*".equals(trimmed)) {
            return trimmed;
        }
        String requestUri = request.getRequestURI();
        if (!StringUtils.hasText(requestUri)) {
            return trimmed;
        }
        String contextPath = request.getContextPath();
        if (StringUtils.hasText(contextPath) && hasContextPathPrefix(requestUri, contextPath)) {
            String stripped = requestUri.substring(contextPath.length());
            return StringUtils.hasText(stripped) ? stripped : "/";
        }
        return requestUri;
    }

    private static boolean hasContextPathPrefix(String path, String contextPath) {
        if (!StringUtils.hasText(path) || !StringUtils.hasText(contextPath)) {
            return false;
        }
        String normalizedCtx = contextPath.endsWith("/") && contextPath.length() > 1
                ? contextPath.substring(0, contextPath.length() - 1)
                : contextPath;
        if ("/".equals(normalizedCtx)) {
            return path.startsWith("/");
        }
        return path.equals(normalizedCtx) || path.startsWith(normalizedCtx + "/");
    }
}
