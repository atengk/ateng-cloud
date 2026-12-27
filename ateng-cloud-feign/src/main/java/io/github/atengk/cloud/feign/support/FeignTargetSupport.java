package io.github.atengk.cloud.feign.support;

import feign.RequestTemplate;
import feign.Response;
import feign.Target;
import io.github.atengk.cloud.feign.properties.AtengFeignClientProperties;
import io.github.atengk.cloud.feign.properties.AtengFeignProperties;
import org.springframework.cloud.openfeign.FeignClient;
import org.springframework.core.annotation.AnnotatedElementUtils;
import org.springframework.util.StringUtils;
import org.springframework.util.unit.DataSize;

import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;

/**
 * Feign 客户端目标标识解析与隔离配置查找支持类
 * <p>
 * 统一规范全组件（配置同步、自适应解码、错误解码、防雪崩重试、上下文隔离、压缩与慢调用）的客户端名称解析优先级：
 * 1. 优先读取容器启动期解析登记的 {@code contextId}（彻底解决 {@code @FeignClient(contextId = "${...}")} 占位符运行时丢失问题）；
 * 2. 其次读取显式 {@link FeignClient#contextId()}、{@link FeignClient#value()} / {@link FeignClient#name()}；
 * 3. 最后回退至 Feign 运行时目标名 {@link Target#name()}。
 * </p>
 *
 * @author Ateng
 * @since 2026-11-12
 */
public final class FeignTargetSupport {

    /**
     * 默认响应报文大小硬防爆阈值（10MB）
     */
    public static final long DEFAULT_MAX_RESPONSE_SIZE_BYTES = 10 * 1024 * 1024L;

    /**
     * 默认错误响应体有界截断上限（1MB）
     */
    public static final long DEFAULT_MAX_ERROR_BODY_SIZE_BYTES = 1024 * 1024L;

    /**
     * 默认慢调用告警阈值（2s）
     */
    public static final Duration DEFAULT_SLOW_CALL_THRESHOLD = Duration.ofSeconds(2);

    /**
     * 运行期占位符解析后的 Feign 客户端身份注册表（接口 Class -> 解析后的 contextId / name / url）
     */
    private static final Map<Class<?>, ResolvedClientIdentity> RESOLVED_CLIENT_REGISTRY = new ConcurrentHashMap<>();

    private FeignTargetSupport() {
    }

    /**
     * 登记 Spring 容器已解析完成的 {@code @FeignClient} 身份元数据（由 {@code FeignClientFactoryBean} 同步阶段调用）
     *
     * @param targetType        Feign 客户端接口类型
     * @param resolvedContextId 已解析的 contextId
     * @param resolvedName      已解析的服务 name
     * @param resolvedUrl       已解析的直连 URL（走服务发现时可为空）
     */
    public static void registerResolvedClientIdentity(Class<?> targetType,
                                                      String resolvedContextId,
                                                      String resolvedName,
                                                      String resolvedUrl) {
        if (targetType == null) {
            return;
        }
        String cleanContextId = normalizeResolvedName(resolvedContextId);
        String cleanName = normalizeResolvedName(resolvedName);
        String cleanUrl = StringUtils.hasText(resolvedUrl) ? resolvedUrl.trim() : null;
        if (cleanContextId != null || cleanName != null || cleanUrl != null) {
            RESOLVED_CLIENT_REGISTRY.put(targetType, new ResolvedClientIdentity(
                    targetType, cleanContextId, cleanName, cleanUrl));
        }
    }

    /**
     * 获取已登记的 Feign 客户端身份元数据只读快照（供运维诊断端点使用）
     *
     * @return 接口类型到已解析客户端身份的只读映射
     */
    public static Map<Class<?>, ResolvedClientIdentity> getRegisteredClientsSnapshot() {
        return Collections.unmodifiableMap(new LinkedHashMap<>(RESOLVED_CLIENT_REGISTRY));
    }

    /**
     * 清理客户端身份缓存（供单元测试隔离使用）
     */
    public static void clearRegisteredClients() {
        RESOLVED_CLIENT_REGISTRY.clear();
    }

    /**
     * 从 Feign HTTP 响应关联的请求上下文解析有序候选客户端名称列表
     *
     * @param response Feign 响应对象
     * @return 按优先级排序且去重的候选名称列表（可能为空列表）
     */
    public static List<String> resolveCandidateNames(Response response) {
        if (response == null || response.request() == null) {
            return Collections.emptyList();
        }
        return resolveCandidateNames(response.request().requestTemplate());
    }

    /**
     * 从 Feign 请求模板解析有序候选客户端名称列表
     *
     * @param template Feign 请求模板
     * @return 按优先级排序且去重的候选名称列表（可能为空列表）
     */
    public static List<String> resolveCandidateNames(RequestTemplate template) {
        if (template == null) {
            return Collections.emptyList();
        }
        Target<?> target = template.feignTarget();
        Class<?> targetType = resolveTargetType(template);
        String targetName = target != null ? target.name() : null;
        return resolveCandidateNames(targetType, null, targetName);
    }

    /**
     * 综合目标接口类型、显式上下文 ID、容器已解析占位符缓存与运行时目标名称，构建有序去重的候选客户端名称列表
     *
     * @param targetType        Feign 客户端接口类型
     * @param explicitContextId 显式传入的 contextId（如来自 FeignClientFactoryBean）
     * @param targetName        Feign 运行时目标名称
     * @return 不可变且按优先级排序的候选名称列表
     */
    public static List<String> resolveCandidateNames(Class<?> targetType, String explicitContextId, String targetName) {
        Set<String> candidates = new LinkedHashSet<>(4);
        addIfResolved(candidates, explicitContextId);

        if (targetType != null) {
            ResolvedClientIdentity registered = RESOLVED_CLIENT_REGISTRY.get(targetType);
            if (registered != null) {
                addIfResolved(candidates, registered.contextId());
            }
            FeignClient feignClient = AnnotatedElementUtils.findMergedAnnotation(targetType, FeignClient.class);
            if (feignClient != null) {
                addIfResolved(candidates, feignClient.contextId());
                addIfResolved(candidates, feignClient.value());
                addIfResolved(candidates, feignClient.name());
            }
            if (registered != null) {
                addIfResolved(candidates, registered.name());
            }
        }

        addIfResolved(candidates, targetName);
        return candidates.isEmpty() ? Collections.emptyList() : List.copyOf(candidates);
    }

    /**
     * 从有序候选客户端名称列表中提取最高优先级的主客户端名称
     *
     * @param candidateNames 有序候选名称列表
     * @return 主客户端名称，列表为空则返回 null
     */
    public static String resolvePrimaryClientName(List<String> candidateNames) {
        return candidateNames == null || candidateNames.isEmpty() ? null : candidateNames.get(0);
    }

    /**
     * 按候选名称优先级顺序查找单客户端独立配置属性
     *
     * @param properties     全局 Feign 配置属性
     * @param candidateNames 有序候选名称列表
     * @param extractor      单客户端配置字段提取函数
     * @param <T>            目标配置值类型
     * @return 首个非空的配置值，全部未命中则返回 null
     */
    public static <T> T resolveClientSetting(AtengFeignProperties properties,
                                             List<String> candidateNames,
                                             Function<AtengFeignClientProperties, T> extractor) {
        if (properties == null || properties.getClients() == null
                || candidateNames == null || candidateNames.isEmpty() || extractor == null) {
            return null;
        }
        Map<String, AtengFeignClientProperties> clients = properties.getClients();
        for (String candidate : candidateNames) {
            AtengFeignClientProperties clientProps = clients.get(candidate);
            if (clientProps != null) {
                T value = extractor.apply(clientProps);
                if (value != null) {
                    return value;
                }
            }
        }
        return null;
    }

    /**
     * 解析自适应契约解包开关状态（按候选优先级匹配单客户端覆盖与排除名单，最后回退全局开关）
     *
     * @param properties     全局 Feign 配置属性
     * @param candidateNames 有序候选名称列表
     * @return true 表示启用自适应解包，false 表示禁用
     */
    public static boolean resolveClientAdaptiveUnwrap(AtengFeignProperties properties, List<String> candidateNames) {
        if (properties == null) {
            return false;
        }
        List<String> excludeClients = properties.getAdaptiveUnwrap() != null
                && properties.getAdaptiveUnwrap().getExcludeClients() != null
                ? properties.getAdaptiveUnwrap().getExcludeClients()
                : Collections.emptyList();
        Map<String, AtengFeignClientProperties> clients = properties.getClients();

        if (candidateNames != null) {
            for (String candidate : candidateNames) {
                if (clients != null) {
                    AtengFeignClientProperties clientProps = clients.get(candidate);
                    if (clientProps != null && clientProps.getAdaptiveUnwrap() != null) {
                        return clientProps.getAdaptiveUnwrap();
                    }
                }
                if (excludeClients.contains(candidate)) {
                    return false;
                }
            }
        }

        return properties.getAdaptiveUnwrap() != null && properties.getAdaptiveUnwrap().isEnabled();
    }

    /**
     * 解析当前客户端是否允许出站注入内部上下文（按候选优先级匹配单客户端覆盖、{@code context.exclude-clients} 排除清单，最后回退全局开关）
     *
     * @param properties     全局 Feign 配置属性
     * @param candidateNames 有序候选名称列表
     * @return true 表示允许透传内部上下文，false 表示豁免（防外部三方 API 泄露内部上下文）
     */
    public static boolean resolveClientPropagateContext(AtengFeignProperties properties, List<String> candidateNames) {
        if (properties == null || properties.getContext() == null) {
            return true;
        }
        if (!properties.getContext().isEnabled()) {
            return false;
        }
        List<String> excludeClients = properties.getContext().getExcludeClients() != null
                ? properties.getContext().getExcludeClients()
                : Collections.emptyList();
        Map<String, AtengFeignClientProperties> clients = properties.getClients();

        if (candidateNames != null) {
            for (String candidate : candidateNames) {
                if (clients != null) {
                    AtengFeignClientProperties clientProps = clients.get(candidate);
                    if (clientProps != null && clientProps.getPropagateContext() != null) {
                        return clientProps.getPropagateContext();
                    }
                }
                if (excludeClients.contains(candidate)) {
                    return false;
                }
            }
        }
        return true;
    }

    /**
     * 解析当前客户端是否允许出站注入内网 {@code Same-Token} 凭据
     *
     * @param properties     全局 Feign 配置属性
     * @param candidateNames 有序候选名称列表
     * @return true 表示允许注入 Same-Token，false 表示禁止（防止内网零信任凭据外泄给第三方服务）
     */
    public static boolean resolveClientPropagateSameToken(AtengFeignProperties properties, List<String> candidateNames) {
        if (properties == null || properties.getContext() == null) {
            return true;
        }
        if (!properties.getContext().isEnabled()) {
            return false;
        }
        List<String> excludeClients = properties.getContext().getExcludeClients() != null
                ? properties.getContext().getExcludeClients()
                : Collections.emptyList();
        Map<String, AtengFeignClientProperties> clients = properties.getClients();

        // 严格遵循 contextId > name > Target#name 逐级裁决，防止低优先级服务名覆盖高优先级 contextId 排除清单
        if (candidateNames != null) {
            for (String candidate : candidateNames) {
                if (clients != null) {
                    AtengFeignClientProperties clientProps = clients.get(candidate);
                    if (clientProps != null) {
                        if (clientProps.getPropagateSameToken() != null) {
                            return clientProps.getPropagateSameToken();
                        }
                        if (clientProps.getPropagateContext() != null) {
                            return clientProps.getPropagateContext();
                        }
                    }
                }
                if (excludeClients.contains(candidate)) {
                    return false;
                }
            }
        }
        return true;
    }

    /**
     * 解析当前客户端是否允许自动跟随 HTTP 3xx 重定向（单 Client 覆盖优先，未配继承全局默认 {@code false}）
     *
     * @param properties     全局 Feign 配置属性
     * @param candidateNames 有序候选名称列表
     * @return true 表示允许跟随重定向，false 表示禁止
     */
    public static boolean resolveClientFollowRedirects(AtengFeignProperties properties, List<String> candidateNames) {
        Boolean clientOverride = resolveClientSetting(properties, candidateNames, AtengFeignClientProperties::getFollowRedirects);
        if (clientOverride != null) {
            return clientOverride;
        }
        return properties != null
                && properties.getHttpclient() != null
                && properties.getHttpclient().isFollowRedirects();
    }

    /**
     * 解析当前客户端是否启用出站请求体 GZIP 压缩（单 Client 覆盖优先，未配回退全局 {@code compression.request-enabled}）
     *
     * @param properties     全局 Feign 配置属性
     * @param candidateNames 有序候选名称列表
     * @return true 表示启用请求体压缩，false 表示禁用
     */
    public static boolean resolveClientRequestCompression(AtengFeignProperties properties, List<String> candidateNames) {
        Boolean clientOverride = resolveClientSetting(properties, candidateNames, AtengFeignClientProperties::getRequestCompression);
        if (clientOverride != null) {
            return clientOverride;
        }
        return properties != null
                && properties.getCompression() != null
                && properties.getCompression().isRequestEnabled();
    }

    /**
     * 解析响应报文大小硬防爆上限（按候选优先级匹配单客户端 maxResponseSize，未配置回退全局 payload.maxResponseSize）
     *
     * @param properties     全局 Feign 配置属性
     * @param candidateNames 有序候选名称列表
     * @return 允许的最大响应字节数
     * @throws IllegalArgumentException 当显式配置的阈值小于或等于 0 时抛出
     */
    public static long resolveMaxResponseSizeBytes(AtengFeignProperties properties, List<String> candidateNames) {
        DataSize clientSize = resolveClientSetting(properties, candidateNames, AtengFeignClientProperties::getMaxResponseSize);
        DataSize effectiveSize = clientSize != null
                ? clientSize
                : (properties != null && properties.getPayload() != null ? properties.getPayload().getMaxResponseSize() : null);
        if (effectiveSize != null) {
            long bytes = effectiveSize.toBytes();
            if (bytes <= 0) {
                throw new IllegalArgumentException("Feign max-response-size 必须大于 0 字节，当前配置: " + effectiveSize);
            }
            return bytes;
        }
        return DEFAULT_MAX_RESPONSE_SIZE_BYTES;
    }

    /**
     * 解析错误响应体有界截断读取上限，实际生效值为 {@code min(maxErrorBodySize, maxResponseSize)}
     *
     * @param properties     全局 Feign 配置属性
     * @param candidateNames 有序候选名称列表
     * @return 错误响应体允许读取的最大字节数
     * @throws IllegalArgumentException 当显式配置的 {@code max-error-body-size} 小于或等于 0 时抛出
     */
    public static long resolveMaxErrorBodySizeBytes(AtengFeignProperties properties, List<String> candidateNames) {
        long maxResponseBytes = resolveMaxResponseSizeBytes(properties, candidateNames);
        DataSize errorSize = properties != null && properties.getPayload() != null
                ? properties.getPayload().getMaxErrorBodySize()
                : null;
        long errorBytes = DEFAULT_MAX_ERROR_BODY_SIZE_BYTES;
        if (errorSize != null) {
            errorBytes = errorSize.toBytes();
            if (errorBytes <= 0) {
                throw new IllegalArgumentException("Feign max-error-body-size 必须大于 0 字节，当前配置: " + errorSize);
            }
        }
        return Math.min(errorBytes, maxResponseBytes);
    }

    /**
     * 解析当前客户端有效慢调用告警阈值（按候选优先级匹配单客户端 slowCallThreshold，未配置回退全局 slowCallThreshold）
     *
     * @param properties     全局 Feign 配置属性
     * @param candidateNames 有序候选名称列表
     * @return 生效的慢调用阈值（为 null、0 或负数时表示关闭）
     */
    public static Duration resolveSlowCallThreshold(AtengFeignProperties properties, List<String> candidateNames) {
        Duration clientThreshold = resolveClientSetting(properties, candidateNames, AtengFeignClientProperties::getSlowCallThreshold);
        if (clientThreshold != null) {
            return clientThreshold;
        }
        if (properties != null) {
            return properties.getSlowCallThreshold();
        }
        return DEFAULT_SLOW_CALL_THRESHOLD;
    }

    /**
     * 解析响应关联的接口类型（优先读取方法元数据，其次回退 Target 类型）
     *
     * @param template Feign 请求模板
     * @return 接口 Class，无法提取则返回 null
     */
    public static Class<?> resolveTargetType(RequestTemplate template) {
        if (template == null) {
            return null;
        }
        if (template.methodMetadata() != null && template.methodMetadata().targetType() != null) {
            return template.methodMetadata().targetType();
        }
        if (template.feignTarget() != null) {
            return template.feignTarget().type();
        }
        return null;
    }

    private static void addIfResolved(Set<String> candidates, String rawName) {
        String normalized = normalizeResolvedName(rawName);
        if (normalized != null) {
            candidates.add(normalized);
        }
    }

    private static String normalizeResolvedName(String rawName) {
        if (!StringUtils.hasText(rawName)) {
            return null;
        }
        String trimmed = rawName.trim();
        // 跳过未解析的占位符表达式（如 ${service.name}），交由后续已解析的缓存或 targetName 兜底
        if (trimmed.contains("${") && trimmed.contains("}")) {
            return null;
        }
        return trimmed;
    }

    /**
     * Spring 容器完成占位符解析后登记的客户端身份快照
     *
     * @param clientType Feign 接口类型
     * @param contextId  已解析的 contextId
     * @param name       已解析的服务名
     * @param url        已解析的直连 URL（走服务发现时为 null）
     */
    public record ResolvedClientIdentity(Class<?> clientType, String contextId, String name, String url) {
    }
}
