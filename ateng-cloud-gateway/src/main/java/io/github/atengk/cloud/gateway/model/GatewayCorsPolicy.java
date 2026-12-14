package io.github.atengk.cloud.gateway.model;

import org.springframework.util.StringUtils;

import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * 响应式动态路径级 CORS 策略不可变领域模型
 *
 * <p>配合 {@link io.github.atengk.cloud.gateway.spi.ReactiveCorsOriginProvider} 表达三态边缘决策语义：
 * <ul>
 *     <li>Provider 返回 {@code Mono.empty()}：当前路径不归该解析器管辖，退让后续解析器或静态 {@code globalcors}；</li>
 *     <li>Provider 返回 {@link #deny()} 或空白名单策略：路径受动态 CORS 管辖但拒绝放行，边缘直接 Fail-Closed 403 且不回落 {@code globalcors}；</li>
 *     <li>Provider 返回允许策略（含 {@link #publicReadOnly()} 与精确来源白名单）：按 RFC 6454 规范化比对，硬拦截通配符与凭证并存风险。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-12-14
 */
public final class GatewayCorsPolicy {

    private static final List<String> DEFAULT_ALLOWED_METHODS = List.of(
            "GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "HEAD");
    private static final List<String> PUBLIC_READ_ONLY_METHODS = List.of("GET", "HEAD");
    private static final List<String> DEFAULT_ALLOWED_HEADERS = List.of("*");

    private final boolean denied;
    private final boolean allowAnyOrigin;
    private final Set<String> allowedOrigins;
    private final Set<String> allowedMethods;
    private final List<String> allowedHeaders;
    private final boolean allowAnyHeader;
    private final List<String> exposedHeaders;
    private final boolean allowCredentials;
    private final Duration maxAge;

    private GatewayCorsPolicy(Builder builder) {
        this.denied = builder.denied;
        if (this.denied) {
            this.allowAnyOrigin = false;
            this.allowedOrigins = Collections.emptySet();
            this.allowedMethods = Collections.emptySet();
            this.allowedHeaders = Collections.emptyList();
            this.allowAnyHeader = false;
            this.exposedHeaders = Collections.emptyList();
            this.allowCredentials = false;
            this.maxAge = null;
            return;
        }

        if (builder.allowAnyOrigin && builder.allowCredentials) {
            throw new IllegalArgumentException("CORS 策略严禁同时启用通配来源 (*) 与 allowCredentials=true");
        }
        if (builder.maxAge != null && builder.maxAge.isNegative()) {
            throw new IllegalArgumentException("CORS maxAge 不能为负数: " + builder.maxAge);
        }

        this.allowAnyOrigin = builder.allowAnyOrigin;
        this.allowedOrigins = builder.allowedOrigins.isEmpty()
                ? Collections.emptySet()
                : Collections.unmodifiableSet(new LinkedHashSet<>(builder.allowedOrigins));
        this.allowedMethods = builder.allowedMethods.isEmpty()
                ? Collections.emptySet()
                : Collections.unmodifiableSet(new LinkedHashSet<>(builder.allowedMethods));
        this.allowedHeaders = builder.allowedHeaders.isEmpty()
                ? Collections.emptyList()
                : List.copyOf(builder.allowedHeaders);
        this.allowAnyHeader = this.allowedHeaders.contains("*");
        this.exposedHeaders = builder.exposedHeaders.isEmpty()
                ? Collections.emptyList()
                : List.copyOf(builder.exposedHeaders);
        this.allowCredentials = builder.allowCredentials;
        this.maxAge = builder.maxAge;
    }

    /**
     * 创建显式拒绝策略（路径受动态 CORS 管辖但直接 Fail-Closed 403，绝不退让 {@code globalcors}）
     */
    public static GatewayCorsPolicy deny() {
        Builder builder = new Builder();
        builder.denied = true;
        return new GatewayCorsPolicy(builder);
    }

    /**
     * 创建公开只读无凭证策略（允许任意 Origin 发起 {@code GET}/{@code HEAD} 请求且禁止携带凭证，适配 {@code /.well-known/**}）
     */
    public static GatewayCorsPolicy publicReadOnly() {
        return publicReadOnly(null);
    }

    /**
     * 创建带自定义预检缓存时长的公开只读无凭证策略
     *
     * @param maxAge 预检缓存时长（可为 null）
     * @return 公开只读 {@link GatewayCorsPolicy}
     */
    public static GatewayCorsPolicy publicReadOnly(Duration maxAge) {
        return builder()
                .allowAnyOrigin(true)
                .allowedMethods(PUBLIC_READ_ONLY_METHODS)
                .allowedHeaders(DEFAULT_ALLOWED_HEADERS)
                .allowCredentials(false)
                .maxAge(maxAge)
                .build();
    }

    /**
     * 创建允许单个规范化来源的策略
     *
     * @param origin 允许的跨站来源（如 {@code https://spa.example.com}）
     * @return {@link GatewayCorsPolicy}
     */
    public static GatewayCorsPolicy allowOrigin(String origin) {
        return builder().allowedOrigin(origin).build();
    }

    /**
     * 创建允许一组规范化来源的策略（集合为空时生成空白名单拒止策略，命中即 403 且不退让）
     *
     * @param origins 允许的跨站来源集合
     * @return {@link GatewayCorsPolicy}
     */
    public static GatewayCorsPolicy allowOrigins(Collection<String> origins) {
        return builder().allowedOrigins(origins).build();
    }

    public static Builder builder() {
        return new Builder();
    }

    /**
     * 按 RFC 6454 对入站 {@code Origin} 请求头执行严格安全校验与规范化
     *
     * <p>拒绝 {@code null} 字符串、空值、控制符/空白（含 CRLF）、非 {@code http/https} 协议、
     * 含用户信息/路径/Query/Fragment 的畸形 URI；并忽略 scheme/host 大小写、默认端口（80/443）与单尾斜杠。</p>
     *
     * @param rawOrigin 原始入站 {@code Origin} 标头值
     * @return 规范化后的 {@code scheme://host[:port]} 字符串，非法时返回 {@code null}
     */
    public static String normalizeOrigin(String rawOrigin) {
        if (rawOrigin == null || rawOrigin.isEmpty()) {
            return null;
        }
        for (int i = 0; i < rawOrigin.length(); i++) {
            char ch = rawOrigin.charAt(i);
            if (ch <= 0x20 || ch == 0x7F) {
                return null;
            }
        }
        if ("null".equalsIgnoreCase(rawOrigin)) {
            return null;
        }
        URI uri;
        try {
            uri = URI.create(rawOrigin);
        } catch (IllegalArgumentException ex) {
            return null;
        }

        String rawScheme = uri.getScheme();
        if (rawScheme == null) {
            return null;
        }
        String scheme = rawScheme.toLowerCase(Locale.ROOT);
        if (!"http".equals(scheme) && !"https".equals(scheme)) {
            return null;
        }
        if (uri.getRawUserInfo() != null || uri.getRawQuery() != null || uri.getRawFragment() != null) {
            return null;
        }
        String rawPath = uri.getRawPath();
        if (rawPath != null && !rawPath.isEmpty() && !"/".equals(rawPath)) {
            return null;
        }

        String host = uri.getHost();
        if (!StringUtils.hasText(host)) {
            return null;
        }
        int port = uri.getPort();
        if (port == 0 || port < -1 || port > 65535) {
            return null;
        }

        int effectivePort = (("http".equals(scheme) && port == 80) || ("https".equals(scheme) && port == 443))
                ? -1
                : port;
        String lowerHost = host.toLowerCase(Locale.ROOT);
        return effectivePort > 0
                ? scheme + "://" + lowerHost + ":" + effectivePort
                : scheme + "://" + lowerHost;
    }

    /**
     * 对配置中声明的来源执行先 trim 后规范化
     *
     * @param rawOrigin 配置声明的来源字符串
     * @return 规范化来源，非法或空白时返回 {@code null}
     */
    public static String normalizeConfiguredOrigin(String rawOrigin) {
        if (!StringUtils.hasText(rawOrigin)) {
            return null;
        }
        return normalizeOrigin(rawOrigin.trim());
    }

    public boolean isDenied() {
        return denied;
    }

    public boolean isAllowAnyOrigin() {
        return allowAnyOrigin;
    }

    public Set<String> getAllowedOrigins() {
        return allowedOrigins;
    }

    public Set<String> getAllowedMethods() {
        return allowedMethods;
    }

    public List<String> getAllowedHeaders() {
        return allowedHeaders;
    }

    public boolean isAllowAnyHeader() {
        return !denied && allowAnyHeader;
    }

    public List<String> getExposedHeaders() {
        return exposedHeaders;
    }

    public boolean isAllowCredentials() {
        return allowCredentials;
    }

    public Duration getMaxAge() {
        return maxAge;
    }

    /**
     * 判断已规范化的入站来源是否获得当前策略授权
     */
    public boolean isOriginAllowed(String normalizedOrigin) {
        if (denied || normalizedOrigin == null) {
            return false;
        }
        if (allowAnyOrigin) {
            return true;
        }
        return allowedOrigins.contains(normalizedOrigin);
    }

    /**
     * 判断请求方法或预检目标方法是否获得当前策略授权
     */
    public boolean isMethodAllowed(String method) {
        if (denied || !StringUtils.hasText(method)) {
            return false;
        }
        String upper = method.trim().toUpperCase(Locale.ROOT);
        return allowedMethods.contains("*") || allowedMethods.contains(upper);
    }

    /**
     * 判断单个预检请求头是否获得当前策略授权（大小写不敏感）
     */
    public boolean isHeaderAllowed(String headerName) {
        if (denied || !StringUtils.hasText(headerName)) {
            return false;
        }
        if (allowAnyHeader) {
            return true;
        }
        String trimmed = headerName.trim();
        for (String allowed : allowedHeaders) {
            if (allowed.equalsIgnoreCase(trimmed)) {
                return true;
            }
        }
        return false;
    }

    /**
     * {@link GatewayCorsPolicy} 链式构建器
     */
    public static final class Builder {

        private boolean denied = false;
        private boolean allowAnyOrigin = false;
        private final Set<String> allowedOrigins = new LinkedHashSet<>();
        private final Set<String> allowedMethods = new LinkedHashSet<>(DEFAULT_ALLOWED_METHODS);
        private final List<String> allowedHeaders = new ArrayList<>(DEFAULT_ALLOWED_HEADERS);
        private final List<String> exposedHeaders = new ArrayList<>();
        private boolean allowCredentials = false;
        private Duration maxAge;

        private Builder() {
        }

        public Builder allowAnyOrigin(boolean allowAnyOrigin) {
            this.allowAnyOrigin = allowAnyOrigin;
            return this;
        }

        public Builder allowedOrigin(String origin) {
            if (!StringUtils.hasText(origin)) {
                return this;
            }
            String trimmed = origin.trim();
            if ("*".equals(trimmed)) {
                this.allowAnyOrigin = true;
                return this;
            }
            String normalized = normalizeOrigin(trimmed);
            if (normalized == null) {
                throw new IllegalArgumentException("非法 CORS Origin 配置: " + origin);
            }
            this.allowedOrigins.add(normalized);
            return this;
        }

        public Builder allowedOrigins(Collection<String> origins) {
            if (origins != null) {
                for (String origin : origins) {
                    allowedOrigin(origin);
                }
            }
            return this;
        }

        public Builder allowedMethods(Collection<String> methods) {
            this.allowedMethods.clear();
            if (methods != null) {
                for (String method : methods) {
                    if (StringUtils.hasText(method)) {
                        this.allowedMethods.add(method.trim().toUpperCase(Locale.ROOT));
                    }
                }
            }
            return this;
        }

        public Builder allowedHeaders(Collection<String> headers) {
            this.allowedHeaders.clear();
            if (headers != null) {
                Map<String, String> dedup = new LinkedHashMap<>();
                for (String header : headers) {
                    if (StringUtils.hasText(header)) {
                        String trimmed = header.trim();
                        dedup.putIfAbsent(trimmed.toLowerCase(Locale.ROOT), trimmed);
                    }
                }
                this.allowedHeaders.addAll(dedup.values());
            }
            return this;
        }

        public Builder exposedHeaders(Collection<String> headers) {
            this.exposedHeaders.clear();
            if (headers != null) {
                Map<String, String> dedup = new LinkedHashMap<>();
                for (String header : headers) {
                    if (StringUtils.hasText(header)) {
                        String trimmed = header.trim();
                        if (!"*".equals(trimmed)) {
                            dedup.putIfAbsent(trimmed.toLowerCase(Locale.ROOT), trimmed);
                        }
                    }
                }
                this.exposedHeaders.addAll(dedup.values());
            }
            return this;
        }

        public Builder allowCredentials(boolean allowCredentials) {
            this.allowCredentials = allowCredentials;
            return this;
        }

        public Builder maxAge(Duration maxAge) {
            this.maxAge = maxAge;
            return this;
        }

        public GatewayCorsPolicy build() {
            return new GatewayCorsPolicy(this);
        }
    }
}
