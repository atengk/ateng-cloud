package io.github.atengk.cloud.gateway.model;

import org.springframework.lang.Nullable;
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

    /**
     * 不可绕过的永久危险或非安全上下文协议黑名单（全小写）
     *
     * <p>涵盖脚本执行、本地文件/伪协议、非浏览器 Origin 协议以及远程命名/SSRF 高危协议；
     * 即使误配置进 {@code allowedCustomSchemes}，仍强制拒绝放行。</p>
     */
    private static final Set<String> PERMANENTLY_FORBIDDEN_SCHEMES = Set.of(
            "javascript", "data", "file", "blob", "vbscript", "about", "mailto",
            "filesystem", "view-source", "jar",
            "ftp", "ftps", "ws", "wss",
            "tel", "sms", "urn",
            "jndi", "ldap", "ldaps", "rmi", "gopher", "dict"
    );

    private final boolean denied;
    private final boolean allowAnyOrigin;
    private final Set<String> allowedCustomSchemes;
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
            this.allowedCustomSchemes = Collections.emptySet();
            this.allowedOrigins = Collections.emptySet();
            this.allowedMethods = Collections.emptySet();
            this.allowedHeaders = Collections.emptyList();
            this.allowAnyHeader = false;
            this.exposedHeaders = Collections.emptyList();
            this.allowCredentials = false;
            this.maxAge = null;
            return;
        }

        if (builder.maxAge != null && builder.maxAge.isNegative()) {
            throw new IllegalArgumentException("CORS maxAge 不能为负数: " + builder.maxAge);
        }

        // 1. 清洗自定义协议白名单（剔除控制符、非法语法、内置 http/https 与永久黑名单）
        Set<String> sanitizedCustomSchemes = sanitizeAllowedCustomSchemes(builder.rawAllowedCustomSchemes);

        // 2. 延迟至 build() 统一规范化允许来源，彻底解耦 Builder 链式调用顺序
        boolean resolvedAllowAnyOrigin = builder.allowAnyOrigin;
        Set<String> resolvedOrigins = new LinkedHashSet<>();
        for (String origin : builder.rawAllowedOrigins) {
            if (!StringUtils.hasText(origin)) {
                continue;
            }
            if (containsControlChar(origin)) {
                throw new IllegalArgumentException("非法 CORS Origin 配置: " + origin);
            }
            String trimmed = origin.trim();
            if ("*".equals(trimmed)) {
                resolvedAllowAnyOrigin = true;
                continue;
            }
            String normalized = normalizeOrigin(trimmed, sanitizedCustomSchemes);
            if (normalized == null) {
                throw new IllegalArgumentException("非法 CORS Origin 配置: " + origin);
            }
            resolvedOrigins.add(normalized);
        }

        if (resolvedAllowAnyOrigin && builder.allowCredentials) {
            throw new IllegalArgumentException("CORS 策略严禁同时启用通配来源 (*) 与 allowCredentials=true");
        }

        this.allowAnyOrigin = resolvedAllowAnyOrigin;
        this.allowedCustomSchemes = sanitizedCustomSchemes;
        this.allowedOrigins = resolvedOrigins.isEmpty()
                ? Collections.emptySet()
                : Collections.unmodifiableSet(resolvedOrigins);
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
     * 创建允许单个规范化来源的策略（支持显式 Opt-in 自定义协议）
     *
     * @param origin               允许的跨站来源（如 {@code tauri://localhost}）
     * @param allowedCustomSchemes 允许的自定义 Origin 协议白名单（可为 null 或空）
     * @return {@link GatewayCorsPolicy}
     */
    public static GatewayCorsPolicy allowOrigin(String origin, @Nullable Collection<String> allowedCustomSchemes) {
        return builder()
                .allowedCustomSchemes(allowedCustomSchemes)
                .allowedOrigin(origin)
                .build();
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

    /**
     * 创建允许一组规范化来源的策略（支持显式 Opt-in 自定义协议）
     *
     * @param origins              允许的跨站来源集合
     * @param allowedCustomSchemes 允许的自定义 Origin 协议白名单（可为 null 或空）
     * @return {@link GatewayCorsPolicy}
     */
    public static GatewayCorsPolicy allowOrigins(Collection<String> origins,
                                                 @Nullable Collection<String> allowedCustomSchemes) {
        return builder()
                .allowedCustomSchemes(allowedCustomSchemes)
                .allowedOrigins(origins)
                .build();
    }

    public static Builder builder() {
        return new Builder();
    }

    /**
     * 返回不可绕过的永久危险或非安全上下文协议黑名单（只读不可变集合，全小写）
     */
    public static Set<String> getPermanentlyForbiddenSchemes() {
        return PERMANENTLY_FORBIDDEN_SCHEMES;
    }

    /**
     * 判断给定协议名是否命中永久危险协议黑名单（大小写不敏感）
     *
     * @param scheme 待判定协议名
     * @return 命中永久黑名单返回 {@code true}
     */
    public static boolean isForbiddenScheme(@Nullable String scheme) {
        if (!StringUtils.hasText(scheme)) {
            return false;
        }
        return PERMANENTLY_FORBIDDEN_SCHEMES.contains(scheme.trim().toLowerCase(Locale.ROOT));
    }

    /**
     * 按 RFC 3986 §3.1 校验纯协议名语法：{@code ALPHA *( ALPHA / DIGIT / "+" / "-" / "." )}
     *
     * <p>严禁包含空白、控制字符、{@code ://}、{@code :} 或通配符 {@code *}。</p>
     *
     * @param scheme 纯协议名（不含前后空白）
     * @return 语法合法返回 {@code true}
     */
    public static boolean isValidSchemeSyntax(@Nullable String scheme) {
        if (scheme == null || scheme.isEmpty()) {
            return false;
        }
        if (!isAsciiAlpha(scheme.charAt(0))) {
            return false;
        }
        for (int i = 1; i < scheme.length(); i++) {
            char c = scheme.charAt(i);
            if (!isAsciiAlpha(c) && !isAsciiDigit(c) && c != '+' && c != '-' && c != '.') {
                return false;
            }
        }
        return true;
    }

    /**
     * 按 RFC 6454 对入站 {@code Origin} 请求头执行严格安全校验与规范化（默认仅允许 {@code http}/{@code https}）
     *
     * <p>拒绝 {@code null} 字符串、空值、控制符/空白（含 CRLF）、非 {@code http/https} 协议、
     * 含用户信息/路径/Query/Fragment 的畸形 URI；并忽略 scheme/host 大小写、默认端口（80/443）与单尾斜杠。</p>
     *
     * @param rawOrigin 原始入站 {@code Origin} 标头值
     * @return 规范化后的 {@code scheme://host[:port]} 字符串，非法时返回 {@code null}
     */
    public static String normalizeOrigin(String rawOrigin) {
        return normalizeOrigin(rawOrigin, null);
    }

    /**
     * 按 RFC 6454 对入站 {@code Origin} 请求头执行严格安全校验与规范化（支持 Opt-in 自定义协议）
     *
     * <p>除内置 {@code http}/{@code https} 外，仅当小写协议名满足 RFC 3986 语法、命中 {@code allowedCustomSchemes}
     * 且未命中永久危险协议黑名单时才予放行；自定义协议无标准默认端口，显式声明的 {@code :80}/{@code :443} 原样保留。</p>
     *
     * @param rawOrigin            原始入站 {@code Origin} 标头值
     * @param allowedCustomSchemes 允许的自定义协议白名单（可为 null 或空，默认仅放行 {@code http}/{@code https}）
     * @return 规范化后的 {@code scheme://host[:port]} 字符串，非法或未授权时返回 {@code null}
     */
    public static String normalizeOrigin(String rawOrigin, @Nullable Collection<String> allowedCustomSchemes) {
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
            if (!isSchemeAllowedByCustomList(scheme, allowedCustomSchemes)) {
                return null;
            }
        }
        if (uri.getRawUserInfo() != null || uri.getRawQuery() != null || uri.getRawFragment() != null) {
            return null;
        }
        String rawPath = uri.getRawPath();
        if (rawPath != null && !rawPath.isEmpty() && !"/".equals(rawPath)) {
            return null;
        }

        String host = uri.getHost();
        if (!StringUtils.hasText(host) || isDegenerateDotHost(host)) {
            return null;
        }
        int port = uri.getPort();
        if (port == 0 || port < -1 || port > 65535) {
            return null;
        }

        // 仅 http:80 与 https:443 折叠默认端口；自定义协议无标准默认端口，显式端口一律保留
        int effectivePort = (("http".equals(scheme) && port == 80) || ("https".equals(scheme) && port == 443))
                ? -1
                : port;
        String lowerHost = host.toLowerCase(Locale.ROOT);
        return effectivePort > 0
                ? scheme + "://" + lowerHost + ":" + effectivePort
                : scheme + "://" + lowerHost;
    }

    /**
     * 对配置中声明的来源执行先 trim 后规范化（默认仅允许 {@code http}/{@code https}）
     *
     * @param rawOrigin 配置声明的来源字符串
     * @return 规范化来源，非法或空白时返回 {@code null}
     */
    public static String normalizeConfiguredOrigin(String rawOrigin) {
        return normalizeConfiguredOrigin(rawOrigin, null);
    }

    /**
     * 对配置中声明的来源执行安全去空白与规范化（支持 Opt-in 自定义协议）
     *
     * @param rawOrigin            配置声明的来源字符串
     * @param allowedCustomSchemes 允许的自定义协议白名单（可为 null 或空）
     * @return 规范化来源，非法、含控制字符或空白时返回 {@code null}
     */
    public static String normalizeConfiguredOrigin(String rawOrigin, @Nullable Collection<String> allowedCustomSchemes) {
        if (!StringUtils.hasText(rawOrigin) || containsControlChar(rawOrigin)) {
            return null;
        }
        return normalizeOrigin(rawOrigin.trim(), allowedCustomSchemes);
    }

    private static boolean isSchemeAllowedByCustomList(String lowerScheme,
                                                       @Nullable Collection<String> allowedCustomSchemes) {
        if (PERMANENTLY_FORBIDDEN_SCHEMES.contains(lowerScheme) || !isValidSchemeSyntax(lowerScheme)) {
            return false;
        }
        if (allowedCustomSchemes == null || allowedCustomSchemes.isEmpty()) {
            return false;
        }
        for (String candidate : allowedCustomSchemes) {
            if (candidate == null || containsControlChar(candidate)) {
                continue;
            }
            String trimmed = candidate.trim();
            if (!trimmed.isEmpty() && lowerScheme.equalsIgnoreCase(trimmed)) {
                return true;
            }
        }
        return false;
    }

    private static Set<String> sanitizeAllowedCustomSchemes(@Nullable Collection<String> rawSchemes) {
        if (rawSchemes == null || rawSchemes.isEmpty()) {
            return Collections.emptySet();
        }
        Set<String> sanitized = new LinkedHashSet<>();
        for (String rawScheme : rawSchemes) {
            if (!StringUtils.hasText(rawScheme) || containsControlChar(rawScheme)) {
                continue;
            }
            String normalized = rawScheme.trim().toLowerCase(Locale.ROOT);
            if ("http".equals(normalized) || "https".equals(normalized)) {
                continue;
            }
            if (!isValidSchemeSyntax(normalized) || PERMANENTLY_FORBIDDEN_SCHEMES.contains(normalized)) {
                continue;
            }
            sanitized.add(normalized);
        }
        return sanitized.isEmpty() ? Collections.emptySet() : Collections.unmodifiableSet(sanitized);
    }

    private static boolean isDegenerateDotHost(String host) {
        for (int i = 0; i < host.length(); i++) {
            if (host.charAt(i) != '.') {
                return false;
            }
        }
        return true;
    }

    private static boolean containsControlChar(String value) {
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c < 0x20 || c == 0x7F) {
                return true;
            }
        }
        return false;
    }

    private static boolean isAsciiAlpha(char c) {
        return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z');
    }

    private static boolean isAsciiDigit(char c) {
        return c >= '0' && c <= '9';
    }

    public boolean isDenied() {
        return denied;
    }

    public boolean isAllowAnyOrigin() {
        return allowAnyOrigin;
    }

    /**
     * 获取当前策略已清洗生效的自定义 Origin 协议白名单（已转小写、去重并排除内置 {@code http}/{@code https} 与永久黑名单）
     */
    public Set<String> getAllowedCustomSchemes() {
        return allowedCustomSchemes;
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
        private final List<String> rawAllowedCustomSchemes = new ArrayList<>();
        private final List<String> rawAllowedOrigins = new ArrayList<>();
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

        /**
         * 追加单个允许的自定义安全 Origin 协议名（如 {@code tauri}）；黑名单或非法语法项将在 {@link #build()} 时静默剔除
         */
        public Builder allowedCustomScheme(@Nullable String scheme) {
            if (StringUtils.hasText(scheme)) {
                this.rawAllowedCustomSchemes.add(scheme);
            }
            return this;
        }

        /**
         * 追加一组允许的自定义安全 Origin 协议名；黑名单或非法语法项将在 {@link #build()} 时静默剔除
         */
        public Builder allowedCustomSchemes(@Nullable Collection<String> schemes) {
            if (schemes != null) {
                for (String scheme : schemes) {
                    allowedCustomScheme(scheme);
                }
            }
            return this;
        }

        public Builder allowedOrigin(String origin) {
            if (StringUtils.hasText(origin)) {
                this.rawAllowedOrigins.add(origin);
            }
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
