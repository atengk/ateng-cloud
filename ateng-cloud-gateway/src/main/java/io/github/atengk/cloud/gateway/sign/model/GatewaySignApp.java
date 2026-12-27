package io.github.atengk.cloud.gateway.sign.model;

import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 网关开放接口验签应用主体上下文模型
 *
 * <p>封装开放应用标识、启停状态、当前生效主/备轮转密钥、过期时间、归属租户标识、IP/路径访问授权边界及
 * 验签通过后待透传至下游微服务的受信扩展请求头，支撑静态配置与数据库/KMS 动态应用主体双模统一建模。</p>
 *
 * @author Ateng
 * @since 2026-12-10
 */
public final class GatewaySignApp {

    private final String appId;
    private final boolean enabled;
    private final String verifyKey;
    @Nullable
    private final String secondaryVerifyKey;
    private final String signKey;
    @Nullable
    private final Instant expireAt;
    private final String tenantId;
    private final List<String> ipWhitelist;
    private final List<String> allowedPaths;
    private final Map<String, String> trustedHeaders;

    private GatewaySignApp(Builder builder) {
        this.appId = builder.appId;
        this.enabled = builder.enabled;
        this.verifyKey = builder.verifyKey;
        this.secondaryVerifyKey = builder.secondaryVerifyKey;
        this.signKey = builder.signKey;
        this.expireAt = builder.expireAt;
        this.tenantId = builder.tenantId;
        this.ipWhitelist = normalizeList(builder.ipWhitelist);
        this.allowedPaths = normalizeList(builder.allowedPaths);
        this.trustedHeaders = normalizeMap(builder.trustedHeaders);
    }

    public static Builder builder(String appId) {
        return new Builder(appId);
    }

    public String getAppId() {
        return appId;
    }

    public boolean isEnabled() {
        return enabled;
    }

    public String getVerifyKey() {
        return verifyKey;
    }

    @Nullable
    public String getSecondaryVerifyKey() {
        return secondaryVerifyKey;
    }

    public String getSignKey() {
        return signKey;
    }

    @Nullable
    public Instant getExpireAt() {
        return expireAt;
    }

    /**
     * 判断当前应用凭据是否已过有效期
     */
    public boolean isExpired() {
        return expireAt != null && Instant.now().isAfter(expireAt);
    }

    public String getTenantId() {
        return tenantId;
    }

    public List<String> getIpWhitelist() {
        return ipWhitelist;
    }

    public List<String> getAllowedPaths() {
        return allowedPaths;
    }

    public Map<String, String> getTrustedHeaders() {
        return trustedHeaders;
    }

    private static List<String> normalizeList(Collection<String> raw) {
        if (raw == null || raw.isEmpty()) {
            return Collections.emptyList();
        }
        List<String> result = new ArrayList<>();
        for (String item : raw) {
            if (StringUtils.hasText(item)) {
                result.add(item.trim());
            }
        }
        return result.isEmpty() ? Collections.emptyList() : Collections.unmodifiableList(result);
    }

    private static Map<String, String> normalizeMap(Map<String, String> raw) {
        if (raw == null || raw.isEmpty()) {
            return Collections.emptyMap();
        }
        Map<String, String> result = new LinkedHashMap<>();
        raw.forEach((key, value) -> {
            if (StringUtils.hasText(key) && StringUtils.hasText(value)) {
                result.put(key.trim(), value.trim());
            }
        });
        return result.isEmpty() ? Collections.emptyMap() : Collections.unmodifiableMap(result);
    }

    /**
     * {@link GatewaySignApp} 构建器
     */
    public static final class Builder {

        private final String appId;
        private boolean enabled = true;
        private String verifyKey;
        private String secondaryVerifyKey;
        private String signKey;
        private Instant expireAt;
        private String tenantId;
        private Collection<String> ipWhitelist;
        private Collection<String> allowedPaths;
        private Map<String, String> trustedHeaders;

        private Builder(String appId) {
            this.appId = StringUtils.hasText(appId) ? appId.trim() : null;
        }

        public Builder enabled(boolean enabled) {
            this.enabled = enabled;
            return this;
        }

        public Builder verifyKey(String verifyKey) {
            this.verifyKey = StringUtils.hasText(verifyKey) ? verifyKey.trim() : null;
            return this;
        }

        public Builder secondaryVerifyKey(@Nullable String secondaryVerifyKey) {
            this.secondaryVerifyKey = StringUtils.hasText(secondaryVerifyKey) ? secondaryVerifyKey.trim() : null;
            return this;
        }

        public Builder signKey(String signKey) {
            this.signKey = StringUtils.hasText(signKey) ? signKey.trim() : null;
            return this;
        }

        public Builder expireAt(@Nullable Instant expireAt) {
            this.expireAt = expireAt;
            return this;
        }

        public Builder tenantId(String tenantId) {
            this.tenantId = StringUtils.hasText(tenantId) ? tenantId.trim() : null;
            return this;
        }

        public Builder ipWhitelist(Collection<String> ipWhitelist) {
            this.ipWhitelist = ipWhitelist;
            return this;
        }

        public Builder allowedPaths(Collection<String> allowedPaths) {
            this.allowedPaths = allowedPaths;
            return this;
        }

        public Builder trustedHeaders(Map<String, String> trustedHeaders) {
            this.trustedHeaders = trustedHeaders;
            return this;
        }

        public GatewaySignApp build() {
            return new GatewaySignApp(this);
        }
    }
}
