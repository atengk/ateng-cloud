package io.github.atengk.cloud.gateway.properties;

import io.github.atengk.cloud.gateway.constant.GatewayConstants;
import io.github.atengk.cloud.gateway.sign.enums.GatewaySignAlgorithm;
import io.github.atengk.cloud.gateway.sign.enums.GatewaySignCanonicalMode;
import org.springframework.util.unit.DataSize;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 开放接口数字签名与防重放配置属性
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class AtengGatewaySignProperties {

    /**
     * 是否启用开放接口签名防篡改与 Nonce 防重放
     */
    private boolean enabled = false;

    /**
     * 待签串规范协议模式（默认 LEGACY 保持既有接入兼容；可选 STANDARD 对齐 ateng-boot-web 6 行规范串）
     */
    private GatewaySignCanonicalMode canonicalMode = GatewaySignCanonicalMode.LEGACY;

    /**
     * 数字签名与验签算法（默认 HMAC_SHA256，可选 RSA、SM2）
     */
    private GatewaySignAlgorithm algorithm = GatewaySignAlgorithm.HMAC_SHA256;

    /**
     * 是否对出站正常响应计算并回写签名响应头（默认 false 保持向后兼容）
     */
    private boolean signResponse = false;

    /**
     * 当开启出站响应加签时，是否同时对 HTTP 状态码 {@code >= 400} 的错误响应加签（默认 false 跳过）
     */
    private boolean signErrorResponse = false;

    /**
     * 单应用缺省应用标识（默认 null，不配置时缺 X-App-Id 头直接返回 401；配置后当 {@link #allowDefaultAppIdFallback} 为 true 时缺头回退至该值）
     */
    private String appId;

    /**
     * 缺失应用标识请求头时是否允许回退至静态默认 {@link #appId}（默认 true 保持向后兼容；严格模式设为 false 禁止缺头回退并返回 401）
     */
    private boolean allowDefaultAppIdFallback = true;

    /**
     * 是否启用开放接口请求体 (Request Body) SHA-256 摘要加签防篡改（LEGACY 模式下生效；STANDARD 模式默认自动计算写请求摘要）
     */
    private boolean bodyEnabled = false;

    /**
     * 允许加签的最大请求/响应体容量 (默认 2MB 载荷硬防爆)
     */
    private DataSize maxBodySize = DataSize.ofMegabytes(2);

    /**
     * 时间戳允许的最大时钟偏差（过去方向最大有效期，默认 5 分钟）
     */
    private Duration timestampThreshold = Duration.ofMinutes(5);

    /**
     * 客户端时间戳允许的最大未来时钟偏移（默认 30s，对齐 ateng-boot-web 防止提前签发超长期签名）
     */
    private Duration futureTimestampSkew = Duration.ofSeconds(30);

    /**
     * 分布式 Redis Nonce 校验单次网络操作超时时间（默认 3s，防 Redis 故障悬挂 Netty 链路）
     */
    private Duration nonceRedisTimeout = Duration.ofSeconds(3);

    /**
     * 是否将非对称验签/回签（RSA / SM2）卸载至有界并发调度器执行以保护 Netty EventLoop（默认 true）
     */
    private boolean asyncVerifyEnabled = true;

    /**
     * 内存 Nonce 防重放校验器最大缓存容量上限 (默认 100,000，防止高频随机 Nonce 洪泛攻击引发 OOM)
     */
    private int nonceMaxCapacity = 100_000;

    /**
     * 分布式 Redis Nonce 防重放缓存键前缀（按 {@code <prefix><appId>:<nonce>} 隔离存储）
     */
    private String noncePrefix = "ateng:gateway:sign:nonce:";

    /**
     * Redis Nonce 防重放存储异常时的降级开关（默认 false 严格 Fail-Closed 阻断；设为 true 时降级至有界内存校验）
     */
    private boolean nonceFailOpen = false;

    /**
     * 通用对称签名密钥（HMAC-SHA256 默认密钥）
     */
    private String secretKey;

    /**
     * 通用验签公钥（RSA X.509 或 SM2 Hex/Base64/PEM）
     */
    private String publicKey;

    /**
     * 通用出站加签私钥（RSA PKCS#8 或 SM2 Hex/Base64/PEM）
     */
    private String privateKey;

    /**
     * RSA 专属入站验签公钥（多算法并存时优先使用）
     */
    private String rsaPublicKey;

    /**
     * RSA 专属出站加签私钥（多算法并存时优先使用）
     */
    private String rsaPrivateKey;

    /**
     * 国密 SM2 专属入站验签公钥（多算法并存时优先使用）
     */
    private String sm2PublicKey;

    /**
     * 国密 SM2 专属出站加签私钥（多算法并存时优先使用）
     */
    private String sm2PrivateKey;

    /**
     * 多应用签名密钥映射表（Key 为 {@code appId}，支持为不同开放平台应用独立配置对称/非对称密钥）
     */
    private Map<String, SignAppProperties> apps = new LinkedHashMap<>();

    /**
     * 应用标识请求头名称（默认 X-App-Id）
     */
    private String headerAppId = GatewayConstants.X_APP_ID;

    /**
     * 时间戳请求头/响应头名称（默认 X-Timestamp）
     */
    private String headerTimestamp = GatewayConstants.X_TIMESTAMP;

    /**
     * 随机防重放串请求头/响应头名称（默认 X-Nonce）
     */
    private String headerNonce = GatewayConstants.X_NONCE;

    /**
     * 签名摘要请求头/响应头名称（默认 X-Signature）
     */
    private String headerSignature = GatewayConstants.X_SIGNATURE;

    /**
     * 需进行签名校验的目标路径列表 (支持 AntPath，若为空且未配置则默认对全部请求生效)
     */
    private List<String> includePaths = new ArrayList<>();

    /**
     * 签名校验排除放行路径列表 (支持 AntPath)
     */
    private List<String> excludePaths = new ArrayList<>();

    /**
     * 验签通过后向下游透传受信任应用标识的请求头名称（默认 null 不额外写入，可配如 {@code X-Sign-App-Id}；配合先洗后注）
     */
    private String trustedAppIdHeader;

    /**
     * 验签通过后向下游透传应用归属租户标识的请求头名称（默认 {@code X-Tenant-Id}，仅当解析出非空租户标识时写入）
     */
    private String trustedTenantIdHeader = GatewayConstants.X_TENANT_ID;

    /**
     * 需在边缘先清洗剥离、验签通过后再受控注入的额外下游受信请求头名称清单
     */
    private List<String> trustedHeaders = new ArrayList<>();

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public GatewaySignCanonicalMode getCanonicalMode() {
        return canonicalMode;
    }

    public void setCanonicalMode(GatewaySignCanonicalMode canonicalMode) {
        this.canonicalMode = canonicalMode;
    }

    public GatewaySignAlgorithm getAlgorithm() {
        return algorithm;
    }

    public void setAlgorithm(GatewaySignAlgorithm algorithm) {
        this.algorithm = algorithm;
    }

    public boolean isSignResponse() {
        return signResponse;
    }

    public void setSignResponse(boolean signResponse) {
        this.signResponse = signResponse;
    }

    public boolean isSignErrorResponse() {
        return signErrorResponse;
    }

    public void setSignErrorResponse(boolean signErrorResponse) {
        this.signErrorResponse = signErrorResponse;
    }

    public String getAppId() {
        return appId;
    }

    public void setAppId(String appId) {
        this.appId = appId;
    }

    public boolean isAllowDefaultAppIdFallback() {
        return allowDefaultAppIdFallback;
    }

    public void setAllowDefaultAppIdFallback(boolean allowDefaultAppIdFallback) {
        this.allowDefaultAppIdFallback = allowDefaultAppIdFallback;
    }

    public boolean isBodyEnabled() {
        return bodyEnabled;
    }

    public void setBodyEnabled(boolean bodyEnabled) {
        this.bodyEnabled = bodyEnabled;
    }

    public DataSize getMaxBodySize() {
        return maxBodySize;
    }

    public void setMaxBodySize(DataSize maxBodySize) {
        this.maxBodySize = maxBodySize;
    }

    public Duration getTimestampThreshold() {
        return timestampThreshold;
    }

    public void setTimestampThreshold(Duration timestampThreshold) {
        this.timestampThreshold = timestampThreshold;
    }

    public Duration getFutureTimestampSkew() {
        return futureTimestampSkew;
    }

    public void setFutureTimestampSkew(Duration futureTimestampSkew) {
        this.futureTimestampSkew = futureTimestampSkew;
    }

    public Duration getNonceRedisTimeout() {
        return nonceRedisTimeout;
    }

    public void setNonceRedisTimeout(Duration nonceRedisTimeout) {
        this.nonceRedisTimeout = nonceRedisTimeout;
    }

    public boolean isAsyncVerifyEnabled() {
        return asyncVerifyEnabled;
    }

    public void setAsyncVerifyEnabled(boolean asyncVerifyEnabled) {
        this.asyncVerifyEnabled = asyncVerifyEnabled;
    }

    public int getNonceMaxCapacity() {
        return nonceMaxCapacity;
    }

    public void setNonceMaxCapacity(int nonceMaxCapacity) {
        this.nonceMaxCapacity = nonceMaxCapacity;
    }

    public String getNoncePrefix() {
        return noncePrefix;
    }

    public void setNoncePrefix(String noncePrefix) {
        this.noncePrefix = noncePrefix;
    }

    public boolean isNonceFailOpen() {
        return nonceFailOpen;
    }

    public void setNonceFailOpen(boolean nonceFailOpen) {
        this.nonceFailOpen = nonceFailOpen;
    }

    public String getSecretKey() {
        return secretKey;
    }

    public void setSecretKey(String secretKey) {
        this.secretKey = secretKey;
    }

    public String getPublicKey() {
        return publicKey;
    }

    public void setPublicKey(String publicKey) {
        this.publicKey = publicKey;
    }

    public String getPrivateKey() {
        return privateKey;
    }

    public void setPrivateKey(String privateKey) {
        this.privateKey = privateKey;
    }

    public String getRsaPublicKey() {
        return rsaPublicKey;
    }

    public void setRsaPublicKey(String rsaPublicKey) {
        this.rsaPublicKey = rsaPublicKey;
    }

    public String getRsaPrivateKey() {
        return rsaPrivateKey;
    }

    public void setRsaPrivateKey(String rsaPrivateKey) {
        this.rsaPrivateKey = rsaPrivateKey;
    }

    public String getSm2PublicKey() {
        return sm2PublicKey;
    }

    public void setSm2PublicKey(String sm2PublicKey) {
        this.sm2PublicKey = sm2PublicKey;
    }

    public String getSm2PrivateKey() {
        return sm2PrivateKey;
    }

    public void setSm2PrivateKey(String sm2PrivateKey) {
        this.sm2PrivateKey = sm2PrivateKey;
    }

    public Map<String, SignAppProperties> getApps() {
        return apps;
    }

    public void setApps(Map<String, SignAppProperties> apps) {
        this.apps = apps != null ? apps : new LinkedHashMap<>();
    }

    public String getHeaderAppId() {
        return headerAppId;
    }

    public void setHeaderAppId(String headerAppId) {
        this.headerAppId = headerAppId;
    }

    public String getHeaderTimestamp() {
        return headerTimestamp;
    }

    public void setHeaderTimestamp(String headerTimestamp) {
        this.headerTimestamp = headerTimestamp;
    }

    public String getHeaderNonce() {
        return headerNonce;
    }

    public void setHeaderNonce(String headerNonce) {
        this.headerNonce = headerNonce;
    }

    public String getHeaderSignature() {
        return headerSignature;
    }

    public void setHeaderSignature(String headerSignature) {
        this.headerSignature = headerSignature;
    }

    public List<String> getIncludePaths() {
        return includePaths;
    }

    public void setIncludePaths(List<String> includePaths) {
        this.includePaths = includePaths != null ? includePaths : new ArrayList<>();
    }

    public List<String> getExcludePaths() {
        return excludePaths;
    }

    public void setExcludePaths(List<String> excludePaths) {
        this.excludePaths = excludePaths != null ? excludePaths : new ArrayList<>();
    }

    public String getTrustedAppIdHeader() {
        return trustedAppIdHeader;
    }

    public void setTrustedAppIdHeader(String trustedAppIdHeader) {
        this.trustedAppIdHeader = trustedAppIdHeader;
    }

    public String getTrustedTenantIdHeader() {
        return trustedTenantIdHeader;
    }

    public void setTrustedTenantIdHeader(String trustedTenantIdHeader) {
        this.trustedTenantIdHeader = trustedTenantIdHeader;
    }

    public List<String> getTrustedHeaders() {
        return trustedHeaders;
    }

    public void setTrustedHeaders(List<String> trustedHeaders) {
        this.trustedHeaders = trustedHeaders != null ? trustedHeaders : new ArrayList<>();
    }

    /**
     * 单开放应用多算法签名密钥条目配置
     */
    public static class SignAppProperties {

        /**
         * 当前开放应用是否启用（默认 true；设为 false 时在网关层直接返回 HTTP 403 禁止访问）
         */
        private boolean enabled = true;

        /**
         * 应用归属租户标识（验签通过后可同步透传至下游受信租户头与上下文）
         */
        private String tenantId;

        /**
         * 应用级允许调用的客户端 IP / CIDR 白名单（非空时校验来源真实 IP，未命中返回 HTTP 403）
         */
        private List<String> ipWhitelist = new ArrayList<>();

        /**
         * 应用级授权访问的接口路径白名单（AntPath；非空时未命中返回 HTTP 403）
         */
        private List<String> allowedPaths = new ArrayList<>();

        /**
         * 应用验签通过后附加透传至下游的静态受信请求头映射
         */
        private Map<String, String> trustedHeaders = new LinkedHashMap<>();

        /**
         * 应用专属对称签名密钥（HMAC-SHA256）
         */
        private String secretKey;

        /**
         * 应用专属通用验签公钥
         */
        private String publicKey;

        /**
         * 应用专属通用加签私钥
         */
        private String privateKey;

        /**
         * 应用专属 RSA 验签公钥
         */
        private String rsaPublicKey;

        /**
         * 应用专属 RSA 加签私钥
         */
        private String rsaPrivateKey;

        /**
         * 应用专属 SM2 验签公钥
         */
        private String sm2PublicKey;

        /**
         * 应用专属 SM2 加签私钥
         */
        private String sm2PrivateKey;

        /**
         * 平滑轮转备选对称密钥（主密钥验签失败时自动尝试次密钥，实现零中断密钥轮换）
         */
        private String secondarySecretKey;

        /**
         * 平滑轮转备选通用验签公钥
         */
        private String secondaryPublicKey;

        /**
         * 平滑轮转备选 RSA 验签公钥
         */
        private String secondaryRsaPublicKey;

        /**
         * 平滑轮转备选 SM2 验签公钥
         */
        private String secondarySm2PublicKey;

        /**
         * 应用凭据过期时间（ISO-8601 UTC 时间戳，如 {@code 2027-01-01T00:00:00Z}；超过后返回 HTTP 403 拒止）
         */
        private Instant expireAt;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public String getTenantId() {
            return tenantId;
        }

        public void setTenantId(String tenantId) {
            this.tenantId = tenantId;
        }

        public List<String> getIpWhitelist() {
            return ipWhitelist;
        }

        public void setIpWhitelist(List<String> ipWhitelist) {
            this.ipWhitelist = ipWhitelist != null ? ipWhitelist : new ArrayList<>();
        }

        public List<String> getAllowedPaths() {
            return allowedPaths;
        }

        public void setAllowedPaths(List<String> allowedPaths) {
            this.allowedPaths = allowedPaths != null ? allowedPaths : new ArrayList<>();
        }

        public Map<String, String> getTrustedHeaders() {
            return trustedHeaders;
        }

        public void setTrustedHeaders(Map<String, String> trustedHeaders) {
            this.trustedHeaders = trustedHeaders != null ? trustedHeaders : new LinkedHashMap<>();
        }

        public String getSecretKey() {
            return secretKey;
        }

        public void setSecretKey(String secretKey) {
            this.secretKey = secretKey;
        }

        public String getPublicKey() {
            return publicKey;
        }

        public void setPublicKey(String publicKey) {
            this.publicKey = publicKey;
        }

        public String getPrivateKey() {
            return privateKey;
        }

        public void setPrivateKey(String privateKey) {
            this.privateKey = privateKey;
        }

        public String getRsaPublicKey() {
            return rsaPublicKey;
        }

        public void setRsaPublicKey(String rsaPublicKey) {
            this.rsaPublicKey = rsaPublicKey;
        }

        public String getRsaPrivateKey() {
            return rsaPrivateKey;
        }

        public void setRsaPrivateKey(String rsaPrivateKey) {
            this.rsaPrivateKey = rsaPrivateKey;
        }

        public String getSm2PublicKey() {
            return sm2PublicKey;
        }

        public void setSm2PublicKey(String sm2PublicKey) {
            this.sm2PublicKey = sm2PublicKey;
        }

        public String getSm2PrivateKey() {
            return sm2PrivateKey;
        }

        public void setSm2PrivateKey(String sm2PrivateKey) {
            this.sm2PrivateKey = sm2PrivateKey;
        }

        public String getSecondarySecretKey() {
            return secondarySecretKey;
        }

        public void setSecondarySecretKey(String secondarySecretKey) {
            this.secondarySecretKey = secondarySecretKey;
        }

        public String getSecondaryPublicKey() {
            return secondaryPublicKey;
        }

        public void setSecondaryPublicKey(String secondaryPublicKey) {
            this.secondaryPublicKey = secondaryPublicKey;
        }

        public String getSecondaryRsaPublicKey() {
            return secondaryRsaPublicKey;
        }

        public void setSecondaryRsaPublicKey(String secondaryRsaPublicKey) {
            this.secondaryRsaPublicKey = secondaryRsaPublicKey;
        }

        public String getSecondarySm2PublicKey() {
            return secondarySm2PublicKey;
        }

        public void setSecondarySm2PublicKey(String secondarySm2PublicKey) {
            this.secondarySm2PublicKey = secondarySm2PublicKey;
        }

        public Instant getExpireAt() {
            return expireAt;
        }

        public void setExpireAt(Instant expireAt) {
            this.expireAt = expireAt;
        }
    }
}
