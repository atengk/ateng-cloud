package io.github.atengk.cloud.gateway.provider;

import io.github.atengk.cloud.gateway.properties.AtengGatewaySignProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewaySignProperties.SignAppProperties;
import io.github.atengk.cloud.gateway.sign.enums.GatewaySignAlgorithm;
import io.github.atengk.cloud.gateway.sign.model.GatewaySignApp;
import io.github.atengk.cloud.gateway.spi.GatewaySignKeyProvider;
import io.github.atengk.cloud.gateway.spi.SignSecretProvider;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.time.Duration;
import java.util.Map;

/**
 * 基于配置属性与旧版 {@link SignSecretProvider} 桥接的响应式签名密钥提供者默认实现
 *
 * <p>核心加固特性：
 * <ul>
 *     <li>优先从 {@code ateng.cloud.gateway.sign.apps.<appId>.*} 解析独立应用密钥、平滑轮转备选密钥（{@code secondary*}）与有效期（{@code expireAt}）；</li>
 *     <li>旧版 {@link #getPublicKey(String)} / {@link #getPrivateKey(String)} 自动感知配置的默认算法，优先读取算法专属密钥再回退通用字段；</li>
 *     <li>对内置无锁内存 {@link InMemorySignSecretProvider} 零线程切换直查，对自定义同步阻塞 {@link SignSecretProvider} 自动卸载至有界弹性调度器并施加超时保护。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-11-27
 */
public class PropertiesGatewaySignKeyProvider implements GatewaySignKeyProvider {

    private static final Duration LEGACY_SECRET_TIMEOUT = Duration.ofSeconds(3);

    private final AtengGatewaySignProperties properties;
    @Nullable
    private final SignSecretProvider legacySecretProvider;

    public PropertiesGatewaySignKeyProvider(AtengGatewaySignProperties properties) {
        this(properties, (SignSecretProvider) null);
    }

    public PropertiesGatewaySignKeyProvider(AtengGatewaySignProperties properties,
                                            ObjectProvider<SignSecretProvider> legacySecretProvider) {
        this(properties, legacySecretProvider != null ? legacySecretProvider.getIfAvailable() : null);
    }

    public PropertiesGatewaySignKeyProvider(AtengGatewaySignProperties properties,
                                            @Nullable SignSecretProvider legacySecretProvider) {
        this.properties = properties != null ? properties : new AtengGatewaySignProperties();
        this.legacySecretProvider = legacySecretProvider;
    }

    @Override
    public Mono<String> getSecretKey(String appId) {
        String normalizedAppId = trimOrNull(appId);
        if (normalizedAppId == null) {
            return Mono.empty();
        }
        String configuredSecret = resolveConfiguredSecret(normalizedAppId);
        if (configuredSecret != null) {
            return Mono.just(configuredSecret);
        }
        if (legacySecretProvider == null) {
            return Mono.empty();
        }
        // 内置 InMemorySignSecretProvider 为无锁 ConcurrentHashMap 直查，避免未知 appId 洪泛空耗 boundedElastic 线程
        if (legacySecretProvider instanceof InMemorySignSecretProvider) {
            return Mono.justOrEmpty(trimOrNull(legacySecretProvider.getSecret(normalizedAppId)));
        }
        return Mono.fromCallable(() -> trimOrNull(legacySecretProvider.getSecret(normalizedAppId)))
                .subscribeOn(Schedulers.boundedElastic())
                .timeout(LEGACY_SECRET_TIMEOUT)
                .filter(StringUtils::hasText);
    }

    @Override
    public Mono<String> getPublicKey(String appId) {
        return Mono.justOrEmpty(resolveAsymmetricKeySync(appId, properties.getAlgorithm(), false));
    }

    @Override
    public Mono<String> getPrivateKey(String appId) {
        return Mono.justOrEmpty(resolveAsymmetricKeySync(appId, properties.getAlgorithm(), true));
    }

    @Override
    public Mono<String> getVerifyKey(String appId, GatewaySignAlgorithm algorithm) {
        if (!StringUtils.hasText(appId) || algorithm == null) {
            return Mono.empty();
        }
        if (algorithm == GatewaySignAlgorithm.HMAC_SHA256) {
            return getSecretKey(appId);
        }
        return Mono.justOrEmpty(resolveAsymmetricKeySync(appId, algorithm, false));
    }

    @Override
    public Mono<String> getSignKey(String appId, GatewaySignAlgorithm algorithm) {
        if (!StringUtils.hasText(appId) || algorithm == null) {
            return Mono.empty();
        }
        if (algorithm == GatewaySignAlgorithm.HMAC_SHA256) {
            return getSecretKey(appId);
        }
        return Mono.justOrEmpty(resolveAsymmetricKeySync(appId, algorithm, true));
    }

    @Override
    public Mono<GatewaySignApp> getApp(String appId, GatewaySignAlgorithm algorithm) {
        String normalizedAppId = trimOrNull(appId);
        if (normalizedAppId == null || algorithm == null) {
            return Mono.empty();
        }
        SignAppProperties appProps = resolveAppProperties(normalizedAppId);
        if (appProps != null) {
            if (!appProps.isEnabled()) {
                return Mono.just(GatewaySignApp.builder(normalizedAppId)
                        .enabled(false)
                        .expireAt(appProps.getExpireAt())
                        .tenantId(appProps.getTenantId())
                        .ipWhitelist(appProps.getIpWhitelist())
                        .allowedPaths(appProps.getAllowedPaths())
                        .trustedHeaders(appProps.getTrustedHeaders())
                        .build());
            }
            String secondaryVerifyKey = resolveSecondaryVerifyKey(appProps, algorithm);
            if (algorithm == GatewaySignAlgorithm.HMAC_SHA256) {
                return getSecretKey(normalizedAppId)
                        .map(secret -> buildEnabledApp(normalizedAppId, secret, secondaryVerifyKey, secret, appProps))
                        .switchIfEmpty(Mono.fromSupplier(() ->
                                buildEnabledApp(normalizedAppId, null, secondaryVerifyKey, null, appProps)));
            }
            String verifyKey = resolveAsymmetricKeySync(normalizedAppId, algorithm, false);
            String signKey = resolveAsymmetricKeySync(normalizedAppId, algorithm, true);
            return Mono.just(buildEnabledApp(normalizedAppId, verifyKey, secondaryVerifyKey, signKey, appProps));
        }

        return getVerifyKey(normalizedAppId, algorithm)
                .filter(StringUtils::hasText)
                .flatMap(verifyKey -> getSignKey(normalizedAppId, algorithm)
                        .filter(StringUtils::hasText)
                        .map(signKey -> GatewaySignApp.builder(normalizedAppId)
                                .verifyKey(verifyKey)
                                .signKey(signKey)
                                .build())
                        .switchIfEmpty(Mono.fromSupplier(() -> GatewaySignApp.builder(normalizedAppId)
                                .verifyKey(verifyKey)
                                .build())));
    }

    private static GatewaySignApp buildEnabledApp(String appId,
                                                  @Nullable String verifyKey,
                                                  @Nullable String secondaryVerifyKey,
                                                  @Nullable String signKey,
                                                  SignAppProperties appProps) {
        return GatewaySignApp.builder(appId)
                .enabled(true)
                .verifyKey(verifyKey)
                .secondaryVerifyKey(secondaryVerifyKey)
                .signKey(signKey)
                .expireAt(appProps.getExpireAt())
                .tenantId(appProps.getTenantId())
                .ipWhitelist(appProps.getIpWhitelist())
                .allowedPaths(appProps.getAllowedPaths())
                .trustedHeaders(appProps.getTrustedHeaders())
                .build();
    }

    @Nullable
    private static String resolveSecondaryVerifyKey(SignAppProperties appProps, GatewaySignAlgorithm algorithm) {
        if (algorithm == GatewaySignAlgorithm.HMAC_SHA256) {
            return trimOrNull(appProps.getSecondarySecretKey());
        }
        if (algorithm == GatewaySignAlgorithm.RSA) {
            String rsaSec = trimOrNull(appProps.getSecondaryRsaPublicKey());
            return rsaSec != null ? rsaSec : trimOrNull(appProps.getSecondaryPublicKey());
        }
        if (algorithm == GatewaySignAlgorithm.SM2) {
            String sm2Sec = trimOrNull(appProps.getSecondarySm2PublicKey());
            return sm2Sec != null ? sm2Sec : trimOrNull(appProps.getSecondaryPublicKey());
        }
        return trimOrNull(appProps.getSecondaryPublicKey());
    }

    @Nullable
    private String resolveConfiguredSecret(String normalizedAppId) {
        SignAppProperties appProps = resolveAppProperties(normalizedAppId);
        if (appProps != null) {
            if (!appProps.isEnabled()) {
                return null;
            }
            if (StringUtils.hasText(appProps.getSecretKey())) {
                return appProps.getSecretKey().trim();
            }
        }
        if (canFallbackTopLevel(appProps, normalizedAppId) && StringUtils.hasText(properties.getSecretKey())) {
            return properties.getSecretKey().trim();
        }
        return null;
    }

    @Nullable
    private String resolveAsymmetricKeySync(String appId, @Nullable GatewaySignAlgorithm algorithm, boolean isPrivate) {
        String normalizedAppId = trimOrNull(appId);
        if (normalizedAppId == null) {
            return null;
        }
        SignAppProperties appProps = resolveAppProperties(normalizedAppId);
        if (appProps != null) {
            if (!appProps.isEnabled()) {
                return null;
            }
            String appKey = extractKey(
                    algorithm, isPrivate,
                    appProps.getRsaPublicKey(), appProps.getRsaPrivateKey(),
                    appProps.getSm2PublicKey(), appProps.getSm2PrivateKey(),
                    appProps.getPublicKey(), appProps.getPrivateKey()
            );
            if (appKey != null) {
                return appKey;
            }
            if (!isPrivate && !isConfiguredDefaultApp(normalizedAppId)) {
                return null;
            }
        }
        if ((isPrivate && appProps != null) || canFallbackTopLevel(appProps, normalizedAppId)) {
            return extractKey(
                    algorithm, isPrivate,
                    properties.getRsaPublicKey(), properties.getRsaPrivateKey(),
                    properties.getSm2PublicKey(), properties.getSm2PrivateKey(),
                    properties.getPublicKey(), properties.getPrivateKey()
            );
        }
        return null;
    }

    @Nullable
    private static String extractKey(@Nullable GatewaySignAlgorithm algorithm,
                                     boolean isPrivate,
                                     String rsaPublic,
                                     String rsaPrivate,
                                     String sm2Public,
                                     String sm2Private,
                                     String generalPublic,
                                     String generalPrivate) {
        String specific = null;
        if (algorithm == GatewaySignAlgorithm.RSA) {
            specific = isPrivate ? rsaPrivate : rsaPublic;
        } else if (algorithm == GatewaySignAlgorithm.SM2) {
            specific = isPrivate ? sm2Private : sm2Public;
        }
        if (StringUtils.hasText(specific)) {
            return specific.trim();
        }
        String fallback = isPrivate ? generalPrivate : generalPublic;
        return trimOrNull(fallback);
    }

    @Nullable
    private SignAppProperties resolveAppProperties(String normalizedAppId) {
        Map<String, SignAppProperties> apps = properties.getApps();
        if (apps == null || apps.isEmpty() || normalizedAppId == null) {
            return null;
        }
        return apps.get(normalizedAppId);
    }

    private boolean canFallbackTopLevel(@Nullable SignAppProperties appProps, String normalizedAppId) {
        if (appProps != null) {
            return isConfiguredDefaultApp(normalizedAppId);
        }
        Map<String, SignAppProperties> apps = properties.getApps();
        return apps == null || apps.isEmpty() || isConfiguredDefaultApp(normalizedAppId);
    }

    private boolean isConfiguredDefaultApp(String normalizedAppId) {
        return normalizedAppId != null
                && StringUtils.hasText(properties.getAppId())
                && properties.getAppId().trim().equals(normalizedAppId);
    }

    @Nullable
    private static String trimOrNull(@Nullable String value) {
        return StringUtils.hasText(value) ? value.trim() : null;
    }
}
