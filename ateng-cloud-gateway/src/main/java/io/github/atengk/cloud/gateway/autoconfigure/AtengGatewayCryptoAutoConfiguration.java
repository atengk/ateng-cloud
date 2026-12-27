package io.github.atengk.cloud.gateway.autoconfigure;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.atengk.cloud.gateway.crypto.cipher.RsaAesGcmGatewayCipher;
import io.github.atengk.cloud.gateway.crypto.cipher.Sm2Sm4GcmGatewayCipher;
import io.github.atengk.cloud.gateway.filter.GatewayCryptoFilter;
import io.github.atengk.cloud.gateway.metrics.GatewayMetricsManager;
import io.github.atengk.cloud.gateway.properties.AtengGatewayProperties;
import io.github.atengk.cloud.gateway.provider.PropertiesGatewayCryptoKeyProvider;
import io.github.atengk.cloud.gateway.spi.GatewayApiCipher;
import io.github.atengk.cloud.gateway.spi.GatewayCryptoKeyProvider;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.AutoConfigureAfter;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.context.annotation.Bean;

/**
 * 网关边缘 API 报文混合加解密防窃听自动装配配置类
 *
 * <p>仅当总控开关与 {@code ateng.cloud.gateway.crypto.enabled=true} 同时开启时激活装配，
 * 默认关闭保持既有接入项目 100% 零侵入向后兼容。</p>
 *
 * @author Ateng
 * @since 2026-11-27
 */
@AutoConfiguration
@AutoConfigureAfter(AtengGatewayAutoConfiguration.class)
@ConditionalOnClass(GlobalFilter.class)
@ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.REACTIVE)
@ConditionalOnBean(AtengGatewayProperties.class)
@ConditionalOnProperty(prefix = "ateng.cloud.gateway.crypto", name = "enabled", havingValue = "true", matchIfMissing = false)
public class AtengGatewayCryptoAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean(RsaAesGcmGatewayCipher.class)
    public RsaAesGcmGatewayCipher rsaAesGcmGatewayCipher() {
        return new RsaAesGcmGatewayCipher();
    }

    @Bean
    @ConditionalOnMissingBean(Sm2Sm4GcmGatewayCipher.class)
    public Sm2Sm4GcmGatewayCipher sm2Sm4GcmGatewayCipher() {
        return new Sm2Sm4GcmGatewayCipher();
    }

    @Bean
    @ConditionalOnMissingBean(GatewayCryptoKeyProvider.class)
    public GatewayCryptoKeyProvider gatewayCryptoKeyProvider(AtengGatewayProperties properties) {
        return new PropertiesGatewayCryptoKeyProvider(properties.getCrypto());
    }

    @Bean
    @ConditionalOnMissingBean
    public GatewayCryptoFilter gatewayCryptoFilter(
            AtengGatewayProperties properties,
            GatewayCryptoKeyProvider keyProvider,
            ObjectProvider<GatewayApiCipher> ciphersProvider,
            ObjectMapper objectMapper,
            ObjectProvider<GatewayMetricsManager> metricsManagerProvider) {
        return new GatewayCryptoFilter(
                properties.getCrypto(),
                keyProvider,
                ciphersProvider.orderedStream().toList(),
                objectMapper,
                metricsManagerProvider.getIfAvailable()
        );
    }
}
