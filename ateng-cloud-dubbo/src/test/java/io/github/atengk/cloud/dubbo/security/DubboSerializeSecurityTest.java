package io.github.atengk.cloud.dubbo.security;

import io.github.atengk.cloud.dubbo.autoconfigure.AtengDubboAutoConfiguration;
import io.github.atengk.cloud.dubbo.properties.AtengDubboProperties;
import io.github.atengk.cloud.dubbo.properties.AtengDubboSerializeProperties;
import io.github.atengk.cloud.dubbo.support.DubboPropertiesHolder;
import org.apache.dubbo.common.utils.SerializeCheckStatus;
import org.apache.dubbo.common.utils.SerializeSecurityManager;
import org.apache.dubbo.rpc.model.FrameworkModel;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Dubbo 序列化安全防护、尾随点规范化与黑白名单扩展单元测试
 *
 * @author Ateng
 * @since 2026-10-31
 */
class DubboSerializeSecurityTest {

    @AfterEach
    void tearDown() {
        DubboPropertiesHolder.reset();
    }

    @Test
    @DisplayName("验证配置属性正确承载自定义白名单/黑名单包与检查级别")
    void testSerializePropertiesBinding() {
        AtengDubboProperties properties = new AtengDubboProperties();
        assertThat(properties.getSecurity()).isNotNull();
        assertThat(properties.getSecurity().getSerialize()).isNotNull();

        AtengDubboSerializeProperties serializeProps = properties.getSecurity().getSerialize();
        serializeProps.setAllowPackages(List.of("com.company.biz.dto", "com.company.biz.vo"));
        serializeProps.setDisallowPackages(List.of("com.unsafe.gadget"));
        serializeProps.setCheckStatus("STRICT");

        assertThat(serializeProps.getAllowPackages())
                .containsExactly("com.company.biz.dto", "com.company.biz.vo");
        assertThat(serializeProps.getDisallowPackages()).containsExactly("com.unsafe.gadget");
        assertThat(serializeProps.getCheckStatus()).isEqualTo("STRICT");
    }

    @Test
    @DisplayName("验证包前缀自动补全尾随 '.' 防同前缀兄弟包误放行，同时保留精确类名，并同步注册黑名单与 checkStatus")
    void testSerializeSecurityManagerRegistrationAndNormalization() throws Exception {
        assertThat(AtengDubboAutoConfiguration.normalizeSerializePackageOrClass("com.company.order.dto"))
                .isEqualTo("com.company.order.dto.");
        assertThat(AtengDubboAutoConfiguration.normalizeSerializePackageOrClass("com.company.order.dto."))
                .isEqualTo("com.company.order.dto.");
        assertThat(AtengDubboAutoConfiguration.normalizeSerializePackageOrClass("com.company.order.OrderDTO"))
                .isEqualTo("com.company.order.OrderDTO");

        AtengDubboProperties properties = new AtengDubboProperties();
        properties.getSecurity().getSerialize().setAllowPackages(List.of(
                "com.company.order.dto",
                "com.company.payment.vo",
                "com.company.exact.OrderDTO"
        ));
        properties.getSecurity().getSerialize().setDisallowPackages(List.of(
                "com.evil.exploit"
        ));
        properties.getSecurity().getSerialize().setCheckStatus("WARN");

        AtengDubboAutoConfiguration autoConfig = new AtengDubboAutoConfiguration(properties);
        autoConfig.atengDubboApplicationConfigCustomizer(properties).afterSingletonsInstantiated();

        SerializeSecurityManager securityManager = FrameworkModel.defaultModel()
                .getBeanFactory()
                .getBean(SerializeSecurityManager.class);
        assertThat(securityManager).isNotNull();

        Method allowedMethod = SerializeSecurityManager.class.getDeclaredMethod("getAllowedPrefix");
        allowedMethod.setAccessible(true);
        @SuppressWarnings("unchecked")
        Set<String> allowedPrefixes = (Set<String>) allowedMethod.invoke(securityManager);

        assertThat(allowedPrefixes).contains(
                "io.github.atengk.",
                "com.company.order.dto.",
                "com.company.payment.vo.",
                "com.company.exact.OrderDTO"
        );

        Method disAllowedMethod = SerializeSecurityManager.class.getDeclaredMethod("getDisAllowedPrefix");
        disAllowedMethod.setAccessible(true);
        @SuppressWarnings("unchecked")
        Set<String> disAllowedPrefixes = (Set<String>) disAllowedMethod.invoke(securityManager);
        assertThat(disAllowedPrefixes).contains("com.evil.exploit.");

        Method checkStatusMethod = SerializeSecurityManager.class.getDeclaredMethod("getCheckStatus");
        checkStatusMethod.setAccessible(true);
        assertThat(checkStatusMethod.invoke(securityManager)).isEqualTo(SerializeCheckStatus.WARN);
    }

    @Test
    @DisplayName("当未配置自定义白名单包时安全防御不抛异常且包含框架基线包")
    void testSerializeSecurityWithEmptyConfig() throws Exception {
        AtengDubboProperties properties = new AtengDubboProperties();
        properties.getSecurity().getSerialize().setAllowPackages(null);
        properties.getSecurity().getSerialize().setDisallowPackages(null);

        AtengDubboAutoConfiguration autoConfig = new AtengDubboAutoConfiguration(properties);
        autoConfig.atengDubboApplicationConfigCustomizer(properties).afterSingletonsInstantiated();

        SerializeSecurityManager securityManager = FrameworkModel.defaultModel()
                .getBeanFactory()
                .getBean(SerializeSecurityManager.class);
        assertThat(securityManager).isNotNull();

        Method method = SerializeSecurityManager.class.getDeclaredMethod("getAllowedPrefix");
        method.setAccessible(true);
        @SuppressWarnings("unchecked")
        Set<String> allowedPrefixes = (Set<String>) method.invoke(securityManager);

        assertThat(allowedPrefixes).contains("io.github.atengk.");
    }
}
