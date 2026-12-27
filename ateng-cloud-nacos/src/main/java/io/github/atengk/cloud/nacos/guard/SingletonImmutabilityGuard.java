package io.github.atengk.cloud.nacos.guard;

import io.github.atengk.cloud.nacos.properties.AtengNacosProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.BeansException;
import org.springframework.beans.factory.annotation.AnnotatedBeanDefinition;
import org.springframework.beans.factory.config.BeanDefinition;
import org.springframework.beans.factory.config.BeanFactoryPostProcessor;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.context.EnvironmentAware;
import org.springframework.core.annotation.AnnotatedElementUtils;
import org.springframework.core.env.Environment;
import org.springframework.core.type.AnnotationMetadata;
import org.springframework.core.type.MethodMetadata;
import org.springframework.util.ClassUtils;
import org.springframework.util.StringUtils;

import java.lang.annotation.Annotation;

/**
 * 业务单例不可变性架构守卫 (Bean Immutability Guard)
 *
 * <p>微服务专属架构铁律：严禁在承载实际业务逻辑与事务的单例 Bean（{@code @Service}, {@code @Repository},
 * {@code @Controller}, {@code @RestController}, {@code @Component} 及其组合元注解）或 {@code @ConfigurationProperties}
 * 配置类上标注 {@code @RefreshScope}（含 {@code @Bean @RefreshScope} 工厂方法与 {@code scopedTarget.*} 目标定义）。
 * 本守卫在 Spring 容器启动阶段执行全量扫描，凡发现违规定义立即抛出异常快速失败（Fail-Fast），
 * 强行杜绝 Bean 物理销毁导致事务断裂、在途请求熔断与分布式锁悬挂。</p>
 *
 * @author Ateng
 * @since 2026-10-27
 */
public class SingletonImmutabilityGuard implements BeanFactoryPostProcessor, EnvironmentAware {

    private static final Logger log = LoggerFactory.getLogger(SingletonImmutabilityGuard.class);

    public static final String REFRESH_SCOPE_NAME = "refresh";
    public static final String REFRESH_SCOPE_ANNOTATION = "org.springframework.cloud.context.config.annotation.RefreshScope";
    public static final String SCOPED_TARGET_PREFIX = "scopedTarget.";

    private static final String ANN_SERVICE = "org.springframework.stereotype.Service";
    private static final String ANN_REPOSITORY = "org.springframework.stereotype.Repository";
    private static final String ANN_CONTROLLER = "org.springframework.stereotype.Controller";
    private static final String ANN_REST_CONTROLLER = "org.springframework.web.bind.annotation.RestController";
    private static final String ANN_COMPONENT = "org.springframework.stereotype.Component";
    private static final String ANN_CONFIGURATION_PROPERTIES = "org.springframework.boot.context.properties.ConfigurationProperties";

    private final AtengNacosProperties properties;
    private Environment environment;

    public SingletonImmutabilityGuard() {
        this.properties = null;
    }

    public SingletonImmutabilityGuard(AtengNacosProperties properties) {
        this.properties = properties;
    }

    public SingletonImmutabilityGuard(Environment environment) {
        this.properties = null;
        this.environment = environment;
    }

    @Override
    public void setEnvironment(Environment environment) {
        this.environment = environment;
    }

    @Override
    public void postProcessBeanFactory(ConfigurableListableBeanFactory beanFactory) throws BeansException {
        boolean enforce = true;
        if (properties != null && properties.getConfig() != null) {
            enforce = properties.getConfig().isEnforceBeanImmutability();
        } else if (environment != null) {
            Boolean flag = environment.getProperty("ateng.cloud.nacos.config.enforce-bean-immutability", Boolean.class);
            if (flag != null) {
                enforce = flag;
            }
        }
        if (!enforce) {
            return;
        }

        ClassLoader classLoader = beanFactory.getBeanClassLoader();
        String[] beanNames = beanFactory.getBeanDefinitionNames();
        for (String beanName : beanNames) {
            BeanDefinition beanDefinition = beanFactory.getBeanDefinition(beanName);
            if (isRefreshScoped(beanName, beanDefinition, beanFactory)) {
                checkBusinessSingletonViolation(beanName, beanDefinition, classLoader);
            }
        }
    }

    private boolean isRefreshScoped(String beanName, BeanDefinition bd, ConfigurableListableBeanFactory beanFactory) {
        if (REFRESH_SCOPE_NAME.equalsIgnoreCase(bd.getScope())) {
            return true;
        }
        // Spring Cloud @RefreshScope 默认开启 ScopedProxyMode.TARGET_CLASS，代理 Bean 名为 foo，目标 Bean 名为 scopedTarget.foo
        if (!beanName.startsWith(SCOPED_TARGET_PREFIX)) {
            String targetName = SCOPED_TARGET_PREFIX + beanName;
            if (beanFactory.containsBeanDefinition(targetName)) {
                BeanDefinition targetBd = beanFactory.getBeanDefinition(targetName);
                if (REFRESH_SCOPE_NAME.equalsIgnoreCase(targetBd.getScope())) {
                    return true;
                }
            }
        }
        if (bd instanceof AnnotatedBeanDefinition abd) {
            AnnotationMetadata metadata = abd.getMetadata();
            if (metadata.isAnnotated(REFRESH_SCOPE_ANNOTATION)) {
                return true;
            }
            MethodMetadata factoryMethodMetadata = abd.getFactoryMethodMetadata();
            if (factoryMethodMetadata != null && factoryMethodMetadata.isAnnotated(REFRESH_SCOPE_ANNOTATION)) {
                return true;
            }
        }
        return false;
    }

    private void checkBusinessSingletonViolation(String beanName, BeanDefinition bd, ClassLoader classLoader) {
        String role = null;
        if (bd instanceof AnnotatedBeanDefinition abd) {
            MethodMetadata factoryMethod = abd.getFactoryMethodMetadata();
            if (factoryMethod != null) {
                // @Bean @RefreshScope 工厂方法：检查方法注记及返回类型上的业务构造型 / @ConfigurationProperties
                role = detectRoleFromFactoryMethod(factoryMethod, classLoader);
            } else {
                role = detectRoleFromMetadata(abd.getMetadata());
            }
        }
        if (role == null && StringUtils.hasText(bd.getBeanClassName())) {
            role = detectRoleFromClassName(bd.getBeanClassName(), classLoader);
        }
        if (role != null) {
            String displayBeanName = beanName.startsWith(SCOPED_TARGET_PREFIX)
                    ? beanName.substring(SCOPED_TARGET_PREFIX.length()) + " (" + beanName + ")"
                    : beanName;
            String errorMsg = String.format(
                    "【架构红线阻断 (Bean Immutability Invariant)】检测到单例 Bean '%s' 标注了 @RefreshScope 与 %s！" +
                    "严禁在承载实际业务逻辑与事务的单例 Bean 或 @ConfigurationProperties 配置类上使用 @RefreshScope，" +
                    "避免高并发下物理销毁导致在途事务断裂、锁悬挂与代理性能损耗。" +
                    "微服务配置热更必须严格收敛于纯 @ConfigurationProperties 属性 POJO 增量重绑。",
                    displayBeanName, role);
            throw new IllegalStateException(errorMsg);
        }
    }

    private String detectRoleFromMetadata(AnnotationMetadata metadata) {
        if (metadata.isAnnotated(ANN_REST_CONTROLLER)) {
            return "@RestController";
        }
        if (metadata.isAnnotated(ANN_SERVICE)) {
            return "@Service";
        }
        if (metadata.isAnnotated(ANN_REPOSITORY)) {
            return "@Repository";
        }
        if (metadata.isAnnotated(ANN_CONTROLLER)) {
            return "@Controller";
        }
        if (metadata.isAnnotated(ANN_CONFIGURATION_PROPERTIES)) {
            return "@ConfigurationProperties";
        }
        if (metadata.isAnnotated(ANN_COMPONENT)) {
            return "@Component";
        }
        return null;
    }

    private String detectRoleFromFactoryMethod(MethodMetadata factoryMethod, ClassLoader classLoader) {
        if (factoryMethod.isAnnotated(ANN_CONFIGURATION_PROPERTIES)) {
            return "@ConfigurationProperties";
        }
        String returnTypeName = factoryMethod.getReturnTypeName();
        if (StringUtils.hasText(returnTypeName)) {
            return detectRoleFromClassName(returnTypeName, classLoader);
        }
        return null;
    }

    private String detectRoleFromClassName(String className, ClassLoader classLoader) {
        try {
            Class<?> beanClass = ClassUtils.forName(className, classLoader);
            if (hasMetaAnnotation(beanClass, ANN_REST_CONTROLLER)) {
                return "@RestController";
            }
            if (hasMetaAnnotation(beanClass, ANN_SERVICE)) {
                return "@Service";
            }
            if (hasMetaAnnotation(beanClass, ANN_REPOSITORY)) {
                return "@Repository";
            }
            if (hasMetaAnnotation(beanClass, ANN_CONTROLLER)) {
                return "@Controller";
            }
            if (hasMetaAnnotation(beanClass, ANN_CONFIGURATION_PROPERTIES)) {
                return "@ConfigurationProperties";
            }
            if (hasMetaAnnotation(beanClass, ANN_COMPONENT)) {
                return "@Component";
            }
        } catch (Throwable ex) {
            log.debug("跳过无法加载类 [{}] 的元注解反射检测: {}", className, ex.getMessage());
        }
        return null;
    }

    @SuppressWarnings("unchecked")
    private boolean hasMetaAnnotation(Class<?> beanClass, String annotationClassName) {
        try {
            Class<? extends Annotation> annType = (Class<? extends Annotation>) ClassUtils.forName(
                    annotationClassName, beanClass.getClassLoader());
            return AnnotatedElementUtils.hasAnnotation(beanClass, annType);
        } catch (Throwable ex) {
            return false;
        }
    }
}
