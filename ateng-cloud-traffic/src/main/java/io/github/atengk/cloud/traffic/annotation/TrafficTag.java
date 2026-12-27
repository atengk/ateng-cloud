package io.github.atengk.cloud.traffic.annotation;

import org.springframework.core.annotation.AliasFor;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Inherited;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * 声明式流量染色与泳道绑定注解（兼容同步阻塞与 WebFlux {@code Mono}/{@code Flux} 响应式方法）
 *
 * <p>支持标注于方法或类级别，自动为当前执行方法绑定指定流量染色标签与可选泳道名：
 * <ul>
 *     <li>方法级注解优先级高于类级注解；</li>
 *     <li>支持静态常量字符串或 Spring 环境属性占位符（如 {@code ${canary.tag:v2}}），严禁 SpEL；</li>
 *     <li>支持传入基线保留字（{@code baseline} / {@code default} / {@code none}）在当前方法作用域内临时清除上游灰度染色，
 *     退出作用域后确定性还原先前三元组上下文与 MDC，杜绝线程与响应式上下文污染。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-31
 */
@Target({ElementType.METHOD, ElementType.TYPE})
@Retention(RetentionPolicy.RUNTIME)
@Documented
@Inherited
public @interface TrafficTag {

    /**
     * 绑定的流量染色标签（别名）
     *
     * @return 流量染色标签
     */
    @AliasFor("tag")
    String value() default "";

    /**
     * 绑定的流量染色标签，支持静态字符串、{@code ${...}} 占位符及基线保留字（{@code baseline}/{@code default}/{@code none}）
     *
     * @return 流量染色标签
     */
    @AliasFor("value")
    String tag() default "";

    /**
     * 可选所属逻辑泳道名称（支持静态字符串或 {@code ${...}} 占位符，随 Traffic Triad 三元组透传）
     *
     * @return 逻辑泳道名称
     */
    String lane() default "";

    /**
     * 是否强制覆盖当前已有标签
     *
     * <p>{@code true}（默认）：强制切换为当前注解指定标签（或按基线保留字临时清空）并在方法退出时确定性还原；
     * {@code false}：若当前上下文已有有效标签则保留继承，仅在当前无标签时绑定新标签。</p>
     *
     * @return 是否强制覆盖
     */
    boolean override() default true;
}
