package io.github.atengk.cloud.sentinel.aspect;

import com.alibaba.csp.sentinel.annotation.SentinelResource;
import com.alibaba.csp.sentinel.slots.block.RuleConstant;
import com.alibaba.csp.sentinel.slots.block.degrade.DegradeException;
import com.alibaba.csp.sentinel.slots.block.degrade.DegradeRule;
import com.alibaba.csp.sentinel.slots.block.degrade.DegradeRuleManager;
import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.cloud.sentinel.policy.SentinelTracePolicy;
import io.github.atengk.cloud.sentinel.properties.AtengSentinelProperties;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.aop.aspectj.annotation.AspectJProxyFactory;

import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link AtengSentinelResourceAspect} 对称业务异常豁免与熔断保护单元测试
 *
 * @author Ateng
 * @since 2026-12-27
 */
class AtengSentinelResourceAspectTest {

    @AfterEach
    void tearDown() {
        DegradeRuleManager.loadRules(Collections.emptyList());
    }

    @Test
    @DisplayName("默认策略下 @SentinelResource 抛出普通 BusinessException 应跳过追踪与 fallback 原样透传，绝不误熔断")
    void shouldExemptBusinessExceptionAndSkipFallbackByDefault() {
        String resource = "aspect-biz-exempt-test";
        DegradeRule rule = new DegradeRule(resource)
                .setGrade(RuleConstant.DEGRADE_GRADE_EXCEPTION_COUNT)
                .setCount(0)
                .setMinRequestAmount(1)
                .setStatIntervalMs(60_000)
                .setTimeWindow(10);
        DegradeRuleManager.loadRules(List.of(rule));

        DemoService proxy = createProxy(new AtengSentinelProperties());

        // 连续抛出 5 次普通 BusinessException：均原样透传（不走 fallback），且绝对不触发熔断
        for (int i = 0; i < 5; i++) {
            assertThatThrownBy(() -> proxy.defaultResource(true, false))
                    .isInstanceOf(BusinessException.class)
                    .hasMessage("库存不足");
        }
        assertThat(proxy.defaultResource(false, false)).isEqualTo("ok");

        // 抛出真实系统故障 RuntimeException：异常数超过阈值 0 后打开熔断器，后续正常调用触发 DegradeException 并进入 fallback
        assertThat(proxy.defaultResource(false, true)).isEqualTo("fallback:IllegalStateException:db error");
        assertThat(proxy.defaultResource(false, false)).startsWith("fallback:DegradeException:");
    }

    @Test
    @DisplayName("注解显式收缩 exceptionsToTrace=BusinessException.class 时应完全尊重注解配置并触发 fallback")
    void shouldHonorExplicitAnnotationExceptionsToTrace() {
        String resource = "aspect-explicit-trace-biz";
        DegradeRule rule = new DegradeRule(resource)
                .setGrade(RuleConstant.DEGRADE_GRADE_EXCEPTION_COUNT)
                .setCount(0)
                .setMinRequestAmount(1)
                .setStatIntervalMs(60_000)
                .setTimeWindow(10);
        DegradeRuleManager.loadRules(List.of(rule));

        DemoService proxy = createProxy(new AtengSentinelProperties());

        assertThat(proxy.explicitTraceBusiness()).isEqualTo("explicit-fallback:BusinessException:explicit biz");
        assertThat(proxy.explicitTraceBusiness()).startsWith("explicit-fallback:DegradeException:");
    }

    private static DemoService createProxy(AtengSentinelProperties properties) {
        AspectJProxyFactory factory = new AspectJProxyFactory(new DemoService());
        factory.addAspect(new AtengSentinelResourceAspect(new SentinelTracePolicy(properties)));
        return factory.getProxy();
    }

    public static class DemoService {

        @SentinelResource(value = "aspect-biz-exempt-test", fallback = "onFallback")
        public String defaultResource(boolean throwBiz, boolean throwSys) {
            if (throwBiz) {
                throw new BusinessException(10001, "库存不足");
            }
            if (throwSys) {
                throw new IllegalStateException("db error");
            }
            return "ok";
        }

        public String onFallback(boolean throwBiz, boolean throwSys, Throwable ex) {
            return "fallback:" + ex.getClass().getSimpleName() + ":" + ex.getMessage();
        }

        @SentinelResource(
                value = "aspect-explicit-trace-biz",
                exceptionsToTrace = BusinessException.class,
                fallback = "onExplicitFallback"
        )
        public String explicitTraceBusiness() {
            throw new BusinessException(10002, "explicit biz");
        }

        public String onExplicitFallback(Throwable ex) {
            return "explicit-fallback:" + ex.getClass().getSimpleName() + ":" + ex.getMessage();
        }
    }
}
