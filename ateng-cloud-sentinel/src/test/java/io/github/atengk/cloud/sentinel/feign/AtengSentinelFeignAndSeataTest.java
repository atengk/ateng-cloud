package io.github.atengk.cloud.sentinel.feign;

import com.alibaba.csp.sentinel.context.ContextUtil;
import com.alibaba.csp.sentinel.slots.block.RuleConstant;
import com.alibaba.csp.sentinel.slots.block.degrade.DegradeException;
import com.alibaba.csp.sentinel.slots.block.degrade.DegradeRule;
import com.alibaba.csp.sentinel.slots.block.degrade.DegradeRuleManager;
import feign.FeignException;
import feign.InvocationHandlerFactory;
import feign.Request;
import feign.RequestLine;
import feign.Response;
import feign.Target;
import feign.codec.Decoder;
import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.cloud.sentinel.code.SentinelResultCode;
import io.github.atengk.cloud.sentinel.fallback.AtengFallbackFactory;
import io.github.atengk.cloud.sentinel.fallback.SeataTransactionGuard;
import io.github.atengk.cloud.sentinel.policy.SentinelTracePolicy;
import io.github.atengk.cloud.sentinel.properties.AtengSentinelProperties;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link AtengSentinelFeignBuilder} 对称熔断豁免、外层工厂组合与 {@link SeataTransactionGuard} 协同防卫单元测试
 *
 * @author Ateng
 * @since 2026-12-27
 */
class AtengSentinelFeignAndSeataTest {

    @AfterEach
    void tearDown() {
        DegradeRuleManager.loadRules(Collections.emptyList());
        SeataTransactionGuard.setXidSupplierOverride(null);
        SeataTransactionGuard.setGlobalDefenseEnabled(true);
        ContextUtil.exit();
    }

    @Test
    @DisplayName("AtengSentinelFeignBuilder 优雅支持外部 invocationHandlerFactory 且豁免普通 BusinessException 与 404 不误熔断")
    void shouldComposeInvocationHandlerFactoryAndExemptBizAnd404FromCircuitBreaker() {
        String resource = "GET:http://inventory-service/api/stock";
        DegradeRule rule = new DegradeRule(resource)
                .setGrade(RuleConstant.DEGRADE_GRADE_EXCEPTION_COUNT)
                .setCount(0)
                .setMinRequestAmount(1)
                .setStatIntervalMs(60_000)
                .setTimeWindow(10);
        DegradeRuleManager.loadRules(List.of(rule));

        AtomicInteger statusCode = new AtomicInteger(200);
        AtomicInteger outerWrapHits = new AtomicInteger(0);
        InvocationHandlerFactory outerFactory = (target, dispatch) -> (proxy, method, args) -> {
            if ("equals".equals(method.getName())) {
                return proxy == args[0];
            }
            if ("hashCode".equals(method.getName())) {
                return System.identityHashCode(proxy);
            }
            if ("toString".equals(method.getName())) {
                return "outer-" + target.name();
            }
            outerWrapHits.incrementAndGet();
            return dispatch.get(method).invoke(args);
        };

        InventoryFeignClient client = new AtengSentinelFeignBuilder(new SentinelTracePolicy(new AtengSentinelProperties()))
                .addCapability(new feign.Capability() {})
                .invocationHandlerFactory(outerFactory)
                .client((request, options) -> {
                    int code = statusCode.get();
                    if (code == 299) {
                        throw new BusinessException(20001, "库存不足");
                    }
                    return Response.builder()
                            .request(request)
                            .status(code)
                            .headers(Collections.emptyMap())
                            .body("payload", StandardCharsets.UTF_8)
                            .build();
                })
                .decoder((Decoder) (response, type) -> "ok")
                .target(new Target.HardCodedTarget<>(InventoryFeignClient.class, "inventory-service", "http://inventory-service"));

        // 1. 代理 equals/toString 自反性 & 组合外层工厂无 UnsupportedOperationException
        assertThat(client.equals(client)).isTrue();
        assertThat(client.toString()).contains("inventory-service");

        // 2. 连续 3 次下游业务异常与 404 均被对称豁免，绝不触发 DegradeRule 熔断
        statusCode.set(299);
        for (int i = 0; i < 3; i++) {
            assertThatThrownBy(client::queryStock)
                    .isInstanceOf(BusinessException.class)
                    .hasMessage("库存不足");
        }
        statusCode.set(404);
        assertThatThrownBy(client::queryStock).isInstanceOf(FeignException.NotFound.class);
        statusCode.set(200);
        assertThat(client.queryStock()).isEqualTo("ok");

        // 3. 下游 500 属于真实故障，触发 Tracer.traceEntry（count=0 时单次真实故障即打开熔断器，规避 LeapArray 跨桶边界抖动）
        statusCode.set(500);
        assertThatThrownBy(client::queryStock).isInstanceOf(FeignException.InternalServerError.class);
        statusCode.set(200);
        assertThatThrownBy(client::queryStock)
                .isInstanceOf(java.lang.reflect.UndeclaredThrowableException.class)
                .hasCauseInstanceOf(DegradeException.class);
        assertThat(outerWrapHits.get()).isGreaterThanOrEqualTo(5);
    }

    @Test
    @DisplayName("AtengFallbackFactory 活跃 Seata 全局事务内自动拦截柔性假数据与空容器返回，且对默认严格异常与显式放行零冲突")
    void shouldGuardSoftFallbackOnActiveSeataTransaction() {
        SoftInventoryFallbackFactory softFactory = new SoftInventoryFallbackFactory();
        InventoryFeignClient softProxy = softFactory.create(new RuntimeException("timeout"));

        // 1. 无活跃全局事务时正常返回柔性 Mock 值与空列表
        assertThat(softProxy.queryStock()).isEqualTo("cached-stock");
        assertThat(softProxy.listItems()).isEmpty();

        // 2. 存在活跃 Seata XID 时，自动拦截柔性返回值与空容器返回并抛出保留因果链的 BusinessException
        SeataTransactionGuard.setXidSupplierOverride(() -> "192.168.1.10:8091:100001");
        assertThatThrownBy(softProxy::queryStock)
                .isInstanceOf(BusinessException.class)
                .hasMessageContaining("192.168.1.10:8091:100001")
                .hasCauseInstanceOf(RuntimeException.class);
        assertThatThrownBy(softProxy::listItems)
                .isInstanceOf(BusinessException.class)
                .hasMessageContaining("强制阻断回滚");

        // 3. 默认严格模式本身已抛出 4202，不二次改写（保留原异常）
        StrictInventoryFallbackFactory strictFactory = new StrictInventoryFallbackFactory();
        InventoryFeignClient strictProxy = strictFactory.create(new RuntimeException("conn refused"));
        assertThatThrownBy(strictProxy::queryStock)
                .isInstanceOf(BusinessException.class)
                .satisfies(ex -> assertThat(((BusinessException) ex).getResultCode()).isEqualTo(SentinelResultCode.DEGRADE))
                .hasMessageContaining("Feign 远程调用熔断降级");

        // 4. 子类覆写 allowSoftFallbackInGlobalTransaction=true 显式放行只读弱依赖
        ReadOnlyOptInFallbackFactory readOnlyFactory = new ReadOnlyOptInFallbackFactory();
        assertThat(readOnlyFactory.create(new RuntimeException("timeout")).queryStock()).isEqualTo("weak-read-cache");

        // 5. 关闭全局防卫开关时，默认实例不再拦截；但显式开启实例级配置的工厂仍受保护（无静态短路冲突）
        SeataTransactionGuard.setGlobalDefenseEnabled(false);
        assertThat(softProxy.queryStock()).isEqualTo("cached-stock");

        AtengSentinelProperties instanceEnabledProps = new AtengSentinelProperties();
        instanceEnabledProps.getFallback().setSeataDefenseEnabled(true);
        softFactory.setSentinelProperties(instanceEnabledProps);
        assertThatThrownBy(softProxy::queryStock)
                .isInstanceOf(BusinessException.class)
                .hasMessageContaining("强制阻断回滚");
    }

    interface InventoryFeignClient {
        @RequestLine("GET /api/stock")
        String queryStock();

        @RequestLine("GET /api/items")
        List<String> listItems();
    }

    static class SoftInventoryFallbackFactory extends AtengFallbackFactory<InventoryFeignClient> {
        @Override
        protected Object handleFallback(Method method, Object[] args, Throwable cause) {
            if ("queryStock".equals(method.getName())) {
                return "cached-stock";
            }
            return null; // 触发空集合兜底
        }
    }

    static class StrictInventoryFallbackFactory extends AtengFallbackFactory<InventoryFeignClient> {
    }

    static class ReadOnlyOptInFallbackFactory extends AtengFallbackFactory<InventoryFeignClient> {
        @Override
        protected boolean allowSoftFallbackInGlobalTransaction() {
            return true;
        }

        @Override
        protected Object handleFallback(Method method, Object[] args, Throwable cause) {
            return "weak-read-cache";
        }
    }
}
