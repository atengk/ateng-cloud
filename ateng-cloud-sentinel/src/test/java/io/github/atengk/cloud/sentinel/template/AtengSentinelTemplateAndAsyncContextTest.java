package io.github.atengk.cloud.sentinel.template;

import com.alibaba.csp.sentinel.EntryType;
import com.alibaba.csp.sentinel.context.Context;
import com.alibaba.csp.sentinel.context.ContextUtil;
import com.alibaba.csp.sentinel.slots.block.RuleConstant;
import com.alibaba.csp.sentinel.slots.block.authority.AuthorityRule;
import com.alibaba.csp.sentinel.slots.block.authority.AuthorityRuleManager;
import com.alibaba.csp.sentinel.slots.block.degrade.DegradeRule;
import com.alibaba.csp.sentinel.slots.block.degrade.DegradeRuleManager;
import com.alibaba.csp.sentinel.slots.block.flow.FlowRule;
import com.alibaba.csp.sentinel.slots.block.flow.FlowRuleManager;
import com.alibaba.csp.sentinel.slots.block.flow.param.ParamFlowRule;
import com.alibaba.csp.sentinel.slots.block.flow.param.ParamFlowRuleManager;
import io.github.atengk.boot.core.context.AsyncContext;
import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.cloud.sentinel.code.SentinelResultCode;
import io.github.atengk.cloud.sentinel.context.SentinelAsyncContextSnapshotProvider;
import io.github.atengk.cloud.sentinel.endpoint.SentinelBlockCounter;
import io.github.atengk.cloud.sentinel.policy.SentinelTracePolicy;
import io.github.atengk.cloud.sentinel.properties.AtengSentinelProperties;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link AtengSentinelTemplate} 编程式门面与 {@link SentinelAsyncContextSnapshotProvider} 异步上下文透传单元测试
 *
 * @author Ateng
 * @since 2026-12-27
 */
class AtengSentinelTemplateAndAsyncContextTest {

    @AfterEach
    void tearDown() {
        FlowRuleManager.loadRules(Collections.emptyList());
        DegradeRuleManager.loadRules(Collections.emptyList());
        ParamFlowRuleManager.loadRules(Collections.emptyList());
        AuthorityRuleManager.loadRules(Collections.emptyList());
        ContextUtil.exit();
    }

    @Test
    @DisplayName("编程式同步执行：支持流控/热点/授权拦截、普通 BusinessException 熔断豁免与确定性上下文清理")
    void shouldExecuteSyncWithRulesAndExemptBusinessException() {
        SentinelBlockCounter counter = new SentinelBlockCounter();
        AtengSentinelTemplate template = new AtengSentinelTemplate(
                new SentinelTracePolicy(new AtengSentinelProperties()), counter);

        // 1. 空白资源名 Fail-Fast
        assertThatThrownBy(() -> template.execute("  ", () -> "x"))
                .isInstanceOf(IllegalArgumentException.class);

        // 2. 流控阻断转受管 BusinessException(4201) 并联动计数，保留 BlockException 因果链
        FlowRuleManager.loadRules(List.of(new FlowRule("tpl:flow").setGrade(RuleConstant.FLOW_GRADE_QPS).setCount(0)));
        assertThatThrownBy(() -> template.execute("tpl:flow", () -> "ok"))
                .isInstanceOf(BusinessException.class)
                .satisfies(ex -> assertThat(((BusinessException) ex).getResultCode()).isEqualTo(SentinelResultCode.FLOW_LIMIT))
                .hasCauseInstanceOf(com.alibaba.csp.sentinel.slots.block.flow.FlowException.class);
        assertThat(counter.getFlowCount()).isEqualTo(1L);
        assertThat(ContextUtil.getContext()).isNull();

        // 3. 柔性 blockFallback
        String fallbackVal = template.execute("tpl:flow", () -> "ok", ex -> "degraded-val");
        assertThat(fallbackVal).isEqualTo("degraded-val");

        // 4. 热点参数限流（ParamFlowRule）
        ParamFlowRule paramRule = new ParamFlowRule("tpl:hot").setParamIdx(0).setGrade(RuleConstant.FLOW_GRADE_QPS).setCount(0);
        ParamFlowRuleManager.loadRules(List.of(paramRule));
        assertThatThrownBy(() -> template.executeWithParams("tpl:hot", () -> "ok", "sku-999"))
                .isInstanceOf(BusinessException.class)
                .satisfies(ex -> assertThat(((BusinessException) ex).getResultCode()).isEqualTo(SentinelResultCode.PARAM_FLOW_LIMIT));

        // 5. 指定 origin 命中 AuthorityRule 黑名单
        AuthorityRule authRule = new AuthorityRule();
        authRule.setResource("tpl:auth");
        authRule.setLimitApp("blocked-partner");
        authRule.setStrategy(RuleConstant.AUTHORITY_BLACK);
        AuthorityRuleManager.loadRules(List.of(authRule));
        assertThatThrownBy(() -> template.execute("tpl:auth", EntryType.IN, "blocked-partner", () -> "ok", null))
                .isInstanceOf(BusinessException.class)
                .satisfies(ex -> assertThat(((BusinessException) ex).getResultCode()).isEqualTo(SentinelResultCode.AUTHORITY_BLOCK));
        assertThat(ContextUtil.getContext()).isNull();

        // 6. 普通 BusinessException 豁免不触发 DegradeRule
        DegradeRule degradeRule = new DegradeRule("tpl:degrade")
                .setGrade(RuleConstant.DEGRADE_GRADE_EXCEPTION_COUNT)
                .setCount(0)
                .setMinRequestAmount(1)
                .setStatIntervalMs(60_000)
                .setTimeWindow(10);
        DegradeRuleManager.loadRules(List.of(degradeRule));
        for (int i = 0; i < 3; i++) {
            assertThatThrownBy(() -> template.execute("tpl:degrade", () -> {
                throw new BusinessException(10001, "业务校验不通过");
            })).isInstanceOf(BusinessException.class);
        }
        assertThat(template.execute("tpl:degrade", () -> "still-healthy")).isEqualTo("still-healthy");
    }

    @Test
    @DisplayName("编程式 CompletableFuture 异步保护：支持 asyncEntry 占坑、异步故障熔断、阻断返回失败 Future 与零泄漏")
    void shouldExecuteAsyncWithCompletableFuture() throws Exception {
        SentinelBlockCounter counter = new SentinelBlockCounter();
        AtengSentinelTemplate template = new AtengSentinelTemplate(
                new SentinelTracePolicy(new AtengSentinelProperties()), counter);

        String resource = "tpl:async-order";
        DegradeRule degradeRule = new DegradeRule(resource)
                .setGrade(RuleConstant.DEGRADE_GRADE_EXCEPTION_COUNT)
                .setCount(0)
                .setMinRequestAmount(1)
                .setStatIntervalMs(60_000)
                .setTimeWindow(10);
        DegradeRuleManager.loadRules(List.of(degradeRule));

        // 1. 正常异步完成
        CompletableFuture<String> okFuture = template.executeAsync(resource,
                () -> CompletableFuture.completedFuture("async-ok"));
        assertThat(okFuture.get(5, TimeUnit.SECONDS)).isEqualTo("async-ok");

        // 2. 异步抛出普通 BusinessException -> 豁免不熔断
        CompletableFuture<String> bizFailFuture = template.executeAsync(resource,
                () -> CompletableFuture.failedFuture(new BusinessException(10005, "订单状态异常")));
        assertThatThrownBy(() -> bizFailFuture.get(5, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(BusinessException.class);
        assertThat(template.executeAsync(resource, () -> CompletableFuture.completedFuture("still-ok")).get(5, TimeUnit.SECONDS))
                .isEqualTo("still-ok");

        // 3. 异步抛出系统故障 RuntimeException -> 追踪并在超过异常数阈值 0 后熔断下一次异步调用
        CompletableFuture<String> sysFailFuture = template.executeAsync(resource,
                () -> CompletableFuture.failedFuture(new IllegalStateException("downstream timeout")));
        assertThatThrownBy(() -> sysFailFuture.get(5, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(IllegalStateException.class);

        CompletableFuture<String> blockedFuture = template.executeAsync(resource,
                () -> CompletableFuture.completedFuture("should-be-blocked"));
        assertThatThrownBy(() -> blockedFuture.get(5, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(BusinessException.class)
                .satisfies(ex -> assertThat(((BusinessException) ex.getCause()).getResultCode())
                        .isEqualTo(SentinelResultCode.DEGRADE));
        assertThat(counter.getDegradeCount()).isEqualTo(1L);
    }

    @Test
    @DisplayName("SentinelAsyncContextSnapshotProvider 通过 AsyncContext SPI 跨线程透传 contextName 与 origin 且在出口无残留")
    void shouldPropagateSentinelContextAcrossManagedThreadPool() throws Exception {
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        executor.setCorePoolSize(1);
        executor.setMaxPoolSize(1);
        executor.setThreadNamePrefix("test-sentinel-async-");
        executor.initialize();

        try {
            ContextUtil.enter("order-create-ctx", "gateway-edge");
            Runnable wrapped = AsyncContext.wrap(() -> {
                Context workerCtx = ContextUtil.getContext();
                assertThat(workerCtx).isNotNull();
                assertThat(workerCtx.getName()).isEqualTo("order-create-ctx");
                assertThat(workerCtx.getOrigin()).isEqualTo("gateway-edge");
            });
            ContextUtil.exit();

            executor.submit(wrapped).get(5, TimeUnit.SECONDS);

            // 验证工作线程退出后已彻底清理 Context，绝不污染复用线程
            AtomicReference<Context> residual = new AtomicReference<>();
            executor.submit(() -> residual.set(ContextUtil.getContext())).get(5, TimeUnit.SECONDS);
            assertThat(residual.get()).isNull();

            // 验证 CallerRuns（工作线程已存在上下文）不覆盖也不误清原有上下文
            SentinelAsyncContextSnapshotProvider provider = new SentinelAsyncContextSnapshotProvider();
            ContextUtil.enter("existing-ctx", "existing-origin");
            Object prev = provider.capturePrevious();
            provider.apply(new SentinelAsyncContextSnapshotProvider.SentinelContextSnapshot("other-ctx", "other"));
            assertThat(ContextUtil.getContext().getName()).isEqualTo("existing-ctx");
            provider.restore(prev);
            assertThat(ContextUtil.getContext()).isNotNull();
            assertThat(ContextUtil.getContext().getName()).isEqualTo("existing-ctx");
        } finally {
            ContextUtil.exit();
            executor.shutdown();
        }
    }
}
