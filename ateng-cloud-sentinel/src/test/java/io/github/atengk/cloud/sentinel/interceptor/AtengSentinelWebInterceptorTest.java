package io.github.atengk.cloud.sentinel.interceptor;

import com.alibaba.csp.sentinel.Constants;
import com.alibaba.csp.sentinel.adapter.spring.webmvc_v6x.config.SentinelWebMvcConfig;
import com.alibaba.csp.sentinel.context.ContextUtil;
import com.alibaba.csp.sentinel.slots.block.RuleConstant;
import com.alibaba.csp.sentinel.slots.block.flow.FlowRule;
import com.alibaba.csp.sentinel.slots.block.flow.FlowRuleManager;
import io.github.atengk.cloud.sentinel.cleaner.AtengUrlCleaner;
import io.github.atengk.cloud.sentinel.properties.AtengSentinelProperties;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.HandlerMapping;

import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * {@link AtengSentinelWebInterceptor} 上游 Sentinel 1.8.8 {@code webmvc_v6x} 缺陷修复验证测试
 *
 * @author Ateng
 * @since 2026-12-27
 */
class AtengSentinelWebInterceptorTest {

    @AfterEach
    void tearDown() {
        FlowRuleManager.loadRules(Collections.emptyList());
        ContextUtil.exit();
    }

    @Test
    @DisplayName("修复 Bug 1：httpMethodSpecify=true 时精准区分 GET:/api/orders/{id} 与 POST:/api/orders/{id}")
    void shouldHonorHttpMethodSpecifyAndDifferentiateVerbs() throws Exception {
        SentinelWebMvcConfig config = new SentinelWebMvcConfig();
        config.setHttpMethodSpecify(true);
        config.setUrlCleaner(new AtengUrlCleaner(new AtengSentinelProperties()));

        AtomicReference<String> blockedResource = new AtomicReference<>();
        config.setBlockExceptionHandler((req, resp, resourceName, ex) -> {
            blockedResource.set(resourceName);
            resp.setStatus(429);
        });

        AtengSentinelWebInterceptor interceptor = new AtengSentinelWebInterceptor(config, new AtengSentinelProperties());

        // 仅对 POST:/api/orders/{id} 限流 QPS=0，GET 应不受影响
        FlowRule postRule = new FlowRule("POST:/api/orders/{id}")
                .setGrade(RuleConstant.FLOW_GRADE_QPS)
                .setCount(0);
        FlowRuleManager.loadRules(List.of(postRule));

        MockHttpServletRequest getReq = new MockHttpServletRequest("GET", "/api/orders/1001");
        getReq.setAttribute(HandlerMapping.BEST_MATCHING_PATTERN_ATTRIBUTE, "/api/orders/{id}");
        MockHttpServletResponse getResp = new MockHttpServletResponse();
        assertThat(interceptor.preHandle(getReq, getResp, new Object())).isTrue();
        interceptor.afterCompletion(getReq, getResp, new Object(), null);

        MockHttpServletRequest postReq = new MockHttpServletRequest("POST", "/api/orders/1001");
        postReq.setAttribute(HandlerMapping.BEST_MATCHING_PATTERN_ATTRIBUTE, "/api/orders/{id}");
        MockHttpServletResponse postResp = new MockHttpServletResponse();
        assertThat(interceptor.preHandle(postReq, postResp, new Object())).isFalse();
        assertThat(postResp.getStatus()).isEqualTo(429);
        assertThat(blockedResource.get()).isEqualTo("POST:/api/orders/{id}");
    }

    @Test
    @DisplayName("修复 Bug 2：配置 context-path 时命中 excludePatterns 白名单仍返回空串放行，不被污染为 /api")
    void shouldNotPolluteExcludedUrlWithContextPath() {
        SentinelWebMvcConfig config = new SentinelWebMvcConfig();
        config.setContextPathSpecify(true);
        config.setHttpMethodSpecify(true);
        config.setUrlCleaner(new AtengUrlCleaner(new AtengSentinelProperties()));

        AtengSentinelWebInterceptor interceptor = new AtengSentinelWebInterceptor(config, new AtengSentinelProperties());

        // 白名单路径 /actuator/health -> 必须返回空字符串 ""，绝不变成 "/api" 或 "GET:/api"
        MockHttpServletRequest excluded = new MockHttpServletRequest("GET", "/api/actuator/health");
        excluded.setContextPath("/api");
        excluded.setAttribute(HandlerMapping.BEST_MATCHING_PATTERN_ATTRIBUTE, "/actuator/health");
        assertThat(interceptor.getResourceName(excluded)).isEmpty();

        // 非白名单业务路径 -> 正常拼接 contextPath 与 HTTP 动词前缀
        MockHttpServletRequest normal = new MockHttpServletRequest("DELETE", "/api/orders/999");
        normal.setContextPath("/api");
        normal.setAttribute(HandlerMapping.BEST_MATCHING_PATTERN_ATTRIBUTE, "/orders/{id}");
        assertThat(interceptor.getResourceName(normal)).isEqualTo("DELETE:/api/orders/{id}");

        // 边界防御：contextPath="/api" 与路由 "/api-v2/orders" 不得因前缀子串相同而误判已含 contextPath
        MockHttpServletRequest prefixCollision = new MockHttpServletRequest("GET", "/api/api-v2/orders");
        prefixCollision.setContextPath("/api");
        prefixCollision.setAttribute(HandlerMapping.BEST_MATCHING_PATTERN_ATTRIBUTE, "/api-v2/orders");
        assertThat(interceptor.getResourceName(prefixCollision)).isEqualTo("GET:/api/api-v2/orders");
    }

    @Test
    @DisplayName("真实 Spring MockMvc 切片链验证：httpMethodSpecify=true 下 GET 放行、POST 被限流且白名单旁路")
    void shouldWorkThroughRealMockMvcDispatcherSlice() throws Exception {
        SentinelWebMvcConfig config = new SentinelWebMvcConfig();
        config.setHttpMethodSpecify(true);
        config.setContextPathSpecify(true);
        config.setUrlCleaner(new AtengUrlCleaner(new AtengSentinelProperties()));
        config.setBlockExceptionHandler((req, resp, resourceName, ex) -> resp.setStatus(429));

        AtengSentinelWebInterceptor interceptor = new AtengSentinelWebInterceptor(config, new AtengSentinelProperties());
        MockMvc mockMvc = MockMvcBuilders.standaloneSetup(new SliceOrderController())
                .addInterceptors(interceptor)
                .build();

        FlowRuleManager.loadRules(List.of(
                new FlowRule("POST:/shop/orders/{id}").setGrade(RuleConstant.FLOW_GRADE_QPS).setCount(0),
                new FlowRule("/shop").setGrade(RuleConstant.FLOW_GRADE_QPS).setCount(0)
        ));

        // 1. GET 与 POST 同路径按 HTTP 动词独立隔离：GET 正常返回 200，POST 触发 429
        mockMvc.perform(get("/shop/orders/42").contextPath("/shop"))
                .andExpect(status().isOk())
                .andExpect(content().string("get-42"));
        mockMvc.perform(post("/shop/orders/42").contextPath("/shop"))
                .andExpect(status().isTooManyRequests());

        // 2. 带 context-path 的白名单路径 /actuator/health 彻底旁路，不落入 "/shop" 伪资源规则
        mockMvc.perform(get("/shop/actuator/health").contextPath("/shop"))
                .andExpect(status().isOk())
                .andExpect(content().string("healthy"));
    }

    @RestController
    static class SliceOrderController {
        @GetMapping("/orders/{id}")
        public String getOrder(@PathVariable("id") Long id) {
            return "get-" + id;
        }

        @PostMapping("/orders/{id}")
        public String updateOrder(@PathVariable("id") Long id) {
            return "post-" + id;
        }

        @GetMapping("/actuator/health")
        public String health() {
            return "healthy";
        }
    }

    @Test
    @DisplayName("泛化通配匹配 /** 回落真实路径并兼容 webContextUnify=false 与 sentinel_default_context 保护")
    void shouldHandleWildcardFallbackAndSafeContextName() {
        SentinelWebMvcConfig config = new SentinelWebMvcConfig();
        config.setWebContextUnify(false);
        config.setUrlCleaner(new AtengUrlCleaner(new AtengSentinelProperties()));
        AtengSentinelWebInterceptor interceptor = new AtengSentinelWebInterceptor(config, new AtengSentinelProperties());

        // /** 命中静态排除白名单 /swagger-ui/index.html -> 返回空串跳过
        MockHttpServletRequest wildcardExcluded = new MockHttpServletRequest("GET", "/swagger-ui/index.html");
        wildcardExcluded.setAttribute(HandlerMapping.BEST_MATCHING_PATTERN_ATTRIBUTE, "/**");
        assertThat(interceptor.getResourceName(wildcardExcluded)).isEmpty();

        // /** 命中动态数字路径 /files/889900 -> 清洗收敛为 /files/{id}
        MockHttpServletRequest wildcardNormal = new MockHttpServletRequest("GET", "/files/889900");
        wildcardNormal.setAttribute(HandlerMapping.BEST_MATCHING_PATTERN_ATTRIBUTE, "/**");
        assertThat(interceptor.getResourceName(wildcardNormal)).isEqualTo("/files/{id}");
        assertThat(interceptor.getContextName(wildcardNormal)).isEqualTo("/files/{id}");

        // 防止资源名意外撞车 sentinel_default_context 引发 ContextNameDefineException
        MockHttpServletRequest defaultCtxCollision = new MockHttpServletRequest("GET", "/x");
        defaultCtxCollision.setAttribute(HandlerMapping.BEST_MATCHING_PATTERN_ATTRIBUTE, Constants.CONTEXT_DEFAULT_NAME);
        assertThat(interceptor.getContextName(defaultCtxCollision))
                .isEqualTo(AtengSentinelWebInterceptor.SENTINEL_SPRING_WEB_CONTEXT_NAME);
    }
}
