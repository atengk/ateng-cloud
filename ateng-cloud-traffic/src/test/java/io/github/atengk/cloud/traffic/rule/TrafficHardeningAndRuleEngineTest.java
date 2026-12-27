package io.github.atengk.cloud.traffic.rule;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.cloud.traffic.code.TrafficResultCode;
import io.github.atengk.cloud.traffic.properties.AtengTrafficProperties;
import io.github.atengk.cloud.traffic.properties.AtengTrafficPropertiesValidator;
import io.github.atengk.cloud.traffic.rule.hash.StickyHashPartitioner;
import io.github.atengk.cloud.traffic.rule.matcher.SimpleTrafficEvaluationContext;
import io.github.atengk.cloud.traffic.rule.matcher.TrafficPredicateMatcher;
import io.github.atengk.cloud.traffic.rule.matcher.TrafficRuleMatcher;
import io.github.atengk.cloud.traffic.rule.model.TrafficCondition;
import io.github.atengk.cloud.traffic.rule.model.TrafficFieldSource;
import io.github.atengk.cloud.traffic.rule.model.TrafficMatchOperator;
import io.github.atengk.cloud.traffic.rule.model.TrafficRule;
import io.github.atengk.cloud.traffic.rule.validator.TrafficRuleValidator;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.util.unit.DataSize;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 流量规则引擎扩展能力、万分桶精度、正交盐值、ReDoS 防护与 Fail-Fast 校验对抗性单元测试
 *
 * @author Ateng
 * @since 2026-12-27
 */
class TrafficHardeningAndRuleEngineTest {

    private final StickyHashPartitioner partitioner = new StickyHashPartitioner();
    private final TrafficPredicateMatcher predicateMatcher = new TrafficPredicateMatcher();
    private final TrafficRuleMatcher ruleMatcher = new TrafficRuleMatcher(partitioner, predicateMatcher);

    @Test
    @DisplayName("全量扩展谓词操作符测试：CIDR/NOT_CIDR(IPv4+IPv6)、ANT_PATH、EXISTS/NOT_EXISTS、NOT_PREFIX/SUFFIX/CONTAINS")
    void testExtendedPredicateOperators() {
        // 1. CIDR / NOT_CIDR (含端口与 IPv6 Scope 清洗 + 多网段逗号分隔)
        TrafficCondition cidrCond = TrafficCondition.builder()
                .fieldSource(TrafficFieldSource.IP)
                .operator(TrafficMatchOperator.CIDR)
                .expectedValue("10.10.0.0/16, fe80::/10")
                .build();
        assertThat(predicateMatcher.matches(cidrCond, "10.10.8.25:54321")).isTrue();
        assertThat(predicateMatcher.matches(cidrCond, "[fe80::1%eth0]:8080")).isTrue();
        assertThat(predicateMatcher.matches(cidrCond, "192.168.1.1")).isFalse();
        assertThat(predicateMatcher.matches(cidrCond, "not-an-ip")).isFalse();
        assertThat(predicateMatcher.matches(cidrCond, null)).isFalse();

        TrafficCondition notCidrCond = TrafficCondition.builder()
                .fieldSource(TrafficFieldSource.IP)
                .operator(TrafficMatchOperator.NOT_CIDR)
                .expectedValues(List.of("10.0.0.0/8"))
                .build();
        assertThat(predicateMatcher.matches(notCidrCond, "203.0.113.5")).isTrue();
        assertThat(predicateMatcher.matches(notCidrCond, "10.1.2.3")).isFalse();

        // 2. ANT_PATH (区分大小写与忽略大小写)
        TrafficCondition antPathCond = TrafficCondition.builder()
                .fieldSource(TrafficFieldSource.PATH)
                .operator(TrafficMatchOperator.ANT_PATH)
                .expectedValue("/api/v1/orders/**")
                .caseSensitive(true)
                .build();
        assertThat(predicateMatcher.matches(antPathCond, "/api/v1/orders/1001/detail")).isTrue();
        assertThat(predicateMatcher.matches(antPathCond, "/API/V1/orders/1001")).isFalse();

        TrafficCondition antPathInsensitive = TrafficCondition.builder()
                .fieldSource(TrafficFieldSource.PATH)
                .operator(TrafficMatchOperator.ANT_PATH)
                .expectedValue("/api/v1/orders/*")
                .caseSensitive(false)
                .build();
        assertThat(predicateMatcher.matches(antPathInsensitive, "/API/V1/ORDERS/create")).isTrue();

        // 3. EXISTS / NOT_EXISTS
        TrafficCondition existsCond = TrafficCondition.builder()
                .fieldSource(TrafficFieldSource.HEADER)
                .fieldName("X-Canary-Flag")
                .operator(TrafficMatchOperator.EXISTS)
                .build();
        TrafficCondition notExistsCond = TrafficCondition.builder()
                .fieldSource(TrafficFieldSource.HEADER)
                .fieldName("X-Canary-Flag")
                .operator(TrafficMatchOperator.NOT_EXISTS)
                .build();
        assertThat(predicateMatcher.matches(existsCond, "1")).isTrue();
        assertThat(predicateMatcher.matches(existsCond, "   ")).isFalse();
        assertThat(predicateMatcher.matches(existsCond, null)).isFalse();
        assertThat(predicateMatcher.matches(notExistsCond, null)).isTrue();
        assertThat(predicateMatcher.matches(notExistsCond, "")).isTrue();
        assertThat(predicateMatcher.matches(notExistsCond, "yes")).isFalse();

        // 4. NOT_PREFIX / NOT_SUFFIX / NOT_CONTAINS
        assertThat(predicateMatcher.matches(
                TrafficCondition.builder().operator(TrafficMatchOperator.NOT_PREFIX).expectedValue("/internal").build(),
                "/public/orders")).isTrue();
        assertThat(predicateMatcher.matches(
                TrafficCondition.builder().operator(TrafficMatchOperator.NOT_PREFIX).expectedValue("/internal").build(),
                "/internal/health")).isFalse();

        assertThat(predicateMatcher.matches(
                TrafficCondition.builder().operator(TrafficMatchOperator.NOT_SUFFIX).expectedValue(".test").build(),
                "prod.corp")).isTrue();
        assertThat(predicateMatcher.matches(
                TrafficCondition.builder().operator(TrafficMatchOperator.NOT_SUFFIX).expectedValue(".test").build(),
                "app.test")).isFalse();

        assertThat(predicateMatcher.matches(
                TrafficCondition.builder().operator(TrafficMatchOperator.NOT_CONTAINS).expectedValue("bot").caseSensitive(false).build(),
                "Mozilla/5.0 Chrome")).isTrue();
        assertThat(predicateMatcher.matches(
                TrafficCondition.builder().operator(TrafficMatchOperator.NOT_CONTAINS).expectedValue("bot").caseSensitive(false).build(),
                "GoogleBOT/2.1")).isFalse();
    }

    @Test
    @DisplayName("规则扩展维度测试：METHOD、applyServices、半开时间窗 [validFrom, validTo) 与零模块 Jackson 序列化")
    void testMethodApplyServicesTimeWindowAndJsonRoundTrip() throws Exception {
        Instant from = Instant.parse("2026-12-27T08:00:00Z");
        Instant to = Instant.parse("2026-12-27T10:00:00Z");

        TrafficRule rule = TrafficRule.builder()
                .id("rule-window-svc")
                .name("限时段写接口灰度")
                .priority(5)
                .targetTag("v2")
                .laneName("lane-checkout-v2")
                .applyServices(Set.of("order-service", "payment-service"))
                .validFrom(from)
                .validTo(to)
                .hashSalt("exp-checkout-2026")
                .percentageDecimal(100.0d)
                .addCondition(TrafficCondition.builder()
                        .fieldSource(TrafficFieldSource.METHOD)
                        .operator(TrafficMatchOperator.EXACT)
                        .expectedValue("POST")
                        .caseSensitive(false)
                        .build())
                .build();

        SimpleTrafficEvaluationContext postCtx = SimpleTrafficEvaluationContext.builder()
                .method("post")
                .path("/api/v1/orders")
                .build();

        // 1. 匹配应用 + 有效半开时间窗 [from, to)
        assertThat(ruleMatcher.matchRule(List.of(rule), postCtx, "ORDER-SERVICE", from)).isSameAs(rule);
        assertThat(ruleMatcher.matchRule(List.of(rule), postCtx, "order-service", from.plusSeconds(3600))).isSameAs(rule);

        // 2. 边界排除：早于 validFrom / 等于 validTo / 非适用服务 / GET 方法
        assertThat(ruleMatcher.matchRule(List.of(rule), postCtx, "order-service", from.minusMillis(1))).isNull();
        assertThat(ruleMatcher.matchRule(List.of(rule), postCtx, "order-service", to)).isNull();
        assertThat(ruleMatcher.matchRule(List.of(rule), postCtx, "inventory-service", from)).isNull();
        assertThat(ruleMatcher.matchRule(List.of(rule),
                SimpleTrafficEvaluationContext.builder().method("GET").build(), "order-service", from)).isNull();

        // 3. 零额外模块（裸 new ObjectMapper()）JSON 往返序列化校验
        ObjectMapper bareMapper = new ObjectMapper();
        String json = bareMapper.writeValueAsString(rule);
        assertThat(json).contains("2026-12-27T08:00:00Z").contains("lane-checkout-v2").contains("exp-checkout-2026");
        TrafficRule restored = bareMapper.readValue(json, TrafficRule.class);
        assertThat(restored).isEqualTo(rule);
    }

    @Test
    @DisplayName("万分位粘性哈希精度、100 桶数学等价性、单调递增、正交实验盐值与 100% 缺键直通测试")
    void testBasisPointsPrecisionMonotonicitySaltAndFullTraffic() {
        // 1. 10,000 个键逐位验证 basisPoint / 100 == bucket100 且整型与浮点等价
        int hit05Percent = 0;
        for (int i = 0; i < 10_000; i++) {
            String key = "user-bp-" + i;
            int b100 = partitioner.partition(key);
            int bp = partitioner.partitionBasisPoints(key);
            assertThat(bp / 100).isEqualTo(b100);
            assertThat(partitioner.isHit(key, 20)).isEqualTo(partitioner.isHit(key, 20.0d));

            // 严格单调递增：0.25% ⊆ 0.50% ⊆ 1.00% ⊆ 10.00%
            boolean hit025 = partitioner.isHit(key, 0.25d);
            boolean hit050 = partitioner.isHit(key, 0.50d);
            boolean hit100 = partitioner.isHit(key, 1.00d);
            boolean hit1000 = partitioner.isHit(key, 10.00d);
            if (hit025) {
                assertThat(hit050).isTrue();
            }
            if (hit050) {
                hit05Percent++;
                assertThat(hit100).isTrue();
            }
            if (hit100) {
                assertThat(hit1000).isTrue();
            }
        }
        // 0.50% 放量在 10,000 样本中应接近 50 人（允许统计波动 20~90）
        assertThat(hit05Percent).isBetween(20, 90);

        // 2. 正交实验盐值：空盐与无盐 100% 等价，不同盐值桶位独立不重合
        int sameBucketCount = 0;
        for (int i = 0; i < 1000; i++) {
            String key = "exp-user-" + i;
            assertThat(partitioner.partition(key, "")).isEqualTo(partitioner.partition(key));
            assertThat(partitioner.partition(key, null)).isEqualTo(partitioner.partition(key));
            if (partitioner.partition(key, "exp-alpha") == partitioner.partition(key, "exp-beta")) {
                sameBucketCount++;
            }
        }
        assertThat(sameBucketCount).isLessThan(40); // 随机期望 ~10/1000

        // 3. 优先级 percentageRange -> percentageDecimal -> percentage，以及 100% 缺 hashKey 直通
        SimpleTrafficEvaluationContext emptyCtx = SimpleTrafficEvaluationContext.builder().build();
        assertThat(ruleMatcher.matchesPercentage(
                TrafficRule.builder().id("r1").targetTag("v2").percentageRange(0, 100).build(), emptyCtx)).isTrue();
        assertThat(ruleMatcher.matchesPercentage(
                TrafficRule.builder().id("r2").targetTag("v2").percentageDecimal(100.0d).build(), emptyCtx)).isTrue();
        assertThat(ruleMatcher.matchesPercentage(
                TrafficRule.builder().id("r3").targetTag("v2").percentageDecimal(0.0d).percentage(100).build(), emptyCtx)).isFalse();
    }

    @Test
    @DisplayName("ReDoS 恶意嵌套量词与超长输入防护测试（毫秒内拦截绝不卡死 CPU）")
    void testRedosAndOversizedInputGuard() {
        TrafficCondition redosCond = TrafficCondition.builder()
                .fieldSource(TrafficFieldSource.HEADER)
                .fieldName("X-Test")
                .operator(TrafficMatchOperator.REGEX)
                .expectedValue("(a+)+$")
                .build();

        long start = System.nanoTime();
        boolean matched = predicateMatcher.matches(redosCond, "a".repeat(50) + "!");
        long elapsedMs = (System.nanoTime() - start) / 1_000_000L;

        assertThat(matched).isFalse();
        assertThat(elapsedMs).isLessThan(500L);
        assertThat(TrafficRuleValidator.isSafeRegex("(a+)+$", true)).isFalse();
        assertThat(TrafficRuleValidator.isSafeRegex("(.*)+", true)).isFalse();
        assertThat(TrafficRuleValidator.isSafeRegex("a".repeat(257), true)).isFalse();

        // 超长输入 > 4096 保护
        TrafficCondition safeRegex = TrafficCondition.builder()
                .operator(TrafficMatchOperator.REGEX)
                .expectedValue("^a+$")
                .build();
        assertThat(predicateMatcher.matches(safeRegex, "a".repeat(4097))).isFalse();
        assertThat(predicateMatcher.matches(safeRegex, "a".repeat(100))).isTrue();
    }

    @Test
    @DisplayName("TrafficRuleValidator 与 AtengTrafficPropertiesValidator 启动期全量 Fail-Fast 校验测试")
    void testValidatorsFailFast() {
        // 1. 重复规则 ID
        TrafficRule r1 = TrafficRule.builder().id("dup-1").targetTag("v2").build();
        TrafficRule r2 = TrafficRule.builder().id("dup-1").targetTag("v3").build();
        assertThatThrownBy(() -> TrafficRuleValidator.validateRules(List.of(r1, r2)))
                .isInstanceOf(BusinessException.class)
                .extracting(ex -> ((BusinessException) ex).getResultCode())
                .isEqualTo(TrafficResultCode.INVALID_TRAFFIC_RULE);

        // 2. 时间窗颠倒
        TrafficRule badWindow = TrafficRule.builder()
                .id("bad-win").targetTag("v2")
                .validFrom(Instant.parse("2026-12-28T00:00:00Z"))
                .validTo(Instant.parse("2026-12-27T00:00:00Z"))
                .build();
        assertThatThrownBy(() -> TrafficRuleValidator.validateRule(badWindow))
                .isInstanceOf(BusinessException.class);

        // 3. 非 EXISTS 条件缺少期望值 / 非法 CIDR / ReDoS 正则
        TrafficRule emptyExpected = TrafficRule.builder()
                .id("empty-exp").targetTag("v2")
                .addCondition(TrafficCondition.builder()
                        .fieldSource(TrafficFieldSource.HEADER).fieldName("X-A")
                        .operator(TrafficMatchOperator.EXACT).build())
                .build();
        assertThatThrownBy(() -> TrafficRuleValidator.validateRule(emptyExpected))
                .isInstanceOf(BusinessException.class);

        TrafficRule badCidr = TrafficRule.builder()
                .id("bad-cidr").targetTag("v2")
                .addCondition(TrafficCondition.builder()
                        .fieldSource(TrafficFieldSource.IP)
                        .operator(TrafficMatchOperator.CIDR)
                        .expectedValue("10.0.0.1/99").build())
                .build();
        assertThatThrownBy(() -> TrafficRuleValidator.validateRule(badCidr))
                .isInstanceOf(BusinessException.class);

        TrafficRule badRegex = TrafficRule.builder()
                .id("bad-regex").targetTag("v2")
                .addCondition(TrafficCondition.builder()
                        .fieldSource(TrafficFieldSource.PATH)
                        .operator(TrafficMatchOperator.REGEX)
                        .expectedValue("(a+)+$").build())
                .build();
        assertThatThrownBy(() -> TrafficRuleValidator.validateRule(badRegex))
                .isInstanceOf(BusinessException.class);

        // 4. AtengTrafficPropertiesValidator 校验非法配置项
        AtengTrafficProperties badCacheTtl = new AtengTrafficProperties();
        badCacheTtl.setCacheTtl(Duration.ZERO);
        assertThatThrownBy(() -> new AtengTrafficPropertiesValidator(badCacheTtl).afterPropertiesSet())
                .isInstanceOf(IllegalArgumentException.class);

        AtengTrafficProperties badStatus = new AtengTrafficProperties();
        badStatus.setRejectHttpStatus(500);
        assertThatThrownBy(() -> new AtengTrafficPropertiesValidator(badStatus).afterPropertiesSet())
                .isInstanceOf(IllegalArgumentException.class);

        AtengTrafficProperties badProxyCidr = new AtengTrafficProperties();
        badProxyCidr.setTrustedProxyCidrs(List.of("invalid-cidr/33"));
        assertThatThrownBy(() -> new AtengTrafficPropertiesValidator(badProxyCidr).afterPropertiesSet())
                .isInstanceOf(IllegalArgumentException.class);

        AtengTrafficProperties badMaxSize = new AtengTrafficProperties();
        badMaxSize.getNacos().setMaxContentSize(DataSize.ofBytes(0));
        assertThatThrownBy(() -> new AtengTrafficPropertiesValidator(badMaxSize).afterPropertiesSet())
                .isInstanceOf(IllegalArgumentException.class);

        AtengTrafficProperties badCardinality = new AtengTrafficProperties();
        badCardinality.getMetrics().setMaxDistinctTags(0);
        assertThatThrownBy(() -> new AtengTrafficPropertiesValidator(badCardinality).afterPropertiesSet())
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("IEEE-754 万分位浮点精度（0.07%）与 PropertiesTrafficRuleProvider 缓存预排序回归")
    void testIeee754BasisPointPrecisionAndCachedPreSort() {
        // 1. 找到恰好落在 basisPoint == 7 的哈希键，验证 0.07% 绝不会因 0.07 * 100.0d = 7.000000000000001 误放为 0.08%
        StickyHashPartitioner partitioner = new StickyHashPartitioner();
        String keyAtBp7 = null;
        for (int i = 0; i < 200_000; i++) {
            String candidate = "bp7-user-" + i;
            if (partitioner.partitionBasisPoints(candidate) == 7) {
                keyAtBp7 = candidate;
                break;
            }
        }
        assertThat(keyAtBp7).isNotNull();
        assertThat(partitioner.isHit(keyAtBp7, 0.07d)).isFalse();
        assertThat(partitioner.isHit(keyAtBp7, 0.08d)).isTrue();

        // 2. PropertiesTrafficRuleProvider 多次读取返回缓存的同一不可变预排序列表引用，零重复拷贝排序
        AtengTrafficProperties props = new AtengTrafficProperties();
        TrafficRule p20 = TrafficRule.builder().id("r-20").priority(20).targetTag("v2").build();
        TrafficRule p10 = TrafficRule.builder().id("r-10").priority(10).targetTag("v3").build();
        props.setRules(List.of(p20, p10));

        io.github.atengk.cloud.traffic.rule.provider.PropertiesTrafficRuleProvider provider =
                new io.github.atengk.cloud.traffic.rule.provider.PropertiesTrafficRuleProvider(props);
        List<TrafficRule> first = provider.getRules();
        List<TrafficRule> second = provider.getRules();
        assertThat(first).extracting(TrafficRule::getId).containsExactly("r-10", "r-20");
        assertThat(second).isSameAs(first);
    }
}
