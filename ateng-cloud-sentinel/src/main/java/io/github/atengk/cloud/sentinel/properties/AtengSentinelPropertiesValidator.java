package io.github.atengk.cloud.sentinel.properties;

import io.github.atengk.boot.core.util.CidrMatcher;
import io.github.atengk.cloud.sentinel.cleaner.AtengUrlCleaner;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.env.Environment;
import org.springframework.util.StringUtils;

import java.time.Duration;
import java.util.List;

/**
 * Sentinel 配置启动期 Fail-Fast 强校验与风险诊断巡检器
 *
 * <p>零外部校验框架依赖，在容器启动阶段集中阻断负值退避时长、非法 CIDR、非正长度/超时、
 * 空 Nacos 分组/后缀、越界容量预警阈值及非法自定义路径正则，并对存在安全或运维隐患的配置输出结构化 {@code WARN} 告警。</p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public final class AtengSentinelPropertiesValidator {

    private static final Logger log = LoggerFactory.getLogger(AtengSentinelPropertiesValidator.class);

    private static final int MAX_BLOCK_HISTORY_SIZE = 10_000;

    private AtengSentinelPropertiesValidator() {
    }

    /**
     * 校验核心 {@link AtengSentinelProperties} 配置并在发现风险项时输出诊断告警
     *
     * @param properties Sentinel 核心配置属性
     * @throws IllegalArgumentException 当存在非法配置项时 Fail-Fast 抛出
     */
    public static void validateCore(AtengSentinelProperties properties) {
        if (properties == null || !properties.isEnabled()) {
            return;
        }

        // 1. 阻断响应与切面兜底退避时长校验
        validateRetryAfter("ateng.cloud.sentinel.block-handler.retry-after", properties.getBlockHandler().getRetryAfter());
        validateRetryAfter("ateng.cloud.sentinel.block-advice.retry-after", properties.getBlockAdvice().getRetryAfter());

        // 2. RESTful 路径清洗自定义正则与替换引用 Fail-Fast 预编译校验
        if (properties.getUrlClean().isEnabled() && !properties.getUrlClean().getCustomPatterns().isEmpty()) {
            new AtengUrlCleaner(properties);
        }

        // 3. 来源解析与可信代理、基数封顶配置校验
        AtengSentinelProperties.OriginParserProperties originProps = properties.getOriginParser();
        if (originProps.getOriginMaxLength() <= 0) {
            throw new IllegalArgumentException(
                    "ateng.cloud.sentinel.origin-parser.origin-max-length 必须大于 0，当前值: "
                            + originProps.getOriginMaxLength());
        }
        if (originProps.getTrustedProxyCount() < 0) {
            throw new IllegalArgumentException(
                    "ateng.cloud.sentinel.origin-parser.trusted-proxy-count 必须为非负整数，当前值: "
                            + originProps.getTrustedProxyCount());
        }
        if (originProps.getMaxDistinctOrigins() < 0) {
            throw new IllegalArgumentException(
                    "ateng.cloud.sentinel.origin-parser.max-distinct-origins 必须为非负整数（0 表示关闭上限），当前值: "
                            + originProps.getMaxDistinctOrigins());
        }
        if (originProps.getMaxDistinctOrigins() > 0 && !StringUtils.hasText(originProps.getOverflowOrigin())) {
            throw new IllegalArgumentException(
                    "ateng.cloud.sentinel.origin-parser.overflow-origin 在启用基数上限时不能为空白");
        }
        validateCidrs(originProps.getTrustedProxyCidrs());

        // 4. 端点环形阻断历史容量边界校验
        int historySize = properties.getEndpoint().getBlockHistorySize();
        if (historySize < 0 || historySize > MAX_BLOCK_HISTORY_SIZE) {
            throw new IllegalArgumentException(
                    "ateng.cloud.sentinel.endpoint.block-history-size 必须在 [0, " + MAX_BLOCK_HISTORY_SIZE
                            + "] 范围内，当前值: " + historySize);
        }

        // 5. 健康探针容量预警比例校验
        AtengSentinelProperties.HealthProperties healthProps = properties.getHealth();
        validateWarningRatio("ateng.cloud.sentinel.health.resource-capacity-warning-ratio",
                healthProps.getResourceCapacityWarningRatio());
        validateWarningRatio("ateng.cloud.sentinel.health.context-capacity-warning-ratio",
                healthProps.getContextCapacityWarningRatio());
        validateWarningRatio("ateng.cloud.sentinel.health.origin-capacity-warning-ratio",
                healthProps.getOriginCapacityWarningRatio());

        // 6. 风险配置结构化 WARN 诊断
        if (originProps.isEnabled() && originProps.isEnableClientIpFallback()
                && originProps.getTrustedProxyCidrs().isEmpty()
                && originProps.getTrustedProxyCount() > 0) {
            log.warn("[ATENG-SENTINEL-DIAG] origin-parser 已开启客户端 IP 回退但未配置 trusted-proxy-cidrs（当前按 trusted-proxy-count={} 自右向左剥离代理头）；公网直连或零信任环境建议显式配置可信代理网段白名单或将 trusted-proxy-count 设为 0",
                    originProps.getTrustedProxyCount());
        }
        if (originProps.isEnabled() && originProps.getMaxDistinctOrigins() == 0) {
            log.warn("[ATENG-SENTINEL-DIAG] origin-parser.max-distinct-origins=0 已关闭来源基数封顶保护，高基数来源场景下存在 Sentinel ClusterNode.originCountMap 内存膨胀风险");
        }
    }

    /**
     * 校验 Nacos 规则订阅与持久化配置 {@link AtengSentinelNacosRuleProperties}
     *
     * @param nacosProps  Nacos 规则配置属性
     * @param environment Spring 运行环境（可为 {@code null}）
     * @throws IllegalArgumentException 当存在非法配置项时 Fail-Fast 抛出
     */
    public static void validateNacosRules(AtengSentinelNacosRuleProperties nacosProps, Environment environment) {
        if (nacosProps == null || !nacosProps.isEnabled()) {
            return;
        }
        if (!StringUtils.hasText(nacosProps.getGroupId())) {
            throw new IllegalArgumentException("ateng.cloud.sentinel.nacos-rules.group-id 不能为空白");
        }
        Duration readTimeout = nacosProps.getReadTimeout();
        if (readTimeout == null || readTimeout.isZero() || readTimeout.isNegative()
                || readTimeout.toMillis() > Integer.MAX_VALUE) {
            throw new IllegalArgumentException(
                    "ateng.cloud.sentinel.nacos-rules.read-timeout 必须为正数且不超过 Integer.MAX_VALUE 毫秒，当前值: "
                            + readTimeout);
        }
        String effectiveServerAddr = nacosProps.resolveServerAddr(environment);
        if (!StringUtils.hasText(effectiveServerAddr)) {
            throw new IllegalArgumentException("ateng.cloud.sentinel.nacos-rules.server-addr 解析结果不能为空白");
        }

        validateRuleItem("flow", nacosProps.getFlow());
        validateRuleItem("degrade", nacosProps.getDegrade());
        validateRuleItem("param-flow", nacosProps.getParamFlow());
        validateRuleItem("system", nacosProps.getSystem());
        validateRuleItem("authority", nacosProps.getAuthority());

        if (nacosProps.isWritableEnabled() && nacosProps.resolveWritableAllowEmptyRules()) {
            log.warn("[ATENG-SENTINEL-DIAG] nacos-rules 同时启用了 writable-enabled=true 与允许空规则回写，在 Sentinel Dashboard 清空规则将同步清空 Nacos 线上配置，请确认运维权限受控");
        }
    }

    private static void validateRetryAfter(String key, Duration duration) {
        if (duration == null || duration.isNegative() || duration.toSeconds() > Integer.MAX_VALUE) {
            throw new IllegalArgumentException(
                    key + " 必须为非负时长且不超过 Integer.MAX_VALUE 秒，当前值: " + duration);
        }
    }

    private static void validateWarningRatio(String key, double ratio) {
        if (!Double.isFinite(ratio) || ratio <= 0.0d || ratio > 1.0d) {
            throw new IllegalArgumentException(key + " 必须在 (0.0, 1.0] 范围内，当前值: " + ratio);
        }
    }

    private static void validateCidrs(List<String> cidrs) {
        if (cidrs == null || cidrs.isEmpty()) {
            return;
        }
        for (int i = 0; i < cidrs.size(); i++) {
            String raw = cidrs.get(i);
            if (!StringUtils.hasText(raw)) {
                throw new IllegalArgumentException(
                        "ateng.cloud.sentinel.origin-parser.trusted-proxy-cidrs[" + i + "] 不能为空白");
            }
            if (!isValidIpOrCidr(raw.trim())) {
                throw new IllegalArgumentException(
                        "ateng.cloud.sentinel.origin-parser.trusted-proxy-cidrs[" + i + "] 非法 IP 或 CIDR 网段: " + raw);
            }
        }
    }

    /**
     * 复用 {@link CidrMatcher} 纯字节零 DNS 校验单个 IP 或 CIDR 网段是否合法
     *
     * @param rule 待校验的 IP 或 CIDR 规则
     * @return true 表示合法
     */
    public static boolean isValidIpOrCidr(String rule) {
        if (!StringUtils.hasText(rule)) {
            return false;
        }
        String trimmed = rule.trim();
        int slashIndex = trimmed.indexOf('/');
        String baseIp = slashIndex >= 0 ? trimmed.substring(0, slashIndex).trim() : trimmed;
        if (!StringUtils.hasText(baseIp)) {
            return false;
        }
        // 使用规则自身基准 IP 反向验证 CidrMatcher 字节解析与掩码合法性（零 DNS 查询）
        return CidrMatcher.matches(baseIp, trimmed);
    }

    private static void validateRuleItem(String name, AtengSentinelNacosRuleProperties.RuleItemProperties item) {
        if (item != null && item.isEnabled() && !StringUtils.hasText(item.getDataIdSuffix())) {
            throw new IllegalArgumentException(
                    "ateng.cloud.sentinel.nacos-rules." + name + ".data-id-suffix 在启用时不能为空白");
        }
    }
}
