package io.github.atengk.cloud.traffic.properties;

import io.github.atengk.cloud.traffic.rule.validator.TrafficRuleValidator;
import io.github.atengk.cloud.traffic.util.TrafficSanitizer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;
import org.springframework.util.unit.DataSize;

import java.time.Duration;
import java.util.List;
import java.util.Set;

/**
 * 流量治理启动期零依赖强类型配置 Fail-Fast 校验器
 *
 * <p>对齐 {@code AtengGatewayPropertiesValidator} 与 {@code AtengSentinelPropertiesValidator} 工程基线：
 * 零 {@code hibernate-validator} 依赖，在容器初始化阶段立即拦截非法配置参数，并对高危生产误配输出结构化诊断告警。</p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class AtengTrafficPropertiesValidator implements InitializingBean {

    private static final Logger log = LoggerFactory.getLogger(AtengTrafficPropertiesValidator.class);

    private static final long MAX_NACOS_CONTENT_BYTES = 50L * 1024 * 1024;
    private static final Set<Integer> ALLOWED_REJECT_STATUSES = Set.of(200, 400, 403);

    private final AtengTrafficProperties properties;

    public AtengTrafficPropertiesValidator(AtengTrafficProperties properties) {
        this.properties = properties;
    }

    @Override
    public void afterPropertiesSet() {
        validate(properties);
    }

    /**
     * 对 {@link AtengTrafficProperties} 执行全量启动期 Fail-Fast 边界与语义校验
     *
     * @param props 流量治理配置属性
     * @throws IllegalArgumentException 或 {@code BusinessException} 当存在非法配置时立即快速失败
     */
    public static void validate(@Nullable AtengTrafficProperties props) {
        if (props == null || !props.isEnabled()) {
            return;
        }

        // 1. 校验本机节点标签（允许空或基线保留字）
        if (StringUtils.hasText(props.getTag())
                && !TrafficSanitizer.isBaselineTag(props.getTag())
                && !TrafficSanitizer.isValidTagFormat(props.getTag())) {
            throw new IllegalArgumentException(
                    "非法配置 ateng.cloud.traffic.tag='" + TrafficSanitizer.sanitizeForLog(props.getTag(), 64)
                            + "'：仅允许 [A-Za-z0-9._-]{1,64} 或基线保留字");
        }

        // 2. 校验自定义 Header 与 Query 参数名称
        String headerName = props.resolveHeaderName();
        if (!TrafficSanitizer.isValidHeaderName(headerName)) {
            throw new IllegalArgumentException(
                    "非法配置 ateng.cloud.traffic.header-name='" + TrafficSanitizer.sanitizeForLog(headerName, 64)
                            + "'：仅允许字母、数字与连字符 [A-Za-z0-9-]{1,64}");
        }
        String paramName = props.resolveParamName();
        if (!TrafficSanitizer.isValidParamName(paramName)) {
            throw new IllegalArgumentException(
                    "非法配置 ateng.cloud.traffic.param-name='" + TrafficSanitizer.sanitizeForLog(paramName, 64)
                            + "'：仅允许 [A-Za-z0-9._-]{1,64}");
        }

        // 3. 校验缓存 TTL
        Duration cacheTtl = props.getCacheTtl();
        if (cacheTtl != null) {
            long ttlMs = cacheTtl.toMillis();
            if (ttlMs <= 0 || ttlMs > Integer.MAX_VALUE) {
                throw new IllegalArgumentException(
                        "非法配置 ateng.cloud.traffic.cache-ttl=" + cacheTtl + "：必须位于 (0ms, " + Integer.MAX_VALUE + "ms] 范围内");
            }
        }

        // 4. 校验 REJECT 物理 HTTP 状态码
        if (!ALLOWED_REJECT_STATUSES.contains(props.getRejectHttpStatus())) {
            throw new IllegalArgumentException(
                    "非法配置 ateng.cloud.traffic.reject-http-status=" + props.getRejectHttpStatus()
                            + "：仅允许 200、400 或 403");
        }

        // 5. 校验白名单与强隔离标签集合条目格式
        validateTagSet(props.getAllowedTags(), "ateng.cloud.traffic.allowed-tags");
        validateTagSet(props.getStrictLaneTags(), "ateng.cloud.traffic.strict-lane-tags");

        // 6. 校验可信反向代理配置
        if (props.getTrustedProxyCount() < 0) {
            throw new IllegalArgumentException(
                    "非法配置 ateng.cloud.traffic.trusted-proxy-count=" + props.getTrustedProxyCount() + "：不能小于 0");
        }
        List<String> trustedCidrs = props.getTrustedProxyCidrs();
        if (trustedCidrs != null) {
            for (String cidr : trustedCidrs) {
                if (StringUtils.hasText(cidr) && !TrafficSanitizer.isValidCidrOrIp(cidr)) {
                    throw new IllegalArgumentException(
                            "非法配置 ateng.cloud.traffic.trusted-proxy-cidrs 条目 '"
                                    + TrafficSanitizer.sanitizeForLog(cidr, 64) + "'：非合法 IP/CIDR 网段");
                }
            }
        }

        // 7. 校验响应回显调试头
        AtengTrafficProperties.ResponseEchoProperties echo = props.getResponseEcho();
        if (echo != null && StringUtils.hasText(echo.getDebugHeaderName())
                && !TrafficSanitizer.isValidHeaderName(echo.getDebugHeaderName())) {
            throw new IllegalArgumentException(
                    "非法配置 ateng.cloud.traffic.response-echo.debug-header-name='"
                            + TrafficSanitizer.sanitizeForLog(echo.getDebugHeaderName(), 64) + "'：非合法 HTTP 标头名");
        }

        // 8. 校验指标低基数上限
        AtengTrafficProperties.MetricsProperties metrics = props.getMetrics();
        if (metrics != null) {
            if (metrics.getMaxDistinctServices() <= 0) {
                throw new IllegalArgumentException(
                        "非法配置 ateng.cloud.traffic.metrics.max-distinct-services=" + metrics.getMaxDistinctServices()
                                + "：必须大于 0");
            }
            if (metrics.getMaxDistinctTags() <= 0) {
                throw new IllegalArgumentException(
                        "非法配置 ateng.cloud.traffic.metrics.max-distinct-tags=" + metrics.getMaxDistinctTags()
                                + "：必须大于 0");
            }
        }

        // 9. 校验 Nacos 动态规则配置容量上限
        TrafficNacosProperties nacos = props.getNacos();
        if (nacos != null && nacos.getMaxContentSize() != null) {
            DataSize maxSize = nacos.getMaxContentSize();
            long bytes = maxSize.toBytes();
            if (bytes <= 0 || bytes > MAX_NACOS_CONTENT_BYTES) {
                throw new IllegalArgumentException(
                        "非法配置 ateng.cloud.traffic.nacos.max-content-size=" + maxSize
                                + "：必须位于 (0B, 50MB] 范围内");
            }
        }

        // 10. 校验本地静态分流规则全量语义
        TrafficRuleValidator.validateRules(props.resolveLocalRules());

        // 11. 高危生产配置诊断告警
        emitDiagnosticWarnings(props);
    }

    private static void validateTagSet(@Nullable Set<String> tags, String propertyName) {
        if (tags == null || tags.isEmpty()) {
            return;
        }
        for (String tag : tags) {
            if (StringUtils.hasText(tag)
                    && !TrafficSanitizer.isBaselineTag(tag)
                    && !TrafficSanitizer.isValidTagFormat(tag)) {
                throw new IllegalArgumentException(
                        "非法配置 " + propertyName + " 包含不合规标签 '" + TrafficSanitizer.sanitizeForLog(tag, 64)
                                + "'：仅允许 [A-Za-z0-9._-]{1,64}");
            }
        }
    }

    private static void emitDiagnosticWarnings(AtengTrafficProperties props) {
        if (props.isStrictLane()) {
            log.warn("[ATENG-TRAFFIC-DIAG] 已开启全局严格泳道隔离 ateng.cloud.traffic.strict-lane=true，"
                    + "下游任意未部署灰度实例的服务均将触发 4210 Fail-Fast 阻断；推荐优先使用 strict-lane-services / strict-lane-tags 精细化隔离。");
        }
        if (props.isAllowInboundTag() && props.isAllowQueryTag()
                && (props.getAllowedTags() == null || props.getAllowedTags().isEmpty())) {
            log.warn("[ATENG-TRAFFIC-DIAG] 当前同时开启了 URL Query 染色 (allow-query-tag=true) 且未配置 allowed-tags 白名单，"
                    + "公网入口建议关闭 allow-query-tag 或配置白名单以防止 URL 参数伪造蹭灰度。");
        }
        if (props.isAllowQueryIdentityFallback()) {
            log.warn("[ATENG-TRAFFIC-DIAG] 已开启 allow-query-identity-fallback=true，USER_ID/TENANT_ID 规则条件在上下文与请求头缺失时"
                    + "将回退读取 URL Query 参数，请确认公网入口已做身份防伪隔离。");
        }
    }
}
