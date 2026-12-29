package io.github.atengk.cloud.gateway.provider;

import io.github.atengk.cloud.gateway.model.GatewayCorsPolicy;
import io.github.atengk.cloud.gateway.properties.AtengGatewayCorsProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewayCorsProperties.CorsRuleProperties;
import io.github.atengk.cloud.gateway.spi.ReactiveCorsOriginProvider;
import io.github.atengk.cloud.gateway.util.GatewayPathNormalizer;
import org.springframework.core.Ordered;
import org.springframework.util.AntPathMatcher;
import org.springframework.util.StringUtils;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * 基于 {@link AtengGatewayCorsProperties} 声明式规则的兜底响应式 CORS 来源解析器（支持 Nacos 动态热更与规范路径匹配）
 *
 * <p>默认以 {@link Ordered#LOWEST_PRECEDENCE} 优先级运行在全部自定义 {@link ReactiveCorsOriginProvider} Bean 之后：
 * <ul>
 *     <li>基于配置内容指纹按需重编译规则快照，当 Nacos 动态更新 {@code ateng.cloud.gateway.cors.rules} 时免重启实时生效；</li>
 *     <li>统一使用 {@link GatewayPathNormalizer#resolveNormalizedPath(ServerWebExchange)} 执行最具体 AntPath 仲裁，
 *     彻底封堵 {@code /%6fauth2/...} 百分号编码绕过动态拒止策略的攻击面。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-12-14
 */
public class PropertiesReactiveCorsOriginProvider implements ReactiveCorsOriginProvider, Ordered {

    private final AtengGatewayCorsProperties properties;
    private final AntPathMatcher antPathMatcher = new AntPathMatcher();
    private volatile CompiledSnapshot cachedSnapshot;

    public PropertiesReactiveCorsOriginProvider(AtengGatewayCorsProperties properties) {
        this.properties = properties;
        this.cachedSnapshot = buildSnapshot(properties);
    }

    private List<CompiledCorsRule> currentCompiledRules() {
        int sig = computeRulesSignature(properties);
        CompiledSnapshot snapshot = cachedSnapshot;
        if (snapshot != null && snapshot.signature() == sig) {
            return snapshot.rules();
        }
        CompiledSnapshot rebuilt = buildSnapshot(properties);
        cachedSnapshot = rebuilt;
        return rebuilt.rules();
    }

    private static CompiledSnapshot buildSnapshot(AtengGatewayCorsProperties properties) {
        int sig = computeRulesSignature(properties);
        return new CompiledSnapshot(sig, compileRules(properties));
    }

    private static int computeRulesSignature(AtengGatewayCorsProperties properties) {
        if (properties == null || properties.getRules() == null || properties.getRules().isEmpty()) {
            return 0;
        }
        int hash = 1;
        // 顶层自定义协议白名单变化会影响规则编译结果，必须纳入热更快照指纹
        hash = 31 * hash + Objects.hashCode(properties.getAllowedCustomSchemes());
        for (CorsRuleProperties rule : properties.getRules()) {
            if (rule == null) {
                hash = 31 * hash;
                continue;
            }
            hash = 31 * hash + Objects.hashCode(rule.getPathPatterns());
            hash = 31 * hash + Boolean.hashCode(rule.isPublicReadOnly());
            hash = 31 * hash + Objects.hashCode(rule.getAllowedOrigins());
            hash = 31 * hash + Objects.hashCode(rule.getAllowedMethods());
            hash = 31 * hash + Objects.hashCode(rule.getAllowedHeaders());
            hash = 31 * hash + Objects.hashCode(rule.getExposedHeaders());
            hash = 31 * hash + Boolean.hashCode(rule.isAllowCredentials());
            hash = 31 * hash + Objects.hashCode(rule.getMaxAge());
        }
        return hash == 0 ? 1 : hash;
    }

    private static List<CompiledCorsRule> compileRules(AtengGatewayCorsProperties properties) {
        if (properties == null || properties.getRules() == null || properties.getRules().isEmpty()) {
            return List.of();
        }
        List<CompiledCorsRule> compiled = new ArrayList<>();
        for (CorsRuleProperties rule : properties.getRules()) {
            if (rule == null || rule.getPathPatterns() == null || rule.getPathPatterns().isEmpty()) {
                continue;
            }
            Set<String> patterns = new LinkedHashSet<>();
            for (String pattern : rule.getPathPatterns()) {
                if (StringUtils.hasText(pattern)) {
                    patterns.add(pattern.trim());
                }
            }
            if (patterns.isEmpty()) {
                continue;
            }
            compiled.add(new CompiledCorsRule(
                    List.copyOf(patterns),
                    buildPolicy(rule, properties.getAllowedCustomSchemes())));
        }
        return compiled.isEmpty() ? List.of() : List.copyOf(compiled);
    }

    private static GatewayCorsPolicy buildPolicy(CorsRuleProperties rule, List<String> allowedCustomSchemes) {
        if (rule.isPublicReadOnly()) {
            if (rule.isAllowCredentials()) {
                throw new IllegalArgumentException("publicReadOnly=true 的 CORS 规则严禁同时开启 allowCredentials=true");
            }
            return GatewayCorsPolicy.publicReadOnly(rule.getMaxAge());
        }

        if (!hasNonBlankItem(rule.getAllowedOrigins())) {
            // 声明了路径规则但未配置任何允许来源时，编译为拒绝策略落实 Fail-Closed
            return GatewayCorsPolicy.deny();
        }

        GatewayCorsPolicy.Builder builder = GatewayCorsPolicy.builder()
                .allowedCustomSchemes(allowedCustomSchemes)
                .allowedOrigins(rule.getAllowedOrigins())
                .allowCredentials(rule.isAllowCredentials())
                .maxAge(rule.getMaxAge());

        if (hasNonBlankItem(rule.getAllowedMethods())) {
            builder.allowedMethods(rule.getAllowedMethods());
        }
        if (hasNonBlankItem(rule.getAllowedHeaders())) {
            builder.allowedHeaders(rule.getAllowedHeaders());
        }
        if (hasNonBlankItem(rule.getExposedHeaders())) {
            builder.exposedHeaders(rule.getExposedHeaders());
        }
        return builder.build();
    }

    private static boolean hasNonBlankItem(List<String> items) {
        if (items == null || items.isEmpty()) {
            return false;
        }
        for (String item : items) {
            if (StringUtils.hasText(item)) {
                return true;
            }
        }
        return false;
    }

    /**
     * 判断当前配置解析器是否包含有效路径规则（实时感知动态热更并触发规则编译）
     */
    public boolean hasConfiguredRules() {
        return !currentCompiledRules().isEmpty();
    }

    /**
     * 轻量判断原始配置是否声明了至少一条非空路径模式（不触发规则编译，供过滤器前置判定并由解析域统一容错防 500）
     */
    public boolean hasRawConfiguredRules() {
        if (properties == null || properties.getRules() == null || properties.getRules().isEmpty()) {
            return false;
        }
        for (CorsRuleProperties rule : properties.getRules()) {
            if (rule != null && hasNonBlankItem(rule.getPathPatterns())) {
                return true;
            }
        }
        return false;
    }

    @Override
    public Mono<GatewayCorsPolicy> resolve(ServerWebExchange exchange) {
        List<CompiledCorsRule> rules = currentCompiledRules();
        if (rules.isEmpty() || exchange == null) {
            return Mono.empty();
        }
        String path = GatewayPathNormalizer.resolveNormalizedPath(exchange);
        Comparator<String> comparator = antPathMatcher.getPatternComparator(path);

        String bestPattern = null;
        GatewayCorsPolicy bestPolicy = null;

        for (CompiledCorsRule rule : rules) {
            String ruleBestPattern = findBestMatchingPattern(rule.patterns(), path, comparator);
            if (ruleBestPattern == null) {
                continue;
            }
            if (bestPattern == null || comparator.compare(ruleBestPattern, bestPattern) < 0) {
                bestPattern = ruleBestPattern;
                bestPolicy = rule.policy();
            }
        }
        return bestPolicy != null ? Mono.just(bestPolicy) : Mono.empty();
    }

    private String findBestMatchingPattern(List<String> patterns, String path, Comparator<String> comparator) {
        String best = null;
        for (String pattern : patterns) {
            if (!antPathMatcher.match(pattern, path)) {
                continue;
            }
            if (best == null || comparator.compare(pattern, best) < 0) {
                best = pattern;
            }
        }
        return best;
    }

    @Override
    public int getOrder() {
        return Ordered.LOWEST_PRECEDENCE;
    }

    private record CompiledCorsRule(List<String> patterns, GatewayCorsPolicy policy) {
    }

    private record CompiledSnapshot(int signature, List<CompiledCorsRule> rules) {
    }
}
