package io.github.atengk.cloud.gateway.provider;

import io.github.atengk.cloud.gateway.model.GatewayCorsPolicy;
import io.github.atengk.cloud.gateway.properties.AtengGatewayCorsProperties;
import io.github.atengk.cloud.gateway.properties.AtengGatewayCorsProperties.CorsRuleProperties;
import io.github.atengk.cloud.gateway.spi.ReactiveCorsOriginProvider;
import org.springframework.core.Ordered;
import org.springframework.util.AntPathMatcher;
import org.springframework.util.StringUtils;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * 基于 {@link AtengGatewayCorsProperties} 静态规则的兜底响应式 CORS 来源解析器
 *
 * <p>默认以 {@link Ordered#LOWEST_PRECEDENCE} 优先级运行在全部自定义 {@link ReactiveCorsOriginProvider} Bean 之后；
 * 多条路径规则碰撞时采用 {@link AntPathMatcher#getPatternComparator(String)} 按“最具体路径模式优先”仲裁。</p>
 *
 * @author Ateng
 * @since 2026-12-14
 */
public class PropertiesReactiveCorsOriginProvider implements ReactiveCorsOriginProvider, Ordered {

    private final List<CompiledCorsRule> compiledRules;
    private final AntPathMatcher antPathMatcher = new AntPathMatcher();

    public PropertiesReactiveCorsOriginProvider(AtengGatewayCorsProperties properties) {
        this.compiledRules = compileRules(properties);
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
            compiled.add(new CompiledCorsRule(List.copyOf(patterns), buildPolicy(rule)));
        }
        return compiled.isEmpty() ? List.of() : List.copyOf(compiled);
    }

    private static GatewayCorsPolicy buildPolicy(CorsRuleProperties rule) {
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
     * 判断当前配置解析器是否包含有效路径规则
     */
    public boolean hasConfiguredRules() {
        return !compiledRules.isEmpty();
    }

    @Override
    public Mono<GatewayCorsPolicy> resolve(ServerWebExchange exchange) {
        if (compiledRules.isEmpty() || exchange == null) {
            return Mono.empty();
        }
        String path = resolveRequestPath(exchange);
        Comparator<String> comparator = antPathMatcher.getPatternComparator(path);

        String bestPattern = null;
        GatewayCorsPolicy bestPolicy = null;

        for (CompiledCorsRule rule : compiledRules) {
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

    private static String resolveRequestPath(ServerWebExchange exchange) {
        String rawPath = exchange.getRequest().getURI().getRawPath();
        if (StringUtils.hasText(rawPath)) {
            return rawPath;
        }
        String path = exchange.getRequest().getPath().value();
        return StringUtils.hasText(path) ? path : "/";
    }

    @Override
    public int getOrder() {
        return Ordered.LOWEST_PRECEDENCE;
    }

    private record CompiledCorsRule(List<String> patterns, GatewayCorsPolicy policy) {
    }
}
