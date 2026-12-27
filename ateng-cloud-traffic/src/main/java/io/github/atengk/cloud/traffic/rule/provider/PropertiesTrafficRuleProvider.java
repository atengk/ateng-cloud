package io.github.atengk.cloud.traffic.rule.provider;

import io.github.atengk.cloud.traffic.properties.AtengTrafficProperties;
import io.github.atengk.cloud.traffic.rule.model.TrafficRule;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;

/**
 * 基于本地配置文件 {@code ateng.cloud.traffic.rules} 的静态流量分流规则提供者
 *
 * <p>当未启用 Nacos 配置中心或未注册自定义 {@link TrafficRuleProvider} 时作为缺省规则源兜底生效，
 * 返回按 {@code priority} 升序预排的不可变规则快照以加速热路径零分配评估。</p>
 *
 * @author Ateng
 * @since 2026-11-13
 */
public class PropertiesTrafficRuleProvider implements TrafficRuleProvider {

    private final AtengTrafficProperties properties;
    private volatile CachedSortedSnapshot cachedSnapshot;

    /**
     * 构造基于配置属性的静态流量规则提供者
     *
     * @param properties 流量治理配置属性
     */
    public PropertiesTrafficRuleProvider(AtengTrafficProperties properties) {
        this.properties = properties != null ? properties : new AtengTrafficProperties();
    }

    @Override
    public List<TrafficRule> getRules() {
        List<TrafficRule> rawRules = properties.getRules();
        if (rawRules == null || rawRules.isEmpty()) {
            return Collections.emptyList();
        }
        CachedSortedSnapshot snapshot = this.cachedSnapshot;
        if (snapshot != null && snapshot.matches(rawRules)) {
            return snapshot.sortedRules;
        }
        List<TrafficRule> sanitized = new ArrayList<>(rawRules.size());
        TrafficRule[] rawCopy = new TrafficRule[rawRules.size()];
        int[] priorities = new int[rawRules.size()];
        for (int i = 0; i < rawRules.size(); i++) {
            TrafficRule rule = rawRules.get(i);
            rawCopy[i] = rule;
            if (rule != null) {
                priorities[i] = rule.getPriority();
                sanitized.add(rule);
            }
        }
        if (sanitized.size() > 1) {
            sanitized.sort(Comparator.comparingInt(TrafficRule::getPriority));
        }
        List<TrafficRule> immutableSorted = sanitized.isEmpty()
                ? Collections.emptyList()
                : Collections.unmodifiableList(sanitized);
        this.cachedSnapshot = new CachedSortedSnapshot(rawCopy, priorities, immutableSorted);
        return immutableSorted;
    }

    private static final class CachedSortedSnapshot {
        private final TrafficRule[] sourceElements;
        private final int[] sourcePriorities;
        private final List<TrafficRule> sortedRules;

        private CachedSortedSnapshot(TrafficRule[] sourceElements, int[] sourcePriorities, List<TrafficRule> sortedRules) {
            this.sourceElements = sourceElements;
            this.sourcePriorities = sourcePriorities;
            this.sortedRules = sortedRules;
        }

        private boolean matches(List<TrafficRule> current) {
            if (current.size() != sourceElements.length) {
                return false;
            }
            for (int i = 0; i < sourceElements.length; i++) {
                TrafficRule cur = current.get(i);
                if (cur != sourceElements[i]) {
                    return false;
                }
                if (cur != null && cur.getPriority() != sourcePriorities[i]) {
                    return false;
                }
            }
            return true;
        }
    }
}
