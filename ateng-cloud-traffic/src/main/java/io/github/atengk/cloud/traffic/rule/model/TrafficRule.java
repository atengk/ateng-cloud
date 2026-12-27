package io.github.atengk.cloud.traffic.rule.model;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.JsonDeserializer;
import com.fasterxml.jackson.databind.JsonSerializer;
import com.fasterxml.jackson.databind.SerializerProvider;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import com.fasterxml.jackson.databind.annotation.JsonSerialize;

import java.io.IOException;
import java.io.Serializable;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * 流量染色与金丝雀灰度分流规则模型
 *
 * @author Ateng
 * @since 2026-10-29
 */
public class TrafficRule implements Serializable, Comparable<TrafficRule> {

    private static final long serialVersionUID = 1L;

    /**
     * 规则唯一标识
     */
    private String id;

    /**
     * 规则可读名称
     */
    private String name;

    /**
     * 规则优先级 (数值越小优先级越高，同优先级按定义顺序)
     */
    private int priority = 0;

    /**
     * 规则匹配成功后赋予的流量染色标签 (如 "gray", "v2")
     */
    private String targetTag;

    /**
     * 规则命中后赋予的所属逻辑泳道名称 (可选，随 Traffic Triad 三元组透传)
     */
    private String laneName;

    /**
     * 限定该规则仅对指定应用名 ({@code spring.application.name}，忽略大小写) 生效；为空表示对所有应用生效
     */
    private Set<String> applyServices = new LinkedHashSet<>();

    /**
     * 规则生效起始时间 (闭区间左端点，含此时刻；为空表示立即可生效)
     */
    @JsonSerialize(using = InstantIsoSerializer.class)
    @JsonDeserialize(using = InstantIsoDeserializer.class)
    private Instant validFrom;

    /**
     * 规则过期截止时间 (开区间右端点，不含此时刻；为空表示长期有效)
     */
    @JsonSerialize(using = InstantIsoSerializer.class)
    @JsonDeserialize(using = InstantIsoDeserializer.class)
    private Instant validTo;

    /**
     * 条件之间的逻辑关系 (默认 AND)
     */
    private TrafficConditionRelation conditionRelation = TrafficConditionRelation.AND;

    /**
     * 谓词匹配条件列表
     */
    private List<TrafficCondition> conditions = new ArrayList<>();

    /**
     * 百分比粘性切流阈值 (0~100，为 null 或 100 时全量放行)
     */
    private Integer percentage;

    /**
     * 万分位高精度百分比粘性切流阈值 (0.00 ~ 100.00，支持 0.01% 精细放量；优先级低于 percentageRange、高于整型 percentage)
     */
    private Double percentageDecimal;

    /**
     * 百分比区间粘性切流配置 [min, max] (左闭右开区间 [min, max)，取值 0 <= min < max <= 100)
     */
    private int[] percentageRange;

    /**
     * 百分比切流哈希种子来源 (默认 USER_ID)
     */
    private TrafficFieldSource hashKeySource = TrafficFieldSource.USER_ID;

    /**
     * 当哈希种子来源为 HEADER、QUERY 或 COOKIE 时的指定键名
     */
    private String hashKeyName;

    /**
     * 正交实验哈希盐值 (Orthogonal Experiment Salt；为空时直接哈希 hashKey 保持既有 100 桶兼容，
     * 非空时用于隔离不同灰度实验的哈希空间，避免多个实验总是命中同一批用户)
     */
    private String hashSalt;

    /**
     * 规则是否启用 (默认启用)
     */
    private boolean enabled = true;

    public TrafficRule() {
    }

    public static Builder builder() {
        return new Builder();
    }

    public String getId() {
        return id;
    }

    public void setId(String id) {
        this.id = id;
    }

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public int getPriority() {
        return priority;
    }

    public void setPriority(int priority) {
        this.priority = priority;
    }

    public String getTargetTag() {
        return targetTag;
    }

    public void setTargetTag(String targetTag) {
        this.targetTag = targetTag;
    }

    public String getLaneName() {
        return laneName;
    }

    public void setLaneName(String laneName) {
        this.laneName = laneName;
    }

    public Set<String> getApplyServices() {
        return applyServices != null ? Collections.unmodifiableSet(applyServices) : Collections.emptySet();
    }

    public void setApplyServices(Set<String> applyServices) {
        this.applyServices = applyServices != null ? new LinkedHashSet<>(applyServices) : new LinkedHashSet<>();
    }

    public Instant getValidFrom() {
        return validFrom;
    }

    public void setValidFrom(Instant validFrom) {
        this.validFrom = validFrom;
    }

    public Instant getValidTo() {
        return validTo;
    }

    public void setValidTo(Instant validTo) {
        this.validTo = validTo;
    }

    public TrafficConditionRelation getConditionRelation() {
        return conditionRelation;
    }

    public void setConditionRelation(TrafficConditionRelation conditionRelation) {
        this.conditionRelation = conditionRelation;
    }

    public List<TrafficCondition> getConditions() {
        return conditions != null ? Collections.unmodifiableList(conditions) : Collections.emptyList();
    }

    public void setConditions(List<TrafficCondition> conditions) {
        this.conditions = conditions != null ? new ArrayList<>(conditions) : new ArrayList<>();
    }

    public Integer getPercentage() {
        return percentage;
    }

    public void setPercentage(Integer percentage) {
        this.percentage = percentage;
    }

    public Double getPercentageDecimal() {
        return percentageDecimal;
    }

    public void setPercentageDecimal(Double percentageDecimal) {
        this.percentageDecimal = percentageDecimal;
    }

    public int[] getPercentageRange() {
        return percentageRange != null ? percentageRange.clone() : null;
    }

    public void setPercentageRange(int[] percentageRange) {
        this.percentageRange = percentageRange != null ? percentageRange.clone() : null;
    }

    public boolean hasPercentageRange() {
        return percentageRange != null && percentageRange.length == 2;
    }

    public TrafficFieldSource getHashKeySource() {
        return hashKeySource;
    }

    public void setHashKeySource(TrafficFieldSource hashKeySource) {
        this.hashKeySource = hashKeySource;
    }

    public String getHashKeyName() {
        return hashKeyName;
    }

    public void setHashKeyName(String hashKeyName) {
        this.hashKeyName = hashKeyName;
    }

    public String getHashSalt() {
        return hashSalt;
    }

    public void setHashSalt(String hashSalt) {
        this.hashSalt = hashSalt;
    }

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    /**
     * 判断该规则在给定时间点是否处于生效时间窗 {@code [validFrom, validTo)} 内
     *
     * @param instant 待判定时刻（为 null 时使用当前系统时刻）
     * @return true 表示在有效期内
     */
    public boolean isActiveAt(Instant instant) {
        Instant now = instant != null ? instant : Instant.now();
        if (validFrom != null && now.isBefore(validFrom)) {
            return false;
        }
        return validTo == null || now.isBefore(validTo);
    }

    /**
     * 判断该规则是否适用于给定应用名称（{@code applyServices} 为空表示全应用生效；否则忽略大小写匹配）
     *
     * @param serviceName 当前应用名（{@code spring.application.name}）
     * @return true 表示适用
     */
    public boolean appliesToService(String serviceName) {
        if (applyServices == null || applyServices.isEmpty()) {
            return true;
        }
        boolean hasEffective = false;
        String target = serviceName != null ? serviceName.trim() : "";
        for (String svc : applyServices) {
            if (svc == null || svc.isBlank()) {
                continue;
            }
            hasEffective = true;
            if (!target.isEmpty() && svc.trim().equalsIgnoreCase(target)) {
                return true;
            }
        }
        return !hasEffective;
    }

    @Override
    public int compareTo(TrafficRule o) {
        if (o == null) {
            return -1;
        }
        return Integer.compare(this.priority, o.priority);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof TrafficRule that)) {
            return false;
        }
        return priority == that.priority
                && enabled == that.enabled
                && Objects.equals(id, that.id)
                && Objects.equals(name, that.name)
                && Objects.equals(targetTag, that.targetTag)
                && Objects.equals(laneName, that.laneName)
                && Objects.equals(applyServices, that.applyServices)
                && Objects.equals(validFrom, that.validFrom)
                && Objects.equals(validTo, that.validTo)
                && conditionRelation == that.conditionRelation
                && Objects.equals(conditions, that.conditions)
                && Objects.equals(percentage, that.percentage)
                && Objects.equals(percentageDecimal, that.percentageDecimal)
                && Arrays.equals(percentageRange, that.percentageRange)
                && hashKeySource == that.hashKeySource
                && Objects.equals(hashKeyName, that.hashKeyName)
                && Objects.equals(hashSalt, that.hashSalt);
    }

    @Override
    public int hashCode() {
        int result = Objects.hash(
                id, name, priority, targetTag, laneName, applyServices, validFrom, validTo,
                conditionRelation, conditions, percentage, percentageDecimal,
                hashKeySource, hashKeyName, hashSalt, enabled);
        result = 31 * result + Arrays.hashCode(percentageRange);
        return result;
    }

    @Override
    public String toString() {
        return "TrafficRule{" +
                "id='" + id + '\'' +
                ", name='" + name + '\'' +
                ", priority=" + priority +
                ", targetTag='" + targetTag + '\'' +
                ", laneName='" + laneName + '\'' +
                ", applyServices=" + applyServices +
                ", validFrom=" + validFrom +
                ", validTo=" + validTo +
                ", conditionRelation=" + conditionRelation +
                ", conditions=" + conditions +
                ", percentage=" + percentage +
                ", percentageDecimal=" + percentageDecimal +
                ", percentageRange=" + Arrays.toString(percentageRange) +
                ", hashKeySource=" + hashKeySource +
                ", hashKeyName='" + hashKeyName + '\'' +
                ", hashSalt='" + hashSalt + '\'' +
                ", enabled=" + enabled +
                '}';
    }

    /**
     * 兼容零模块配置 ObjectMapper 的 ISO-8601 Instant 序列化器
     */
    static final class InstantIsoSerializer extends JsonSerializer<Instant> {
        @Override
        public void serialize(Instant value, JsonGenerator gen, SerializerProvider serializers) throws IOException {
            if (value == null) {
                gen.writeNull();
            } else {
                gen.writeString(value.toString());
            }
        }
    }

    /**
     * 兼容 ISO-8601 字符串与 Epoch 毫秒时间戳的 Instant 反序列化器
     */
    static final class InstantIsoDeserializer extends JsonDeserializer<Instant> {
        @Override
        public Instant deserialize(JsonParser p, DeserializationContext ctxt) throws IOException {
            JsonToken token = p.currentToken();
            if (token == JsonToken.VALUE_NULL) {
                return null;
            }
            if (token == JsonToken.VALUE_NUMBER_INT) {
                return Instant.ofEpochMilli(p.getLongValue());
            }
            String text = p.getValueAsString();
            if (text == null || text.isBlank()) {
                return null;
            }
            try {
                return Instant.parse(text.trim());
            } catch (Exception ex) {
                throw ctxt.weirdStringException(text, Instant.class, "期望 ISO-8601 UTC 时间字符串 (如 2026-12-27T00:00:00Z) 或 Epoch 毫秒时间戳");
            }
        }
    }

    /**
     * 流量规则建造者
     */
    public static final class Builder {
        private String id;
        private String name;
        private int priority = 0;
        private String targetTag;
        private String laneName;
        private Set<String> applyServices = new LinkedHashSet<>();
        private Instant validFrom;
        private Instant validTo;
        private TrafficConditionRelation conditionRelation = TrafficConditionRelation.AND;
        private List<TrafficCondition> conditions = new ArrayList<>();
        private Integer percentage;
        private Double percentageDecimal;
        private int[] percentageRange;
        private TrafficFieldSource hashKeySource = TrafficFieldSource.USER_ID;
        private String hashKeyName;
        private String hashSalt;
        private boolean enabled = true;

        private Builder() {
        }

        public Builder id(String id) {
            this.id = id;
            return this;
        }

        public Builder name(String name) {
            this.name = name;
            return this;
        }

        public Builder priority(int priority) {
            this.priority = priority;
            return this;
        }

        public Builder targetTag(String targetTag) {
            this.targetTag = targetTag;
            return this;
        }

        public Builder laneName(String laneName) {
            this.laneName = laneName;
            return this;
        }

        public Builder applyServices(Collection<String> applyServices) {
            this.applyServices = applyServices != null ? new LinkedHashSet<>(applyServices) : new LinkedHashSet<>();
            return this;
        }

        public Builder addApplyService(String serviceName) {
            if (serviceName != null && !serviceName.isBlank()) {
                this.applyServices.add(serviceName.trim());
            }
            return this;
        }

        public Builder validFrom(Instant validFrom) {
            this.validFrom = validFrom;
            return this;
        }

        public Builder validTo(Instant validTo) {
            this.validTo = validTo;
            return this;
        }

        public Builder conditionRelation(TrafficConditionRelation conditionRelation) {
            this.conditionRelation = conditionRelation;
            return this;
        }

        public Builder conditions(List<TrafficCondition> conditions) {
            this.conditions = conditions != null ? new ArrayList<>(conditions) : new ArrayList<>();
            return this;
        }

        public Builder addCondition(TrafficCondition condition) {
            if (this.conditions == null) {
                this.conditions = new ArrayList<>();
            }
            if (condition != null) {
                this.conditions.add(condition);
            }
            return this;
        }

        public Builder percentage(Integer percentage) {
            this.percentage = percentage;
            return this;
        }

        public Builder percentageDecimal(Double percentageDecimal) {
            this.percentageDecimal = percentageDecimal;
            return this;
        }

        public Builder percentageRange(int min, int max) {
            this.percentageRange = new int[]{min, max};
            return this;
        }

        public Builder percentageRange(int[] percentageRange) {
            this.percentageRange = percentageRange != null ? percentageRange.clone() : null;
            return this;
        }

        public Builder hashKeySource(TrafficFieldSource hashKeySource) {
            this.hashKeySource = hashKeySource;
            return this;
        }

        public Builder hashKeyName(String hashKeyName) {
            this.hashKeyName = hashKeyName;
            return this;
        }

        public Builder hashSalt(String hashSalt) {
            this.hashSalt = hashSalt;
            return this;
        }

        public Builder enabled(boolean enabled) {
            this.enabled = enabled;
            return this;
        }

        public TrafficRule build() {
            TrafficRule rule = new TrafficRule();
            rule.setId(this.id);
            rule.setName(this.name);
            rule.setPriority(this.priority);
            rule.setTargetTag(this.targetTag);
            rule.setLaneName(this.laneName);
            rule.setApplyServices(this.applyServices);
            rule.setValidFrom(this.validFrom);
            rule.setValidTo(this.validTo);
            rule.setConditionRelation(this.conditionRelation);
            rule.setConditions(this.conditions);
            rule.setPercentage(this.percentage);
            rule.setPercentageDecimal(this.percentageDecimal);
            rule.setPercentageRange(this.percentageRange);
            rule.setHashKeySource(this.hashKeySource);
            rule.setHashKeyName(this.hashKeyName);
            rule.setHashSalt(this.hashSalt);
            rule.setEnabled(this.enabled);
            return rule;
        }
    }
}
