package io.github.atengk.cloud.feign.properties;

import java.util.ArrayList;
import java.util.List;

/**
 * Feign 双模自适应契约解包配置属性
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class AtengFeignAdaptiveUnwrapProperties {

    /**
     * 是否全局开启自适应契约解包，默认 true
     */
    private boolean enabled = true;

    /**
     * 排除的 Feign 客户端名称列表（白名单豁免解包，适用于第三方或非标接口）
     */
    private List<String> excludeClients = new ArrayList<>();

    /**
     * 是否启用严格 Result 信封结构识别，默认 true。
     * <p>
     * 开启时仅当 JSON 具备数字 {@code code} 且包含至少一个信封伴随字段（{@code msg}/{@code message}/{@code data}/{@code success}/{@code traceId}/{@code timestamp}）
     * 并且所有顶层键均落入允许信封键集合时才识别为 {@code Result}，彻底防止第三方含数字 {@code code} 的业务裸 DTO 被误判为业务失败。
     * </p>
     */
    private boolean strictEnvelopeMatch = true;

    /**
     * 严格信封模式下允许额外存在的顶层扩展信封字段列表（兼容历史或扩展响应外壳）
     */
    private List<String> extraEnvelopeFields = new ArrayList<>();

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public List<String> getExcludeClients() {
        return excludeClients;
    }

    public void setExcludeClients(List<String> excludeClients) {
        this.excludeClients = excludeClients != null ? new ArrayList<>(excludeClients) : new ArrayList<>();
    }

    /**
     * 是否启用严格 Result 信封结构识别
     *
     * @return true 启用严格识别，false 回退宽松识别
     */
    public boolean isStrictEnvelopeMatch() {
        return strictEnvelopeMatch;
    }

    /**
     * 设置是否启用严格 Result 信封结构识别
     *
     * @param strictEnvelopeMatch 开关状态
     */
    public void setStrictEnvelopeMatch(boolean strictEnvelopeMatch) {
        this.strictEnvelopeMatch = strictEnvelopeMatch;
    }

    /**
     * 获取严格信封模式下允许的额外顶层字段列表
     *
     * @return 扩展信封字段名称列表
     */
    public List<String> getExtraEnvelopeFields() {
        return extraEnvelopeFields;
    }

    /**
     * 设置严格信封模式下允许的额外顶层字段列表
     *
     * @param extraEnvelopeFields 扩展信封字段名称列表
     */
    public void setExtraEnvelopeFields(List<String> extraEnvelopeFields) {
        this.extraEnvelopeFields = extraEnvelopeFields != null ? new ArrayList<>(extraEnvelopeFields) : new ArrayList<>();
    }
}
