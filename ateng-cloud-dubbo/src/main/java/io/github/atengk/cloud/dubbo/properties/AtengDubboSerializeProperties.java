package io.github.atengk.cloud.dubbo.properties;

import java.util.List;

/**
 * Dubbo 序列化安全防护配置属性
 *
 * @author Ateng
 * @since 2026-10-31
 */
public class AtengDubboSerializeProperties {

    /**
     * 反序列化安全校验级别（{@code STRICT} / {@code WARN} / {@code DISABLE}）；
     * 留空时沿用 Dubbo 3.3 默认值或原生 {@code dubbo.application.serialize-check-status} 配置
     */
    private String checkStatus;

    /**
     * 允许进行反序列化的自定义业务包路径或精确类名白名单列表 (例如: {@code com.company.biz.dto}, {@code com.company.biz.vo})；
     * 注入至 Dubbo {@code SerializeSecurityManager} 时对包路径自动规范化尾随点号以防宽前缀匹配
     */
    private List<String> allowPackages = List.of();

    /**
     * 显式禁止反序列化的高危包前缀或类名黑名单列表
     */
    private List<String> disallowPackages = List.of();

    /**
     * 是否自动信任 RPC 服务接口签名中直接引用的参数与返回值类型（留空时沿用 Dubbo 默认 true）
     */
    private Boolean autoTrustSerializeClass;

    /**
     * 自动信任类扫描的最大递归包层级（留空时沿用 Dubbo 默认 3）
     */
    private Integer trustSerializeClassLevel;

    public String getCheckStatus() {
        return checkStatus;
    }

    public void setCheckStatus(String checkStatus) {
        this.checkStatus = checkStatus;
    }

    public List<String> getAllowPackages() {
        return allowPackages;
    }

    public void setAllowPackages(List<String> allowPackages) {
        this.allowPackages = AtengDubboLoggingProperties.normalizeList(allowPackages);
    }

    public List<String> getDisallowPackages() {
        return disallowPackages;
    }

    public void setDisallowPackages(List<String> disallowPackages) {
        this.disallowPackages = AtengDubboLoggingProperties.normalizeList(disallowPackages);
    }

    public Boolean getAutoTrustSerializeClass() {
        return autoTrustSerializeClass;
    }

    public void setAutoTrustSerializeClass(Boolean autoTrustSerializeClass) {
        this.autoTrustSerializeClass = autoTrustSerializeClass;
    }

    public Integer getTrustSerializeClassLevel() {
        return trustSerializeClassLevel;
    }

    public void setTrustSerializeClassLevel(Integer trustSerializeClassLevel) {
        this.trustSerializeClassLevel = trustSerializeClassLevel;
    }
}
