package io.github.atengk.cloud.sample.nacos.model;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

/**
 * 配置中心 CAS 乐观锁发布请求入参
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class ConfigCasPublishRequest {

    /**
     * Nacos 配置集唯一标识
     */
    @NotBlank(message = "dataId 不能为空")
    private String dataId;

    /**
     * 配置分组名（为空时使用默认分组）
     */
    private String groupName;

    /**
     * 待发布的配置正文内容
     */
    @NotNull(message = "content 不可为 null")
    private String content;

    /**
     * 期望的远端原配置 32 位小写 MD5 摘要
     */
    @NotBlank(message = "casMd5 不能为空")
    private String casMd5;

    /**
     * 可选配置类型标记（如 yaml、json、properties、text）
     */
    private String type;

    public String getDataId() {
        return dataId;
    }

    public void setDataId(String dataId) {
        this.dataId = dataId;
    }

    public String getGroupName() {
        return groupName;
    }

    public void setGroupName(String groupName) {
        this.groupName = groupName;
    }

    public String getContent() {
        return content;
    }

    public void setContent(String content) {
        this.content = content;
    }

    public String getCasMd5() {
        return casMd5;
    }

    public void setCasMd5(String casMd5) {
        this.casMd5 = casMd5;
    }

    public String getType() {
        return type;
    }

    public void setType(String type) {
        this.type = type;
    }
}
