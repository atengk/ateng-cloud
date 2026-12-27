package io.github.atengk.cloud.sample.feign.model;

import java.io.Serializable;

/**
 * 第三方行政区划裸 DTO（含数字型 {@code code} 字段，用于验证严格信封识别绝不将其误判为 {@code Result}）
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class RegionCodeVO implements Serializable {

    private static final long serialVersionUID = 1L;

    private Integer code;
    private String name;

    public RegionCodeVO() {
    }

    public RegionCodeVO(Integer code, String name) {
        this.code = code;
        this.name = name;
    }

    public Integer getCode() {
        return code;
    }

    public void setCode(Integer code) {
        this.code = code;
    }

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }
}
