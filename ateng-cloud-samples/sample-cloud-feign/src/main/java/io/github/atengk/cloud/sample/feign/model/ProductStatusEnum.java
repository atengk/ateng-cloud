package io.github.atengk.cloud.sample.feign.model;

import io.github.atengk.boot.core.enums.IBaseEnum;

/**
 * 商品上架状态枚举（用于演示 {@code AtengFeignFormatterRegistrar} 与 {@code AtengFeignQueryMapEncoder} 枚举编码传递）
 *
 * @author Ateng
 * @since 2026-12-27
 */
public enum ProductStatusEnum implements IBaseEnum<Integer> {

    ON_SALE(1, "在售"),
    OFF_SHELF(2, "下架");

    private final Integer code;
    private final String label;

    ProductStatusEnum(Integer code, String label) {
        this.code = code;
        this.label = label;
    }

    @Override
    public Integer getCode() {
        return code;
    }

    @Override
    public String getLabel() {
        return label;
    }
}
