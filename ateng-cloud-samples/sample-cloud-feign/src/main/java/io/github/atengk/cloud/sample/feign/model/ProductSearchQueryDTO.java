package io.github.atengk.cloud.sample.feign.model;

import java.io.Serializable;
import java.time.LocalDate;
import java.time.LocalDateTime;

/**
 * 商品时间与枚举检索查询入参 DTO（演示 {@code @SpringQueryMap} 自动格式化时间与 {@code IBaseEnum}）
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class ProductSearchQueryDTO implements Serializable {

    private static final long serialVersionUID = 1L;

    private String keyword;
    private LocalDateTime startTime;
    private LocalDate bizDate;
    private ProductStatusEnum status;

    public ProductSearchQueryDTO() {
    }

    public ProductSearchQueryDTO(String keyword, LocalDateTime startTime, LocalDate bizDate, ProductStatusEnum status) {
        this.keyword = keyword;
        this.startTime = startTime;
        this.bizDate = bizDate;
        this.status = status;
    }

    public String getKeyword() {
        return keyword;
    }

    public void setKeyword(String keyword) {
        this.keyword = keyword;
    }

    public LocalDateTime getStartTime() {
        return startTime;
    }

    public void setStartTime(LocalDateTime startTime) {
        this.startTime = startTime;
    }

    public LocalDate getBizDate() {
        return bizDate;
    }

    public void setBizDate(LocalDate bizDate) {
        this.bizDate = bizDate;
    }

    public ProductStatusEnum getStatus() {
        return status;
    }

    public void setStatus(ProductStatusEnum status) {
        this.status = status;
    }
}
