package io.github.atengk.cloud.feign.codec;

import io.github.atengk.boot.core.enums.IBaseEnum;
import io.github.atengk.cloud.feign.properties.AtengFeignProperties;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.format.support.DefaultFormattingConversionService;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Feign 参数格式化注册器与 QueryMap 增强编码器单元测试
 *
 * @author Ateng
 * @since 2026-12-27
 */
@DisplayName("Feign 参数格式化与 QueryMap 编码器单元测试")
class AtengFeignCodecTest {

    enum OrderStatus implements IBaseEnum<Integer> {
        CREATED(10, "已创建"),
        PAID(20, "已支付");

        private final Integer code;
        private final String desc;

        OrderStatus(Integer code, String desc) {
            this.code = code;
            this.desc = desc;
        }

        @Override
        public Integer getCode() {
            return code;
        }

        @Override
        public String getLabel() {
            return desc;
        }
    }

    public static class OrderSearchQuery {
        private String keyword;
        private LocalDateTime createdAt;
        private LocalDate bizDate;
        private LocalTime cutoffTime;
        private OrderStatus status;
        private List<OrderStatus> statuses;
        private LocalDate[] dateRange;

        public String getKeyword() {
            return keyword;
        }

        public void setKeyword(String keyword) {
            this.keyword = keyword;
        }

        public LocalDateTime getCreatedAt() {
            return createdAt;
        }

        public void setCreatedAt(LocalDateTime createdAt) {
            this.createdAt = createdAt;
        }

        public LocalDate getBizDate() {
            return bizDate;
        }

        public void setBizDate(LocalDate bizDate) {
            this.bizDate = bizDate;
        }

        public LocalTime getCutoffTime() {
            return cutoffTime;
        }

        public void setCutoffTime(LocalTime cutoffTime) {
            this.cutoffTime = cutoffTime;
        }

        public OrderStatus getStatus() {
            return status;
        }

        public void setStatus(OrderStatus status) {
            this.status = status;
        }

        public List<OrderStatus> getStatuses() {
            return statuses;
        }

        public void setStatuses(List<OrderStatus> statuses) {
            this.statuses = statuses;
        }

        public LocalDate[] getDateRange() {
            return dateRange;
        }

        public void setDateRange(LocalDate[] dateRange) {
            this.dateRange = dateRange;
        }
    }

    @Test
    @DisplayName("1. 验证 AtengFeignFormatterRegistrar 自动格式化时间与 IBaseEnum，且支持自定义模板与开关")
    void testFormatterRegistrarTemporalAndBaseEnum() {
        // 1.1 默认模板
        DefaultFormattingConversionService defaultService = new DefaultFormattingConversionService();
        new AtengFeignFormatterRegistrar(new AtengFeignProperties()).registerFormatters(defaultService);

        assertThat(defaultService.convert(LocalDateTime.of(2026, 12, 27, 9, 30, 45), String.class))
                .isEqualTo("2026-12-27 09:30:45");
        assertThat(defaultService.convert(LocalDate.of(2026, 12, 27), String.class))
                .isEqualTo("2026-12-27");
        assertThat(defaultService.convert(LocalTime.of(9, 30, 45), String.class))
                .isEqualTo("09:30:45");
        assertThat(defaultService.convert(OrderStatus.PAID, String.class))
                .isEqualTo("20");

        // 1.2 自定义模板
        AtengFeignProperties customProps = new AtengFeignProperties();
        customProps.getCodec().setDateTimePattern("yyyy/MM/dd HH:mm");
        customProps.getCodec().setDatePattern("yyyy/MM/dd");
        customProps.getCodec().setTimePattern("HH:mm");
        DefaultFormattingConversionService customService = new DefaultFormattingConversionService();
        new AtengFeignFormatterRegistrar(customProps).registerFormatters(customService);

        assertThat(customService.convert(LocalDateTime.of(2026, 12, 27, 9, 30, 45), String.class))
                .isEqualTo("2026/12/27 09:30");
        assertThat(customService.convert(LocalDate.of(2026, 12, 27), String.class))
                .isEqualTo("2026/12/27");
        assertThat(customService.convert(LocalTime.of(9, 30, 45), String.class))
                .isEqualTo("09:30");

        // 1.3 关闭开关与 null registry 防呆
        AtengFeignProperties disabledProps = new AtengFeignProperties();
        disabledProps.getCodec().setFormatTemporal(false);
        disabledProps.getCodec().setFormatBaseEnum(false);
        AtengFeignFormatterRegistrar disabledRegistrar = new AtengFeignFormatterRegistrar(disabledProps);
        disabledRegistrar.registerFormatters(null);
        DefaultFormattingConversionService disabledService = new DefaultFormattingConversionService();
        disabledRegistrar.registerFormatters(disabledService);
        assertThat(disabledService.convert(OrderStatus.CREATED, String.class)).isEqualTo("CREATED");
    }

    @Test
    @DisplayName("2. 验证 AtengFeignQueryMapEncoder 平铺并格式化时间、IBaseEnum、集合与数组字段")
    void testQueryMapEncoderFormatsTemporalEnumCollectionsAndArrays() {
        AtengFeignQueryMapEncoder encoder = new AtengFeignQueryMapEncoder(new AtengFeignProperties());

        assertThat(encoder.encode(null)).isEmpty();

        OrderSearchQuery query = new OrderSearchQuery();
        query.setKeyword("feign");
        query.setCreatedAt(LocalDateTime.of(2026, 12, 27, 10, 15, 30));
        query.setBizDate(LocalDate.of(2026, 12, 27));
        query.setCutoffTime(LocalTime.of(18, 0, 0));
        query.setStatus(OrderStatus.PAID);
        query.setStatuses(List.of(OrderStatus.CREATED, OrderStatus.PAID));
        query.setDateRange(new LocalDate[]{LocalDate.of(2026, 12, 1), LocalDate.of(2026, 12, 27)});

        Map<String, Object> encoded = encoder.encode(query);
        assertThat(encoded.get("keyword")).isEqualTo("feign");
        assertThat(encoded.get("createdAt")).isEqualTo("2026-12-27 10:15:30");
        assertThat(encoded.get("bizDate")).isEqualTo("2026-12-27");
        assertThat(encoded.get("cutoffTime")).isEqualTo("18:00:00");
        assertThat(encoded.get("status")).isEqualTo(20);
        assertThat(encoded.get("statuses")).isEqualTo(List.of(10, 20));
        assertThat(encoded.get("dateRange")).isEqualTo(List.of("2026-12-01", "2026-12-27"));

        // 关闭开关时原样保留对象值
        AtengFeignProperties disabled = new AtengFeignProperties();
        disabled.getCodec().setFormatTemporal(false);
        disabled.getCodec().setFormatBaseEnum(false);
        Map<String, Object> raw = new AtengFeignQueryMapEncoder(disabled).encode(query);
        assertThat(raw.get("status")).isEqualTo(OrderStatus.PAID);
        assertThat(raw.get("bizDate")).isEqualTo(LocalDate.of(2026, 12, 27));
    }
}
