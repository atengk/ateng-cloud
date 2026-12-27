package io.github.atengk.cloud.feign.properties;

import io.github.atengk.boot.core.constant.DatePattern;

/**
 * Feign 参数编码与契约格式化配置属性
 * <p>
 * 统一管控 {@code @RequestParam}、{@code @PathVariable} 与 {@code @SpringQueryMap} 中
 * Java 时间类型（{@code LocalDateTime}/{@code LocalDate}/{@code LocalTime}）及
 * {@code ateng-boot-core} {@code IBaseEnum} 业务枚举的序列化格式。
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class AtengFeignCodecProperties {

    /**
     * 是否开启 Java 时间类型统一格式化（默认对齐 {@link DatePattern}），默认 true
     */
    private boolean formatTemporal = true;

    /**
     * {@code LocalDateTime} 格式化模板，默认 {@code yyyy-MM-dd HH:mm:ss}
     */
    private String dateTimePattern = DatePattern.NORM_DATETIME_PATTERN;

    /**
     * {@code LocalDate} 格式化模板，默认 {@code yyyy-MM-dd}
     */
    private String datePattern = DatePattern.NORM_DATE_PATTERN;

    /**
     * {@code LocalTime} 格式化模板，默认 {@code HH:mm:ss}
     */
    private String timePattern = DatePattern.NORM_TIME_PATTERN;

    /**
     * 是否自动将 {@code IBaseEnum} 参数按 {@code getCode()} 序列化为查询/路径参数，默认 true
     */
    private boolean formatBaseEnum = true;

    /**
     * 是否开启时间类型统一格式化
     *
     * @return true 开启，false 关闭
     */
    public boolean isFormatTemporal() {
        return formatTemporal;
    }

    /**
     * 设置是否开启时间类型统一格式化
     *
     * @param formatTemporal 开关状态
     */
    public void setFormatTemporal(boolean formatTemporal) {
        this.formatTemporal = formatTemporal;
    }

    /**
     * 获取 {@code LocalDateTime} 格式化模板
     *
     * @return 日期时间格式模板
     */
    public String getDateTimePattern() {
        return dateTimePattern;
    }

    /**
     * 设置 {@code LocalDateTime} 格式化模板
     *
     * @param dateTimePattern 日期时间格式模板
     */
    public void setDateTimePattern(String dateTimePattern) {
        this.dateTimePattern = dateTimePattern;
    }

    /**
     * 获取 {@code LocalDate} 格式化模板
     *
     * @return 日期格式模板
     */
    public String getDatePattern() {
        return datePattern;
    }

    /**
     * 设置 {@code LocalDate} 格式化模板
     *
     * @param datePattern 日期格式模板
     */
    public void setDatePattern(String datePattern) {
        this.datePattern = datePattern;
    }

    /**
     * 获取 {@code LocalTime} 格式化模板
     *
     * @return 时间格式模板
     */
    public String getTimePattern() {
        return timePattern;
    }

    /**
     * 设置 {@code LocalTime} 格式化模板
     *
     * @param timePattern 时间格式模板
     */
    public void setTimePattern(String timePattern) {
        this.timePattern = timePattern;
    }

    /**
     * 是否开启 {@code IBaseEnum} 自动编码为 {@code getCode()}
     *
     * @return true 开启，false 关闭
     */
    public boolean isFormatBaseEnum() {
        return formatBaseEnum;
    }

    /**
     * 设置是否开启 {@code IBaseEnum} 自动编码为 {@code getCode()}
     *
     * @param formatBaseEnum 开关状态
     */
    public void setFormatBaseEnum(boolean formatBaseEnum) {
        this.formatBaseEnum = formatBaseEnum;
    }
}
