package io.github.atengk.cloud.feign.codec;

import io.github.atengk.boot.core.constant.DatePattern;
import io.github.atengk.boot.core.enums.IBaseEnum;
import io.github.atengk.cloud.feign.properties.AtengFeignCodecProperties;
import io.github.atengk.cloud.feign.properties.AtengFeignProperties;
import org.springframework.cloud.openfeign.FeignFormatterRegistrar;
import org.springframework.core.convert.converter.Converter;
import org.springframework.format.FormatterRegistry;
import org.springframework.util.StringUtils;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;

/**
 * Feign 请求参数统一格式化注册器
 * <p>
 * 对齐 {@code ateng-boot-core} 底座规范，为 {@code @RequestParam} 与 {@code @PathVariable} 自动注册：
 * 1. Java 8 时间类型（{@link LocalDateTime} / {@link LocalDate} / {@link LocalTime}）按配置模板（默认 {@link DatePattern}）格式化；
 * 2. {@link IBaseEnum} 业务枚举自动取 {@link IBaseEnum#getCode()} 序列化传输。
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class AtengFeignFormatterRegistrar implements FeignFormatterRegistrar {

    private final AtengFeignProperties properties;

    public AtengFeignFormatterRegistrar(AtengFeignProperties properties) {
        this.properties = properties;
    }

    @Override
    public void registerFormatters(FormatterRegistry registry) {
        if (registry == null) {
            return;
        }
        AtengFeignCodecProperties codecProps = resolveCodecProperties();

        if (codecProps.isFormatTemporal()) {
            DateTimeFormatter dateTimeFormatter = resolveFormatter(
                    codecProps.getDateTimePattern(), DatePattern.NORM_DATETIME_PATTERN);
            DateTimeFormatter dateFormatter = resolveFormatter(
                    codecProps.getDatePattern(), DatePattern.NORM_DATE_PATTERN);
            DateTimeFormatter timeFormatter = resolveFormatter(
                    codecProps.getTimePattern(), DatePattern.NORM_TIME_PATTERN);

            registry.addConverter(LocalDateTime.class, String.class,
                    (Converter<LocalDateTime, String>) source -> source.format(dateTimeFormatter));
            registry.addConverter(LocalDate.class, String.class,
                    (Converter<LocalDate, String>) source -> source.format(dateFormatter));
            registry.addConverter(LocalTime.class, String.class,
                    (Converter<LocalTime, String>) source -> source.format(timeFormatter));
        }

        if (codecProps.isFormatBaseEnum()) {
            registry.addConverter(IBaseEnum.class, String.class,
                    (Converter<IBaseEnum, String>) source -> {
                        Object code = source.getCode();
                        return code != null ? String.valueOf(code) : null;
                    });
        }
    }

    private AtengFeignCodecProperties resolveCodecProperties() {
        return properties != null && properties.getCodec() != null
                ? properties.getCodec()
                : new AtengFeignCodecProperties();
    }

    private static final int MAX_CACHED_FORMATTERS = 64;
    private static final java.util.Map<String, DateTimeFormatter> FORMATTER_CACHE =
            new java.util.concurrent.ConcurrentHashMap<>();

    static DateTimeFormatter resolveFormatter(String pattern, String defaultPattern) {
        String effective = StringUtils.hasText(pattern) ? pattern.trim() : defaultPattern;
        DateTimeFormatter cached = FORMATTER_CACHE.get(effective);
        if (cached != null) {
            return cached;
        }
        DateTimeFormatter created = DateTimeFormatter.ofPattern(effective);
        if (FORMATTER_CACHE.size() < MAX_CACHED_FORMATTERS) {
            FORMATTER_CACHE.putIfAbsent(effective, created);
        }
        return created;
    }
}
