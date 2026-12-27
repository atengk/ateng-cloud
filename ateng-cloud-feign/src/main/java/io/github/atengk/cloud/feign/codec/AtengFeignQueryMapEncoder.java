package io.github.atengk.cloud.feign.codec;

import feign.QueryMapEncoder;
import feign.querymap.BeanQueryMapEncoder;
import io.github.atengk.boot.core.constant.DatePattern;
import io.github.atengk.boot.core.enums.IBaseEnum;
import io.github.atengk.cloud.feign.properties.AtengFeignCodecProperties;
import io.github.atengk.cloud.feign.properties.AtengFeignProperties;
import org.springframework.cloud.openfeign.support.PageableSpringQueryMapEncoder;
import org.springframework.util.ClassUtils;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 生产级 Feign {@code @SpringQueryMap} 增强编码器
 * <p>
 * 1. 自动探测类路径是否存在 Spring Data {@code Pageable}：存在时委托 {@link PageableSpringQueryMapEncoder} 保留分页查询参数平铺，
 * 缺失时平滑回退标准 {@link BeanQueryMapEncoder}，杜绝覆盖破坏分页契约；
 * 2. 联动 {@link AtengFeignCodecProperties} 自动格式化 POJO 字段中的 {@link LocalDateTime} / {@link LocalDate} / {@link LocalTime}
 * 与 {@link IBaseEnum}（含集合与数组元素），解决 GET 复杂查询参数时间格式错乱与枚举名传输问题。
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class AtengFeignQueryMapEncoder implements QueryMapEncoder {

    private static final String SPRING_DATA_PAGEABLE_CLASS = "org.springframework.data.domain.Pageable";

    private final QueryMapEncoder delegate;
    private final AtengFeignProperties properties;

    public AtengFeignQueryMapEncoder(AtengFeignProperties properties) {
        this(createDefaultDelegate(), properties);
    }

    public AtengFeignQueryMapEncoder(QueryMapEncoder delegate, AtengFeignProperties properties) {
        this.delegate = delegate != null ? delegate : createDefaultDelegate();
        this.properties = properties;
    }

    private static QueryMapEncoder createDefaultDelegate() {
        if (ClassUtils.isPresent(SPRING_DATA_PAGEABLE_CLASS, AtengFeignQueryMapEncoder.class.getClassLoader())) {
            return new PageableSpringQueryMapEncoder();
        }
        return new BeanQueryMapEncoder();
    }

    @Override
    public Map<String, Object> encode(Object object) {
        if (object == null) {
            return new LinkedHashMap<>();
        }
        Map<String, Object> encoded = delegate.encode(object);
        if (encoded == null || encoded.isEmpty()) {
            return encoded != null ? encoded : new LinkedHashMap<>();
        }

        AtengFeignCodecProperties codecProps = resolveCodecProperties();
        if (!codecProps.isFormatTemporal() && !codecProps.isFormatBaseEnum()) {
            return encoded;
        }

        Map<String, Object> formatted = new LinkedHashMap<>(encoded.size());
        for (Map.Entry<String, Object> entry : encoded.entrySet()) {
            formatted.put(entry.getKey(), formatValue(entry.getValue(), codecProps));
        }
        return formatted;
    }

    private Object formatValue(Object value, AtengFeignCodecProperties codecProps) {
        if (value == null) {
            return null;
        }
        if (codecProps.isFormatBaseEnum() && value instanceof IBaseEnum<?> baseEnum) {
            return baseEnum.getCode();
        }
        if (codecProps.isFormatTemporal()) {
            if (value instanceof LocalDateTime dateTime) {
                DateTimeFormatter fmt = AtengFeignFormatterRegistrar.resolveFormatter(
                        codecProps.getDateTimePattern(), DatePattern.NORM_DATETIME_PATTERN);
                return dateTime.format(fmt);
            }
            if (value instanceof LocalDate date) {
                DateTimeFormatter fmt = AtengFeignFormatterRegistrar.resolveFormatter(
                        codecProps.getDatePattern(), DatePattern.NORM_DATE_PATTERN);
                return date.format(fmt);
            }
            if (value instanceof LocalTime time) {
                DateTimeFormatter fmt = AtengFeignFormatterRegistrar.resolveFormatter(
                        codecProps.getTimePattern(), DatePattern.NORM_TIME_PATTERN);
                return time.format(fmt);
            }
        }
        if (value instanceof Collection<?> collection) {
            List<Object> converted = new ArrayList<>(collection.size());
            for (Object item : collection) {
                converted.add(formatValue(item, codecProps));
            }
            return converted;
        }
        if (value instanceof Object[] array) {
            List<Object> converted = new ArrayList<>(array.length);
            for (Object item : array) {
                converted.add(formatValue(item, codecProps));
            }
            return converted;
        }
        return value;
    }

    private AtengFeignCodecProperties resolveCodecProperties() {
        return properties != null && properties.getCodec() != null
                ? properties.getCodec()
                : new AtengFeignCodecProperties();
    }
}
