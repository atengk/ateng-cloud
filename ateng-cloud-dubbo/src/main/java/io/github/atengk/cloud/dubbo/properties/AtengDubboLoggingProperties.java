package io.github.atengk.cloud.dubbo.properties;

import org.springframework.util.unit.DataSize;

import java.util.ArrayList;
import java.util.List;

/**
 * Dubbo 有界脱敏 RPC 访问日志配置属性
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class AtengDubboLoggingProperties {

    /**
     * 访问日志输出模式：
     * <ul>
     *     <li>{@code OFF}：关闭（默认，零性能开销）；</li>
     *     <li>{@code SUMMARY}：记录接口、方法、耗时、状态、调用方与上下文元信息（不序列化入参/出参载荷）；</li>
     *     <li>{@code FULL}：在摘要基础上附加有界截断与敏感字段脱敏后的入参/出参摘要；</li>
     *     <li>{@code ON_ERROR_OR_SLOW}：正常快速调用零日志噪音，仅当 RPC 异常或触发慢调用时输出脱敏入参诊断日志。</li>
     * </ul>
     */
    public enum Mode {
        OFF,
        SUMMARY,
        FULL,
        ON_ERROR_OR_SLOW
    }

    /**
     * 访问日志输出模式，默认 {@link Mode#OFF}
     */
    private Mode mode = Mode.OFF;

    /**
     * 单个入参/出参序列化摘要最大字节/字符上限，防大报文打爆日志磁盘，默认 4KB
     */
    private DataSize maxPayloadLength = DataSize.ofKilobytes(4);

    /**
     * 追加需要脱敏的敏感字段名称列表（与内置 password/secret/token/phone/idCard 等合并，大小写不敏感）
     */
    private List<String> sensitiveFields = List.of();

    /**
     * 仅对命中的接口全限定名或通配模式输出访问日志（为空表示不限）
     */
    private List<String> includeInterfaces = List.of();

    /**
     * 豁免输出访问日志的接口全限定名或通配模式列表
     */
    private List<String> excludeInterfaces = List.of();

    public Mode getMode() {
        return mode;
    }

    public void setMode(Mode mode) {
        this.mode = mode != null ? mode : Mode.OFF;
    }

    public DataSize getMaxPayloadLength() {
        return maxPayloadLength;
    }

    public void setMaxPayloadLength(DataSize maxPayloadLength) {
        this.maxPayloadLength = maxPayloadLength;
    }

    public List<String> getSensitiveFields() {
        return sensitiveFields;
    }

    public void setSensitiveFields(List<String> sensitiveFields) {
        this.sensitiveFields = normalizeList(sensitiveFields);
    }

    public List<String> getIncludeInterfaces() {
        return includeInterfaces;
    }

    public void setIncludeInterfaces(List<String> includeInterfaces) {
        this.includeInterfaces = normalizeList(includeInterfaces);
    }

    public List<String> getExcludeInterfaces() {
        return excludeInterfaces;
    }

    public void setExcludeInterfaces(List<String> excludeInterfaces) {
        this.excludeInterfaces = normalizeList(excludeInterfaces);
    }

    static List<String> normalizeList(List<String> raw) {
        if (raw == null || raw.isEmpty()) {
            return List.of();
        }
        List<String> normalized = new ArrayList<>(raw.size());
        for (String item : raw) {
            if (item != null && !item.isBlank()) {
                normalized.add(item.trim());
            }
        }
        return normalized.isEmpty() ? List.of() : List.copyOf(normalized);
    }
}
