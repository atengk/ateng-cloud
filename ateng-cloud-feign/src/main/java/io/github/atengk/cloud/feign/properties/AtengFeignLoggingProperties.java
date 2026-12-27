package io.github.atengk.cloud.feign.properties;

import org.springframework.util.unit.DataSize;

import java.util.ArrayList;
import java.util.List;

/**
 * Feign 安全日志脱敏与响应体防爆截断配置属性
 * <p>
 * 管控 {@code DEBUG + FULL} 模式下的请求/响应体日志最大输出长度、自定义追加敏感标头、
 * URL 查询参数敏感键掩码与文本 JSON 体敏感字段轻量脱敏策略。
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class AtengFeignLoggingProperties {

    /**
     * {@code DEBUG + FULL} 模式下请求/响应体日志输出的最大截断长度，默认 4KB（仅作用于日志展示，不影响真实传输；设为 0 表示跳过体日志打印）
     */
    private DataSize maxBodyLength = DataSize.ofKilobytes(4);

    /**
     * 追加到内置敏感标头集合中的自定义脱敏请求/响应头名称列表（大小写不敏感匹配）
     */
    private List<String> sensitiveHeaders = new ArrayList<>();

    /**
     * 是否对日志中的 URL 查询参数敏感键（如 token、password、secret、api_key、sign）执行掩码脱敏，默认 true
     */
    private boolean maskQueryParams = true;

    /**
     * 是否在 {@code DEBUG + FULL} 输出文本 JSON 报文时对常见敏感字段执行轻量掩码脱敏，默认 true
     */
    private boolean maskBodyFields = true;

    /**
     * 文本 JSON 请求/响应体中需执行掩码脱敏的字段名称列表（大小写不敏感匹配）
     */
    private List<String> sensitiveBodyFields = new ArrayList<>(List.of(
            "password",
            "passwd",
            "pwd",
            "secret",
            "appSecret",
            "clientSecret",
            "token",
            "accessToken",
            "refreshToken",
            "sameToken",
            "idCard",
            "mobile",
            "phone"
    ));

    /**
     * 获取请求/响应体日志最大截断长度
     *
     * @return 最大日志体长度
     */
    public DataSize getMaxBodyLength() {
        return maxBodyLength;
    }

    /**
     * 设置请求/响应体日志最大截断长度
     *
     * @param maxBodyLength 最大日志体长度
     */
    public void setMaxBodyLength(DataSize maxBodyLength) {
        this.maxBodyLength = maxBodyLength;
    }

    /**
     * 获取追加自定义脱敏标头列表
     *
     * @return 敏感标头名称列表
     */
    public List<String> getSensitiveHeaders() {
        return sensitiveHeaders;
    }

    /**
     * 设置追加自定义脱敏标头列表
     *
     * @param sensitiveHeaders 敏感标头名称列表
     */
    public void setSensitiveHeaders(List<String> sensitiveHeaders) {
        this.sensitiveHeaders = sensitiveHeaders != null ? new ArrayList<>(sensitiveHeaders) : new ArrayList<>();
    }

    /**
     * 是否开启 URL 查询参数敏感键脱敏
     *
     * @return true 开启，false 关闭
     */
    public boolean isMaskQueryParams() {
        return maskQueryParams;
    }

    /**
     * 设置是否开启 URL 查询参数敏感键脱敏
     *
     * @param maskQueryParams 开关状态
     */
    public void setMaskQueryParams(boolean maskQueryParams) {
        this.maskQueryParams = maskQueryParams;
    }

    /**
     * 是否开启 JSON 报文体敏感字段脱敏
     *
     * @return true 开启，false 关闭
     */
    public boolean isMaskBodyFields() {
        return maskBodyFields;
    }

    /**
     * 设置是否开启 JSON 报文体敏感字段脱敏
     *
     * @param maskBodyFields 开关状态
     */
    public void setMaskBodyFields(boolean maskBodyFields) {
        this.maskBodyFields = maskBodyFields;
    }

    /**
     * 获取报文体敏感字段名称列表
     *
     * @return 敏感字段列表
     */
    public List<String> getSensitiveBodyFields() {
        return sensitiveBodyFields;
    }

    /**
     * 设置报文体敏感字段名称列表
     *
     * @param sensitiveBodyFields 敏感字段列表
     */
    public void setSensitiveBodyFields(List<String> sensitiveBodyFields) {
        this.sensitiveBodyFields = sensitiveBodyFields != null ? new ArrayList<>(sensitiveBodyFields) : new ArrayList<>();
    }
}
