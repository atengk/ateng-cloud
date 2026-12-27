package io.github.atengk.cloud.feign.properties;

import org.springframework.util.unit.DataSize;

/**
 * Feign 客户端载荷硬防爆与内存安全配置属性
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class AtengFeignPayloadProperties {

    /**
     * 响应报文最大允许字节大小硬防爆阈值，默认 10MB
     */
    private DataSize maxResponseSize = DataSize.ofMegabytes(10);

    /**
     * HTTP 4xx/5xx 错误响应体有界截断读取上限，默认 1MB（实际生效值取 {@code min(maxErrorBodySize, maxResponseSize)}）
     */
    private DataSize maxErrorBodySize = DataSize.ofMegabytes(1);

    public DataSize getMaxResponseSize() {
        return maxResponseSize;
    }

    public void setMaxResponseSize(DataSize maxResponseSize) {
        this.maxResponseSize = maxResponseSize;
    }

    /**
     * 获取错误响应体有界截断读取上限
     *
     * @return 错误体最大字节阈值（默认 1MB）
     */
    public DataSize getMaxErrorBodySize() {
        return maxErrorBodySize;
    }

    /**
     * 设置错误响应体有界截断读取上限
     *
     * @param maxErrorBodySize 错误体最大字节阈值
     */
    public void setMaxErrorBodySize(DataSize maxErrorBodySize) {
        this.maxErrorBodySize = maxErrorBodySize;
    }
}
