package io.github.atengk.cloud.gateway.properties;

import org.springframework.util.unit.DataSize;

/**
 * 网关 WebSocket 代理传输与帧容量护栏配置属性
 *
 * @author Ateng
 * @since 2026-12-10
 */
public class AtengGatewayWebSocketProperties {

    /**
     * 网关 WebSocket 服务端升级与下游代理客户端单帧最大允许载荷长度（默认 512KB，解决大屏快照初始帧 64KB 截断痛点）
     */
    private DataSize maxFramePayloadLength = DataSize.ofKilobytes(512);

    /**
     * 是否将客户端/下游 WebSocket Ping 帧透传至对端（默认 true）
     */
    private boolean proxyPing = true;

    public DataSize getMaxFramePayloadLength() {
        return maxFramePayloadLength;
    }

    public void setMaxFramePayloadLength(DataSize maxFramePayloadLength) {
        this.maxFramePayloadLength = maxFramePayloadLength;
    }

    public boolean isProxyPing() {
        return proxyPing;
    }

    public void setProxyPing(boolean proxyPing) {
        this.proxyPing = proxyPing;
    }
}
