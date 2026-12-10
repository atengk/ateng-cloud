package io.github.atengk.cloud.gateway.properties;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * WebSocket 握手一次性短票据核销与防泄漏配置属性（Opt-in）
 *
 * @author Ateng
 * @since 2026-12-10
 */
public class AtengGatewayWsTicketProperties {

    /**
     * 是否开启 WebSocket 握手期 URL Query 一次性短票据原子消费与身份还原（默认 false，Opt-in）
     */
    private boolean enabled = false;

    /**
     * 握手请求 URL Query 中按顺序提取的短票据参数名列表（默认 ticket、ws_ticket、wsTicket）
     */
    private List<String> paramNames = new ArrayList<>(Arrays.asList("ticket", "ws_ticket", "wsTicket"));

    /**
     * 网关核销短票据成功后，是否从转发下游的请求 URI 中物理剥离命中的票据 Query 参数（默认 true，防止下游二次核销冲突）
     */
    private boolean stripQueryParam = true;

    /**
     * 自定义 Redis 短票据存储键前缀（为空时默认按 {@code <saTokenName>:temp-token:} 拼接，直接互通 ateng-boot-satoken TempTokenHelper）
     */
    private String redisKeyPrefix;

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public List<String> getParamNames() {
        return paramNames;
    }

    public void setParamNames(List<String> paramNames) {
        this.paramNames = paramNames != null ? paramNames : new ArrayList<>();
    }

    public boolean isStripQueryParam() {
        return stripQueryParam;
    }

    public void setStripQueryParam(boolean stripQueryParam) {
        this.stripQueryParam = stripQueryParam;
    }

    public String getRedisKeyPrefix() {
        return redisKeyPrefix;
    }

    public void setRedisKeyPrefix(String redisKeyPrefix) {
        this.redisKeyPrefix = redisKeyPrefix;
    }
}
