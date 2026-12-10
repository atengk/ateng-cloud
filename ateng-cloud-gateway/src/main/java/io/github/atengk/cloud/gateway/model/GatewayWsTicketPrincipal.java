package io.github.atengk.cloud.gateway.model;

import org.springframework.util.StringUtils;

import java.io.Serializable;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;

/**
 * WebSocket 握手一次性短票据核销后的受信主体身份模型
 *
 * @param userId          操作用户唯一标识（必选非空）
 * @param tenantId        已生效工作租户标识（可为空）
 * @param loginType       所属 Sa-Token 多账号体系类型标识（可为空，为空时不校验与路由 loginType 的严格比对）
 * @param roles           角色编码快照集合
 * @param permissions     权限码快照集合
 * @param superAdmin      超级管理员标记
 * @param extraAttributes 扩展只读属性字典
 * @author Ateng
 * @since 2026-12-10
 */
public record GatewayWsTicketPrincipal(
        String userId,
        String tenantId,
        String loginType,
        Set<String> roles,
        Set<String> permissions,
        boolean superAdmin,
        Map<String, Object> extraAttributes
) implements Serializable {

    public GatewayWsTicketPrincipal {
        userId = trimToNull(userId);
        tenantId = trimToNull(tenantId);
        loginType = trimToNull(loginType);
        roles = normalizeSet(roles);
        permissions = normalizeSet(permissions);
        extraAttributes = (extraAttributes == null || extraAttributes.isEmpty())
                ? Collections.emptyMap()
                : Collections.unmodifiableMap(new LinkedHashMap<>(extraAttributes));
    }

    public GatewayWsTicketPrincipal(String userId, String tenantId) {
        this(userId, tenantId, null, Collections.emptySet(), Collections.emptySet(), false, Collections.emptyMap());
    }

    public GatewayWsTicketPrincipal(String userId, String tenantId, String loginType) {
        this(userId, tenantId, loginType, Collections.emptySet(), Collections.emptySet(), false, Collections.emptyMap());
    }

    private static String trimToNull(String value) {
        return StringUtils.hasText(value) ? value.trim() : null;
    }

    private static Set<String> normalizeSet(Set<String> raw) {
        if (raw == null || raw.isEmpty()) {
            return Collections.emptySet();
        }
        Set<String> normalized = new LinkedHashSet<>();
        for (String item : raw) {
            if (StringUtils.hasText(item)) {
                normalized.add(item.trim());
            }
        }
        return normalized.isEmpty() ? Collections.emptySet() : Collections.unmodifiableSet(normalized);
    }
}
