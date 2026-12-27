package io.github.atengk.cloud.traffic.properties;

/**
 * 流量治理 Actuator 诊断与沙箱端点配置
 *
 * @author Ateng
 * @since 2026-10-31
 */
public class TrafficActuatorProperties {

    /**
     * 是否启用 /actuator/traffic 运维诊断与模拟端点 (默认开启)
     */
    private boolean enabled = true;

    /**
     * 是否允许调用 POST /actuator/traffic/simulate 沙箱模拟演练接口 (默认 true，生产高敏环境可关闭仅保留只读概览)
     */
    private boolean simulateEnabled = true;

    /**
     * GET /actuator/traffic 只读概览中是否展开输出完整规则列表明细 (默认 true，仅查看规则计数与状态时可关闭)
     */
    private boolean includeRuleDetails = true;

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public boolean isSimulateEnabled() {
        return simulateEnabled;
    }

    public void setSimulateEnabled(boolean simulateEnabled) {
        this.simulateEnabled = simulateEnabled;
    }

    public boolean isIncludeRuleDetails() {
        return includeRuleDetails;
    }

    public void setIncludeRuleDetails(boolean includeRuleDetails) {
        this.includeRuleDetails = includeRuleDetails;
    }
}
