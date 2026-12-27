package io.github.atengk.cloud.dubbo.properties;

import java.util.List;

/**
 * Dubbo JSR-303 参数格式校验防卫与结构化转译配置属性
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class AtengDubboValidationProperties {

    /**
     * 是否开启 JSR-303 参数格式校验防卫与结构化转译，默认 true
     */
    private boolean enabled = true;

    /**
     * 单次 RPC 入参集合 / Map / 数组级联遍历允许的最大累计元素数上限（防超大批量请求 CPU DoS）；
     * 默认 1000，设为 0 表示不限制；超过上限时直接 Fail-Fast 拦截并返回 400
     */
    private int maxContainerElements = 1000;

    /**
     * 是否在 Consumer 端出站前同步执行 JSR-303 参数预校验（提前阻断非法报文节省网络开销），默认 false
     */
    private boolean validateOnConsumer = false;

    /**
     * 豁免参数校验防卫的 RPC 接口全限定名或通配符列表
     */
    private List<String> excludeInterfaces = List.of();

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public int getMaxContainerElements() {
        return maxContainerElements;
    }

    public void setMaxContainerElements(int maxContainerElements) {
        this.maxContainerElements = maxContainerElements;
    }

    public boolean isValidateOnConsumer() {
        return validateOnConsumer;
    }

    public void setValidateOnConsumer(boolean validateOnConsumer) {
        this.validateOnConsumer = validateOnConsumer;
    }

    public List<String> getExcludeInterfaces() {
        return excludeInterfaces;
    }

    public void setExcludeInterfaces(List<String> excludeInterfaces) {
        this.excludeInterfaces = AtengDubboLoggingProperties.normalizeList(excludeInterfaces);
    }
}
