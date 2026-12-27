package io.github.atengk.cloud.dubbo.properties;

import java.util.List;

/**
 * Dubbo 双模契约校验与业务断言配置属性
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class AtengDubboContractProperties {

    /**
     * 是否开启消费端双模契约校验（非 200 结果自动断言并转译为 BusinessException），默认 true
     */
    private boolean enabled = true;

    /**
     * 当方法声明返回 {@code Result<T>} 且对端返回值为 {@code null} 时，是否自动断言拦截并转译为 BusinessException，默认 true
     */
    private boolean assertNonNullResult = true;

    /**
     * 当方法声明返回 {@code Optional<T>} 且对端返回 {@code null} 时，是否自动归一化为 {@code Optional.empty()} 消除消费端 NPE，默认 true
     */
    private boolean normalizeNullOptional = true;

    /**
     * 豁免双模契约断言拦截的 RPC 接口全限定名或通配符列表（用于需要原始透传非 200 Result 的桥接接口）
     */
    private List<String> excludeInterfaces = List.of();

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public boolean isAssertNonNullResult() {
        return assertNonNullResult;
    }

    public void setAssertNonNullResult(boolean assertNonNullResult) {
        this.assertNonNullResult = assertNonNullResult;
    }

    public boolean isNormalizeNullOptional() {
        return normalizeNullOptional;
    }

    public void setNormalizeNullOptional(boolean normalizeNullOptional) {
        this.normalizeNullOptional = normalizeNullOptional;
    }

    public List<String> getExcludeInterfaces() {
        return excludeInterfaces;
    }

    public void setExcludeInterfaces(List<String> excludeInterfaces) {
        this.excludeInterfaces = AtengDubboLoggingProperties.normalizeList(excludeInterfaces);
    }
}
