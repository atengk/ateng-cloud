package io.github.atengk.cloud.dubbo.spi;

import org.springframework.lang.Nullable;
import org.springframework.util.ClassUtils;

/**
 * 基于 Sa-Token {@code SaSameUtil} 的默认 Dubbo 零信任 Same-Token 凭据提供器
 * <p>
 * 通过独立委托内部类隔离字节码解析，确保类路径未引入 Sa-Token 时零 {@link NoClassDefFoundError} 风险。
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class SaTokenDubboSameTokenProvider implements DubboSameTokenProvider {

    private static final String SA_SAME_UTIL_CLASS = "cn.dev33.satoken.same.SaSameUtil";

    private static final boolean SA_TOKEN_PRESENT = ClassUtils.isPresent(
            SA_SAME_UTIL_CLASS, SaTokenDubboSameTokenProvider.class.getClassLoader());

    /**
     * 检测运行期类路径中是否存在 Sa-Token {@code SaSameUtil}
     *
     * @return 存在返回 {@code true}
     */
    public static boolean isSaTokenPresent() {
        return SA_TOKEN_PRESENT;
    }

    @Override
    @Nullable
    public String getSameToken() {
        if (!SA_TOKEN_PRESENT) {
            return null;
        }
        return Delegate.getToken();
    }

    @Override
    public boolean isValidSameToken(String token) {
        if (!SA_TOKEN_PRESENT || token == null) {
            return false;
        }
        return Delegate.isValid(token);
    }

    private static final class Delegate {
        private static String getToken() {
            return cn.dev33.satoken.same.SaSameUtil.getToken();
        }

        private static boolean isValid(String token) {
            return cn.dev33.satoken.same.SaSameUtil.isValid(token);
        }
    }
}
