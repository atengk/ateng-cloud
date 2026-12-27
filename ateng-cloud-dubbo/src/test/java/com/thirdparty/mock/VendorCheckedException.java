package com.thirdparty.mock;

/**
 * 模拟第三方包下的受检异常，用于验证方法签名 throws 声明优先按 nestedOnly 放行契约
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class VendorCheckedException extends Exception {
    public VendorCheckedException(String message) {
        super(message);
    }

    public VendorCheckedException(String message, Throwable cause) {
        super(message, cause);
    }
}
