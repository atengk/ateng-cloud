package com.alibaba.csp.sentinel.slots.block;

/**
 * 零依赖单元测试桩：模拟 Sentinel BlockException
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class BlockException extends Exception {
    public BlockException(String message) {
        super(message);
    }
}
