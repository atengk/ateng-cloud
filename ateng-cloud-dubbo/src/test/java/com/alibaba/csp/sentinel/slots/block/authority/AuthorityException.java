package com.alibaba.csp.sentinel.slots.block.authority;

import com.alibaba.csp.sentinel.slots.block.BlockException;

/**
 * 零依赖单元测试桩：模拟 Sentinel AuthorityException
 *
 * @author Ateng
 * @since 2026-12-27
 */
public class AuthorityException extends BlockException {
    public AuthorityException(String message) {
        super(message);
    }
}
