package io.github.atengk.cloud.gateway.util;

import io.github.atengk.boot.core.util.CidrMatcher;
import org.springframework.util.StringUtils;

import java.util.Collection;

/**
 * IP 地址与 CIDR 子网掩码匹配工具类（零 DNS 阻塞，底座收敛）
 *
 * <p>底层 100% 复用 {@code ateng-boot-core} {@link CidrMatcher} 纯字节位运算引擎：
 * <ul>
 *     <li>严禁调用 {@code InetAddress.getByName()}，彻底消除 Netty EventLoop 同步 DNS 阻塞 DoS 与 DNS A 记录白名单绕过漏洞；</li>
 *     <li>原生支持 IPv4/IPv6 精确匹配、CIDR 网段匹配、IPv4-mapped IPv6（{@code ::ffff:x.x.x.x/120}）、IPv6 作用域（{@code %eth0}）剥离与端口清洗。</li>
 * </ul>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
public final class IpMatcher {

    private IpMatcher() {
    }

    /**
     * 校验指定客户端 IP 是否匹配规则集合中的任意一项
     *
     * @param clientIp 客户端待校验真实 IP
     * @param rules    IP 规则列表（支持单个 IP 或 CIDR 掩码）
     * @return true 匹配任意一条规则；false 全部不匹配或规则为空
     */
    public static boolean matchesAny(String clientIp, Collection<String> rules) {
        if (!StringUtils.hasText(clientIp) || rules == null || rules.isEmpty()) {
            return false;
        }
        String trimmedIp = clientIp.trim();
        if (!isValidIpLiteral(trimmedIp)) {
            return false;
        }
        return CidrMatcher.matchesAny(trimmedIp, rules);
    }

    /**
     * 校验指定客户端 IP 是否匹配单条 IP 规则
     *
     * @param clientIp 客户端待校验真实 IP
     * @param rule     单条 IP 规则（支持如 192.168.1.100、192.168.1.0/24、::ffff:192.168.1.0/120）
     * @return true 匹配；false 不匹配
     */
    public static boolean matches(String clientIp, String rule) {
        if (!StringUtils.hasText(clientIp) || !StringUtils.hasText(rule)) {
            return false;
        }
        return CidrMatcher.matches(clientIp.trim(), rule.trim());
    }

    /**
     * 纯字节零 DNS 校验给定字符串是否为合法的 IPv4 / IPv6 数字字面量（自动拒绝域名、{@code unknown} 与畸形字符串）
     *
     * @param ipCandidate 候选 IP 字符串
     * @return 合法数字 IP 返回 {@code true}，否则返回 {@code false}
     */
    public static boolean isValidIpLiteral(String ipCandidate) {
        if (!StringUtils.hasText(ipCandidate)) {
            return false;
        }
        String trimmed = ipCandidate.trim();
        if (trimmed.indexOf('/') >= 0) {
            return false;
        }
        return CidrMatcher.matches(trimmed, trimmed);
    }
}
