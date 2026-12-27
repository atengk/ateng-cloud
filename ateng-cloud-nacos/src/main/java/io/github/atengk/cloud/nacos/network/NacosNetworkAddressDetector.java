package io.github.atengk.cloud.nacos.network;

import io.github.atengk.boot.core.concurrent.ConcurrentLruCache;
import io.github.atengk.boot.core.util.CidrMatcher;
import io.github.atengk.boot.core.util.NetUtil;
import io.github.atengk.cloud.nacos.properties.AtengNacosProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;

import java.net.DatagramSocket;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.NetworkInterface;
import java.util.*;
import java.util.regex.Pattern;

/**
 * Nacos 注册网络接口与 IP 智能侦测器
 *
 * <p>负责在多网卡、K8s CNI、VPN 与容器环境下精准清洗桥接/虚拟网卡，并按以下五级确定性优先级链绑定可路由真实 IP：
 * <ol>
 *     <li>显式指定物理网卡（支持 {@code fail-on-missing-interface} Fail-Fast 开关）；</li>
 *     <li>首选网段匹配（依托底座 {@link CidrMatcher} 与 {@link NetUtil} 支持 CIDR、通配符与传统前缀）；</li>
 *     <li>OS 内核默认路由探测（零网络 IO UDP Dummy Connect，且必须通过虚拟网卡与黑名单复核）；</li>
 *     <li>按网卡索引（{@code NetworkInterface#getIndex()}）稳定排序后的私网（Site-Local）地址；</li>
 *     <li>其他非回环 IPv4 或受 {@code fail-on-loopback} 保护的回环兜底。</li>
 * </ol>
 * </p>
 *
 * @author Ateng
 * @since 2026-10-27
 */
public class NacosNetworkAddressDetector {

    private static final Logger log = LoggerFactory.getLogger(NacosNetworkAddressDetector.class);

    private static final String LOOPBACK_IP = "127.0.0.1";

    /**
     * 预编译网卡忽略正则表达式有界缓存，避免多网卡遍历重复编译 Pattern
     */
    private static final ConcurrentLruCache<String, Pattern> IGNORED_PATTERN_CACHE = new ConcurrentLruCache<>(256);

    /**
     * 缓存最近一次探测结果，供健康诊断器复用避免重复扫描与日志刷屏
     */
    @Nullable
    private volatile NetworkAddressResult lastDetectedResult;

    /**
     * 根据网络配置策略智能解析并返回当前最适合注册至 Nacos 的 IP 地址
     *
     * @param networkProps 网络配置属性
     * @return 侦测到的 IPv4 地址字符串
     * @throws IllegalStateException 当配置了 failOnLoopback 且仅找到回环地址，或配置了 failOnMissingInterface 且指定网卡不存在时抛出
     */
    public String detectIp(AtengNacosProperties.NetworkProperties networkProps) {
        return detect(networkProps).getIp();
    }

    /**
     * 根据网络配置策略智能解析并返回网卡名称、IP 地址与回环状态综合检测结果
     *
     * @param networkProps 网络配置属性
     * @return 网络地址侦测综合结果对象
     * @throws IllegalStateException 当触发 Fail-Fast 边界护栏时抛出
     */
    public NetworkAddressResult detect(AtengNacosProperties.NetworkProperties networkProps) {
        if (networkProps == null) {
            networkProps = new AtengNacosProperties.NetworkProperties();
        }

        // 1. 若显式指定了物理网卡名，强制优先从该网卡获取
        if (StringUtils.hasText(networkProps.getNetworkInterface())) {
            String specifiedInterface = networkProps.getNetworkInterface().trim();
            log.info("Nacos network interface explicitly specified: '{}'", specifiedInterface);
            String ip = getIpFromSpecifiedInterface(specifiedInterface);
            if (StringUtils.hasText(ip)) {
                NetworkAddressResult result = new NetworkAddressResult(ip, specifiedInterface, false);
                this.lastDetectedResult = result;
                return result;
            }
            if (networkProps.isFailOnMissingInterface()) {
                throw new IllegalStateException(
                        "Nacos network address detection failed: specified network interface '" + specifiedInterface
                                + "' was not found, is down, or has no valid non-loopback IPv4 address (fail-on-missing-interface is enabled).");
            }
            log.warn("Specified network interface '{}' not found or has no valid IPv4 address. Falling back to auto-detection.", specifiedInterface);
        }

        // 2. 遍历宿主机/容器所有网卡并执行清洗过滤 + 确定性索引排序
        List<CandidateAddress> candidateAddresses = getValidCandidateAddresses(networkProps.getIgnoredInterfaces());

        // 3. 匹配首选网段 (Preferred Networks：支持 CIDR、通配符与传统前缀)
        List<String> preferred = networkProps.getPreferredNetworks();
        if (preferred != null && !preferred.isEmpty()) {
            for (String rule : preferred) {
                if (StringUtils.hasText(rule)) {
                    for (CandidateAddress candidate : candidateAddresses) {
                        String host = candidate.getAddress().getHostAddress();
                        if (matchesPreferredNetwork(host, rule)) {
                            log.info("Nacos registered IP matched preferred network rule '{}': {} on interface '{}'",
                                    rule, host, candidate.getInterfaceName());
                            NetworkAddressResult result = new NetworkAddressResult(host, candidate.getInterfaceName(), false);
                            this.lastDetectedResult = result;
                            return result;
                        }
                    }
                }
            }
        }

        // 4. OS 内核路由表默认出口嗅探（必须在已清洗的合法物理候选集中命中，防止选中被忽略的虚拟/隧道网卡）
        CandidateAddress kernelRouted = matchKernelRoutedCandidate(candidateAddresses);
        if (kernelRouted != null) {
            String host = kernelRouted.getAddress().getHostAddress();
            log.info("Nacos registered IP selected via OS kernel route probe: {} on interface '{}'",
                    host, kernelRouted.getInterfaceName());
            NetworkAddressResult result = new NetworkAddressResult(host, kernelRouted.getInterfaceName(), false);
            this.lastDetectedResult = result;
            return result;
        }

        // 5. 优先选择私有内网网段 (Site-Local Address: 10.*, 172.16~31.*, 192.168.*)
        for (CandidateAddress candidate : candidateAddresses) {
            if (candidate.getAddress().isSiteLocalAddress()) {
                String host = candidate.getAddress().getHostAddress();
                log.info("Nacos registered IP selected site-local address: {} on interface '{}'",
                        host, candidate.getInterfaceName());
                NetworkAddressResult result = new NetworkAddressResult(host, candidate.getInterfaceName(), false);
                this.lastDetectedResult = result;
                return result;
            }
        }

        // 6. 次选其他非回环 IPv4
        if (!candidateAddresses.isEmpty()) {
            CandidateAddress candidate = candidateAddresses.get(0);
            String host = candidate.getAddress().getHostAddress();
            log.info("Nacos registered IP selected public/other address: {} on interface '{}'",
                    host, candidate.getInterfaceName());
            NetworkAddressResult result = new NetworkAddressResult(host, candidate.getInterfaceName(), false);
            this.lastDetectedResult = result;
            return result;
        }

        // 7. 兜底回环地址与 Fail-Fast 校验
        if (networkProps.isFailOnLoopback()) {
            throw new IllegalStateException("Nacos network address detection failed: only loopback address (127.0.0.1) detected, and fail-on-loopback is enabled.");
        }

        log.warn("Nacos network address detection fallback to loopback address (127.0.0.1). This instance may not be reachable remotely.");
        NetworkAddressResult loopbackResult = new NetworkAddressResult(LOOPBACK_IP, "lo", true);
        this.lastDetectedResult = loopbackResult;
        return loopbackResult;
    }

    /**
     * 获取最近一次探测缓存结果（供健康诊断与运维端点复用，避免重复扫描与日志刷屏）
     *
     * @return 最近一次网络探测结果；尚未探测过时返回 null
     */
    @Nullable
    public NetworkAddressResult getLastDetectedResult() {
        return lastDetectedResult;
    }

    /**
     * 判定指定 IPv4 是否匹配首选网段规则（兼容 CIDR、通配符与传统前缀）
     *
     * @param ip   IPv4 字符串
     * @param rule 规则（如 {@code 10.0.0.0/8}、{@code 192.168.3.*}、{@code 10.}）
     * @return 命中返回 true
     */
    public static boolean matchesPreferredNetwork(@Nullable String ip, @Nullable String rule) {
        if (!StringUtils.hasText(ip) || !StringUtils.hasText(rule)) {
            return false;
        }
        String trimmedIp = ip.trim();
        String trimmedRule = rule.trim();
        if (trimmedRule.contains("/")) {
            return CidrMatcher.matches(trimmedIp, trimmedRule);
        }
        if (trimmedRule.contains("*") || trimmedRule.contains("?")) {
            return NetUtil.matchWildcard(trimmedIp, trimmedRule);
        }
        return trimmedIp.equals(trimmedRule) || trimmedIp.startsWith(trimmedRule);
    }

    /**
     * 判断指定网卡名称是否符合忽略黑名单（采用预编译缓存与全串正则匹配，避免如 eth0 误伤 veth0）
     */
    public boolean isIgnoredInterface(String interfaceName, List<String> ignoredPatterns) {
        if (!StringUtils.hasText(interfaceName) || ignoredPatterns == null || ignoredPatterns.isEmpty()) {
            return false;
        }
        String trimmedName = interfaceName.trim();
        for (String patternStr : ignoredPatterns) {
            if (!StringUtils.hasText(patternStr)) {
                continue;
            }
            String trimmedPattern = patternStr.trim();
            if (trimmedName.equalsIgnoreCase(trimmedPattern)) {
                return true;
            }
            try {
                Pattern compiled = IGNORED_PATTERN_CACHE.computeIfAbsent(
                        trimmedPattern, p -> Pattern.compile(p, Pattern.CASE_INSENSITIVE));
                if (compiled != null && compiled.matcher(trimmedName).matches()) {
                    return true;
                }
            } catch (Exception e) {
                // 若正则语法有误则退化为大小写不敏感精确/通配符匹配
                if (NetUtil.matchWildcard(trimmedName, trimmedPattern)) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * 判定 IP 字面量是否为回环地址（完整覆盖 IPv4 127.0.0.0/8、IPv6 ::1 及 localhost）
     */
    public static boolean isLoopbackAddress(@Nullable String ip) {
        if (!StringUtils.hasText(ip)) {
            return false;
        }
        String clean = CidrMatcher.stripPort(ip.trim());
        return "localhost".equalsIgnoreCase(clean)
                || clean.startsWith("127.")
                || "::1".equals(clean)
                || "0:0:0:0:0:0:0:1".equals(clean);
    }

    @Nullable
    private CandidateAddress matchKernelRoutedCandidate(List<CandidateAddress> candidates) {
        if (candidates.isEmpty()) {
            return null;
        }
        InetAddress routed = probeKernelRoutedAddress();
        if (routed == null) {
            return null;
        }
        String routedIp = routed.getHostAddress();
        for (CandidateAddress candidate : candidates) {
            if (routedIp.equals(candidate.getAddress().getHostAddress())) {
                return candidate;
            }
        }
        return null;
    }

    @Nullable
    private static InetAddress probeKernelRoutedAddress() {
        InetAddress addr = doProbeKernelRoute("223.5.5.5");
        if (addr == null) {
            addr = doProbeKernelRoute("8.8.8.8");
        }
        return addr;
    }

    @Nullable
    private static InetAddress doProbeKernelRoute(String targetHost) {
        try (DatagramSocket socket = new DatagramSocket()) {
            socket.connect(new InetSocketAddress(targetHost, 80));
            InetAddress localAddress = socket.getLocalAddress();
            if (localAddress instanceof Inet4Address
                    && !localAddress.isLoopbackAddress()
                    && !localAddress.isAnyLocalAddress()) {
                return localAddress;
            }
        } catch (Throwable ignored) {
            // 离线环境或无路由表时静默回退
        }
        return null;
    }

    private String getIpFromSpecifiedInterface(String interfaceName) {
        try {
            NetworkInterface networkInterface = NetworkInterface.getByName(interfaceName);
            if (networkInterface != null && networkInterface.isUp()) {
                Enumeration<InetAddress> addresses = networkInterface.getInetAddresses();
                while (addresses.hasMoreElements()) {
                    InetAddress addr = addresses.nextElement();
                    if (addr instanceof Inet4Address && !addr.isLoopbackAddress()) {
                        return addr.getHostAddress();
                    }
                }
            }
        } catch (Exception ex) {
            log.warn("Error reading specified network interface '{}': {}", interfaceName, ex.getMessage());
        }
        return null;
    }

    private List<CandidateAddress> getValidCandidateAddresses(List<String> ignoredPatterns) {
        List<CandidateAddress> candidates = new ArrayList<>();
        try {
            Enumeration<NetworkInterface> interfaces = NetworkInterface.getNetworkInterfaces();
            if (interfaces == null) {
                return candidates;
            }

            while (interfaces.hasMoreElements()) {
                NetworkInterface networkInterface = interfaces.nextElement();
                if (!networkInterface.isUp() || networkInterface.isLoopback() || networkInterface.isPointToPoint() || networkInterface.isVirtual()) {
                    continue;
                }

                String name = networkInterface.getName();
                String displayName = networkInterface.getDisplayName();
                if (isIgnoredInterface(name, ignoredPatterns) || isIgnoredInterface(displayName, ignoredPatterns)) {
                    log.debug("Ignored virtual/bridge network interface: name='{}', display='{}'", name, displayName);
                    continue;
                }

                int nicIndex = networkInterface.getIndex();
                Enumeration<InetAddress> addresses = networkInterface.getInetAddresses();
                while (addresses.hasMoreElements()) {
                    InetAddress addr = addresses.nextElement();
                    if (addr instanceof Inet4Address && !addr.isLoopbackAddress()) {
                        candidates.add(new CandidateAddress(addr, name, nicIndex));
                    }
                }
            }
        } catch (Exception ex) {
            log.error("Failed to enumerate network interfaces: {}", ex.getMessage(), ex);
        }

        // 按操作系统网卡索引与名称稳定排序，保证多网卡宿主机重启后探测结果确定一致
        candidates.sort(Comparator.comparingInt(CandidateAddress::getIndex)
                .thenComparing(CandidateAddress::getInterfaceName, Comparator.nullsLast(String::compareTo)));
        return candidates;
    }

    /**
     * 内部候选网络地址与所属物理网卡元组
     */
    private static final class CandidateAddress {
        private final InetAddress address;
        private final String interfaceName;
        private final int index;

        CandidateAddress(InetAddress address, String interfaceName, int index) {
            this.address = address;
            this.interfaceName = interfaceName;
            this.index = index;
        }

        InetAddress getAddress() {
            return address;
        }

        String getInterfaceName() {
            return interfaceName;
        }

        int getIndex() {
            return index;
        }
    }
}
