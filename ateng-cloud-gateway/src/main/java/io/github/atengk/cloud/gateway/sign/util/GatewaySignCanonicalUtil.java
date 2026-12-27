package io.github.atengk.cloud.gateway.sign.util;

import io.github.atengk.boot.core.util.DigestUtil;
import org.springframework.util.MultiValueMap;
import org.springframework.util.StringUtils;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;

/**
 * 网关 API 加签验签标准化待签串构造工具类
 *
 * <p>严格对齐 {@code ateng-boot-web} {@code SignCanonicalUtil}：
 * <ul>
 *     <li><b>V1（STANDARD）</b>：6 行入站待签串 {@code Method\nURI\nTimestamp\nNonce\nSortedQueryString\nBodySha256}；</li>
 *     <li><b>V2（STANDARD_V2）</b>：8 行入站待签串 {@code V2\nAppId\nMethod\nURI\nTimestamp\nNonce\nRfc3986SortedQueryString\nBodySha256}，
 *     将 {@code appId} 纳入防篡改边界并对 Query 键值执行 RFC 3986 编码，彻底阻断跨应用重放与 Query 换行/分隔符碰撞；</li>
 *     <li><b>出站响应</b>：3 行待签串 {@code Timestamp\nNonce\nResponseBodySha256}。</li>
 * </ul>
 * 保障单体应用向微服务网关平滑迁移时客户端签名实现 100% 字节级互通。</p>
 *
 * @author Ateng
 * @since 2026-11-27
 */
public final class GatewaySignCanonicalUtil {

    private static final char[] UPPER_HEX = "0123456789ABCDEF".toCharArray();

    private GatewaySignCanonicalUtil() {
    }

    /**
     * 构建 V1（STANDARD）统一规范入站请求待签串
     * <p>规范格式：{@code Method\nURI\nTimestamp\nNonce\nSortedQueryString\nBodySha256}</p>
     *
     * @param method      HTTP 请求方法（如 POST、GET）
     * @param uri         请求路径 URI（如 /api/open/orders）
     * @param timestamp   时间戳字符串
     * @param nonce       防重放随机数
     * @param queryParams Query 查询参数映射
     * @param bodySha256  请求体 SHA-256 小写十六进制摘要（空体或无体传 {@code null} 将自动填补空串摘要）
     * @return 6 行规范化待签名字符串
     */
    public static String buildStandardRequestCanonicalString(String method,
                                                             String uri,
                                                             String timestamp,
                                                             String nonce,
                                                             MultiValueMap<String, String> queryParams,
                                                             String bodySha256) {
        String cleanMethod = method != null ? method.toUpperCase(Locale.ROOT) : "GET";
        String cleanUri = StringUtils.hasText(uri) ? uri : "/";
        String cleanTimestamp = timestamp != null ? timestamp : "";
        String cleanNonce = nonce != null ? nonce : "";
        String sortedQuery = buildSortedQueryString(queryParams);
        String cleanBodySha256 = StringUtils.hasText(bodySha256)
                ? bodySha256.toLowerCase(Locale.ROOT)
                : DigestUtil.sha256Hex("");

        return String.join("\n", cleanMethod, cleanUri, cleanTimestamp, cleanNonce, sortedQuery, cleanBodySha256);
    }

    /**
     * 构建 V2（STANDARD_V2）统一规范入站请求待签串（100% 对齐 {@code ateng-boot-web} {@code SignCanonicalVersion.V2}）
     * <p>规范格式：{@code V2\nAppId\nMethod\nURI\nTimestamp\nNonce\nRfc3986SortedQueryString\nBodySha256}</p>
     *
     * @param appId       应用标识
     * @param method      HTTP 请求方法
     * @param uri         规范化请求路径 URI
     * @param timestamp   时间戳字符串
     * @param nonce       防重放随机数
     * @param queryParams Query 查询参数映射
     * @param bodySha256  请求体 SHA-256 小写十六进制摘要（空体或无体传 {@code null} 将自动填补空串摘要）
     * @return 8 行 V2 规范化待签名字符串
     */
    public static String buildStandardV2RequestCanonicalString(String appId,
                                                               String method,
                                                               String uri,
                                                               String timestamp,
                                                               String nonce,
                                                               MultiValueMap<String, String> queryParams,
                                                               String bodySha256) {
        String cleanAppId = appId != null ? appId : "";
        String cleanMethod = method != null ? method.toUpperCase(Locale.ROOT) : "GET";
        String cleanUri = StringUtils.hasText(uri) ? uri : "/";
        String cleanTimestamp = timestamp != null ? timestamp : "";
        String cleanNonce = nonce != null ? nonce : "";
        String sortedQuery = buildRfc3986SortedQueryString(queryParams);
        String cleanBodySha256 = StringUtils.hasText(bodySha256)
                ? bodySha256.toLowerCase(Locale.ROOT)
                : DigestUtil.sha256Hex("");

        return String.join("\n", "V2", cleanAppId, cleanMethod, cleanUri, cleanTimestamp, cleanNonce,
                sortedQuery, cleanBodySha256);
    }

    /**
     * 构建出站响应标准化待签串
     * <p>规范格式：{@code Timestamp\nNonce\nResponseBodySha256}</p>
     *
     * @param timestamp          出站响应时间戳
     * @param nonce              出站响应随机 Nonce
     * @param responseBodySha256 响应体 SHA-256 小写十六进制摘要
     * @return 3 行规范化出站待签名字符串
     */
    public static String buildResponseCanonicalString(String timestamp,
                                                      String nonce,
                                                      String responseBodySha256) {
        String cleanTimestamp = timestamp != null ? timestamp : "";
        String cleanNonce = nonce != null ? nonce : "";
        String cleanBodySha256 = StringUtils.hasText(responseBodySha256)
                ? responseBodySha256.toLowerCase(Locale.ROOT)
                : DigestUtil.sha256Hex("");

        return String.join("\n", cleanTimestamp, cleanNonce, cleanBodySha256);
    }

    /**
     * 将 Query 参数映射按 ASCII 字典序双排序（参数名及同键多值均排序）组装为 {@code k1=v1&k2=v2}
     *
     * @param queryParams Query 查询参数映射
     * @return 排序后的 Query 字符串；无参数时返回空字符串
     */
    public static String buildSortedQueryString(MultiValueMap<String, String> queryParams) {
        if (queryParams == null || queryParams.isEmpty()) {
            return "";
        }

        List<String> sortedKeys = new ArrayList<>(queryParams.keySet());
        sortedKeys.removeIf(k -> k == null);
        if (sortedKeys.isEmpty()) {
            return "";
        }
        Collections.sort(sortedKeys);

        List<String> pairs = new ArrayList<>();
        for (String key : sortedKeys) {
            List<String> values = queryParams.get(key);
            if (values == null || values.isEmpty()) {
                pairs.add(key + "=");
            } else {
                List<String> sortedValues = new ArrayList<>(values.size());
                for (String value : values) {
                    sortedValues.add(value != null ? value : "");
                }
                Collections.sort(sortedValues);
                for (String val : sortedValues) {
                    pairs.add(key + "=" + val);
                }
            }
        }

        return String.join("&", pairs);
    }

    /**
     * 将 Query 参数映射按 RFC 3986 百分号编码后执行编码键值对双排序，组装为 {@code encodedK1=encodedV1&encodedK2=encodedV2}
     *
     * @param queryParams Query 查询参数映射
     * @return RFC 3986 编码并排序后的 Query 字符串；无参数时返回空字符串
     */
    public static String buildRfc3986SortedQueryString(MultiValueMap<String, String> queryParams) {
        if (queryParams == null || queryParams.isEmpty()) {
            return "";
        }
        List<String> encodedPairs = new ArrayList<>();
        for (var entry : queryParams.entrySet()) {
            String rawKey = entry.getKey();
            if (rawKey == null) {
                continue;
            }
            String encKey = rfc3986Encode(rawKey);
            List<String> values = entry.getValue();
            if (values == null || values.isEmpty()) {
                encodedPairs.add(encKey + "=");
            } else {
                for (String value : values) {
                    String encVal = rfc3986Encode(value != null ? value : "");
                    encodedPairs.add(encKey + "=" + encVal);
                }
            }
        }
        if (encodedPairs.isEmpty()) {
            return "";
        }
        Collections.sort(encodedPairs);
        return String.join("&", encodedPairs);
    }

    /**
     * 按 RFC 3986 §2.3 规范对字符串进行 UTF-8 百分号编码（仅保留 {@code ALPHA / DIGIT / "-" / "." / "_" / "~"}）
     *
     * @param value 待编码字符串
     * @return RFC 3986 编码结果（空值返回空串）
     */
    public static String rfc3986Encode(String value) {
        if (value == null || value.isEmpty()) {
            return "";
        }
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        StringBuilder sb = new StringBuilder(bytes.length + 16);
        for (byte b : bytes) {
            int unsigned = b & 0xFF;
            if (isRfc3986Unreserved(unsigned)) {
                sb.append((char) unsigned);
            } else {
                sb.append('%');
                sb.append(UPPER_HEX[(unsigned >> 4) & 0x0F]);
                sb.append(UPPER_HEX[unsigned & 0x0F]);
            }
        }
        return sb.toString();
    }

    private static boolean isRfc3986Unreserved(int c) {
        return (c >= 'A' && c <= 'Z')
                || (c >= 'a' && c <= 'z')
                || (c >= '0' && c <= '9')
                || c == '-' || c == '.' || c == '_' || c == '~';
    }
}
