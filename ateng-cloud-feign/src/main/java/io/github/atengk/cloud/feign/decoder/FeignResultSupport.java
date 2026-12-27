package io.github.atengk.cloud.feign.decoder;

import com.fasterxml.jackson.databind.JsonNode;
import feign.Response;
import io.github.atengk.cloud.feign.properties.AtengFeignAdaptiveUnwrapProperties;
import io.github.atengk.cloud.feign.properties.AtengFeignProperties;
import io.github.atengk.cloud.feign.support.FeignContextHeaderSupport;
import io.github.atengk.cloud.feign.support.FeignErrorSupport;
import org.springframework.util.StringUtils;

import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Set;

/**
 * Feign Result 统一物理契约解析辅助类
 * <p>
 * 消除 Decoder 与 ErrorDecoder 间的契约解析重复逻辑，并提供严格信封结构识别防线，
 * 防止第三方含数字 {@code code} 的普通业务对象（如行政区划编码、商品编码）被误判为 {@code Result} 业务失败。
 * </p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
final class FeignResultSupport {

    /**
     * 标准 {@code Result} 信封顶层伴随字段集合（除 {@code code} 外至少需命中一项，方可认定为标准外壳）
     */
    private static final Set<String> STANDARD_COMPANION_FIELDS = Set.of(
            "msg",
            "message",
            "data",
            "traceId",
            "timestamp",
            "success"
    );

    /**
     * 标准 {@code Result} 信封允许的全部顶层字段集合
     */
    private static final Set<String> STANDARD_ENVELOPE_FIELDS = Set.of(
            "code",
            "msg",
            "message",
            "data",
            "traceId",
            "timestamp",
            "success"
    );

    private FeignResultSupport() {
    }

    /**
     * 按默认严格信封契约判断 JsonNode 是否符合规范的 Result 物理结构
     *
     * @param jsonNode JSON 节点
     * @return true 表示符合 Result 物理契约
     */
    static boolean isResultObject(JsonNode jsonNode) {
        return isResultObject(jsonNode, null);
    }

    /**
     * 按配置策略判断 JsonNode 是否符合规范的 Result 物理结构
     *
     * @param jsonNode   JSON 节点
     * @param properties Feign 全局配置（可为空，为空时默认启用严格信封识别）
     * @return true 表示符合 Result 物理契约
     */
    static boolean isResultObject(JsonNode jsonNode, AtengFeignProperties properties) {
        if (jsonNode == null || !jsonNode.isObject() || !jsonNode.has("code") || !jsonNode.get("code").isNumber()) {
            return false;
        }
        AtengFeignAdaptiveUnwrapProperties unwrapProps = properties != null ? properties.getAdaptiveUnwrap() : null;
        if (unwrapProps != null && !unwrapProps.isStrictEnvelopeMatch()) {
            return true;
        }

        Set<String> extraFields = resolveExtraFields(unwrapProps);
        boolean hasCompanionField = false;
        Iterator<String> fieldNames = jsonNode.fieldNames();
        while (fieldNames.hasNext()) {
            String fieldName = fieldNames.next();
            if ("code".equals(fieldName)) {
                continue;
            }
            boolean isStandardCompanion = STANDARD_COMPANION_FIELDS.contains(fieldName);
            boolean isExtraField = extraFields.contains(fieldName);
            if (!isStandardCompanion && !isExtraField && !STANDARD_ENVELOPE_FIELDS.contains(fieldName)) {
                // 顶层出现未知业务字段（如 name / price / skuCode），说明属于第三方业务实体而非 Result 外壳
                return false;
            }
            if (isStandardCompanion || isExtraField) {
                hasCompanionField = true;
            }
        }
        return hasCompanionField;
    }

    private static Set<String> resolveExtraFields(AtengFeignAdaptiveUnwrapProperties unwrapProps) {
        if (unwrapProps == null || unwrapProps.getExtraEnvelopeFields() == null || unwrapProps.getExtraEnvelopeFields().isEmpty()) {
            return Set.of();
        }
        List<String> rawFields = unwrapProps.getExtraEnvelopeFields();
        Set<String> cleaned = new HashSet<>(rawFields.size());
        for (String field : rawFields) {
            if (StringUtils.hasText(field)) {
                cleaned.add(field.trim());
            }
        }
        return cleaned;
    }

    /**
     * 从 Result JSON 节点中提取状态码
     *
     * @param jsonNode JSON 节点
     * @return 业务状态码
     */
    static int extractCode(JsonNode jsonNode) {
        return jsonNode.get("code").asInt();
    }

    /**
     * 从 Result JSON 节点中提取提示消息，兼容 msg 与 message 字段
     *
     * @param jsonNode JSON 节点
     * @return 错误提示消息
     */
    static String extractMessage(JsonNode jsonNode) {
        if (jsonNode == null) {
            return "";
        }
        if (jsonNode.has("msg") && !jsonNode.get("msg").isNull()) {
            return jsonNode.get("msg").asText();
        }
        if (jsonNode.has("message") && !jsonNode.get("message").isNull()) {
            return jsonNode.get("message").asText();
        }
        return "";
    }

    /**
     * 从 Result JSON 节点中提取可选 {@code traceId} 字段
     *
     * @param jsonNode JSON 节点
     * @return 链路追踪标识，缺失或空白返回 {@code null}
     */
    static String extractTraceId(JsonNode jsonNode) {
        if (jsonNode == null || !jsonNode.has("traceId") || jsonNode.get("traceId").isNull()) {
            return null;
        }
        return FeignContextHeaderSupport.normalize(jsonNode.get("traceId").asText(null));
    }

    /**
     * 解析远端响应关联的 {@code traceId}（优先提取 JSON {@code Result.traceId}，缺失时回退响应头 {@code X-Trace-Id}）
     *
     * @param jsonNode JSON 节点（可为 {@code null}）
     * @param response Feign 原始响应对象
     * @return 链路追踪标识或 {@code null}
     */
    static String resolveResponseTraceId(JsonNode jsonNode, Response response) {
        String bodyTraceId = extractTraceId(jsonNode);
        if (StringUtils.hasText(bodyTraceId)) {
            return bodyTraceId;
        }
        return response != null ? FeignErrorSupport.extractTraceIdFromHeaders(response.headers()) : null;
    }
}
