package io.github.atengk.cloud.dubbo.support;

import io.github.atengk.cloud.dubbo.properties.AtengDubboTrafficProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.core.env.Environment;
import org.springframework.lang.Nullable;
import org.springframework.util.ClassUtils;
import org.springframework.util.StringUtils;

import java.lang.reflect.Constructor;
import java.lang.reflect.Method;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Dubbo 与全域流量治理底座 {@code TrafficContextHolder} 泳道元数据双向联动适配桥梁
 * <p>
 * 1. 零强依赖：类路径缺失 {@code ateng-cloud-traffic} 时自动短路并平滑回退至 MDC 模式；
 * 2. 跨模块配置对齐：自动尊重 {@code ateng.cloud.traffic.enabled}、{@code lane-continuity} 与 {@code header-name}；
 * 3. 无损对称还原：入站前捕获 {@link InboundTrafficSnapshot}（包含原始 {@code TrafficContext} 与 metadata 及全部关联 MDC 键），
 *    出口 {@code finally} 块 100% 精准恢复，杜绝多跳 RPC 线程池污染与外层上下文破坏。
 * </p>
 *
 * @author Ateng
 * @since 2026-10-31
 */
public final class DubboTrafficPropagationSupport {

    private static final Logger log = LoggerFactory.getLogger(DubboTrafficPropagationSupport.class);

    /**
     * 流量染色标准 HTTP 标头与 RPC Attachment 键名
     */
    public static final String TRAFFIC_TAG = "X-Traffic-Tag";

    /**
     * 流量所属泳道名称 RPC Attachment 键名
     */
    public static final String TRAFFIC_LANE = "X-Traffic-Lane";

    /**
     * 命中的动态分流规则标识 RPC Attachment 键名
     */
    public static final String TRAFFIC_RULE = "X-Traffic-Rule";

    private static final List<String> ALL_TRAFFIC_MDC_KEYS = List.of(
            TRAFFIC_TAG,
            "trafficTag",
            "traffic-tag",
            TRAFFIC_LANE,
            "trafficLane",
            TRAFFIC_RULE,
            "trafficRule"
    );

    private static final boolean TRAFFIC_AVAILABLE;
    private static final Method GET_CONTEXT_METHOD;
    private static final Method SET_CONTEXT_METHOD;
    private static final Method CLEAR_METHOD;
    private static final Method TRAFFIC_CONTEXT_OF_METHOD;
    private static final Constructor<?> TRAFFIC_CONTEXT_FULL_CTOR;
    private static final Method GET_TAG_METHOD;
    private static final Method GET_LANE_NAME_METHOD;
    private static final Method GET_MATCHED_RULE_METHOD;
    private static final Method GET_METADATA_METHOD;

    static {
        boolean available = false;
        Method getContext = null;
        Method setContext = null;
        Method clear = null;
        Method of = null;
        Constructor<?> fullCtor = null;
        Method getTag = null;
        Method getLaneName = null;
        Method getMatchedRule = null;
        Method getMetadata = null;

        ClassLoader classLoader = DubboTrafficPropagationSupport.class.getClassLoader();
        String holderClassName = "io.github.atengk.cloud.traffic.context.TrafficContextHolder";
        String contextClassName = "io.github.atengk.cloud.traffic.context.TrafficContext";

        if (ClassUtils.isPresent(holderClassName, classLoader) && ClassUtils.isPresent(contextClassName, classLoader)) {
            try {
                Class<?> holderClass = ClassUtils.forName(holderClassName, classLoader);
                Class<?> contextClass = ClassUtils.forName(contextClassName, classLoader);

                getContext = holderClass.getMethod("getContext");
                setContext = holderClass.getMethod("setContext", contextClass);
                clear = holderClass.getMethod("clear");

                of = contextClass.getMethod("of", String.class, String.class, String.class);
                try {
                    fullCtor = contextClass.getConstructor(String.class, String.class, String.class, Map.class);
                    getMetadata = contextClass.getMethod("getMetadata");
                } catch (NoSuchMethodException ignored) {
                    // 低版本或精简结构仅保留三参工厂方法时平滑兼容
                }
                getTag = contextClass.getMethod("getTag");
                getLaneName = contextClass.getMethod("getLaneName");
                getMatchedRule = contextClass.getMethod("getMatchedRule");

                available = true;
            } catch (Throwable t) {
                log.debug("[DUBBO-TRAFFIC] 初始化 TrafficContextHolder 反射方法失败，降级为不可用: {}", t.getMessage());
            }
        }

        TRAFFIC_AVAILABLE = available;
        GET_CONTEXT_METHOD = getContext;
        SET_CONTEXT_METHOD = setContext;
        CLEAR_METHOD = clear;
        TRAFFIC_CONTEXT_OF_METHOD = of;
        TRAFFIC_CONTEXT_FULL_CTOR = fullCtor;
        GET_TAG_METHOD = getTag;
        GET_LANE_NAME_METHOD = getLaneName;
        GET_MATCHED_RULE_METHOD = getMatchedRule;
        GET_METADATA_METHOD = getMetadata;
    }

    private DubboTrafficPropagationSupport() {
    }

    /**
     * 判断当前运行环境类路径中是否存在可用的 TrafficContextHolder
     *
     * @return true 表示存在可用 Traffic 治理环境，false 表示不存在
     */
    public static boolean isTrafficAvailable() {
        return TRAFFIC_AVAILABLE;
    }

    /**
     * 解析与 {@code ateng-cloud-traffic} 对齐的生效流量染色标头键名：
     * 优先使用 {@code ateng.cloud.dubbo.traffic.header-name}（非默认时），否则读取 {@code ateng.cloud.traffic.header-name}，
     * 最终回落默认 {@code X-Traffic-Tag}
     *
     * @param environment Spring 环境对象（可空）
     * @param trafficProps Dubbo 流量配置属性（可空）
     * @return 生效的流量标签键名
     */
    public static String resolveTrafficHeaderName(@Nullable Environment environment,
                                                  @Nullable AtengDubboTrafficProperties trafficProps) {
        if (trafficProps != null) {
            String dubboHeader = DubboContextHeaderSupport.normalizeBounded(
                    trafficProps.getHeaderName(), DubboContextHeaderSupport.MAX_HEADER_VALUE_LENGTH);
            if (dubboHeader != null && !TRAFFIC_TAG.equals(dubboHeader)) {
                return dubboHeader;
            }
        }
        if (environment != null) {
            String globalHeader = DubboContextHeaderSupport.normalizeBounded(
                    environment.getProperty("ateng.cloud.traffic.header-name"),
                    DubboContextHeaderSupport.MAX_HEADER_VALUE_LENGTH);
            if (globalHeader != null) {
                return globalHeader;
            }
        }
        if (trafficProps != null) {
            String dubboHeader = DubboContextHeaderSupport.normalizeBounded(
                    trafficProps.getHeaderName(), DubboContextHeaderSupport.MAX_HEADER_VALUE_LENGTH);
            if (dubboHeader != null) {
                return dubboHeader;
            }
        }
        return TRAFFIC_TAG;
    }

    /**
     * 判断是否允许跨进程透传灰度流量染色标头（与 {@code ateng.cloud.traffic.enabled} 及 {@code lane-continuity} 对齐）
     *
     * @param environment Spring 环境对象（可空）
     * @return true 表示允许透传
     */
    public static boolean isTrafficPropagationEnabled(@Nullable Environment environment) {
        if (environment == null) {
            return true;
        }
        boolean trafficEnabled = environment.getProperty("ateng.cloud.traffic.enabled", Boolean.class, Boolean.TRUE);
        boolean laneContinuity = environment.getProperty("ateng.cloud.traffic.lane-continuity", Boolean.class, Boolean.TRUE);
        return trafficEnabled && laneContinuity;
    }

    /**
     * 提取当前线程的流量染色与泳道元数据快照（优先 {@code TrafficContextHolder}，回退探测 MDC）
     *
     * @return 流量快照对象，无有效信息则返回 null
     */
    @Nullable
    public static TrafficSnapshot getSnapshot() {
        return getSnapshot(TRAFFIC_TAG);
    }

    /**
     * 提取当前线程的流量染色与泳道元数据快照（支持指定自定义标头 MDC 键名）
     *
     * @param customHeaderName 自定义流量染色键名（可空）
     * @return 流量快照对象，无有效信息则返回 null
     */
    @Nullable
    public static TrafficSnapshot getSnapshot(@Nullable String customHeaderName) {
        Object contextObj = readCurrentRawContext();
        if (contextObj != null) {
            try {
                String tag = DubboContextHeaderSupport.normalizeBounded(
                        GET_TAG_METHOD != null ? (String) GET_TAG_METHOD.invoke(contextObj) : null,
                        DubboContextHeaderSupport.MAX_HEADER_VALUE_LENGTH);
                String laneName = DubboContextHeaderSupport.normalizeBounded(
                        GET_LANE_NAME_METHOD != null ? (String) GET_LANE_NAME_METHOD.invoke(contextObj) : null,
                        DubboContextHeaderSupport.MAX_HEADER_VALUE_LENGTH);
                String matchedRule = DubboContextHeaderSupport.normalizeBounded(
                        GET_MATCHED_RULE_METHOD != null ? (String) GET_MATCHED_RULE_METHOD.invoke(contextObj) : null,
                        DubboContextHeaderSupport.MAX_HEADER_VALUE_LENGTH);
                if (laneName == null) {
                    laneName = resolveMdcLane();
                }
                if (matchedRule == null) {
                    matchedRule = resolveMdcRule();
                }
                if (tag != null || laneName != null) {
                    return new TrafficSnapshot(tag, laneName, matchedRule);
                }
            } catch (Throwable t) {
                log.debug("[DUBBO-TRAFFIC] 从 TrafficContextHolder 提取流量上下文异常: {}", t.getMessage());
            }
        }

        // 平滑回退从 MDC 提取
        String tag = resolveMdcTag(customHeaderName);
        String laneName = resolveMdcLane();
        String matchedRule = resolveMdcRule();
        if (tag != null || laneName != null) {
            return new TrafficSnapshot(tag, laneName, matchedRule);
        }
        return null;
    }

    /**
     * 捕获入站前精确线程流量快照（包含原始 {@code TrafficContext} 引用及全部关联 MDC 键）
     *
     * @param customHeaderName 自定义流量标头键名（可空）
     * @return 入站前快照，用于 {@code finally} 块无损恢复
     */
    public static InboundTrafficSnapshot captureInboundSnapshot(@Nullable String customHeaderName) {
        Object rawContext = readCurrentRawContext();
        Map<String, String> previousMdc = new LinkedHashMap<>(ALL_TRAFFIC_MDC_KEYS.size() + 1);
        for (String key : ALL_TRAFFIC_MDC_KEYS) {
            previousMdc.put(key, MDC.get(key));
        }
        if (StringUtils.hasText(customHeaderName) && !previousMdc.containsKey(customHeaderName.trim())) {
            String trimmedKey = customHeaderName.trim();
            previousMdc.put(trimmedKey, MDC.get(trimmedKey));
        }
        return new InboundTrafficSnapshot(rawContext, previousMdc);
    }

    /**
     * 按入站前快照无损还原线程流量上下文与全部关联 MDC 键
     *
     * @param previous 入站前捕获的快照
     */
    public static void restoreInboundSnapshot(@Nullable InboundTrafficSnapshot previous) {
        clear();
        if (previous == null) {
            return;
        }
        if (previous.rawContext() != null && TRAFFIC_AVAILABLE && SET_CONTEXT_METHOD != null) {
            try {
                SET_CONTEXT_METHOD.invoke(null, previous.rawContext());
            } catch (Throwable t) {
                log.debug("[DUBBO-TRAFFIC] 还原原始 TrafficContext 实例异常: {}", t.getMessage());
            }
        }
        if (previous.previousMdc() != null) {
            for (Map.Entry<String, String> entry : previous.previousMdc().entrySet()) {
                if (entry.getValue() != null) {
                    MDC.put(entry.getKey(), entry.getValue());
                } else {
                    MDC.remove(entry.getKey());
                }
            }
        }
    }

    /**
     * 服务端入站还原流量染色与泳道上下文至当前线程
     *
     * @param tag         流量染色标签
     * @param laneName    所属泳道名称
     * @param matchedRule 命中的动态分流规则标识
     */
    public static void restore(@Nullable String tag, @Nullable String laneName, @Nullable String matchedRule) {
        restore(tag, laneName, matchedRule, TRAFFIC_TAG);
    }

    /**
     * 服务端入站还原流量染色与泳道上下文至当前线程（支持自定义标头 MDC 同步并保留既有 metadata）
     *
     * @param tag              流量染色标签
     * @param laneName         所属泳道名称
     * @param matchedRule      命中的动态分流规则标识
     * @param customHeaderName 自定义流量染色标头名
     */
    public static void restore(@Nullable String tag,
                               @Nullable String laneName,
                               @Nullable String matchedRule,
                               @Nullable String customHeaderName) {
        String trimmedTag = DubboContextHeaderSupport.normalizeBounded(
                tag, DubboContextHeaderSupport.MAX_HEADER_VALUE_LENGTH);
        String trimmedLane = DubboContextHeaderSupport.normalizeBounded(
                laneName, DubboContextHeaderSupport.MAX_HEADER_VALUE_LENGTH);
        String trimmedRule = DubboContextHeaderSupport.normalizeBounded(
                matchedRule, DubboContextHeaderSupport.MAX_HEADER_VALUE_LENGTH);

        if (trimmedTag == null && trimmedLane == null && trimmedRule == null) {
            return;
        }

        if (trimmedTag != null && TRAFFIC_AVAILABLE && SET_CONTEXT_METHOD != null && TRAFFIC_CONTEXT_OF_METHOD != null) {
            try {
                Object existingMetadata = readCurrentMetadata();
                Object contextObj = (TRAFFIC_CONTEXT_FULL_CTOR != null && existingMetadata != null)
                        ? TRAFFIC_CONTEXT_FULL_CTOR.newInstance(trimmedTag, trimmedLane, trimmedRule, existingMetadata)
                        : TRAFFIC_CONTEXT_OF_METHOD.invoke(null, trimmedTag, trimmedLane, trimmedRule);
                SET_CONTEXT_METHOD.invoke(null, contextObj);
                if (log.isDebugEnabled()) {
                    log.debug("[DUBBO-TRAFFIC] 成功还原入站 TrafficContext: tag={}, lane={}, rule={}",
                            trimmedTag, trimmedLane, trimmedRule);
                }
            } catch (Throwable t) {
                log.warn("[DUBBO-TRAFFIC] 还原 TrafficContextHolder 上下文异常: {}", t.getMessage());
            }
        }

        if (trimmedTag != null) {
            MDC.put(TRAFFIC_TAG, trimmedTag);
            MDC.put("trafficTag", trimmedTag);
            if (StringUtils.hasText(customHeaderName) && !TRAFFIC_TAG.equals(customHeaderName.trim())) {
                MDC.put(customHeaderName.trim(), trimmedTag);
            }
        }
        if (trimmedLane != null) {
            MDC.put(TRAFFIC_LANE, trimmedLane);
        }
        if (trimmedRule != null) {
            MDC.put(TRAFFIC_RULE, trimmedRule);
        }
    }

    /**
     * 清理当前线程的流量染色与泳道上下文及 MDC 标记
     */
    public static void clear() {
        if (TRAFFIC_AVAILABLE && CLEAR_METHOD != null) {
            try {
                CLEAR_METHOD.invoke(null);
            } catch (Throwable t) {
                log.debug("[DUBBO-TRAFFIC] 清理 TrafficContextHolder 上下文异常: {}", t.getMessage());
            }
        }
        for (String key : ALL_TRAFFIC_MDC_KEYS) {
            MDC.remove(key);
        }
    }

    @Nullable
    private static Object readCurrentRawContext() {
        if (!TRAFFIC_AVAILABLE || GET_CONTEXT_METHOD == null) {
            return null;
        }
        try {
            return GET_CONTEXT_METHOD.invoke(null);
        } catch (Throwable t) {
            log.debug("[DUBBO-TRAFFIC] 读取 TrafficContextHolder 异常: {}", t.getMessage());
            return null;
        }
    }

    @Nullable
    private static Object readCurrentMetadata() {
        if (GET_METADATA_METHOD == null) {
            return null;
        }
        Object current = readCurrentRawContext();
        if (current == null) {
            return null;
        }
        try {
            return GET_METADATA_METHOD.invoke(current);
        } catch (Throwable t) {
            log.debug("[DUBBO-TRAFFIC] 读取 TrafficContext metadata 异常: {}", t.getMessage());
            return null;
        }
    }

    @Nullable
    private static String resolveMdcTag(@Nullable String customHeaderName) {
        if (StringUtils.hasText(customHeaderName) && !TRAFFIC_TAG.equals(customHeaderName.trim())) {
            String customVal = DubboContextHeaderSupport.normalizeBounded(
                    MDC.get(customHeaderName.trim()), DubboContextHeaderSupport.MAX_HEADER_VALUE_LENGTH);
            if (customVal != null) {
                return customVal;
            }
        }
        return DubboContextHeaderSupport.normalizeBounded(
                DubboContextHeaderSupport.firstValidMdcValue(TRAFFIC_TAG, "trafficTag", "traffic-tag"),
                DubboContextHeaderSupport.MAX_HEADER_VALUE_LENGTH);
    }

    @Nullable
    private static String resolveMdcLane() {
        return DubboContextHeaderSupport.normalizeBounded(
                DubboContextHeaderSupport.firstValidMdcValue(TRAFFIC_LANE, "trafficLane"),
                DubboContextHeaderSupport.MAX_HEADER_VALUE_LENGTH);
    }

    @Nullable
    private static String resolveMdcRule() {
        return DubboContextHeaderSupport.normalizeBounded(
                DubboContextHeaderSupport.firstValidMdcValue(TRAFFIC_RULE, "trafficRule"),
                DubboContextHeaderSupport.MAX_HEADER_VALUE_LENGTH);
    }

    /**
     * 流量染色与泳道状态上下文快照传输载体
     *
     * @param tag         流量染色标签
     * @param laneName    所属泳道名称 (可选)
     * @param matchedRule 命中的动态分流规则标识 (可选)
     */
    public record TrafficSnapshot(@Nullable String tag, @Nullable String laneName, @Nullable String matchedRule) {

        public boolean hasTag() {
            return StringUtils.hasText(tag);
        }

        public boolean hasLane() {
            return StringUtils.hasText(laneName);
        }

        public boolean isValid() {
            return hasTag() || hasLane();
        }
    }

    /**
     * 入站前精确线程流量状态快照（用于 {@code finally} 块无损对称恢复）
     *
     * @param rawContext  原始 {@code TrafficContext} 引用（可空）
     * @param previousMdc 入站前各流量 MDC 键原始映射
     */
    public record InboundTrafficSnapshot(@Nullable Object rawContext, Map<String, String> previousMdc) {
    }
}
