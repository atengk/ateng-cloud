package io.github.atengk.cloud.nacos.config;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JavaType;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import com.fasterxml.jackson.dataformat.yaml.YAMLMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.cloud.nacos.code.NacosResultCode;
import io.github.atengk.cloud.nacos.constant.ConfigFormat;
import org.springframework.util.Assert;
import org.springframework.util.StringUtils;
import org.springframework.util.unit.DataSize;
import org.yaml.snakeyaml.LoaderOptions;
import org.yaml.snakeyaml.Yaml;
import org.yaml.snakeyaml.constructor.SafeConstructor;

import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.util.*;

/**
 * Nacos 多格式强类型配置解析、安全护栏与双向序列化引擎
 *
 * <p>核心能力与安全防线：
 * 1. <b>多格式泛型解析</b>：自适应反序列化 YAML、JSON、Properties 与纯文本为目标 POJO / 泛型集合；
 * 2. <b>零新增依赖嵌套 Properties 支持</b>：纯 JDK 实现点分嵌套路径（{@code db.pool.max-size}）、数组下标（{@code items[0]}）
 *    以及 {@code kebab-case} / {@code snake_case} 到 {@code camelCase} 的宽松 POJO 绑定，序列化输出无时间戳、保留可读中文 UTF-8；
 * 3. <b>安全与语法 Fail-Fast 护栏</b>：限制单份配置最大字节上限（默认 2MB）、启用 JSON 尾随脏 Token 校验
 *    与 SnakeYAML 别名/嵌套深度/递归键防炸弹护栏，防止畸形配置拖垮业务 JVM。</p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class NacosConfigParser {

    /**
     * 默认单份配置允许解析与校验的最大容量（2MB）
     */
    public static final DataSize DEFAULT_MAX_CONTENT_SIZE = DataSize.ofMegabytes(2);

    private static final int DEFAULT_MAX_ALIASES_FOR_COLLECTIONS = 50;
    private static final int DEFAULT_NESTING_DEPTH_LIMIT = 50;

    private final ObjectMapper jsonMapper;
    private final YAMLMapper yamlMapper;
    private final DataSize maxContentSize;

    /**
     * 默认构造函数，初始化具备 Java 8 日期时间模块、JSON 尾随校验与 SnakeYAML 安全护栏的序列化引擎
     */
    public NacosConfigParser() {
        this(DEFAULT_MAX_CONTENT_SIZE);
    }

    /**
     * 指定配置内容最大字节上限的构造函数
     *
     * @param maxContentSize 单份配置最大允许容量（必须大于 0）
     */
    public NacosConfigParser(DataSize maxContentSize) {
        this(createDefaultJsonMapper(), createDefaultYamlMapper(requirePositiveSize(maxContentSize)), maxContentSize);
    }

    /**
     * 具备自定义 ObjectMapper 与 YAMLMapper 的构造函数（默认 2MB 容量上限）
     *
     * @param jsonMapper JSON 序列化器
     * @param yamlMapper YAML 序列化器
     */
    public NacosConfigParser(ObjectMapper jsonMapper, YAMLMapper yamlMapper) {
        this(jsonMapper, yamlMapper, DEFAULT_MAX_CONTENT_SIZE);
    }

    /**
     * 全参构造函数，支持自定义序列化器与最大容量护栏
     *
     * @param jsonMapper     JSON 序列化器
     * @param yamlMapper     YAML 序列化器
     * @param maxContentSize 单份配置最大允许容量（为 null 时回退默认 2MB）
     */
    public NacosConfigParser(ObjectMapper jsonMapper, YAMLMapper yamlMapper, DataSize maxContentSize) {
        Assert.notNull(jsonMapper, "jsonMapper must not be null");
        Assert.notNull(yamlMapper, "yamlMapper must not be null");
        this.maxContentSize = maxContentSize != null ? requirePositiveSize(maxContentSize) : DEFAULT_MAX_CONTENT_SIZE;
        this.jsonMapper = jsonMapper;
        this.yamlMapper = yamlMapper;
    }

    /**
     * 将配置文本反序列化为指定类型的 POJO 对象
     *
     * @param content    配置文本内容
     * @param format     配置格式（为 null 时保底使用 TEXT 格式）
     * @param targetType 目标 POJO 类型
     * @param <T>        目标类型泛型
     * @return 反序列化后的对象实例，内容为空时返回 null
     * @throws BusinessException 当内容超限或反序列化解析失败时抛出
     */
    @SuppressWarnings("unchecked")
    public <T> T parse(String content, ConfigFormat format, Class<T> targetType) {
        Assert.notNull(targetType, "targetType must not be null");
        if (!StringUtils.hasText(content)) {
            return null;
        }
        enforceMaxContentSize(content, NacosResultCode.NACOS_CONFIG_PARSE_FAILED);
        if (String.class.equals(targetType)) {
            return (T) content;
        }
        ConfigFormat targetFormat = format != null ? format : ConfigFormat.TEXT;
        JavaType javaType = resolveTypeFactory(targetFormat).constructType(targetType);
        return parseByJavaType(content, targetFormat, javaType, targetType.getSimpleName());
    }

    /**
     * 基于 {@link TypeReference} 将配置文本反序列化为复杂泛型集合、字典或嵌套对象
     *
     * <p>消除 Java 运行时泛型擦除限制，支持如 {@code List<RuleConfig>}、{@code Map<String, Object>}
     * 等复杂泛型结构的准确解析。</p>
     *
     * @param content       配置文本内容
     * @param format        配置格式（为 null 时保底使用 TEXT 格式）
     * @param typeReference Jackson 强类型泛型引用
     * @param <T>           目标类型泛型
     * @return 反序列化后的泛型对象实例，内容为空时返回 null
     * @throws BusinessException 当内容超限或反序列化解析失败时抛出 (携带原始因果链)
     */
    @SuppressWarnings("unchecked")
    public <T> T parse(String content, ConfigFormat format, TypeReference<T> typeReference) {
        Assert.notNull(typeReference, "typeReference must not be null");
        if (!StringUtils.hasText(content)) {
            return null;
        }
        enforceMaxContentSize(content, NacosResultCode.NACOS_CONFIG_PARSE_FAILED);
        if (String.class.equals(typeReference.getType())) {
            return (T) content;
        }
        ConfigFormat targetFormat = format != null ? format : ConfigFormat.TEXT;
        JavaType javaType = resolveTypeFactory(targetFormat).constructType(typeReference);
        return parseByJavaType(content, targetFormat, javaType, typeReference.getType().getTypeName());
    }

    private com.fasterxml.jackson.databind.type.TypeFactory resolveTypeFactory(ConfigFormat targetFormat) {
        return targetFormat == ConfigFormat.YAML ? yamlMapper.getTypeFactory() : jsonMapper.getTypeFactory();
    }

    @SuppressWarnings("unchecked")
    private <T> T parseByJavaType(String content, ConfigFormat targetFormat, JavaType javaType, String targetDesc) {
        try {
            switch (targetFormat) {
                case JSON -> {
                    return jsonMapper.readValue(content, javaType);
                }
                case YAML -> {
                    enforceYamlSafety(content);
                    return yamlMapper.readValue(content, javaType);
                }
                case PROPERTIES -> {
                    Properties props = new Properties();
                    props.load(new StringReader(content));
                    if (Properties.class.equals(javaType.getRawClass())) {
                        return (T) props;
                    }
                    if (shouldKeepFlatProperties(javaType)) {
                        return jsonMapper.convertValue(props, javaType);
                    }
                    boolean looseCamelAlias = !Map.class.isAssignableFrom(javaType.getRawClass());
                    Map<String, Object> nested = expandPropertiesToNestedMap(props, looseCamelAlias);
                    return jsonMapper.convertValue(nested, javaType);
                }
                case TEXT -> {
                    if (Object.class.equals(javaType.getRawClass()) || String.class.equals(javaType.getRawClass())) {
                        return (T) content;
                    }
                    return jsonMapper.convertValue(content, javaType);
                }
                default -> throw new IllegalArgumentException("Unsupported config format: " + targetFormat);
            }
        } catch (BusinessException ex) {
            throw ex;
        } catch (Exception ex) {
            throw new BusinessException(NacosResultCode.NACOS_CONFIG_PARSE_FAILED,
                    "解析 Nacos " + targetFormat + " 配置为 [" + targetDesc + "] 失败: " + ex.getMessage(), ex);
        }
    }

    /**
     * 校验配置文本容量上限与语法有效性
     *
     * @param content 配置文本内容
     * @param format  配置格式
     * @throws BusinessException 当容量超限、语法损坏或格式非法时抛出
     */
    public void validate(String content, ConfigFormat format) {
        if (!StringUtils.hasText(content)) {
            return;
        }
        enforceMaxContentSize(content, NacosResultCode.NACOS_CONFIG_VALIDATION_FAILED);
        ConfigFormat targetFormat = format != null ? format : ConfigFormat.TEXT;
        try {
            switch (targetFormat) {
                case JSON -> jsonMapper.readTree(content);
                case YAML -> {
                    enforceYamlSafety(content);
                    yamlMapper.readTree(content);
                }
                case PROPERTIES -> {
                    Properties props = new Properties();
                    props.load(new StringReader(content));
                }
                case TEXT -> {
                    // 纯文本无需特殊语法约束
                }
            }
        } catch (BusinessException ex) {
            throw ex;
        } catch (Exception ex) {
            throw new BusinessException(NacosResultCode.NACOS_CONFIG_VALIDATION_FAILED,
                    "Nacos " + targetFormat + " 配置语法校验失败: " + ex.getMessage(), ex);
        }
    }

    /**
     * 将配置对象序列化为指定格式的文本
     *
     * @param object 配置对象（POJO、Map 或基本类型）
     * @param format 目标配置格式
     * @return 序列化后的配置文本
     * @throws BusinessException 当序列化失败时抛出
     */
    public String serialize(Object object, ConfigFormat format) {
        if (object == null) {
            return "";
        }
        if (object instanceof String str) {
            return str;
        }
        ConfigFormat targetFormat = format != null ? format : ConfigFormat.TEXT;
        try {
            switch (targetFormat) {
                case JSON -> {
                    return jsonMapper.writeValueAsString(object);
                }
                case YAML -> {
                    return yamlMapper.writeValueAsString(object);
                }
                case PROPERTIES -> {
                    return serializeToProperties(object);
                }
                case TEXT -> {
                    return String.valueOf(object);
                }
                default -> throw new IllegalArgumentException("Unsupported config format: " + targetFormat);
            }
        } catch (Exception ex) {
            throw new BusinessException(NacosResultCode.NACOS_CONFIG_PARSE_FAILED,
                    "序列化 Nacos 配置对象为 " + targetFormat + " 格式失败: " + ex.getMessage(), ex);
        }
    }

    /**
     * 获取内部 JSON 序列化器
     *
     * @return ObjectMapper 实例
     */
    public ObjectMapper getJsonMapper() {
        return jsonMapper;
    }

    /**
     * 获取内部 YAML 序列化器
     *
     * @return YAMLMapper 实例
     */
    public YAMLMapper getYamlMapper() {
        return yamlMapper;
    }

    /**
     * 获取当前生效的单份配置最大容量上限
     *
     * @return 最大容量 {@link DataSize}
     */
    public DataSize getMaxContentSize() {
        return maxContentSize;
    }

    // ==================== 内部护栏与 Properties 嵌套编解码辅助 ====================

    private static DataSize requirePositiveSize(DataSize size) {
        Assert.notNull(size, "maxContentSize must not be null");
        if (size.toBytes() <= 0) {
            throw new IllegalArgumentException("maxContentSize 必须大于 0 字节，当前值: " + size);
        }
        return size;
    }

    private void enforceMaxContentSize(String content, NacosResultCode errorCode) {
        long maxBytes = maxContentSize.toBytes();
        // 快速路径：单字符至少占 1 字节，长度直接超过上限时免分配字节数组快速失败
        if (content.length() > maxBytes) {
            throw new BusinessException(errorCode,
                    "Nacos 配置内容超过最大允许容量限制 (" + maxBytes + " bytes)");
        }
        // UTF-8 单字符至多 4 字节，若 charLen * 4 <= maxBytes 则必然安全，免去全量编码分配
        if ((long) content.length() * 4L <= maxBytes) {
            return;
        }
        int actualBytes = content.getBytes(StandardCharsets.UTF_8).length;
        if (actualBytes > maxBytes) {
            throw new BusinessException(errorCode,
                    "Nacos 配置内容大小 (" + actualBytes + " bytes) 超过最大允许容量限制 (" + maxBytes + " bytes)");
        }
    }

    /**
     * 当目标是标量值 Map（如 Map&lt;String, String&gt;、Map&lt;String, Integer&gt;）时保留扁平键名，
     * 避免把带点号的键名强行展开为嵌套 Map 导致标量类型转换失败。
     */
    private static boolean shouldKeepFlatProperties(JavaType javaType) {
        if (!javaType.isMapLikeType()) {
            return false;
        }
        JavaType contentType = javaType.getContentType();
        if (contentType == null) {
            return false;
        }
        Class<?> valueClass = contentType.getRawClass();
        return valueClass != Object.class
                && !Map.class.isAssignableFrom(valueClass)
                && !Collection.class.isAssignableFrom(valueClass)
                && (valueClass == String.class
                || Number.class.isAssignableFrom(valueClass)
                || valueClass == Boolean.class
                || valueClass.isPrimitive()
                || valueClass.isEnum());
    }

    /**
     * 将扁平 Properties 展开为嵌套 Map/List 结构，支持点分路径与数组下标，并按需附加 camelCase 宽松别名
     */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> expandPropertiesToNestedMap(Properties props, boolean looseCamelAlias) {
        Map<String, Object> root = new LinkedHashMap<>();
        // 排序确保路径构造顺序稳定
        List<String> keys = new ArrayList<>(props.stringPropertyNames());
        Collections.sort(keys);
        for (String fullKey : keys) {
            String value = props.getProperty(fullKey);
            String[] segments = fullKey.split("\\.");
            insertPath(root, segments, 0, value);
        }
        return looseCamelAlias ? applyLooseCamelAliases(root) : root;
    }

    @SuppressWarnings("unchecked")
    private static void insertPath(Map<String, Object> current, String[] segments, int depth, String value) {
        String rawSegment = segments[depth];
        int bracketIdx = rawSegment.indexOf('[');
        boolean isLast = (depth == segments.length - 1);

        if (bracketIdx > 0 && rawSegment.endsWith("]")) {
            String listKey = rawSegment.substring(0, bracketIdx);
            int index = parseArrayIndex(rawSegment.substring(bracketIdx + 1, rawSegment.length() - 1), rawSegment);
            Object existing = current.get(listKey);
            List<Object> list;
            if (existing == null) {
                list = new ArrayList<>();
                current.put(listKey, list);
            } else if (existing instanceof List<?>) {
                list = (List<Object>) existing;
            } else {
                throw new IllegalArgumentException("Properties 键路径类型冲突: '" + listKey + "' 同时存在标量与数组定义");
            }
            while (list.size() <= index) {
                list.add(null);
            }
            if (isLast) {
                list.set(index, value);
            } else {
                Object elem = list.get(index);
                Map<String, Object> nextMap;
                if (elem == null) {
                    nextMap = new LinkedHashMap<>();
                    list.set(index, nextMap);
                } else if (elem instanceof Map<?, ?>) {
                    nextMap = (Map<String, Object>) elem;
                } else {
                    throw new IllegalArgumentException("Properties 键路径类型冲突: '" + rawSegment + "' 同时存在标量与嵌套对象定义");
                }
                insertPath(nextMap, segments, depth + 1, value);
            }
            return;
        }

        if (isLast) {
            Object existing = current.get(rawSegment);
            if (existing instanceof Map<?, ?> || existing instanceof List<?>) {
                throw new IllegalArgumentException("Properties 键路径类型冲突: '" + rawSegment + "' 同时存在标量与嵌套结构定义");
            }
            current.put(rawSegment, value);
            return;
        }

        Object existing = current.get(rawSegment);
        Map<String, Object> nextMap;
        if (existing == null) {
            nextMap = new LinkedHashMap<>();
            current.put(rawSegment, nextMap);
        } else if (existing instanceof Map<?, ?>) {
            nextMap = (Map<String, Object>) existing;
        } else {
            throw new IllegalArgumentException("Properties 键路径类型冲突: '" + rawSegment + "' 同时存在标量与嵌套对象定义");
        }
        insertPath(nextMap, segments, depth + 1, value);
    }

    private static int parseArrayIndex(String indexText, String rawSegment) {
        try {
            int idx = Integer.parseInt(indexText);
            if (idx < 0 || idx > 10_000) {
                throw new IllegalArgumentException("Properties 数组下标越界: " + rawSegment);
            }
            return idx;
        } catch (NumberFormatException ex) {
            throw new IllegalArgumentException("Properties 非法数组下标: " + rawSegment, ex);
        }
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> applyLooseCamelAliases(Map<String, Object> source) {
        Map<String, Object> result = new LinkedHashMap<>(source.size());
        for (Map.Entry<String, Object> entry : source.entrySet()) {
            String key = entry.getKey();
            Object val = convertNestedValue(entry.getValue());
            result.put(key, val);
            String camel = toCamelCase(key);
            if (!camel.equals(key) && !result.containsKey(camel) && !source.containsKey(camel)) {
                result.put(camel, val);
            }
        }
        return result;
    }

    @SuppressWarnings("unchecked")
    private static Object convertNestedValue(Object value) {
        if (value instanceof Map<?, ?> nestedMap) {
            return applyLooseCamelAliases((Map<String, Object>) nestedMap);
        }
        if (value instanceof List<?> nestedList) {
            List<Object> converted = new ArrayList<>(nestedList.size());
            for (Object item : nestedList) {
                converted.add(convertNestedValue(item));
            }
            return converted;
        }
        return value;
    }

    private static String toCamelCase(String key) {
        if (key == null || (key.indexOf('-') < 0 && key.indexOf('_') < 0)) {
            return key;
        }
        StringBuilder sb = new StringBuilder(key.length());
        boolean upperNext = false;
        for (int i = 0; i < key.length(); i++) {
            char ch = key.charAt(i);
            if (ch == '-' || ch == '_') {
                if (sb.length() > 0) {
                    upperNext = true;
                }
            } else if (upperNext) {
                sb.append(Character.toUpperCase(ch));
                upperNext = false;
            } else {
                sb.append(ch);
            }
        }
        return sb.toString();
    }

    /**
     * 将对象扁平化为标准 UTF-8 Properties 文本：无时间戳头注释、保留可读中文字符、支持点分嵌套与数组下标
     */
    private String serializeToProperties(Object object) {
        Map<String, String> flat = new LinkedHashMap<>();
        if (object instanceof Properties props) {
            List<String> keys = new ArrayList<>(props.stringPropertyNames());
            Collections.sort(keys);
            for (String key : keys) {
                String value = props.getProperty(key);
                if (value != null) {
                    flat.put(key, value);
                }
            }
        } else if (object instanceof Map<?, ?> map) {
            flattenEntry("", map, flat);
        } else {
            Map<?, ?> map = jsonMapper.convertValue(object, Map.class);
            flattenEntry("", map, flat);
        }

        StringBuilder sb = new StringBuilder();
        for (Map.Entry<String, String> entry : flat.entrySet()) {
            sb.append(escapePropertiesKey(entry.getKey()))
                    .append('=')
                    .append(escapePropertiesValue(entry.getValue()))
                    .append('\n');
        }
        return sb.toString();
    }

    private static void flattenEntry(String prefix, Object value, Map<String, String> target) {
        if (value == null) {
            return;
        }
        if (value instanceof Map<?, ?> map) {
            for (Map.Entry<?, ?> entry : map.entrySet()) {
                if (entry.getKey() == null || entry.getValue() == null) {
                    continue;
                }
                String key = String.valueOf(entry.getKey());
                String nextPrefix = prefix.isEmpty() ? key : prefix + "." + key;
                flattenEntry(nextPrefix, entry.getValue(), target);
            }
            return;
        }
        if (value instanceof Iterable<?> iterable) {
            int index = 0;
            for (Object item : iterable) {
                if (item != null) {
                    String nextPrefix = prefix + "[" + index + "]";
                    flattenEntry(nextPrefix, item, target);
                }
                index++;
            }
            return;
        }
        if (value.getClass().isArray()) {
            int length = java.lang.reflect.Array.getLength(value);
            for (int i = 0; i < length; i++) {
                Object item = java.lang.reflect.Array.get(value, i);
                if (item != null) {
                    String nextPrefix = prefix + "[" + i + "]";
                    flattenEntry(nextPrefix, item, target);
                }
            }
            return;
        }
        if (!prefix.isEmpty()) {
            target.put(prefix, String.valueOf(value));
        }
    }

    private static String escapePropertiesKey(String key) {
        StringBuilder sb = new StringBuilder(key.length());
        for (int i = 0; i < key.length(); i++) {
            char ch = key.charAt(i);
            switch (ch) {
                case '\\' -> sb.append("\\\\");
                case '=' -> sb.append("\\=");
                case ':' -> sb.append("\\:");
                case ' ' -> sb.append("\\ ");
                case '\t' -> sb.append("\\t");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                default -> sb.append(ch);
            }
        }
        return sb.toString();
    }

    private static String escapePropertiesValue(String value) {
        StringBuilder sb = new StringBuilder(value.length());
        for (int i = 0; i < value.length(); i++) {
            char ch = value.charAt(i);
            if (i == 0 && ch == ' ') {
                sb.append("\\ ");
                continue;
            }
            switch (ch) {
                case '\\' -> sb.append("\\\\");
                case '\t' -> sb.append("\\t");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                default -> sb.append(ch);
            }
        }
        return sb.toString();
    }

    private static ObjectMapper createDefaultJsonMapper() {
        ObjectMapper mapper = new ObjectMapper();
        mapper.registerModule(new JavaTimeModule());
        mapper.configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
        // 阻断 JSON 尾随脏 Token（如 {"a":1} garbage）绕过语法校验
        mapper.configure(DeserializationFeature.FAIL_ON_TRAILING_TOKENS, true);
        mapper.configure(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS, false);
        return mapper;
    }

    private static YAMLMapper createDefaultYamlMapper(DataSize maxContentSize) {
        LoaderOptions loaderOptions = buildYamlLoaderOptions(maxContentSize);
        YAMLFactory yamlFactory = YAMLFactory.builder()
                .loaderOptions(loaderOptions)
                .build();
        YAMLMapper mapper = new YAMLMapper(yamlFactory);
        mapper.registerModule(new JavaTimeModule());
        mapper.configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
        mapper.configure(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS, false);
        return mapper;
    }

    private static LoaderOptions buildYamlLoaderOptions(DataSize maxContentSize) {
        LoaderOptions loaderOptions = new LoaderOptions();
        loaderOptions.setMaxAliasesForCollections(DEFAULT_MAX_ALIASES_FOR_COLLECTIONS);
        loaderOptions.setNestingDepthLimit(DEFAULT_NESTING_DEPTH_LIMIT);
        loaderOptions.setAllowRecursiveKeys(false);
        int codePointLimit = (int) Math.min(Integer.MAX_VALUE, Math.max(maxContentSize.toBytes(), 1024L));
        loaderOptions.setCodePointLimit(codePointLimit);
        return loaderOptions;
    }

    /**
     * 通过 SnakeYAML SafeConstructor 强制执行 YAML 别名炸弹、嵌套深度、递归键与非法类型标签安全预检
     * （Jackson YAMLFactory 仅透传底层事件流，不触发 SnakeYAML SafeConstructor 的别名展开上限校验）
     */
    private void enforceYamlSafety(String content) {
        LoaderOptions options = buildYamlLoaderOptions(this.maxContentSize);
        Yaml safeYaml = new Yaml(new SafeConstructor(options));
        for (Object ignored : safeYaml.loadAll(new StringReader(content))) {
            // 完整遍历所有文档节点以触发别名数量、嵌套深度与安全类型标签校验
        }
    }
}
