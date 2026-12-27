package io.github.atengk.cloud.sentinel.datasource;

import com.alibaba.csp.sentinel.datasource.WritableDataSource;
import com.alibaba.nacos.api.config.ConfigService;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Sentinel Dashboard 双向规则持久化回写 Nacos 数据源（{@link WritableDataSource}）
 *
 * <p>配合 Sentinel {@code ModifyRulesCommandHandler} 与 {@code ModifyParamFlowRulesCommandHandler} 使用：
 * 当运维人员在 Sentinel Dashboard 修改并下发规则时，自动完成：
 * <ol>
 *     <li>通过 {@link ReentrantLock} 串行化回写请求，杜绝 JDK 21+ 虚拟线程 Pinning 与并发乱序覆盖；</li>
 *     <li>执行空规则回写守卫（遵循 {@code writableAllowEmptyRules}）与 {@link SentinelRuleValidator} 5 大规则全量语义校验；</li>
 *     <li>序列化格式化 JSON 并经由共享 {@link ConfigService} 以 {@code json} 类型发布至对应 Nacos DataId；</li>
 *     <li>回调关联的 {@link ManagedNacosRuleDataSource#onExternalWritePublished} 同步内容哈希与本地快照，杜绝回环抖动。</li>
 * </ol>
 * </p>
 *
 * @param <T> 规则元素类型
 * @author Ateng
 * @since 2026-12-27
 */
public class NacosWritableRuleDataSource<T> implements WritableDataSource<List<T>> {

    private static final Logger log = LoggerFactory.getLogger(NacosWritableRuleDataSource.class);

    private final ConfigService configService;
    private final String groupId;
    private final String dataId;
    private final String ruleTypeName;
    private final ObjectMapper objectMapper;
    private final boolean allowEmptyRules;
    private final ManagedNacosRuleDataSource<List<T>> pairedReadableDataSource;
    private final ReentrantLock writeLock = new ReentrantLock();

    public NacosWritableRuleDataSource(
            ConfigService configService,
            String groupId,
            String dataId,
            String ruleTypeName,
            ObjectMapper objectMapper,
            boolean allowEmptyRules,
            ManagedNacosRuleDataSource<List<T>> pairedReadableDataSource) {
        this.configService = Objects.requireNonNull(configService, "configService must not be null");
        this.groupId = Objects.requireNonNull(groupId, "groupId must not be null").trim();
        this.dataId = Objects.requireNonNull(dataId, "dataId must not be null").trim();
        this.ruleTypeName = ruleTypeName != null ? ruleTypeName : "Rule";
        this.objectMapper = objectMapper != null ? objectMapper : new ObjectMapper();
        this.allowEmptyRules = allowEmptyRules;
        this.pairedReadableDataSource = pairedReadableDataSource;
    }

    @Override
    public void write(List<T> value) throws Exception {
        writeLock.lock();
        try {
            List<T> rules = value != null ? value : Collections.emptyList();
            if (rules.isEmpty() && !allowEmptyRules) {
                throw new IllegalArgumentException(
                        "Refusing to write empty Sentinel " + ruleTypeName
                                + " list back to Nacos (writable-allow-empty-rules=false)");
            }
            SentinelRuleValidator.validate(rules, ruleTypeName);

            String json = objectMapper.writerWithDefaultPrettyPrinter().writeValueAsString(rules);
            boolean published = publishJsonConfig(json);
            if (!published) {
                throw new IllegalStateException(
                        "Nacos ConfigService returned false when publishing Sentinel " + ruleTypeName
                                + " to dataId=" + dataId);
            }
            if (pairedReadableDataSource != null) {
                pairedReadableDataSource.onExternalWritePublished(json, rules.size());
            }
            log.info("[ATENG-SENTINEL-NACOS] Sentinel Dashboard 规则变更已成功持久化回写 Nacos [ruleType={}, group={}, dataId={}, count={}]",
                    ruleTypeName, groupId, dataId, rules.size());
        } finally {
            if (writeLock.isHeldByCurrentThread()) {
                writeLock.unlock();
            }
        }
    }

    private boolean publishJsonConfig(String json) throws Exception {
        try {
            return configService.publishConfig(dataId, groupId, json, "json");
        } catch (NoSuchMethodError | AbstractMethodError ex) {
            return configService.publishConfig(dataId, groupId, json);
        }
    }

    @Override
    public void close() {
        // 共享 ConfigService 生命周期由所属工厂/订阅器统一回收，此处不重复关闭
    }

    public String getDataId() {
        return dataId;
    }

    public String getGroupId() {
        return groupId;
    }
}
