package io.github.atengk.cloud.sample.nacos.controller;

import io.github.atengk.boot.core.model.Result;
import io.github.atengk.cloud.nacos.event.NacosConnectionEvent;
import io.github.atengk.cloud.nacos.metadata.NacosMetadataProvider;
import io.github.atengk.cloud.nacos.template.NacosTemplate;
import io.github.atengk.cloud.sample.nacos.config.DemoInstanceSubscriptionService;
import io.github.atengk.cloud.sample.nacos.event.DemoConnectionEventListener;
import io.github.atengk.cloud.sample.nacos.model.ConnectionEventVO;
import io.github.atengk.cloud.sample.nacos.model.InstanceSubscriptionStatusVO;
import io.github.atengk.cloud.sample.nacos.model.InstanceVO;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * Nacos 服务注册发现、元数据治理与运维管理控制器
 *
 * <p>显式遵循强类型 {@link Result} 契约，整合多维元数据快照感知、集群健康节点拓扑查询、
 * 同机房就近亲和筛选、双阶段优雅下线排空与上线恢复、gRPC 长连接事件透出及实例拓扑编程式订阅。</p>
 *
 * @author Ateng
 * @since 2026-11-03
 */
@RestController
@RequestMapping("/sample/cloud/nacos/discovery")
public class NacosDiscoveryController {

    private final NacosTemplate nacosTemplate;
    private final NacosMetadataProvider metadataProvider;
    private final ObjectProvider<DemoConnectionEventListener> connectionEventListenerProvider;
    private final ObjectProvider<DemoInstanceSubscriptionService> instanceSubscriptionServiceProvider;

    public NacosDiscoveryController(NacosTemplate nacosTemplate,
                                    NacosMetadataProvider metadataProvider,
                                    ObjectProvider<DemoConnectionEventListener> connectionEventListenerProvider,
                                    ObjectProvider<DemoInstanceSubscriptionService> instanceSubscriptionServiceProvider) {
        this.nacosTemplate = nacosTemplate;
        this.metadataProvider = metadataProvider;
        this.connectionEventListenerProvider = connectionEventListenerProvider;
        this.instanceSubscriptionServiceProvider = instanceSubscriptionServiceProvider;
    }

    /**
     * 获取当前服务节点注入的所有元数据键值快照
     *
     * @return 包含版本、环境、启动时间戳、预热时长及业务自定义标签的元数据映射表
     */
    @GetMapping("/metadata")
    public Result<Map<String, String>> getMetadata() {
        return Result.success(metadataProvider.getMetadata());
    }

    /**
     * 查询指定服务的健康可用实例列表（支持按分组与集群列表三维过滤）
     *
     * @param serviceName 目标服务名称
     * @param groupName   配置分组名（可选）
     * @param clusters    集群名称列表（可选）
     * @return 脱敏转换后的健康实例视图列表
     */
    @GetMapping("/instances")
    public Result<List<InstanceVO>> getInstances(
            @RequestParam(defaultValue = "sample-cloud-nacos") String serviceName,
            @RequestParam(required = false) String groupName,
            @RequestParam(required = false) List<String> clusters) {
        List<InstanceVO> list = nacosTemplate.getInstances(serviceName, groupName, clusters).stream()
                .map(InstanceVO::fromInstance)
                .collect(Collectors.toList());
        return Result.success(list);
    }

    /**
     * 查询同机房亲和优先的健康实例列表（支持按分组与集群列表三维过滤）
     *
     * @param serviceName 目标服务名称
     * @param groupName   配置分组名（可选）
     * @param clusters    集群名称列表（可选）
     * @return 同机房亲和优先筛选后的健康实例视图列表
     */
    @GetMapping("/same-zone")
    public Result<List<InstanceVO>> getSameZoneInstances(
            @RequestParam(defaultValue = "sample-cloud-nacos") String serviceName,
            @RequestParam(required = false) String groupName,
            @RequestParam(required = false) List<String> clusters) {
        List<InstanceVO> list = nacosTemplate.getSameZoneInstances(serviceName, groupName, clusters).stream()
                .map(InstanceVO::fromInstance)
                .collect(Collectors.toList());
        return Result.success(list);
    }

    /**
     * 获取当前服务节点在 Nacos 注册的自身实例信息
     */
    @GetMapping("/me")
    public Result<InstanceVO> getMyInstance() {
        return nacosTemplate.getMyInstance()
                .map(InstanceVO::fromInstance)
                .map(Result::success)
                .orElseGet(() -> Result.success(null));
    }

    /**
     * 检测目标服务是否触发过载保护阈值
     */
    @GetMapping("/protection")
    public Result<Boolean> isUnderProtection(@RequestParam(defaultValue = "sample-cloud-nacos") String serviceName) {
        return Result.success(nacosTemplate.isUnderProtection(serviceName));
    }

    /**
     * 动态设置指定服务实例启用/禁用状态
     */
    @PostMapping("/instance/status")
    public Result<Void> setInstanceEnabled(@RequestParam String serviceName,
                                          @RequestParam String ip,
                                          @RequestParam int port,
                                          @RequestParam boolean enabled) {
        nacosTemplate.setInstanceEnabled(serviceName, ip, port, enabled);
        return Result.success();
    }

    /**
     * 动态调节指定服务实例权重
     */
    @PostMapping("/instance/weight")
    public Result<Void> updateInstanceWeight(@RequestParam String serviceName,
                                            @RequestParam String ip,
                                            @RequestParam int port,
                                            @RequestParam double weight) {
        nacosTemplate.updateInstanceWeight(serviceName, ip, port, weight);
        return Result.success();
    }

    /**
     * 动态注册当前实例元数据并向 Nacos 实时同步
     */
    @PostMapping("/metadata")
    public Result<Void> registerMetadata(@RequestParam String key, @RequestParam String value) {
        nacosTemplate.registerMetadata(key, value);
        return Result.success();
    }

    /**
     * 动态移除当前实例元数据并向 Nacos 实时同步
     */
    @DeleteMapping("/metadata")
    public Result<Void> removeMetadata(@RequestParam String key) {
        nacosTemplate.removeMetadata(key);
        return Result.success();
    }

    /**
     * 批量原子注册当前实例元数据（单次 gRPC 推送，远端失败自动回滚本地属性）
     */
    @PostMapping("/metadata/batch")
    public Result<Void> registerMetadataBatch(@RequestBody Map<String, String> entries) {
        nacosTemplate.registerMetadata(entries);
        return Result.success();
    }

    /**
     * 批量原子移除当前实例元数据（单次 gRPC 推送，远端失败自动回滚本地属性）
     */
    @DeleteMapping("/metadata/batch")
    public Result<Void> removeMetadataBatch(@RequestBody List<String> keys) {
        nacosTemplate.removeMetadata(keys);
        return Result.success();
    }

    /**
     * 编程式注册指定服务实例（与注销接口严格对称，用于边缘/代理节点治理）
     */
    @PostMapping("/instance/register")
    public Result<Void> registerInstance(@RequestParam String serviceName,
                                         @RequestParam(required = false) String groupName,
                                         @RequestParam String ip,
                                         @RequestParam int port) {
        nacosTemplate.registerInstance(serviceName, groupName, ip, port);
        return Result.success();
    }

    /**
     * 编程式注销指定服务实例（与注册接口严格对称）
     */
    @DeleteMapping("/instance/register")
    public Result<Void> deregisterInstance(@RequestParam String serviceName,
                                           @RequestParam(required = false) String groupName,
                                           @RequestParam String ip,
                                           @RequestParam int port) {
        nacosTemplate.deregisterInstance(serviceName, groupName, ip, port);
        return Result.success();
    }

    /**
     * 主动将当前服务挂牌上线（就绪探针切换为 UP）
     */
    @PostMapping("/online")
    public Result<Void> markOnline() {
        nacosTemplate.markOnline();
        return Result.success();
    }

    /**
     * 主动触发当前服务优雅下线与在途排空（就绪探针切换为 OUT_OF_SERVICE）
     */
    @PostMapping("/offline")
    public Result<Void> markOffline() {
        nacosTemplate.markOffline();
        return Result.success();
    }

    /**
     * 获取最近一次 Nacos 长连接事件状态透出
     */
    @GetMapping("/connection-event")
    public Result<ConnectionEventVO> getConnectionEvent() {
        DemoConnectionEventListener listener = connectionEventListenerProvider.getIfAvailable();
        if (listener == null) {
            return Result.success(new ConnectionEventVO(0, "NONE", "UNKNOWN", "N/A"));
        }
        NacosConnectionEvent lastEvent = listener.getLastEvent();
        ConnectionEventVO vo = new ConnectionEventVO(
                listener.getEventCount(),
                lastEvent != null ? lastEvent.getModuleType().name() : "NONE",
                lastEvent != null ? lastEvent.getStatus().name() : "CONNECTED",
                lastEvent != null ? String.valueOf(lastEvent.getServerAddress()) : "N/A"
        );
        return Result.success(vo);
    }

    /**
     * 获取最近一次实例编程式订阅通知状态
     */
    @GetMapping("/instance-subscription")
    public Result<InstanceSubscriptionStatusVO> getInstanceSubscriptionStatus() {
        DemoInstanceSubscriptionService service = instanceSubscriptionServiceProvider.getIfAvailable();
        if (service == null) {
            return Result.success(new InstanceSubscriptionStatusVO(0, Collections.emptyList(), ""));
        }
        return Result.success(service.getStatusSnapshot());
    }
}
