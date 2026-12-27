package io.github.atengk.cloud.sample.feign.client;

import io.github.atengk.cloud.sample.feign.model.ProductDetailVO;
import org.springframework.cloud.openfeign.FeignClient;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;

import java.util.Map;

/**
 * 基于真实 Nacos 服务发现与 Spring Cloud LoadBalancer 的声明式 Feign 客户端（无硬编码 URL）
 * <p>
 * 离线默认模式依托 {@code @Profile("!local")} 内存服务实例桩自洽闭环；
 * 激活 {@code -Dspring.profiles.active=local} 后直连真实 Nacos 注册中心完成服务发现、负载均衡、HC5 通信与双向全链路上下文透传。
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
@FeignClient(name = "sample-cloud-feign", contextId = "discoveryProductFeignClient")
public interface DiscoveryProductFeignClient {

    /**
     * 通过服务名路由查询商品详情（验证 Nacos 服务发现 + LoadBalancer + HC5 + 自适应解包全链路）
     *
     * @param id 商品 ID
     * @return 解包后的商品详情
     */
    @GetMapping("/sample/cloud/feign/remote/product/{id}")
    ProductDetailVO getProductById(@PathVariable("id") Long id);

    /**
     * 通过服务名路由回显下游入站还原后的全维度治理上下文（四维上下文、语种、调用源、灰度与 Same-Token 态势）
     *
     * @return 下游观测到的上下文还原结果
     */
    @GetMapping("/sample/cloud/feign/remote/tolerance/echo-governance-context")
    Map<String, String> echoGovernanceContext();
}
