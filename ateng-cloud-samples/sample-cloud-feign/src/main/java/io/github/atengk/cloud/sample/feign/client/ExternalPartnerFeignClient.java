package io.github.atengk.cloud.sample.feign.client;

import io.github.atengk.cloud.sample.feign.model.ProductDetailVO;
import io.github.atengk.cloud.sample.feign.model.RegionCodeVO;
import org.springframework.cloud.openfeign.FeignClient;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;

import java.util.Map;
import java.util.Optional;

/**
 * 模拟外部第三方合作伙伴 API 客户端
 * <p>
 * 在配置中设置 {@code propagate-same-token: false} 阻断内网零信任凭据外泄，并演示 {@code dismiss404=true}、
 * 严格信封识别防误杀含数字 {@code code} 裸 DTO、{@code Optional<T>} 与 {@code ResponseEntity<T>} 自适应解包能力。
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
@FeignClient(
        name = "external-partner-client",
        url = "http://localhost:${test.server.port:8080}",
        dismiss404 = true
)
public interface ExternalPartnerFeignClient {

    /**
     * 调用第三方含数字 code 的裸 DTO 接口（验证 strictEnvelopeMatch 绝不误抛 BusinessException）
     *
     * @param code 行政区划数字编码
     * @return 第三方裸 DTO
     */
    @GetMapping("/sample/cloud/feign/remote/product/external/region/{code}")
    RegionCodeVO getRegionCode(@PathVariable("code") Integer code);

    /**
     * 演示 {@code Optional<T>} 自适应解包及 {@code dismiss404=true}（id=404 返回 404，id=0 返回 data=null，均返回 Optional.empty）
     *
     * @param id 商品 ID
     * @return 商品可选包装
     */
    @GetMapping("/sample/cloud/feign/remote/product/external/optional/{id}")
    Optional<ProductDetailVO> findOptionalProduct(@PathVariable("id") Long id);

    /**
     * 演示 {@code ResponseEntity<T>} 自适应解包（剥离 Result 外壳同时保留下游 HTTP 201 状态码与自定义响应头）
     *
     * @param id 商品 ID
     * @return 带原始响应状态与标头的解包实体
     */
    @GetMapping("/sample/cloud/feign/remote/product/external/entity/{id}")
    ResponseEntity<ProductDetailVO> getProductEntity(@PathVariable("id") Long id);

    /**
     * 回显第三方接口实际收到的请求头（验证 Same-Token 已被物理拦截绝不外泄）
     *
     * @return 实际收到的请求头映射
     */
    @GetMapping("/sample/cloud/feign/remote/tolerance/echo-headers")
    Map<String, String> echoExternalHeaders();
}
