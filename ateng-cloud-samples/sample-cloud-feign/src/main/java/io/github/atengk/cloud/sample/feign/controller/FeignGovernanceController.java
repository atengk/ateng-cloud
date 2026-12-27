package io.github.atengk.cloud.sample.feign.controller;

import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.boot.core.model.Result;
import io.github.atengk.cloud.feign.actuator.FeignClientsEndpoint;
import io.github.atengk.cloud.sample.feign.client.DiscoveryProductFeignClient;
import io.github.atengk.cloud.sample.feign.client.ExternalPartnerFeignClient;
import io.github.atengk.cloud.sample.feign.client.OrderRemoteFeignClient;
import io.github.atengk.cloud.sample.feign.client.ProductFeignClient;
import io.github.atengk.cloud.sample.feign.model.ProductDetailVO;
import io.github.atengk.cloud.sample.feign.model.ProductSearchQueryDTO;
import io.github.atengk.cloud.sample.feign.model.ProductStatusEnum;
import io.github.atengk.cloud.sample.feign.model.RegionCodeVO;
import io.github.atengk.cloud.sample.feign.model.ToleranceResultVO;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;

/**
 * Feign 服务发现、零信任安全隔离、契约增强与诊断全景体验控制器
 * <p>
 * 演示无硬编码 URL 的 Nacos 服务发现调用、外部客户端防 {@code Same-Token} 外泄、严格信封识别、
 * {@code Optional}/{@code ResponseEntity}/{@code dismiss404}、时间/枚举格式化、504/302/错误体有界截断与只读诊断快照。
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
@RestController
@RequestMapping("/sample/cloud/feign/governance")
public class FeignGovernanceController {

    private final DiscoveryProductFeignClient discoveryProductFeignClient;
    private final ExternalPartnerFeignClient externalPartnerFeignClient;
    private final ProductFeignClient productFeignClient;
    private final OrderRemoteFeignClient orderRemoteFeignClient;
    private final ObjectProvider<FeignClientsEndpoint> feignClientsEndpointProvider;

    public FeignGovernanceController(DiscoveryProductFeignClient discoveryProductFeignClient,
                                     ExternalPartnerFeignClient externalPartnerFeignClient,
                                     ProductFeignClient productFeignClient,
                                     OrderRemoteFeignClient orderRemoteFeignClient,
                                     ObjectProvider<FeignClientsEndpoint> feignClientsEndpointProvider) {
        this.discoveryProductFeignClient = discoveryProductFeignClient;
        this.externalPartnerFeignClient = externalPartnerFeignClient;
        this.productFeignClient = productFeignClient;
        this.orderRemoteFeignClient = orderRemoteFeignClient;
        this.feignClientsEndpointProvider = feignClientsEndpointProvider;
    }

    /**
     * 1. 服务发现态 Feign 调用：通过逻辑服务名（Nacos Discovery + LoadBalancer）调用商品详情并自适应解包
     */
    @GetMapping("/discovery/product/{id}")
    public Result<ProductDetailVO> discoveryProduct(@PathVariable("id") Long id) {
        return Result.success(discoveryProductFeignClient.getProductById(id));
    }

    /**
     * 2. 服务发现态双向全链路上下文透传验证（四维上下文 + Locale + X-Origin-Service + Same-Token）
     */
    @GetMapping("/discovery/context")
    public Result<Map<String, String>> discoveryContext() {
        return Result.success(discoveryProductFeignClient.echoGovernanceContext());
    }

    /**
     * 3. 严格信封识别演示：第三方含数字 code 的裸 DTO 原样反序列化，绝不误抛 BusinessException
     */
    @GetMapping("/external/region/{code}")
    public Result<RegionCodeVO> externalRegion(@PathVariable("code") Integer code) {
        return Result.success(externalPartnerFeignClient.getRegionCode(code));
    }

    /**
     * 4. Optional 与 dismiss404 演示（id=404 或 id=0 时返回 present=false）
     */
    @GetMapping("/external/optional/{id}")
    public Result<Map<String, Object>> externalOptional(@PathVariable("id") Long id) {
        Optional<ProductDetailVO> opt = externalPartnerFeignClient.findOptionalProduct(id);
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("present", opt.isPresent());
        body.put("product", opt.orElse(null));
        return Result.success(body);
    }

    /**
     * 5. ResponseEntity 自适应解包演示（剥离 Result 同时保留 HTTP 201 状态码与 X-Provider-Version 响应头）
     */
    @GetMapping("/external/entity/{id}")
    public Result<Map<String, Object>> externalEntity(@PathVariable("id") Long id) {
        ResponseEntity<ProductDetailVO> entity = externalPartnerFeignClient.getProductEntity(id);
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("status", entity.getStatusCode().value());
        body.put("providerVersion", entity.getHeaders().getFirst("X-Provider-Version"));
        body.put("product", entity.getBody());
        return Result.success(body);
    }

    /**
     * 6. 外部客户端防 Same-Token 泄露演示（propagate-same-token=false）
     */
    @GetMapping("/external/headers")
    public Result<Map<String, String>> externalHeaders() {
        return Result.success(externalPartnerFeignClient.echoExternalHeaders());
    }

    /**
     * 7. 时间类型与 IBaseEnum 统一格式化演示（QueryMap + RequestParam）
     */
    @GetMapping("/codec/search")
    public Result<Map<String, String>> codecSearch(
            @RequestParam(value = "keyword", defaultValue = "phone") String keyword) {
        ProductSearchQueryDTO query = new ProductSearchQueryDTO(
                keyword,
                LocalDateTime.of(2026, 12, 27, 9, 30, 0),
                LocalDate.of(2026, 12, 27),
                ProductStatusEnum.ON_SALE
        );
        return Result.success(productFeignClient.searchWithTemporalAndEnum(
                query,
                ProductStatusEnum.OFF_SHELF,
                LocalDateTime.of(2026, 12, 27, 18, 0, 0)
        ));
    }

    /**
     * 8. HTTP 504 网关超时精准映射演示（504 GATEWAY_TIMEOUT）
     */
    @GetMapping("/tolerance/http-504")
    public Result<ToleranceResultVO> testHttp504() {
        long start = System.currentTimeMillis();
        try {
            orderRemoteFeignClient.getHttp504();
            return Result.success(new ToleranceResultVO("HTTP-504-Mapping", 1,
                    System.currentTimeMillis() - start, 200, "未触发 504", null));
        } catch (BusinessException ex) {
            return Result.success(new ToleranceResultVO("HTTP-504-Mapping", 1,
                    System.currentTimeMillis() - start, ex.getCode(), ex.getMsg(),
                    ex.getCause() != null ? ex.getCause().getClass().getSimpleName() : ex.getClass().getSimpleName()));
        }
    }

    /**
     * 9. 默认禁止 3xx 重定向防凭据泄露演示
     */
    @GetMapping("/tolerance/redirect-guard")
    public Result<ToleranceResultVO> testRedirectGuard() {
        long start = System.currentTimeMillis();
        try {
            orderRemoteFeignClient.getRedirect302();
            return Result.success(new ToleranceResultVO("HTTP-302-Redirect-Guard", 1,
                    System.currentTimeMillis() - start, 200, "未阻断重定向", null));
        } catch (BusinessException ex) {
            return Result.success(new ToleranceResultVO("HTTP-302-Redirect-Guard", 1,
                    System.currentTimeMillis() - start, ex.getCode(), ex.getMsg(), ex.getClass().getSimpleName()));
        }
    }

    /**
     * 10. 超大 HTTP 500 错误响应体有界截断演示（保留真实 500 状态码，不抛 413 掩盖）
     */
    @GetMapping("/tolerance/error-truncation")
    public Result<ToleranceResultVO> testErrorTruncation() {
        long start = System.currentTimeMillis();
        try {
            orderRemoteFeignClient.getHuge500();
            return Result.success(new ToleranceResultVO("Error-Body-Bounded-Truncation", 1,
                    System.currentTimeMillis() - start, 200, "未触发 500", null));
        } catch (BusinessException ex) {
            return Result.success(new ToleranceResultVO("Error-Body-Bounded-Truncation", 1,
                    System.currentTimeMillis() - start, ex.getCode(), ex.getMsg(),
                    ex.getCause() != null ? ex.getCause().getClass().getSimpleName() : ex.getClass().getSimpleName()));
        }
    }

    /**
     * 11. 只读 Feign 全景诊断快照演示（与 /actuator/feignClients 同源）
     */
    @GetMapping("/diagnostics")
    public Result<Map<String, Object>> diagnostics() {
        FeignClientsEndpoint endpoint = feignClientsEndpointProvider.getIfAvailable();
        return Result.success(endpoint != null ? endpoint.diagnostics() : Map.of("enabled", false));
    }
}
