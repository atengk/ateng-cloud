package io.github.atengk.cloud.sample.seata.controller;

import io.github.atengk.boot.core.model.Result;
import io.github.atengk.cloud.sample.seata.model.dto.PurchaseOrderDTO;
import io.github.atengk.cloud.sample.seata.model.vo.ProgrammaticTxVO;
import io.github.atengk.cloud.sample.seata.model.vo.PurchaseOrderVO;
import io.github.atengk.cloud.sample.seata.service.AccountService;
import io.github.atengk.cloud.sample.seata.service.OrderService;
import io.github.atengk.cloud.sample.seata.service.StorageService;
import io.github.atengk.cloud.seata.endpoint.SeataPanoramaEndpoint;
import io.github.atengk.cloud.seata.endpoint.SeataPanoramaReport;
import jakarta.validation.Valid;
import org.apache.seata.core.context.RootContext;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 编程式全局事务模板、纯 AT 两阶段与可观测全景诊断演示控制器
 *
 * @author Ateng
 * @since 2026-12-27
 */
@Validated
@RestController
@RequestMapping("/sample/cloud/seata/observability")
public class SeataProgrammaticAndObservabilityController {

    private final OrderService orderService;
    private final StorageService storageService;
    private final AccountService accountService;
    private final SeataPanoramaEndpoint panoramaEndpoint;

    public SeataProgrammaticAndObservabilityController(
            OrderService orderService,
            StorageService storageService,
            AccountService accountService,
            SeataPanoramaEndpoint panoramaEndpoint) {
        this.orderService = orderService;
        this.storageService = storageService;
        this.accountService = accountService;
        this.panoramaEndpoint = panoramaEndpoint;
    }

    /**
     * 演示编程式 SeataTransactionTemplate 执行与提交后钩子协同
     *
     * @param dto 下单入参
     * @return 执行视图对象
     */
    @PostMapping("/programmatic-order")
    public Result<ProgrammaticTxVO> createOrderProgrammatic(@Valid @RequestBody PurchaseOrderDTO dto) {
        AtomicBoolean committedHookRan = new AtomicBoolean(false);
        Long orderId = orderService.createOrderProgrammatic(
                dto.getUserId(),
                dto.getCommodityCode(),
                dto.getCount(),
                Boolean.TRUE.equals(dto.getForceRollback()),
                () -> committedHookRan.set(true),
                null
        );
        return Result.success(new ProgrammaticTxVO(
                orderId,
                dto.getUserId(),
                dto.getCommodityCode(),
                storageService.getStock(dto.getCommodityCode()),
                accountService.getBalance(dto.getUserId()),
                committedHookRan.get(),
                "COMMITTED"
        ));
    }

    /**
     * 演示纯 @GlobalTransactional 两阶段 AT 全局事务编排
     *
     * @param dto 下单入参
     * @return 下单结果视图对象
     */
    @PostMapping("/global-at-order")
    public Result<PurchaseOrderVO> createOrderGlobalAt(@Valid @RequestBody PurchaseOrderDTO dto) {
        Long orderId = orderService.createOrderGlobalAt(
                dto.getUserId(),
                dto.getCommodityCode(),
                dto.getCount(),
                Boolean.TRUE.equals(dto.getForceRollback())
        );
        PurchaseOrderVO vo = new PurchaseOrderVO();
        vo.setOrderId(orderId);
        vo.setUserId(dto.getUserId());
        vo.setCommodityCode(dto.getCommodityCode());
        vo.setCount(dto.getCount());
        vo.setOrderMoney(dto.getCount() * OrderService.DEFAULT_UNIT_PRICE);
        vo.setStockRemaining(storageService.getStock(dto.getCommodityCode()));
        vo.setBalanceRemaining(accountService.getBalance(dto.getUserId()));
        vo.setXid(RootContext.getXID() != null ? RootContext.getXID() : "COMPLETED");
        vo.setStatus("COMMITTED");
        return Result.success(vo);
    }

    /**
     * 查询 Seata 分布式事务只读全景诊断报告（与 /actuator/atengSeata 共享同源数据模型）
     *
     * @return 全景诊断报告
     */
    @GetMapping("/panorama")
    public Result<SeataPanoramaReport> panorama() {
        return Result.success(panoramaEndpoint.panorama());
    }
}
