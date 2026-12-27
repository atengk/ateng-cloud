package io.github.atengk.cloud.sample.seata.service;

import io.github.atengk.cloud.seata.failure.SeataFailureListener;
import io.github.atengk.cloud.seata.failure.SeataTransactionFailureEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * 业务侧 Seata 二阶段协调失败告警监听器示例
 * <p>
 * 演示接入 {@link SeataFailureListener} SPI：无需额外配置，仅需声明为 Spring Bean，
 * 当全局事务开启、二阶段提交或回滚失败时即可自动收到脱敏结构化 {@link SeataTransactionFailureEvent} 回调，
 * 用于推送即时告警或写入人工核对补偿工单。
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
@Component
public class SampleSeataFailureAlertListener implements SeataFailureListener {

    private static final Logger log = LoggerFactory.getLogger(SampleSeataFailureAlertListener.class);

    private final List<SeataTransactionFailureEvent> capturedEvents = new CopyOnWriteArrayList<>();

    @Override
    public void onFailure(SeataTransactionFailureEvent event) {
        capturedEvents.add(event);
        log.error("捕获 Seata 阶段性协调失败: stage=[{}], xid=[{}], globalStatus=[{}], message=[{}]",
                event.getStage(), event.getXid(), event.getGlobalStatus(), event.getErrorMessage(), event.getCause());
    }

    /**
     * 获取已捕获的故障事件只读快照（供诊断与自动化测试断言）
     *
     * @return 故障事件列表
     */
    public List<SeataTransactionFailureEvent> getCapturedEvents() {
        return List.copyOf(capturedEvents);
    }

    /**
     * 清空缓存的测试故障事件
     */
    public void clearCapturedEvents() {
        capturedEvents.clear();
    }
}
