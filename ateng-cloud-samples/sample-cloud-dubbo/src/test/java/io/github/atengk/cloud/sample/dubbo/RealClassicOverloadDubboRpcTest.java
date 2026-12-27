package io.github.atengk.cloud.sample.dubbo;

import io.github.atengk.boot.core.code.CommonResultCode;
import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.cloud.dubbo.overload.DubboOverloadListener;
import io.github.atengk.cloud.sample.dubbo.api.UserRpcService;
import org.apache.dubbo.config.annotation.DubboReference;
import org.apache.dubbo.rpc.RpcContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.util.TestSocketUtils;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * 真实物理 Provider 线程池打满 (threads=1, queues=0) 端到端毫秒级快速失败 429 验证 (经典 TCP dubbo 协议)
 * <p>
 * 实证修复 P0 致命缺陷：{@code DubboOverloadHandler} 抛出 {@code DubboThreadPoolExhaustedException}
 * ({@link java.util.concurrent.RejectedExecutionException} 子类) 后，经典 {@code dubbo} 协议
 * {@code AllChannelHandler#sendFeedback} 立即回传 SERVER_THREADPOOL_EXHAUSTED_ERROR，
 * 消费端 {@code DubboOverloadFilter} 毫秒级转译为 429 {@link BusinessException}，彻底终结 5 秒超时挂起。
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@SpringBootTest(properties = {
        "dubbo.protocol.name=dubbo",
        "ateng.cloud.dubbo.protocol.name=dubbo",
        "ateng.cloud.dubbo.overload.enabled=true",
        "ateng.cloud.dubbo.overload.threads=1",
        "ateng.cloud.dubbo.overload.queues=0",
        "ateng.cloud.dubbo.overload.dump-jstack=false",
        "dubbo.provider.group=real-classic-overload",
        "dubbo.provider.threads=1",
        "dubbo.provider.queues=0",
        "dubbo.provider.threadpool=overload"
})
public class RealClassicOverloadDubboRpcTest {

    @DynamicPropertySource
    static void configureProperties(DynamicPropertyRegistry registry) {
        int dubboPort = TestSocketUtils.findAvailableTcpPort();
        registry.add("dubbo.protocol.port", () -> dubboPort);
        registry.add("test.real.classic.overload.port", () -> dubboPort);
        registry.add("dubbo.consumer.direct-url", () -> "dubbo://127.0.0.1:" + dubboPort);
    }

    @DubboReference(url = "dubbo://127.0.0.1:${test.real.classic.overload.port}", group = "real-classic-overload", check = false, timeout = 5000, retries = 0)
    private UserRpcService userRpcService;

    @AfterEach
    void tearDown() {
        RpcContext.removeClientAttachment();
    }

    @Test
    @DisplayName("经典 TCP dubbo 协议真实 threads=1,queues=0 打满时，并发溢出请求经 AllChannelHandler.sendFeedback 毫秒级返回 429")
    void testRealClassicDubboThreadPoolExhaustionFastFail429() throws Exception {
        assertThat(userRpcService.ping("classic-warmup")).isEqualTo("pong: classic-warmup");

        long rejectsBefore = DubboOverloadListener.getRejectedCount();

        CompletableFuture<String> blocker = CompletableFuture.supplyAsync(() -> userRpcService.slowEcho(900L));
        Thread.sleep(200L);

        long startMs = System.currentTimeMillis();
        BusinessException ex = assertThrows(BusinessException.class,
                () -> userRpcService.slowEcho(50L),
                "经典 dubbo 协议并发溢出请求必须经 sendFeedback 毫秒级快速失败返回 429 BusinessException");
        long elapsedMs = System.currentTimeMillis() - startMs;

        assertThat(ex.getCode()).isEqualTo(CommonResultCode.TOO_MANY_REQUESTS.getCode());
        assertThat(elapsedMs).as("经典 dubbo 过载拒绝必须毫秒级快返，严禁陷入 5000ms 超时挂起").isLessThan(3000L);
        assertThat(DubboOverloadListener.getRejectedCount()).isGreaterThan(rejectsBefore);

        assertThat(blocker.get(5, TimeUnit.SECONDS)).isEqualTo("slow-ok:900");
    }
}
