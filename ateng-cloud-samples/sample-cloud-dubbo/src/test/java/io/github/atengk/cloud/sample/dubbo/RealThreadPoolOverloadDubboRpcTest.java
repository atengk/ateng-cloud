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
 * 真实物理 Provider 线程池打满 (threads=1, queues=0) 端到端毫秒级快速失败 429 验证 (Triple 协议)
 * <p>
 * 验证 {@code DubboOverloadHandler} 抛出 {@code DubboThreadPoolExhaustedException} 并由 Triple 传输层
 * {@code DubboOverloadExceptionHandler} 毫秒级回传 429 {@link BusinessException}，彻底杜绝 5 秒超时挂起。
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@SpringBootTest(properties = {
        "ateng.cloud.dubbo.overload.enabled=true",
        "ateng.cloud.dubbo.overload.threads=1",
        "ateng.cloud.dubbo.overload.queues=0",
        "ateng.cloud.dubbo.overload.dump-jstack=false",
        "dubbo.provider.group=real-triple-overload",
        "dubbo.provider.threads=1",
        "dubbo.provider.queues=0",
        "dubbo.provider.threadpool=overload"
})
public class RealThreadPoolOverloadDubboRpcTest {

    @DynamicPropertySource
    static void configureProperties(DynamicPropertyRegistry registry) {
        int dubboPort = TestSocketUtils.findAvailableTcpPort();
        registry.add("dubbo.protocol.port", () -> dubboPort);
        registry.add("test.real.overload.port", () -> dubboPort);
        registry.add("dubbo.consumer.direct-url", () -> "tri://127.0.0.1:" + dubboPort);
    }

    @DubboReference(url = "tri://127.0.0.1:${test.real.overload.port}", group = "real-triple-overload", check = false, timeout = 5000, retries = 0)
    private UserRpcService userRpcService;

    @AfterEach
    void tearDown() {
        RpcContext.removeClientAttachment();
    }

    @Test
    @DisplayName("Triple 协议真实 threads=1,queues=0 打满时，并发溢出请求毫秒级快速失败返回 429 且不挂起至 5 秒超时")
    void testRealTripleThreadPoolExhaustionFastFail429() throws Exception {
        // 先预热建立 HTTP/2 连接
        assertThat(userRpcService.ping("warmup")).isEqualTo("pong: warmup");

        long rejectsBefore = DubboOverloadListener.getRejectedCount();

        // 第 1 个请求占满唯一工作线程 900ms
        CompletableFuture<String> blocker = CompletableFuture.supplyAsync(() -> userRpcService.slowEcho(900L));
        // 短暂等待第 1 个请求进入 Provider 工作线程
        Thread.sleep(200L);

        long startMs = System.currentTimeMillis();
        BusinessException ex = assertThrows(BusinessException.class,
                () -> userRpcService.slowEcho(50L),
                "并发溢出请求必须被真实物理线程池拒绝并毫秒级返回 429 BusinessException");
        long elapsedMs = System.currentTimeMillis() - startMs;

        assertThat(ex.getCode()).isEqualTo(CommonResultCode.TOO_MANY_REQUESTS.getCode());
        assertThat(elapsedMs).as("过载拒绝必须毫秒级快返，严禁拖至 5000ms 超时").isLessThan(3000L);
        assertThat(DubboOverloadListener.getRejectedCount()).isGreaterThan(rejectsBefore);

        assertThat(blocker.get(5, TimeUnit.SECONDS)).isEqualTo("slow-ok:900");
    }
}
