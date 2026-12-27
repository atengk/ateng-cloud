package io.github.atengk.cloud.dubbo.filter;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.cloud.dubbo.properties.AtengDubboLoggingProperties;
import io.github.atengk.cloud.dubbo.properties.AtengDubboProperties;
import io.github.atengk.cloud.dubbo.support.DubboPropertiesHolder;
import org.apache.dubbo.common.URL;
import org.apache.dubbo.rpc.AppResponse;
import org.apache.dubbo.rpc.Invoker;
import org.apache.dubbo.rpc.RpcInvocation;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.util.unit.DataSize;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Dubbo 结构化脱敏访问日志过滤器 ({@link DubboAccessLogFilter}) 单元测试
 *
 * @author Ateng
 * @since 2026-12-27
 */
class DubboAccessLogFilterTest {

    private final DubboAccessLogFilter filter = new DubboAccessLogFilter();
    private Logger targetLogger;
    private ListAppender<ILoggingEvent> listAppender;

    @BeforeEach
    void setUp() {
        DubboPropertiesHolder.set(new AtengDubboProperties());
        targetLogger = (Logger) LoggerFactory.getLogger(DubboAccessLogFilter.class);
        listAppender = new ListAppender<>();
        listAppender.start();
        targetLogger.addAppender(listAppender);
    }

    @AfterEach
    void tearDown() {
        targetLogger.detachAppender(listAppender);
        DubboPropertiesHolder.reset();
    }

    @Test
    @DisplayName("默认 OFF 模式零日志输出；SUMMARY 模式仅输出摘要不输出载荷")
    void testOffAndSummaryModes() {
        Invoker<?> invoker = mockProviderInvoker("io.github.atengk.cloud.OrderService");
        when(invoker.invoke(any())).thenReturn(new AppResponse(Map.of("orderId", "O1", "password", "superSecret")));

        RpcInvocation inv = new RpcInvocation();
        inv.setMethodName("createOrder");
        inv.setArguments(new Object[]{Map.of("user", "alice", "password", "myRawPwd123")});

        // 1. 默认 OFF 模式 -> 0 日志
        filter.invoke(invoker, inv);
        assertThat(listAppender.list).isEmpty();

        // 2. SUMMARY 模式 -> 仅输出摘要，不输出入参/出参
        AtengDubboProperties props = new AtengDubboProperties();
        props.getLogging().setMode(AtengDubboLoggingProperties.Mode.SUMMARY);
        DubboPropertiesHolder.set(props);

        filter.invoke(invoker, inv);
        assertThat(listAppender.list).hasSize(1);
        String msg = listAppender.list.get(0).getFormattedMessage();
        assertThat(msg).contains("OrderService").contains("createOrder").contains("outcome=success");
        assertThat(msg).doesNotContain("args=").doesNotContain("myRawPwd123");
    }

    @Test
    @DisplayName("FULL 模式深度脱敏内置与自定义敏感字段、有界截断大载荷并安全跳过二进制 byte[]")
    void testFullModeMaskingTruncationAndBinaryGuard() {
        AtengDubboProperties props = new AtengDubboProperties();
        props.getLogging().setMode(AtengDubboLoggingProperties.Mode.FULL);
        props.getLogging().setMaxPayloadLength(DataSize.ofBytes(200));
        props.getLogging().setSensitiveFields(List.of("customSecretCode"));
        DubboPropertiesHolder.set(props);

        Invoker<?> invoker = mockProviderInvoker("io.github.atengk.cloud.AuthService");
        when(invoker.invoke(any())).thenReturn(new AppResponse(Map.of(
                "status", "ok",
                "accessToken", "raw-access-token-xyz",
                "bigText", "X".repeat(500)
        )));

        RpcInvocation inv = new RpcInvocation();
        inv.setMethodName("login");
        inv.setArguments(new Object[]{
                Map.of("username", "bob", "password", "rawPwd!@#", "customSecretCode", "998877"),
                new byte[1024]
        });

        filter.invoke(invoker, inv);
        assertThat(listAppender.list).hasSize(1);
        String msg = listAppender.list.get(0).getFormattedMessage();
        assertThat(msg).contains("******");
        assertThat(msg).contains("<binary len=1024>");
        assertThat(msg).contains("...[truncated");
        assertThat(msg).doesNotContain("rawPwd!@#")
                .doesNotContain("998877")
                .doesNotContain("raw-access-token-xyz");
    }

    @Test
    @DisplayName("ON_ERROR_OR_SLOW 模式正常快速调用静默，异常或命中排除接口按规则生效")
    void testOnErrorOrSlowAndInterfaceFiltering() {
        AtengDubboProperties props = new AtengDubboProperties();
        props.getLogging().setMode(AtengDubboLoggingProperties.Mode.ON_ERROR_OR_SLOW);
        props.getLogging().setExcludeInterfaces(List.of("*.HealthService"));
        props.getSlowCall().setThreshold(Duration.ofSeconds(10));
        DubboPropertiesHolder.set(props);

        Invoker<?> okInvoker = mockProviderInvoker("io.github.atengk.cloud.OrderService");
        when(okInvoker.invoke(any())).thenReturn(new AppResponse("ok"));
        RpcInvocation okInv = new RpcInvocation();
        okInv.setMethodName("ping");
        filter.invoke(okInvoker, okInv);
        assertThat(listAppender.list).isEmpty();

        // 业务异常触发日志输出
        when(okInvoker.invoke(any())).thenReturn(new AppResponse(new BusinessException(4001, "余额不足")));
        filter.invoke(okInvoker, okInv);
        assertThat(listAppender.list).hasSize(1);
        assertThat(listAppender.list.get(0).getFormattedMessage()).contains("outcome=error").contains("errorCode=4001");

        // 命中 excludeInterfaces 即使异常也不记录
        listAppender.list.clear();
        Invoker<?> excludedInvoker = mockProviderInvoker("io.github.atengk.cloud.HealthService");
        when(excludedInvoker.invoke(any())).thenReturn(new AppResponse(new BusinessException(500, "down")));
        filter.invoke(excludedInvoker, okInv);
        assertThat(listAppender.list).isEmpty();
    }

    private Invoker<?> mockProviderInvoker(String serviceName) {
        Invoker<?> invoker = mock(Invoker.class);
        when(invoker.getUrl()).thenReturn(URL.valueOf("tri://127.0.0.1:50051/" + serviceName + "?side=provider"));
        return invoker;
    }
}
