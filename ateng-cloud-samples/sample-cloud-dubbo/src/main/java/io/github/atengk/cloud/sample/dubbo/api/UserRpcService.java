package io.github.atengk.cloud.sample.dubbo.api;

import io.github.atengk.boot.core.model.Result;
import io.github.atengk.cloud.sample.dubbo.model.UserCreateRequest;
import io.github.atengk.cloud.sample.dubbo.model.UserLogStreamRequest;
import io.github.atengk.cloud.sample.dubbo.model.UserLogVO;
import io.github.atengk.cloud.sample.dubbo.model.UserVO;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import org.apache.dubbo.common.stream.StreamObserver;

import java.util.List;
import java.util.Optional;

/**
 * 用户 RPC 服务契约接口
 *
 * @author Ateng
 * @since 2026-10-28
 */
public interface UserRpcService {

    /**
     * 健康探活 ping 方法
     *
     * @param message 探活入参
     * @return 响应消息
     */
    String ping(String message);

    /**
     * 依据 ID 查询用户信息（原生 POJO 强类型返回契约）
     *
     * @param id 用户主键
     * @return 用户详情对象
     */
    UserVO getUserById(Long id);

    /**
     * 依据 ID 查询用户信息（显式包装 Result 强契约返回）
     *
     * @param id 用户主键
     * @return 封装的 Result 统一契约
     */
    Result<UserVO> getUserResult(Long id);

    /**
     * 返回业务失败状态的 Result（验证消费端 DubboContractAssertFilter 自动拦截并抛出 BusinessException）
     *
     * @param id 用户主键
     * @return 失败的业务结果
     */
    Result<UserVO> getFailedResult(Long id);

    /**
     * 服务端直接抛出受管 BusinessException 异常（验证因果保真白名单放行）
     */
    void throwBusinessException();

    /**
     * 服务端抛出未受检非 JDK 自定义底层异常（验证异常转译为标准 BusinessException 并防御反序列化崩溃）
     */
    void throwCustomException();

    /**
     * 获取服务端当前线程绑定的上下文镜像（验证四维上下文与流量染色透传及服务端线程确定性清理）
     *
     * @return 服务端线程上下文快照
     */
    java.util.Map<String, String> getProviderContext();

    /**
     * 创建用户（验证 JSR-303 参数校验拦截与结构化转译为标准 BusinessException）
     *
     * @param request 创建用户入参
     * @return 用户详情
     */
    UserVO createUser(@Valid UserCreateRequest request);

    /**
     * 模拟服务端线程池过载拒绝异常抛出（验证过载保护过滤器转译）
     */
    void simulateOverload();

    /**
     * Triple Server Stream 服务端流式推送用户审计日志
     *
     * @param request 查询请求
     * @param responseObserver 响应流观察者
     */
    void streamUserLogs(UserLogStreamRequest request, StreamObserver<UserLogVO> responseObserver);

    /**
     * 模拟 Server Stream 异常中断流式推送
     *
     * @param request 查询请求
     * @param responseObserver 响应流观察者
     */
    void streamErrorLogs(UserLogStreamRequest request, StreamObserver<UserLogVO> responseObserver);

    /**
     * 发送大载荷数据（验证报文载荷硬防爆上限）
     *
     * @param data 报文内容
     * @return 接收到的报文长度
     */
    int echoPayload(String data);

    /**
     * 模拟对端直接返回 null 的 Result 空壳契约（验证 DubboContractAssertFilter assertNonNullResult 防御）
     *
     * @param id 用户主键
     * @return 始终返回 null 以触发空壳断言
     */
    Result<UserVO> getNullResult(Long id);

    /**
     * 模拟耗时调用（用于验证消费端超时 RpcException 转译与 mock 降级协同）
     *
     * @param sleepMillis 模拟睡眠毫秒数
     * @return 响应标识
     */
    String slowEcho(long sleepMillis);

    /**
     * 批量创建用户（集合入参契约，验证 DubboValidationFilter 对 List/ValidList 的元素级联校验）
     *
     * @param requests 批量创建用户请求集合
     * @return 批量创建的用户视图列表
     */
    List<UserVO> batchCreateUsers(List<UserCreateRequest> requests);

    /**
     * 批量创建用户（对象数组入参契约，验证 DubboValidationFilter 对 Object[] 数组的元素级联校验）
     *
     * @param requests 批量创建用户请求数组
     * @return 批量创建的用户视图列表
     */
    List<UserVO> batchCreateUsersArray(UserCreateRequest[] requests);

    /**
     * 按标量参数查询账户信息（验证单引擎 Jakarta Validation 3.0 对方法签名标量注解 @NotNull/@Min/@NotBlank 的零 Javassist 校验）
     *
     * @param accountId 账户主键（必须大于 0）
     * @param bizCode   业务编码（不可为空白）
     * @return 账户摘要标识
     */
    String findAccountByScalar(
            @NotNull(message = "账号ID不能为空") @Min(value = 1, message = "账号ID必须大于0") Long accountId,
            @NotBlank(message = "业务编码不能为空") String bizCode);

    /**
     * 查询可选用户信息（当 id &lt;= 0 时刻意返回 {@code null}，验证消费端 {@code DubboContractAssertFilter}
     * 自动将其归一化为 {@link Optional#empty()} 防空指针）
     *
     * @param id 用户主键
     * @return 用户 Optional 视图
     */
    Optional<UserVO> findOptionalUser(Long id);
}

