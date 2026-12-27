package io.github.atengk.cloud.gateway.provider;

import cn.dev33.satoken.SaManager;
import cn.dev33.satoken.dao.SaTokenDao;
import cn.dev33.satoken.dao.auto.SaTokenDaoByObjectFollowString;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.atengk.boot.core.code.CommonResultCode;
import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.boot.core.util.JsonUtil;
import io.github.atengk.cloud.gateway.model.GatewayWsTicketPrincipal;
import io.github.atengk.cloud.gateway.properties.AtengGatewaySecurityProperties;
import io.github.atengk.cloud.gateway.spi.ReactiveGatewayWsTicketResolver;
import io.github.atengk.cloud.gateway.support.GatewayWsTicketSupport;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.util.StringUtils;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.util.concurrent.locks.ReentrantLock;

/**
 * 基于 {@link SaTokenDao} 的无 Redis 单机/离线兜底 WebSocket 短票据核销解析器
 *
 * <p>当容器完全未装配 Redis 模板时激活，通过 64 分段 {@link ReentrantLock} 保证单机并发环境下
 * 读取与删除的原子性，同时杜绝 JDK 21+ 虚拟线程 Carrier Pinning。</p>
 *
 * @author Ateng
 * @since 2026-12-10
 */
public class SaTokenDaoReactiveGatewayWsTicketResolver implements ReactiveGatewayWsTicketResolver {

    private static final Logger log = LoggerFactory.getLogger(SaTokenDaoReactiveGatewayWsTicketResolver.class);

    private static final int CONSUME_LOCK_STRIPES = 64;
    private static final ReentrantLock[] CONSUME_LOCKS = new ReentrantLock[CONSUME_LOCK_STRIPES];

    static {
        for (int i = 0; i < CONSUME_LOCK_STRIPES; i++) {
            CONSUME_LOCKS[i] = new ReentrantLock();
        }
    }

    private final AtengGatewaySecurityProperties securityProperties;
    private final ObjectMapper objectMapper;

    public SaTokenDaoReactiveGatewayWsTicketResolver(AtengGatewaySecurityProperties securityProperties,
                                                     ObjectMapper objectMapper) {
        this.securityProperties = securityProperties != null ? securityProperties : new AtengGatewaySecurityProperties();
        this.objectMapper = objectMapper != null ? objectMapper : JsonUtil.getObjectMapper();
    }

    @Override
    public Mono<GatewayWsTicketPrincipal> resolveAndConsume(ServerWebExchange exchange, String ticket, String loginType) {
        String storeKey = GatewayWsTicketSupport.buildStoreKey(ticket, securityProperties);
        if (!StringUtils.hasText(storeKey)) {
            return Mono.empty();
        }
        boolean compositeEnabled = securityProperties.isCompositeLoginIdEnabled();
        String compositeDelimiter = securityProperties.getCompositeLoginIdDelimiter();

        return Mono.fromCallable(() -> {
                    SaTokenDao dao = resolveDaoSafely();
                    if (dao == null) {
                        return null;
                    }
                    ReentrantLock lock = CONSUME_LOCKS[Math.floorMod(storeKey.hashCode(), CONSUME_LOCK_STRIPES)];
                    lock.lock();
                    try {
                        if (dao instanceof SaTokenDaoByObjectFollowString) {
                            String rawStored = dao.get(storeKey);
                            if (!StringUtils.hasText(rawStored)) {
                                return null;
                            }
                            dao.delete(storeKey);
                            return GatewayWsTicketSupport.parseRawPayload(
                                    rawStored, objectMapper, compositeEnabled, compositeDelimiter);
                        }

                        Object rawObj = dao.getObject(storeKey);
                        if (rawObj != null) {
                            dao.deleteObject(storeKey);
                            return GatewayWsTicketSupport.parseObjectPayload(
                                    rawObj, objectMapper, compositeEnabled, compositeDelimiter);
                        }

                        String rawStr = dao.get(storeKey);
                        if (!StringUtils.hasText(rawStr)) {
                            return null;
                        }
                        dao.delete(storeKey);
                        return GatewayWsTicketSupport.parseRawPayload(
                                rawStr, objectMapper, compositeEnabled, compositeDelimiter);
                    } finally {
                        if (lock.isHeldByCurrentThread()) {
                            lock.unlock();
                        }
                    }
                })
                .subscribeOn(Schedulers.boundedElastic())
                .timeout(GatewayWsTicketSupport.resolveOperationTimeout(securityProperties))
                .flatMap(principal -> principal != null ? Mono.just(principal) : Mono.empty())
                .onErrorMap(ex -> !(ex instanceof BusinessException), ex -> {
                    log.error("[GatewayWsTicket] SaTokenDao 兜底核销 WS 短票据异常: key={}",
                            GatewayWsTicketSupport.maskStoreKey(storeKey), ex);
                    return new BusinessException(CommonResultCode.SERVICE_UNAVAILABLE, "票据校验存储服务暂不可用", ex);
                });
    }

    private static SaTokenDao resolveDaoSafely() {
        try {
            return SaManager.getSaTokenDao();
        } catch (Exception ex) {
            return null;
        }
    }
}
