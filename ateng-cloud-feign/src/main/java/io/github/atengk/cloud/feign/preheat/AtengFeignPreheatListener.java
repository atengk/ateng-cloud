package io.github.atengk.cloud.feign.preheat;

import feign.Client;
import io.github.atengk.cloud.feign.properties.AtengFeignProperties;
import io.github.atengk.cloud.feign.support.FeignTargetSupport;
import org.apache.hc.client5.http.io.HttpClientConnectionManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.cloud.openfeign.FeignClient;
import org.springframework.cloud.openfeign.FeignClientFactory;
import org.springframework.cloud.openfeign.FeignClientSpecification;
import org.springframework.context.ApplicationContext;
import org.springframework.lang.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Feign 客户端启动期饥饿预热监听器
 * <p>
 * 在 Spring Boot 单例 Bean 全部初始化完成后，静默预热底层 HC5 连接池、指定或全量 FeignClient 子容器及动态代理 Bean，
 * 并留存每客户端预热状态与耗时快照供 {@code /actuator/feignClients} 诊断端点自省，彻底消除滚动发布首调冷启动尖刺。
 * </p>
 *
 * @author Ateng
 * @since 2026-10-28
 */
public class AtengFeignPreheatListener implements SmartInitializingSingleton {

    private static final Logger log = LoggerFactory.getLogger(AtengFeignPreheatListener.class);

    private final ApplicationContext applicationContext;
    private final AtengFeignProperties properties;

    private volatile boolean preheated = false;
    private volatile int preheatedCount = 0;
    private volatile long totalElapsedMs = 0L;
    private volatile List<PreheatRecord> records = Collections.emptyList();

    public AtengFeignPreheatListener(ApplicationContext applicationContext, AtengFeignProperties properties) {
        this.applicationContext = applicationContext;
        this.properties = properties;
    }

    @Override
    public void afterSingletonsInstantiated() {
        if (properties.getPreheat() == null || !properties.getPreheat().isEnabled()) {
            return;
        }

        long start = System.currentTimeMillis();
        int count = 0;
        List<PreheatRecord> collectedRecords = new ArrayList<>();

        // 1. 强类型受管探测预热底层通信传输客户端与 HC5 连接池管理器
        try {
            applicationContext.getBeanProvider(HttpClientConnectionManager.class)
                    .ifAvailable(cm -> log.debug("HC5 连接池管理器预热就绪: {}", cm.getClass().getSimpleName()));
            applicationContext.getBeanProvider(Client.class)
                    .ifAvailable(client -> log.debug("Feign 底层通信客户端预热就绪: {}", client.getClass().getSimpleName()));
        } catch (Exception e) {
            log.debug("Feign 底层传输客户端预热提示: {}", e.getMessage());
        }

        // 2. 预热指定的或已注册的 FeignClient 子容器与动态代理 Bean
        FeignClientFactory feignClientFactory = applicationContext.getBeanProvider(FeignClientFactory.class).getIfAvailable();
        List<String> targetClients = properties.getPreheat().getClients();

        if (targetClients != null && !targetClients.isEmpty() && feignClientFactory != null) {
            Set<String> targetSet = new LinkedHashSet<>();
            for (String clientName : targetClients) {
                if (clientName != null && !clientName.isBlank()) {
                    targetSet.add(clientName.trim());
                }
            }
            for (String clientName : targetSet) {
                PreheatRecord record = preheatClient(feignClientFactory, clientName);
                collectedRecords.add(record);
                if (record.success()) {
                    count++;
                }
            }
            // 同步触达命中目标清单的 @FeignClient 代理 Bean，确保不仅子容器就绪，JDK 代理也完成初始化
            touchMatchingFeignClientBeans(targetSet);
        } else if (feignClientFactory != null) {
            // 若未显式指定 clients 列表，通过多种机制汇聚所有注册的 FeignClient 名称
            Set<String> allClientNames = new LinkedHashSet<>();

            if (feignClientFactory.getConfigurations() != null) {
                allClientNames.addAll(feignClientFactory.getConfigurations().keySet());
            }

            Map<String, FeignClientSpecification> specs = applicationContext.getBeansOfType(FeignClientSpecification.class);
            for (FeignClientSpecification spec : specs.values()) {
                if (spec.getName() != null && !spec.getName().isBlank() && !spec.getName().startsWith("default.")) {
                    allClientNames.add(spec.getName());
                }
            }

            for (String clientName : allClientNames) {
                if ("default".equals(clientName)) {
                    continue;
                }
                PreheatRecord record = preheatClient(feignClientFactory, clientName);
                collectedRecords.add(record);
                if (record.success()) {
                    count++;
                }
            }

            // 自动触达上下文中扫描到的全部 @FeignClient 实例代理 Bean
            touchMatchingFeignClientBeans(null);
        }

        long elapsed = System.currentTimeMillis() - start;
        this.records = Collections.unmodifiableList(collectedRecords);
        this.preheatedCount = count;
        this.totalElapsedMs = elapsed;
        this.preheated = true;

        log.info("Feign 启动期饥饿预热完成: 共预热 {} 个客户端，耗时 {} ms", count, elapsed);
    }

    private void touchMatchingFeignClientBeans(@Nullable Set<String> targetFilter) {
        String[] feignClientBeanNames = applicationContext.getBeanNamesForAnnotation(FeignClient.class);
        for (String beanName : feignClientBeanNames) {
            try {
                if (targetFilter != null && !matchesTargetClient(beanName, targetFilter)) {
                    continue;
                }
                applicationContext.getBean(beanName);
                log.debug("Feign 客户端 Bean [{}] 动态代理预热就绪", beanName);
            } catch (Exception e) {
                log.warn("Feign 客户端 Bean [{}] 预热失败: {}", beanName, e.getMessage());
            }
        }
    }

    private boolean matchesTargetClient(String beanName, Set<String> targetFilter) {
        if (targetFilter.contains(beanName)) {
            return true;
        }
        Class<?> beanType = applicationContext.getType(beanName, false);
        if (beanType == null) {
            return false;
        }
        List<String> candidates = FeignTargetSupport.resolveCandidateNames(beanType, null, null);
        for (String candidate : candidates) {
            if (targetFilter.contains(candidate)) {
                return true;
            }
        }
        return false;
    }

    private PreheatRecord preheatClient(FeignClientFactory factory, String clientName) {
        long t0 = System.currentTimeMillis();
        if (factory == null || clientName == null || clientName.isBlank() || "default".equals(clientName)) {
            return new PreheatRecord(clientName != null ? clientName : "unknown", false, 0L, "invalid-client-name");
        }
        try {
            factory.getInstance(clientName, feign.Feign.Builder.class);
            long elapsed = System.currentTimeMillis() - t0;
            log.info("Feign 客户端 [{}] 子容器饥饿预热就绪 ({} ms)", clientName, elapsed);
            return new PreheatRecord(clientName, true, elapsed, null);
        } catch (Exception e) {
            long elapsed = System.currentTimeMillis() - t0;
            log.warn("Feign 客户端 [{}] 预热失败 ({} ms): {}", clientName, elapsed, e.getMessage());
            return new PreheatRecord(clientName, false, elapsed, e.getMessage());
        }
    }

    public boolean isPreheated() {
        return preheated;
    }

    public int getPreheatedCount() {
        return preheatedCount;
    }

    public long getTotalElapsedMs() {
        return totalElapsedMs;
    }

    public List<PreheatRecord> getRecords() {
        return records;
    }

    /**
     * 单客户端启动期预热结果快照
     *
     * @param clientName 客户端标识
     * @param success    是否预热成功
     * @param durationMs 预热耗时（毫秒）
     * @param error      失败原因（成功时为 {@code null}）
     */
    public record PreheatRecord(String clientName, boolean success, long durationMs, @Nullable String error) {
    }
}
