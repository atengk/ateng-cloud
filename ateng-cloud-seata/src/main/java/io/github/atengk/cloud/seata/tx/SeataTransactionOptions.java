package io.github.atengk.cloud.seata.tx;

import org.apache.seata.common.LockStrategyMode;
import org.apache.seata.tm.api.transaction.Propagation;
import org.springframework.lang.Nullable;
import org.springframework.util.StringUtils;

import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Objects;
import java.util.Set;

/**
 * 编程式 Seata 全局事务执行选项（不可变值对象）
 * <p>
 * 默认回滚策略为 {@code rollbackFor = {Exception.class}}，消除原生注解默认仅对
 * {@link RuntimeException}/{@link Error} 回滚而漏回滚受检异常的隐患；
 * 未显式指定的超时与锁重试参数自动回退至 {@code ateng.cloud.seata.tx/lock} 全局配置。
 * </p>
 *
 * @author Ateng
 * @since 2026-12-27
 */
public final class SeataTransactionOptions {

    public static final String DEFAULT_TX_NAME = "ateng-seata-programmatic-tx";

    private final String name;
    @Nullable
    private final Duration timeout;
    private final Propagation propagation;
    @Nullable
    private final Duration lockRetryInterval;
    @Nullable
    private final Integer lockRetryTimes;
    private final LockStrategyMode lockStrategyMode;
    private final Set<Class<? extends Throwable>> rollbackFor;
    private final Set<Class<? extends Throwable>> noRollbackFor;

    private SeataTransactionOptions(Builder builder) {
        this.name = StringUtils.hasText(builder.name) ? builder.name.trim() : DEFAULT_TX_NAME;
        this.timeout = builder.timeout;
        this.propagation = builder.propagation != null ? builder.propagation : Propagation.REQUIRED;
        this.lockRetryInterval = builder.lockRetryInterval;
        this.lockRetryTimes = builder.lockRetryTimes;
        this.lockStrategyMode = builder.lockStrategyMode != null ? builder.lockStrategyMode : LockStrategyMode.PESSIMISTIC;
        this.rollbackFor = Collections.unmodifiableSet(new LinkedHashSet<>(builder.rollbackFor));
        this.noRollbackFor = Collections.unmodifiableSet(new LinkedHashSet<>(builder.noRollbackFor));
    }

    public static SeataTransactionOptions defaults() {
        return builder().build();
    }

    public static SeataTransactionOptions named(String name) {
        return builder().name(name).build();
    }

    public static SeataTransactionOptions requiresNew(String name) {
        return builder().name(name).propagation(Propagation.REQUIRES_NEW).build();
    }

    public static Builder builder() {
        return new Builder();
    }

    public String getName() {
        return name;
    }

    @Nullable
    public Duration getTimeout() {
        return timeout;
    }

    public Propagation getPropagation() {
        return propagation;
    }

    @Nullable
    public Duration getLockRetryInterval() {
        return lockRetryInterval;
    }

    @Nullable
    public Integer getLockRetryTimes() {
        return lockRetryTimes;
    }

    public LockStrategyMode getLockStrategyMode() {
        return lockStrategyMode;
    }

    public Set<Class<? extends Throwable>> getRollbackFor() {
        return rollbackFor;
    }

    public Set<Class<? extends Throwable>> getNoRollbackFor() {
        return noRollbackFor;
    }

    /**
     * 编程式全局事务选项构造器
     */
    public static final class Builder {

        private String name = DEFAULT_TX_NAME;
        @Nullable
        private Duration timeout;
        private Propagation propagation = Propagation.REQUIRED;
        @Nullable
        private Duration lockRetryInterval;
        @Nullable
        private Integer lockRetryTimes;
        private LockStrategyMode lockStrategyMode = LockStrategyMode.PESSIMISTIC;
        private final Set<Class<? extends Throwable>> rollbackFor = new LinkedHashSet<>(Set.of(Exception.class));
        private final Set<Class<? extends Throwable>> noRollbackFor = new LinkedHashSet<>();

        private Builder() {
        }

        public Builder name(String name) {
            this.name = name;
            return this;
        }

        public Builder timeout(@Nullable Duration timeout) {
            if (timeout != null && (timeout.isZero() || timeout.isNegative() || timeout.toMillis() > Integer.MAX_VALUE)) {
                throw new IllegalArgumentException("全局事务 timeout 必须为正数且不超过 Integer.MAX_VALUE 毫秒: " + timeout);
            }
            this.timeout = timeout;
            return this;
        }

        public Builder propagation(Propagation propagation) {
            this.propagation = Objects.requireNonNull(propagation, "propagation 不能为空");
            return this;
        }

        public Builder lockRetryInterval(@Nullable Duration lockRetryInterval) {
            if (lockRetryInterval != null && (lockRetryInterval.isZero() || lockRetryInterval.isNegative()
                    || lockRetryInterval.toMillis() > Integer.MAX_VALUE)) {
                throw new IllegalArgumentException("lockRetryInterval 必须为正数且不超过 Integer.MAX_VALUE 毫秒: " + lockRetryInterval);
            }
            this.lockRetryInterval = lockRetryInterval;
            return this;
        }

        public Builder lockRetryTimes(@Nullable Integer lockRetryTimes) {
            if (lockRetryTimes != null && lockRetryTimes < 0) {
                throw new IllegalArgumentException("lockRetryTimes 必须为非负整数: " + lockRetryTimes);
            }
            this.lockRetryTimes = lockRetryTimes;
            return this;
        }

        public Builder lockStrategyMode(LockStrategyMode lockStrategyMode) {
            this.lockStrategyMode = Objects.requireNonNull(lockStrategyMode, "lockStrategyMode 不能为空");
            return this;
        }

        /**
         * 覆盖默认回滚异常列表（替换默认的 {@code Exception.class}）
         *
         * @param exceptionTypes 需要触发回滚的异常类型
         * @return 当前构造器
         */
        @SafeVarargs
        public final Builder rollbackFor(Class<? extends Throwable>... exceptionTypes) {
            this.rollbackFor.clear();
            if (exceptionTypes != null) {
                for (Class<? extends Throwable> type : exceptionTypes) {
                    if (type != null) {
                        this.rollbackFor.add(type);
                    }
                }
            }
            return this;
        }

        /**
         * 指定不触发回滚的异常类型
         *
         * @param exceptionTypes 不触发回滚的异常类型
         * @return 当前构造器
         */
        @SafeVarargs
        public final Builder noRollbackFor(Class<? extends Throwable>... exceptionTypes) {
            if (exceptionTypes != null) {
                Arrays.stream(exceptionTypes).filter(Objects::nonNull).forEach(this.noRollbackFor::add);
            }
            return this;
        }

        public SeataTransactionOptions build() {
            return new SeataTransactionOptions(this);
        }
    }
}
