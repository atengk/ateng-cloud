package io.github.atengk.cloud.seata.exception;

import io.github.atengk.boot.core.code.CommonResultCode;
import io.github.atengk.boot.core.exception.BusinessException;
import io.github.atengk.cloud.seata.code.SeataResultCode;
import org.apache.seata.common.exception.FrameworkErrorCode;
import org.apache.seata.common.exception.FrameworkException;
import org.apache.seata.core.exception.TransactionException;
import org.apache.seata.core.exception.TransactionExceptionCode;
import org.apache.seata.integration.tx.api.fence.exception.CommonFenceException;
import org.apache.seata.rm.datasource.exec.LockConflictException;
import org.apache.seata.rm.datasource.exec.LockWaitTimeoutException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.lang.reflect.Constructor;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Seata 底层驱动异常全谱系因果转译器单元测试
 *
 * @author Ateng
 * @since 2026-10-29
 */
@DisplayName("SeataExceptionTranslator 异常因果转译单测")
class SeataExceptionTranslatorTest {

    @Test
    @DisplayName("BusinessException 原样放行并保留原始错误码")
    void shouldPassThroughBusinessException() {
        BusinessException origin = new BusinessException(CommonResultCode.BAD_REQUEST, "余额不足");
        assertThat(SeataExceptionTranslator.translate(origin)).isSameAs(origin);
    }

    @Test
    @DisplayName("LockConflictException 与 LockWaitTimeoutException 转译为 5102 并保留因果链")
    void shouldTranslateLockExceptions() {
        LockConflictException conflict = new LockConflictException("get global lock fail");
        RuntimeException translatedConflict = SeataExceptionTranslator.translate(new RuntimeException("wrap", conflict));
        assertThat(translatedConflict).isInstanceOf(BusinessException.class);
        assertThat(((BusinessException) translatedConflict).getCode()).isEqualTo(SeataResultCode.SEATA_LOCK_CONFLICT.getCode());
        assertThat(translatedConflict.getCause()).isNotNull();

        LockWaitTimeoutException timeout = new LockWaitTimeoutException(new RuntimeException("lock wait timeout"));
        RuntimeException translatedTimeout = SeataExceptionTranslator.translate(timeout);
        assertThat(translatedTimeout).isInstanceOf(BusinessException.class);
        assertThat(((BusinessException) translatedTimeout).getCode()).isEqualTo(SeataResultCode.SEATA_LOCK_CONFLICT.getCode());
    }

    @Test
    @DisplayName("TransactionTimeout / CommitHeuristic / BeginFailed 分别映射 5106 / 5108 / 5103")
    void shouldTranslateTransactionExceptionCodesAccurately() {
        RuntimeException timeout = SeataExceptionTranslator.translate(
                new TransactionException(TransactionExceptionCode.TransactionTimeout, "tx timeout"));
        assertThat(((BusinessException) timeout).getCode()).isEqualTo(SeataResultCode.SEATA_TRANSACTION_TIMEOUT.getCode());

        RuntimeException twoPhase = SeataExceptionTranslator.translate(
                new TransactionException(TransactionExceptionCode.CommitHeuristic, "heuristic commit"));
        assertThat(((BusinessException) twoPhase).getCode()).isEqualTo(SeataResultCode.SEATA_TWO_PHASE_FAILED.getCode());

        RuntimeException tcDown = SeataExceptionTranslator.translate(
                new TransactionException(TransactionExceptionCode.BeginFailed, "tc unreachable"));
        assertThat(((BusinessException) tcDown).getCode()).isEqualTo(SeataResultCode.SEATA_TC_UNAVAILABLE.getCode());
    }

    @Test
    @DisplayName("SQLUndoDirtyException 转译为 5107 脏写回滚失败异常")
    void shouldTranslateSqlUndoDirtyException() throws Exception {
        Class<?> dirtyClass = Class.forName("org.apache.seata.rm.datasource.undo.SQLUndoDirtyException");
        Constructor<?> ctor = dirtyClass.getDeclaredConstructor(String.class);
        ctor.setAccessible(true);
        Throwable dirtyEx = (Throwable) ctor.newInstance("after image check failed");

        RuntimeException translated = SeataExceptionTranslator.translate(new RuntimeException("rollback fail", dirtyEx));
        assertThat(translated).isInstanceOf(BusinessException.class);
        assertThat(((BusinessException) translated).getCode())
                .isEqualTo(SeataResultCode.SEATA_DIRTY_WRITE_ROLLBACK_FAILED.getCode());
    }

    @Test
    @DisplayName("FrameworkException 网络类与 CommonFenceException 分别精确映射")
    void shouldTranslateFrameworkAndCommonFenceExceptions() {
        FrameworkException netErr = new FrameworkException(FrameworkErrorCode.NoAvailableService);
        RuntimeException translatedNet = SeataExceptionTranslator.translate(netErr);
        assertThat(((BusinessException) translatedNet).getCode()).isEqualTo(SeataResultCode.SEATA_TC_UNAVAILABLE.getCode());

        CommonFenceException dupFence = new CommonFenceException(FrameworkErrorCode.DuplicateKeyException);
        RuntimeException translatedDup = SeataExceptionTranslator.translate(dupFence);
        assertThat(((BusinessException) translatedDup).getCode()).isEqualTo(SeataResultCode.TCC_FENCE_SUSPENDED.getCode());

        CommonFenceException notExists = new CommonFenceException(FrameworkErrorCode.RecordNotExists);
        RuntimeException translatedNotExists = SeataExceptionTranslator.translate(notExists);
        assertThat(((BusinessException) translatedNotExists).getCode()).isEqualTo(SeataResultCode.TCC_FENCE_RECORD_NOT_EXISTS.getCode());
    }

    @Test
    @DisplayName("受检异常包装为 5101 且因果链存在循环引用时不死循环")
    void shouldHandleCheckedExceptionAndCyclicCauseChain() {
        RuntimeException translatedChecked = SeataExceptionTranslator.translate(new IOException("disk io error"));
        assertThat(translatedChecked).isInstanceOf(BusinessException.class);
        assertThat(((BusinessException) translatedChecked).getCode())
                .isEqualTo(SeataResultCode.SEATA_TRANSACTION_FAILED.getCode());

        RuntimeException a = new RuntimeException("a");
        RuntimeException b = new RuntimeException("b", a);
        a.initCause(b);
        assertThat(SeataExceptionTranslator.translate(a)).isSameAs(a);
    }
}
