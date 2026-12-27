package io.github.atengk.cloud.sample.sentinel.model.governance;

import java.util.Map;

/**
 * Sentinel 治理与遥测全景摘要 VO
 *
 * @author Ateng
 * @since 2026-12-27
 */
public record GovernanceSummaryVO(
        int trackedOriginCount,
        long originOverflowCount,
        int openCircuitBreakers,
        int halfOpenCircuitBreakers,
        boolean micrometerBound,
        Map<String, Long> telemetryCounters
) {
}
