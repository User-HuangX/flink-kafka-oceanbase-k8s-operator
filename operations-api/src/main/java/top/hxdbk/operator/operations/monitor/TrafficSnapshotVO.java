package top.hxdbk.operator.operations.monitor;

import java.time.Instant;
import java.util.Map;

/**
 * Author: User-HuangX
 * Date: 2026-05-23 00:00
 * Purpose: Encapsulates current traffic and persistence monitoring snapshot.
 */
public record TrafficSnapshotVO(
        long totalCount,
        long lastMinuteCount,
        long lastFiveMinutesCount,
        int windowSeconds,
        long windowCount,
        double estimatedQps,
        Instant latestProcessedAt,
        Map<String, Long> sourceBreakdown,
        Instant observedAt
) {
}
