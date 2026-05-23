package top.hxdbk.operator.operations.monitor;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

/**
 * Author: User-HuangX
 * Date: 2026-05-23 00:00
 * Purpose: Provides unified traffic monitoring metrics from OceanBase persisted data.
 */
@Service
public class TrafficMonitorService {

    private final JdbcTemplate jdbcTemplate;

    public TrafficMonitorService(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    /**
     * Author: User-HuangX
     * Date: 2026-05-23 00:00
     * Purpose: Builds a real-time traffic snapshot for current pipeline persistence status.
     */
    public TrafficSnapshotVO snapshot(int windowSeconds) {
        int safeWindowSeconds = Math.max(windowSeconds, 1);
        try {
            long totalCount = queryLong("SELECT COUNT(*) FROM test.processed_data");
            long lastMinuteCount = queryLong("SELECT COUNT(*) FROM test.processed_data WHERE processed_at >= (NOW() - INTERVAL 60 SECOND)");
            long lastFiveMinutesCount = queryLong("SELECT COUNT(*) FROM test.processed_data WHERE processed_at >= (NOW() - INTERVAL 300 SECOND)");
            long windowCount = queryLong("SELECT COUNT(*) FROM test.processed_data WHERE processed_at >= (NOW() - INTERVAL ? SECOND)", safeWindowSeconds);
            Timestamp latestProcessedAtTs = jdbcTemplate.queryForObject(
                    "SELECT MAX(processed_at) FROM test.processed_data",
                    Timestamp.class
            );
            Instant latestProcessedAt = latestProcessedAtTs == null ? null : latestProcessedAtTs.toInstant();

            List<Map<String, Object>> rows = jdbcTemplate.queryForList(
                    "SELECT source, COUNT(*) AS cnt FROM test.processed_data GROUP BY source ORDER BY cnt DESC"
            );
            Map<String, Long> sourceBreakdown = new LinkedHashMap<>();
            for (Map<String, Object> row : rows) {
                Object source = row.get("source");
                Object count = row.get("cnt");
                sourceBreakdown.put(String.valueOf(source), count == null ? 0L : ((Number) count).longValue());
            }

            double estimatedQps = windowCount / (double) safeWindowSeconds;
            return new TrafficSnapshotVO(
                    totalCount,
                    lastMinuteCount,
                    lastFiveMinutesCount,
                    safeWindowSeconds,
                    windowCount,
                    estimatedQps,
                    latestProcessedAt,
                    sourceBreakdown,
                    Instant.now()
            );
        } catch (DataAccessException exception) {
            return new TrafficSnapshotVO(0, 0, 0, safeWindowSeconds, 0, 0, null, Map.of(), Instant.now());
        }
    }

    private long queryLong(String sql, Object... args) {
        Long value = jdbcTemplate.queryForObject(sql, Long.class, args);
        return value == null ? 0L : value;
    }
}
