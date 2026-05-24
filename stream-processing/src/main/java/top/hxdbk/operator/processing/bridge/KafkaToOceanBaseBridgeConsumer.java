package top.hxdbk.operator.processing.bridge;

import jakarta.annotation.PreDestroy;
import com.alibaba.csp.sentinel.Entry;
import com.alibaba.csp.sentinel.SphU;
import com.alibaba.csp.sentinel.slots.block.BlockException;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import top.hxdbk.operator.processing.config.StreamProcessingProperties;

@Component
public class KafkaToOceanBaseBridgeConsumer {

    private final JdbcTemplate jdbcTemplate;
    private final StreamProcessingProperties properties;
    private final Queue<String> pendingPayloads;
    private final AtomicInteger pendingCount;
    private final String insertSql;
    private final Thread flusherThread;

    public KafkaToOceanBaseBridgeConsumer(JdbcTemplate jdbcTemplate, StreamProcessingProperties properties) {
        this.jdbcTemplate = jdbcTemplate;
        this.properties = properties;
        this.pendingPayloads = new ConcurrentLinkedQueue<>();
        this.pendingCount = new AtomicInteger();
        this.insertSql = "INSERT INTO " + properties.oceanbaseTable()
                + " (payload, source, received_at, processed_at) VALUES (?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)";
        this.flusherThread = new Thread(this::flushLoop, "jdbc-flusher");
        this.flusherThread.setDaemon(true);
        this.flusherThread.start();
    }

    @KafkaListener(
            topics = "${app.processing.source-topic}",
            groupId = "${app.processing.consumer-group}",
            concurrency = "${app.processing.consumer-concurrency:1}"
    )
    public void consume(String payload) {
        Entry entry = null;
        try {
            entry = SphU.entry("stream-processing.kafka.consume");
            pendingPayloads.offer(normalizePayload(payload));
        } catch (BlockException ignored) {
            pendingPayloads.offer(normalizePayload(payload));
        } finally {
            if (entry != null) {
                entry.exit();
            }
        }
        pendingCount.incrementAndGet();
    }

    @PreDestroy
    public void shutdown() {
        flusherThread.interrupt();
        try {
            flusherThread.join(5000);
        } catch (InterruptedException ignored) {
        }
        drainAll();
    }

    private void flushLoop() {
        while (!Thread.currentThread().isInterrupted()) {
            try {
                Thread.sleep(properties.jdbcFlushIntervalMs());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
            if (pendingCount.get() > 0) {
                try {
                    drainAll();
                } catch (Exception exception) {
                    System.err.println("jdbc-flusher batch failed: " + exception.getMessage());
                }
            }
        }
    }

    private synchronized void drainAll() {
        int batchSize = Math.max(properties.jdbcBatchSize(), 1);
        while (true) {
            List<String> batch = new ArrayList<>(batchSize);
            for (int i = 0; i < batchSize; i++) {
                String item = pendingPayloads.poll();
                if (item == null) break;
                batch.add(item);
            }
            if (batch.isEmpty()) break;
            pendingCount.addAndGet(-batch.size());
            try {
                Entry entry = null;
                try {
                    entry = SphU.entry("stream-processing.jdbc.batch");
                    jdbcTemplate.batchUpdate(insertSql, batch, batch.size(),
                            (ps, item) -> {
                                ps.setString(1, item);
                                ps.setString(2, "kafka");
                            });
                } catch (BlockException ignored) {
                    jdbcTemplate.batchUpdate(insertSql, batch, batch.size(),
                            (ps, item) -> {
                                ps.setString(1, item);
                                ps.setString(2, "kafka");
                            });
                } finally {
                    if (entry != null) {
                        entry.exit();
                    }
                }
            } catch (DataAccessException batchException) {
                for (String item : batch) {
                    try {
                        jdbcTemplate.update(insertSql, item, "kafka");
                    } catch (DataAccessException singleException) {
                        System.err.println("drop oversized payload, length=" + item.length());
                    }
                }
            }
        }
    }

    private String normalizePayload(String payload) {
        String normalized = payload == null ? "" : payload;
        int maxLength = Math.max(properties.payloadMaxLength(), 1);
        if (normalized.length() <= maxLength) {
            return normalized;
        }
        return normalized.substring(0, maxLength);
    }
}
