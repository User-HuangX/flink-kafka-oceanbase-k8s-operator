package top.hxdbk.operator.processing.bridge;

import jakarta.annotation.PreDestroy;
import java.util.ArrayList;
import java.util.List;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import top.hxdbk.operator.processing.config.StreamProcessingProperties;

/**
 * Author: User-HuangX
 * Date: 2026-05-23 00:00
 * Purpose: Bridges Kafka source messages to OceanBase persistence for end-to-end verification.
 */
@Component
public class KafkaToOceanBaseBridgeConsumer {

    private final JdbcTemplate jdbcTemplate;
    private final StreamProcessingProperties properties;
    private final List<String> pendingPayloads;
    private final String insertSql;

    public KafkaToOceanBaseBridgeConsumer(JdbcTemplate jdbcTemplate, StreamProcessingProperties properties) {
        this.jdbcTemplate = jdbcTemplate;
        this.properties = properties;
        this.pendingPayloads = new ArrayList<>(Math.max(properties.jdbcBatchSize(), 1));
        this.insertSql = "INSERT INTO " + properties.oceanbaseTable()
                + " (payload, source, received_at, processed_at) VALUES (?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)";
    }

    @KafkaListener(topics = "${app.processing.source-topic}", groupId = "${app.processing.consumer-group}")
    public synchronized void consume(String payload) {
        pendingPayloads.add(payload);
        if (pendingPayloads.size() >= Math.max(properties.jdbcBatchSize(), 1)) {
            flushLocked();
        }
    }

    @Scheduled(fixedDelayString = "${app.processing.jdbc-flush-interval-ms:1000}")
    public synchronized void flushByInterval() {
        flushLocked();
    }

    @PreDestroy
    public synchronized void flushOnShutdown() {
        flushLocked();
    }

    private void flushLocked() {
        if (pendingPayloads.isEmpty()) {
            return;
        }
        List<String> batch = new ArrayList<>(pendingPayloads);
        pendingPayloads.clear();
        jdbcTemplate.batchUpdate(insertSql, batch, batch.size(),
                (ps, item) -> {
                    ps.setString(1, item);
                    ps.setString(2, "kafka");
                });
    }
}
