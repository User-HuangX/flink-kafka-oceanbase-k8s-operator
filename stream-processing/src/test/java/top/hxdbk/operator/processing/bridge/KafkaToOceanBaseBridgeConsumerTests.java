package top.hxdbk.operator.processing.bridge;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;
import org.mockito.Mockito;
import org.springframework.jdbc.core.JdbcTemplate;
import top.hxdbk.operator.processing.config.StreamProcessingProperties;

class KafkaToOceanBaseBridgeConsumerTests {

    @Test
    void shouldFlushWhenBatchSizeReached() {
        JdbcTemplate jdbcTemplate = Mockito.mock(JdbcTemplate.class);
        StreamProcessingProperties properties = new StreamProcessingProperties(
                false,
                "localhost:9092",
                "remote-raw-data",
                "stream-processor",
                8,
                "jdbc:mysql://localhost:2881/test",
                "root",
                "",
                "processed_data",
                3,
                1000
        );
        KafkaToOceanBaseBridgeConsumer consumer = new KafkaToOceanBaseBridgeConsumer(jdbcTemplate, properties);

        consumer.consume("p1");
        consumer.consume("p2");
        Mockito.verify(jdbcTemplate, Mockito.never()).batchUpdate(
                ArgumentMatchers.anyString(),
                ArgumentMatchers.anyList(),
                ArgumentMatchers.anyInt(),
                ArgumentMatchers.any()
        );

        consumer.consume("p3");

        Mockito.verify(jdbcTemplate, Mockito.times(1)).batchUpdate(
                ArgumentMatchers.anyString(),
                ArgumentMatchers.anyList(),
                ArgumentMatchers.eq(3),
                ArgumentMatchers.any()
        );
    }

    @Test
    void shouldFlushRemainingMessagesByInterval() {
        JdbcTemplate jdbcTemplate = Mockito.mock(JdbcTemplate.class);
        StreamProcessingProperties properties = new StreamProcessingProperties(
                false,
                "localhost:9092",
                "remote-raw-data",
                "stream-processor",
                8,
                "jdbc:mysql://localhost:2881/test",
                "root",
                "",
                "processed_data",
                10,
                1000
        );
        KafkaToOceanBaseBridgeConsumer consumer = new KafkaToOceanBaseBridgeConsumer(jdbcTemplate, properties);

        consumer.consume("p1");
        consumer.consume("p2");
        consumer.flushByInterval();

        Mockito.verify(jdbcTemplate, Mockito.times(1)).batchUpdate(
                ArgumentMatchers.anyString(),
                ArgumentMatchers.anyList(),
                ArgumentMatchers.eq(2),
                ArgumentMatchers.any()
        );
    }
}
