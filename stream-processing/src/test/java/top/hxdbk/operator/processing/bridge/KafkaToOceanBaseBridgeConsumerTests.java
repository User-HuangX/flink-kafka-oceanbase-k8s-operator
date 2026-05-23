package top.hxdbk.operator.processing.bridge;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.ArgumentMatchers;
import org.mockito.Mockito;
import org.springframework.jdbc.core.JdbcTemplate;
import top.hxdbk.operator.processing.config.StreamProcessingProperties;

class KafkaToOceanBaseBridgeConsumerTests {

    @Test
    void shouldConsumeWithoutBlocking() {
        JdbcTemplate jdbcTemplate = Mockito.mock(JdbcTemplate.class);
        StreamProcessingProperties properties = new StreamProcessingProperties(
                false, "localhost:9092", "remote-raw-data", "stream-processor",
                8, "jdbc:mysql://localhost:2881/test", "root", "",
                "processed_data", 65535, 3, 10000
        );
        KafkaToOceanBaseBridgeConsumer consumer = new KafkaToOceanBaseBridgeConsumer(jdbcTemplate, properties);
        consumer.consume("p1");
        consumer.consume("p2");
        consumer.consume("p3");
        Mockito.verify(jdbcTemplate, Mockito.never()).batchUpdate(
                ArgumentMatchers.anyString(), ArgumentMatchers.anyList(),
                ArgumentMatchers.anyInt(), ArgumentMatchers.any()
        );
        consumer.shutdown();
        Mockito.verify(jdbcTemplate, Mockito.times(1)).batchUpdate(
                ArgumentMatchers.anyString(), ArgumentMatchers.anyList(),
                ArgumentMatchers.eq(3), ArgumentMatchers.any()
        );
    }

    @Test
    void shouldFlushMultipleBatchesOnShutdown() {
        JdbcTemplate jdbcTemplate = Mockito.mock(JdbcTemplate.class);
        StreamProcessingProperties properties = new StreamProcessingProperties(
                false, "localhost:9092", "remote-raw-data", "stream-processor",
                8, "jdbc:mysql://localhost:2881/test", "root", "",
                "processed_data", 65535, 2, 10000
        );
        KafkaToOceanBaseBridgeConsumer consumer = new KafkaToOceanBaseBridgeConsumer(jdbcTemplate, properties);
        consumer.consume("p1");
        consumer.consume("p2");
        consumer.consume("p3");
        consumer.shutdown();
        Mockito.verify(jdbcTemplate, Mockito.atLeastOnce()).batchUpdate(
                ArgumentMatchers.anyString(), ArgumentMatchers.anyList(),
                ArgumentMatchers.anyInt(), ArgumentMatchers.any()
        );
    }

    @Test
    void shouldTruncateOversizedPayloadBeforePersist() {
        JdbcTemplate jdbcTemplate = Mockito.mock(JdbcTemplate.class);
        StreamProcessingProperties properties = new StreamProcessingProperties(
                false, "localhost:9092", "remote-raw-data", "stream-processor",
                8, "jdbc:mysql://localhost:2881/test", "root", "",
                "processed_data", 5, 1, 10000
        );
        KafkaToOceanBaseBridgeConsumer consumer = new KafkaToOceanBaseBridgeConsumer(jdbcTemplate, properties);
        consumer.consume("1234567890");
        consumer.shutdown();

        ArgumentCaptor<java.util.List> listCaptor = ArgumentCaptor.forClass(java.util.List.class);
        Mockito.verify(jdbcTemplate, Mockito.times(1)).batchUpdate(
                ArgumentMatchers.anyString(), listCaptor.capture(),
                ArgumentMatchers.eq(1), ArgumentMatchers.any()
        );
        Object persisted = listCaptor.getValue().get(0);
        org.junit.jupiter.api.Assertions.assertEquals("12345", persisted);
    }
}
