package top.hxdbk.operator.processing.config;

import java.io.Serializable;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "app.processing")
public record StreamProcessingProperties(
        boolean flinkEnabled,
        String bootstrapServers,
        String sourceTopic,
        String consumerGroup,
        int parallelism,
        String oceanbaseUrl,
        String oceanbaseUsername,
        String oceanbasePassword,
        String oceanbaseTable,
        int payloadMaxLength,
        int jdbcBatchSize,
        long jdbcFlushIntervalMs,
        long snowflakeWorkerId,
        long snowflakeDatacenterId
) implements Serializable {
}
