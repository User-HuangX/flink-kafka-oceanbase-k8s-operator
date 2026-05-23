package top.hxdbk.operator.processing.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "app.processing")
public record StreamProcessingProperties(
        String bootstrapServers,
        String sourceTopic,
        String consumerGroup,
        int parallelism,
        String oceanbaseUrl,
        String oceanbaseUsername,
        String oceanbasePassword,
        String oceanbaseTable
) {
}
