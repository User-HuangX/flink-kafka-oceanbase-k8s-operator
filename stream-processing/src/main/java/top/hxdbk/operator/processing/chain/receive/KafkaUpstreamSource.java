package top.hxdbk.operator.processing.chain.receive;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.springframework.stereotype.Component;
import top.hxdbk.operator.processing.config.StreamProcessingProperties;

/**
 * Author: User-HuangX
 * Date: 2026-05-23 00:00
 * Purpose: Default upstream source implementation based on Kafka.
 */
@Component
public class KafkaUpstreamSource extends AbstractUpstreamSource {

    private final StreamProcessingProperties properties;

    public KafkaUpstreamSource(StreamProcessingProperties properties) {
        this.properties = properties;
    }

    @Override
    public DataStreamSource<String> receive(StreamExecutionEnvironment environment) {
        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(properties.bootstrapServers())
                .setTopics(properties.sourceTopic())
                .setGroupId(properties.consumerGroup())
                .setStartingOffsets(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();
        return environment.fromSource(source, WatermarkStrategy.noWatermarks(), "kafka-source");
    }
}
