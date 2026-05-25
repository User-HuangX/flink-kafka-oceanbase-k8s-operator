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
 * Kafka 数据源实现 — 使用 Flink 1.20+ 的 {@link KafkaSource} API。
 * <p>
 * 配置项全部通过 {@link StreamProcessingProperties} 注入：
 * <ul>
 *   <li>Kafka 集群地址 — {@code app.processing.bootstrap-servers}</li>
 *   <li>消费 Topic    — {@code app.processing.source-topic}</li>
 *   <li>Consumer Group — {@code app.processing.consumer-group}</li>
 * </ul>
 * <p>
 * 关键行为：
 * <ul>
 *   <li>从最新偏移量（latest）开始消费，适合流式实时处理场景</li>
 *   <li>使用 {@link SimpleStringSchema} 反序列化 Kafka Value（UTF-8 文本）</li>
 *   <li>不抽取 Watermark（{@link WatermarkStrategy#noWatermarks()}），
 *       因为无需基于事件时间的窗口计算</li>
 *   <li>Source 名称固定为 {@code "kafka-source"}，方便 Flink Web UI 监控</li>
 * </ul>
 */
@Component
public class KafkaUpstreamSource extends AbstractUpstreamSource {

    private final StreamProcessingProperties properties;

    public KafkaUpstreamSource(StreamProcessingProperties properties) {
        this.properties = properties;
    }

    @Override
    public DataStreamSource<String> receive(StreamExecutionEnvironment environment) {
        // 使用 Flink 1.20+ 的新版 KafkaSource API（替代已弃用的 FlinkKafkaConsumer）
        KafkaSource<String> source = KafkaSource.<String>builder()
                // 配置 Kafka 集群地址，来源: app.processing.bootstrap-servers
                .setBootstrapServers(properties.bootstrapServers())
                // 订阅 topic，来源: app.processing.source-topic，默认 remote-raw-data
                .setTopics(properties.sourceTopic())
                // 消费者组，来源: app.processing.consumer-group，默认 stream-processor
                .setGroupId(properties.consumerGroup())
                // 偏移量策略：从最新位置开始消费，重启时不回溯历史数据
                .setStartingOffsets(OffsetsInitializer.latest())
                // 反序列化器：SimpleStringSchema 按 UTF-8 解码 Kafka value 为 String
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        // 将 KafkaSource 注册到 Flink 环境，生成 DataStreamSource<String>
        // WatermarkStrategy.noWatermarks(): 不需要事件时间语义，只做简单转换后写入 DB
        // source 名称 "kafka-source" 用于 Flink Web UI 中标识此 Source 算子
        return environment.fromSource(source, WatermarkStrategy.noWatermarks(), "kafka-source");
    }
}
