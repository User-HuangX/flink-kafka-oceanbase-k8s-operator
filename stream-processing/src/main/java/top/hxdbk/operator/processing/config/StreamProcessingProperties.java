package top.hxdbk.operator.processing.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * stream-processing 模块的配置绑定类。
 * <p>
 * 以 {@code app.processing.} 为前缀，从 {@code application.properties} 或环境变量中读取。
 * 字段均标注了对应的环境变量名，方便 Kubernetes 容器化部署时覆盖。
 * <p>
 * 使用 Java 16+ Record 语法：自动生成不可变 POJO、全参构造、getter、
 * {@code equals()}/{@code hashCode()}/{@code toString()}。
 *
 * @param flinkEnabled      是否启用 Flink DataStream 管道（env: STREAM_FLINK_ENABLED，默认 false）
 * @param bootstrapServers  Kafka 集群地址（env: KAFKA_BOOTSTRAP_SERVERS，默认 localhost:9092）
 * @param sourceTopic       消费的 Kafka 原始 Topic（env: STREAM_SOURCE_TOPIC，默认 remote-raw-data）
 * @param consumerGroup     Kafka Consumer Group ID（env: STREAM_CONSUMER_GROUP，默认 stream-processor）
 * @param parallelism       Flink 算子并行度（env: STREAM_PARALLELISM，默认 8）
 * @param oceanbaseUrl      OceanBase JDBC 连接 URL（env: OCEANBASE_URL）
 * @param oceanbaseUsername OceanBase 用户名（env: OCEANBASE_USERNAME，默认 root）
 * @param oceanbasePassword OceanBase 密码（env: OCEANBASE_PASSWORD，默认空）
 * @param oceanbaseTable    写入的目标表名（env: OCEANBASE_TABLE，默认 processed_data）
 * @param payloadMaxLength  payload 字段截断最大字节数（env: STREAM_PAYLOAD_MAX_LENGTH，默认 65535）
 * @param jdbcBatchSize     JDBC 批量写入每批条数（env: STREAM_JDBC_BATCH_SIZE，默认 2000）
 * @param jdbcFlushIntervalMs JDBC 批量写入最⻓间隔（毫秒）（env: STREAM_JDBC_FLUSH_INTERVAL_MS，默认 10）
 */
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
        long jdbcFlushIntervalMs
) {
}
