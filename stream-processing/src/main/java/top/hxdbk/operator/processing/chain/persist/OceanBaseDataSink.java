package top.hxdbk.operator.processing.chain.persist;

import org.apache.flink.connector.jdbc.JdbcConnectionOptions;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;
import org.apache.flink.connector.jdbc.core.datastream.sink.JdbcSink;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.springframework.stereotype.Component;
import top.hxdbk.operator.processing.chain.ProcessedRecord;
import top.hxdbk.operator.processing.config.StreamProcessingProperties;

/**
 * OceanBase 数据写入器 — 将 Flink 处理后的数据流写入 OceanBase 表。
 * <p>
 * 使用 Flink JDBC Sink 的 Builder API（替代已弃用的 JdbcSink.sink）。
 * 批量写入（500 条/批或 1 秒间隔），失败最多重试 3 次。
 */
@Component
public class OceanBaseDataSink extends AbstractDataSink {

    private final String oceanbaseUrl;
    private final String oceanbaseUsername;
    private final String oceanbasePassword;
    private final String oceanbaseTable;

    public OceanBaseDataSink(StreamProcessingProperties properties) {
        this.oceanbaseUrl = properties.oceanbaseUrl();
        this.oceanbaseUsername = properties.oceanbaseUsername();
        this.oceanbasePassword = properties.oceanbasePassword();
        this.oceanbaseTable = properties.oceanbaseTable();
    }

    @Override
    public void persist(DataStream<ProcessedRecord> processedStream) {
        String sql = "INSERT INTO " + oceanbaseTable
                + " (payload, source, received_at, processed_at) VALUES (?, ?, ?, ?)";
        processedStream.sinkTo(JdbcSink.<ProcessedRecord>builder()
                .withQueryStatement(sql, (statement, processedRecord) -> {
                    statement.setString(1, processedRecord.payload());
                    statement.setString(2, processedRecord.source());
                    statement.setObject(3, processedRecord.receivedAt());
                    statement.setObject(4, processedRecord.processedAt());
                })
                .withExecutionOptions(JdbcExecutionOptions.builder()
                        .withBatchSize(500)
                        .withBatchIntervalMs(1000)
                        .withMaxRetries(3)
                        .build())
                .buildAtLeastOnce(new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                        .withUrl(oceanbaseUrl)
                        .withDriverName("com.mysql.cj.jdbc.Driver")
                        .withUsername(oceanbaseUsername)
                        .withPassword(oceanbasePassword)
                        .build()));
    }
}
