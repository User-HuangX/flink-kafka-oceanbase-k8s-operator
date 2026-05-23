package top.hxdbk.operator.processing.chain.persist;

import org.apache.flink.connector.jdbc.JdbcConnectionOptions;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;
import org.apache.flink.connector.jdbc.JdbcSink;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.springframework.stereotype.Component;
import top.hxdbk.operator.processing.chain.ProcessedRecord;
import top.hxdbk.operator.processing.config.StreamProcessingProperties;

/**
 * Author: User-HuangX
 * Date: 2026-05-23 00:00
 * Purpose: Persists processed records into OceanBase.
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
        processedStream.addSink(JdbcSink.sink(
                sql,
                (statement, processedRecord) -> {
                    statement.setString(1, processedRecord.payload());
                    statement.setString(2, processedRecord.source());
                    statement.setObject(3, processedRecord.receivedAt());
                    statement.setObject(4, processedRecord.processedAt());
                },
                JdbcExecutionOptions.builder()
                        .withBatchSize(500)
                        .withBatchIntervalMs(1000)
                        .withMaxRetries(3)
                        .build(),
                new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                        .withUrl(oceanbaseUrl)
                        .withDriverName("com.mysql.cj.jdbc.Driver")
                        .withUsername(oceanbaseUsername)
                        .withPassword(oceanbasePassword)
                        .build()
        ));
    }
}
