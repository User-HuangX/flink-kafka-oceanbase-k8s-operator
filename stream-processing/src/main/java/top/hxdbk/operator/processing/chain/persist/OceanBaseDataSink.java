package top.hxdbk.operator.processing.chain.persist;

import com.alibaba.csp.sentinel.Entry;
import com.alibaba.csp.sentinel.SphU;
import com.alibaba.csp.sentinel.slots.block.BlockException;
import org.apache.flink.api.common.functions.MapFunction;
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
    private final int jdbcBatchSize;
    private final long jdbcFlushIntervalMs;

    public OceanBaseDataSink(StreamProcessingProperties properties) {
        this.oceanbaseUrl = properties.oceanbaseUrl();
        this.oceanbaseUsername = properties.oceanbaseUsername();
        this.oceanbasePassword = properties.oceanbasePassword();
        this.oceanbaseTable = properties.oceanbaseTable();
        this.jdbcBatchSize = properties.jdbcBatchSize();
        this.jdbcFlushIntervalMs = properties.jdbcFlushIntervalMs();
    }

    @Override
    public void persist(DataStream<ProcessedRecord> processedStream) {
        // 构造 INSERT 语句，表名从配置动态拼接（默认 processed_data）
        String sql = "INSERT INTO " + oceanbaseTable
                + " (id, payload, source, received_at, processed_at) VALUES (?, ?, ?, ?, ?)";

        // 数据库写入流量监控 — 每条记录写入前上报 Sentinel 指标
        DataStream<ProcessedRecord> monitored = processedStream.map(
                (MapFunction<ProcessedRecord, ProcessedRecord>) record -> {
                    Entry entry = null;
                    try {
                        entry = SphU.entry("stream-processing.db.write");
                    } catch (BlockException ignored) {
                    }
                    if (entry != null) {
                        entry.exit();
                    }
                    return record;
                });

        // 使用 Flink JDBC Sink Builder API（替代已弃用的 JdbcSink.sink()）
        // sink 并行度设为 2，避免过多并发连接压垮 OceanBase 同时让每个 batch 攒到足够记录
        monitored.sinkTo(JdbcSink.<ProcessedRecord>builder()
                // SQL 预处理语句 + 参数赋值：按列顺序绑定 ProcessedRecord 字段
                .withQueryStatement(sql, (statement, processedRecord) -> {
                    statement.setLong(1, processedRecord.id());           // id
                    statement.setString(2, processedRecord.payload());    // payload
                    statement.setString(3, processedRecord.source());     // source
                    statement.setObject(4, processedRecord.receivedAt()); // received_at
                    statement.setObject(5, processedRecord.processedAt());// processed_at
                })
                // 批量写入策略：攒够 500 条 或 间隔 1 秒，有一个满足即触发 flush
                // 最多重试 3 次（网络抖动等临时故障容忍）
                .withExecutionOptions(JdbcExecutionOptions.builder()
                        .withBatchSize(jdbcBatchSize)
                        .withBatchIntervalMs(jdbcFlushIntervalMs)
                        .withMaxRetries(3)
                        .build())
                // at-least-once 语义：OceanBase/MySQL JDBC 驱动 + 自动重试保证不丢
                .buildAtLeastOnce(new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                        .withUrl(oceanbaseUrl)
                        .withDriverName("com.mysql.cj.jdbc.Driver")
                        .withUsername(oceanbaseUsername)
                        .withPassword(oceanbasePassword)
                        .build()));
    }
}
