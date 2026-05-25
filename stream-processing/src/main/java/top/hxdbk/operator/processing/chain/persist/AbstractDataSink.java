package top.hxdbk.operator.processing.chain.persist;

import java.io.Serializable;
import org.apache.flink.streaming.api.datastream.DataStream;
import top.hxdbk.operator.processing.chain.ProcessedRecord;

public abstract class AbstractDataSink implements Serializable {

    /**
     * 将处理后的记录流写入目标存储。
     *
     * @param processedStream 处理后待持久化的记录 DataStream
     */
    public abstract void persist(DataStream<ProcessedRecord> processedStream);
}
