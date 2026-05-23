package top.hxdbk.operator.processing.chain.persist;

import org.apache.flink.streaming.api.datastream.DataStream;
import top.hxdbk.operator.processing.chain.ProcessedRecord;

/**
 * Author: User-HuangX
 * Date: 2026-05-23 00:00
 * Purpose: Defines abstract sink behavior for processed records.
 */
public abstract class AbstractDataSink {

    public abstract void persist(DataStream<ProcessedRecord> processedStream);
}
