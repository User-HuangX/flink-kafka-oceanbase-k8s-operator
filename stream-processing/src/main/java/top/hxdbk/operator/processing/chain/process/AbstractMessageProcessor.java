package top.hxdbk.operator.processing.chain.process;

import org.apache.flink.streaming.api.datastream.DataStream;
import top.hxdbk.operator.processing.chain.ProcessedRecord;

/**
 * Author: User-HuangX
 * Date: 2026-05-23 00:00
 * Purpose: Defines abstract processing behavior from inbound to processed records.
 */
public abstract class AbstractMessageProcessor {

    public abstract DataStream<ProcessedRecord> process(DataStream<String> inboundStream);
}
