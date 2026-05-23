package top.hxdbk.operator.processing.chain;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import lombok.Builder;
import top.hxdbk.operator.processing.chain.persist.AbstractDataSink;
import top.hxdbk.operator.processing.chain.process.AbstractMessageProcessor;
import top.hxdbk.operator.processing.chain.receive.AbstractUpstreamSource;

/**
 * Author: User-HuangX
 * Date: 2026-05-23 00:00
 * Purpose: Orchestrates upstream intake, abstract processing and abstract persistence.
 */
@Builder
public class MainProcessingChain {

    private final AbstractUpstreamSource upstreamSource;
    private final AbstractMessageProcessor messageProcessor;
    private final AbstractDataSink dataSink;

    public void run(StreamExecutionEnvironment environment) {
        if (upstreamSource == null || messageProcessor == null || dataSink == null) {
            throw new IllegalStateException("upstreamSource, messageProcessor and dataSink must all be configured");
        }
        DataStream<String> inboundStream = upstreamSource.receive(environment);
        DataStream<ProcessedRecord> processedStream = messageProcessor.process(inboundStream);
        dataSink.persist(processedStream);
    }
}
