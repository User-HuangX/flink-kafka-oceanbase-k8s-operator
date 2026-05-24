package top.hxdbk.operator.processing.chain;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import java.util.List;
import lombok.Builder;
import lombok.Singular;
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
    @Singular
    private final List<AbstractMessageProcessor> messageProcessors;
    private final AbstractDataSink dataSink;

    public void run(StreamExecutionEnvironment environment) {
        if (upstreamSource == null || messageProcessors == null || messageProcessors.isEmpty() || dataSink == null) {
            throw new IllegalStateException("upstreamSource, messageProcessors and dataSink must all be configured");
        }
        DataStream<String> inboundStream = upstreamSource.receive(environment);
        DataStream<ProcessedRecord> processedStream = null;
        for (AbstractMessageProcessor messageProcessor : messageProcessors) {
            DataStream<ProcessedRecord> current = messageProcessor.process(inboundStream);
            processedStream = processedStream == null ? current : processedStream.union(current);
        }
        dataSink.persist(processedStream);
    }
}
