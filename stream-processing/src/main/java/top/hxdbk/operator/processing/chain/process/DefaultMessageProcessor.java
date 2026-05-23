package top.hxdbk.operator.processing.chain.process;

import java.time.Instant;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.springframework.stereotype.Component;
import top.hxdbk.operator.processing.chain.ProcessedRecord;

/**
 * Author: User-HuangX
 * Date: 2026-05-23 00:00
 * Purpose: Provides default processing implementation for upstream records.
 */
@Component
public class DefaultMessageProcessor extends AbstractMessageProcessor {

    @Override
    public DataStream<ProcessedRecord> process(DataStream<String> inboundStream) {
        return inboundStream.map(payload -> {
            String normalizedPayload = payload == null ? "" : payload.trim();
            Instant now = Instant.now();
            return new ProcessedRecord(normalizedPayload, "kafka", now, now);
        });
    }
}
