package top.hxdbk.operator.processing.chain.process;

import java.time.Instant;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.springframework.stereotype.Component;
import top.hxdbk.operator.processing.chain.ProcessedRecord;
import top.hxdbk.operator.processing.config.StreamProcessingProperties;

/**
 * Author: User-HuangX
 * Date: 2026-05-23 00:00
 * Purpose: Provides default processing implementation for upstream records.
 */
@Component
public class DefaultMessageProcessor extends AbstractMessageProcessor {

    private final StreamProcessingProperties properties;

    public DefaultMessageProcessor(StreamProcessingProperties properties) {
        this.properties = properties;
    }

    @Override
    public DataStream<ProcessedRecord> process(DataStream<String> inboundStream) {
        return inboundStream.map(payload -> {
            String normalizedPayload = payload == null ? "" : payload.trim();
            int maxLength = Math.max(properties.payloadMaxLength(), 1);
            if (normalizedPayload.length() > maxLength) {
                normalizedPayload = normalizedPayload.substring(0, maxLength);
            }
            Instant now = Instant.now();
            return new ProcessedRecord(normalizedPayload, "kafka", now, now);
        });
    }
}
