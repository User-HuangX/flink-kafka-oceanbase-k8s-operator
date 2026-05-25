package top.hxdbk.operator.processing.chain;

import java.io.Serializable;
import java.time.Instant;

public record ProcessedRecord(long id, String payload, String source, Instant receivedAt, Instant processedAt) implements Serializable {
}
