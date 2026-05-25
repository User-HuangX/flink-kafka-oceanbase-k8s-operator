package top.hxdbk.operator.processing.chain;

import java.io.Serializable;
import java.time.Instant;

public record InboundRecord(String payload, String source, Instant receivedAt) implements Serializable {
}
