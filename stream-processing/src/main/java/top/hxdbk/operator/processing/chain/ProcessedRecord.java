package top.hxdbk.operator.processing.chain;

import java.time.Instant;

/**
 * Author: User-HuangX
 * Date: 2026-05-23 00:00
 * Purpose: Represents processed output ready for persistence.
 */
public record ProcessedRecord(String payload, String source, Instant receivedAt, Instant processedAt) {
}
