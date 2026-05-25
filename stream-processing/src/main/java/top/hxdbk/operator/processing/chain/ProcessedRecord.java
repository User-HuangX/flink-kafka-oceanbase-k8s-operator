package top.hxdbk.operator.processing.chain;

import java.time.Instant;

/**
 * 处理完成后等待持久化（写入 OceanBase）的不可变 DTO。
 * <p>
 * 经过 {@link top.hxdbk.operator.processing.chain.process.AbstractMessageProcessor}
 * 处理后输出，比 {@link InboundRecord} 多了一个 {@code processedAt} 时间戳，
 * 用于记录处理完成时刻。
 * <p>
 * 最终由 {@link top.hxdbk.operator.processing.chain.persist.AbstractDataSink}
 * 按照表结构 {@code processed_data(payload, source, received_at, processed_at)} 写入数据库。
 *
 * @param payload      规范化后的消息体（已裁剪至 {@code payloadMaxLength}）
 * @param source       数据来源标识
 * @param receivedAt   接收时间戳（继承自 InboundRecord）
 * @param processedAt  处理完成时间戳
 */
public record ProcessedRecord(String payload, String source, Instant receivedAt, Instant processedAt) {
}
