package top.hxdbk.operator.processing.chain;

import java.time.Instant;

/**
 * 上游原始数据（inbound）的不可变 DTO，在管道入口处由数据源创建。
 * <p>
 * 此 Record 在 Flink DataStream 的 {@code map()} 或 {@code flatMap()}
 * 阶段被转换为 {@link ProcessedRecord}，然后继续流向下游持久化层。
 * <p>
 * 字段说明：
 * <ul>
 *   <li>{@code payload} — Kafka 消息的原始内容（String）</li>
 *   <li>{@code source}   — 来源标识（如 "kafka"、"mqtt"、"http"），用于区分不同数据源</li>
 *   <li>{@code receivedAt} — 数据到达本模块的时间戳（UTC）</li>
 * </ul>
 *
 * @param payload    上游原始消息体
 * @param source     数据来源标识
 * @param receivedAt 接收时间戳
 */
public record InboundRecord(String payload, String source, Instant receivedAt) {
}
