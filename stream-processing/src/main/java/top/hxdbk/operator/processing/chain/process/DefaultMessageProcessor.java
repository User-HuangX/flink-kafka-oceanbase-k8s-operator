package top.hxdbk.operator.processing.chain.process;

import java.time.Instant;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.springframework.stereotype.Component;
import top.hxdbk.operator.processing.chain.ProcessedRecord;
import top.hxdbk.operator.processing.config.StreamProcessingProperties;

/**
 * 默认消息处理器 — 对原始 Kafka 消息做标准化处理后转为 {@link ProcessedRecord}。
 * <p>
 * 处理逻辑：
 * <ol>
 *   <li>空值处理：null → 空字符串</li>
 *   <li>前后空白修剪：{@code payload.trim()}</li>
 *   <li>超⻓截断：超出 {@code payloadMaxLength} 的部分直接丢弃</li>
 *   <li>填充元数据：标记来源为 {@code "kafka"}，接收时间和处理时间都设为当前时刻</li>
 * </ol>
 * <p>
 * 多个处理器时，每个处理器都会对原原始流执行上述逻辑（不共享状态），
 * 输出通过 {@code union()} 合并。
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
