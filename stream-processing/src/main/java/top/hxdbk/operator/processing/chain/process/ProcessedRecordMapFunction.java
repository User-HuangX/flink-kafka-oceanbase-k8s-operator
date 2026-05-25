package top.hxdbk.operator.processing.chain.process;

import cn.hutool.core.lang.Snowflake;
import cn.hutool.core.util.IdUtil;
import com.alibaba.csp.sentinel.Entry;
import com.alibaba.csp.sentinel.SphU;
import com.alibaba.csp.sentinel.slots.block.BlockException;
import java.time.Instant;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichMapFunction;
import top.hxdbk.operator.processing.chain.ProcessedRecord;

/**
 * 将 Kafka 原始消息转换为带雪花主键的处理记录。
 *
 * @author User-HuangX
 * @since 2026-05-25 16:08
 */
public class ProcessedRecordMapFunction extends RichMapFunction<String, ProcessedRecord> {

    private final int payloadMaxLength;
    private final long workerId;
    private final long datacenterId;
    private transient Snowflake snowflake;

    public ProcessedRecordMapFunction(int payloadMaxLength, long workerId, long datacenterId) {
        this.payloadMaxLength = payloadMaxLength;
        this.workerId = workerId;
        this.datacenterId = datacenterId;
    }

    @Override
    public void open(OpenContext openContext) {
        this.snowflake = IdUtil.getSnowflake(workerId, datacenterId);
    }

    @Override
    public ProcessedRecord map(String payload) {
        Entry entry = null;
        try {
            entry = SphU.entry("stream-processing.process.inbound");
        } catch (BlockException ignored) {
        }
        try {
            if (snowflake == null) {
                snowflake = IdUtil.getSnowflake(workerId, datacenterId);
            }
            String normalizedPayload = payload == null ? "" : payload.trim();
            int maxLength = Math.max(payloadMaxLength, 1);
            if (normalizedPayload.length() > maxLength) {
                normalizedPayload = normalizedPayload.substring(0, maxLength);
            }
            Instant now = Instant.now();
            return new ProcessedRecord(snowflake.nextId(), normalizedPayload, "kafka", now, now);
        } finally {
            if (entry != null) {
                entry.exit();
            }
        }
    }
}
