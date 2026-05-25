package top.hxdbk.operator.processing.chain.process;

import java.io.Serializable;
import org.apache.flink.streaming.api.datastream.DataStream;
import top.hxdbk.operator.processing.chain.ProcessedRecord;

public abstract class AbstractMessageProcessor implements Serializable {

    /**
     * 对原始字符串消息流执行业务处理，返回处理后的记录流。
     *
     * @param inboundStream 来自上游 Source 的原始字符串 DataStream
     * @return 处理后的 ProcessedRecord DataStream
     */
    public abstract DataStream<ProcessedRecord> process(DataStream<String> inboundStream);
}
