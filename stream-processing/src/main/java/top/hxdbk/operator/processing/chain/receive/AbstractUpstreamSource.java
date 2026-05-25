package top.hxdbk.operator.processing.chain.receive;

import java.io.Serializable;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public abstract class AbstractUpstreamSource implements Serializable {

    /**
     * 创建并返回 Flink 数据源 DataStream。
     *
     * @param environment Flink StreamExecutionEnvironment，用于调用 {@code fromSource()} 或 {@code addSource()}
     * @return 包含原始字符串消息的 DataStreamSource
     */
    public abstract DataStreamSource<String> receive(StreamExecutionEnvironment environment);
}
