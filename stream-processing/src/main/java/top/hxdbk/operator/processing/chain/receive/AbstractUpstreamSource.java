package top.hxdbk.operator.processing.chain.receive;

import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * 上游数据源抽象 — 定义 Flink 数据管道的入口。
 * <p>
 * 子类需实现 {@link #receive(StreamExecutionEnvironment)} 方法，
 * 返回原始的 {@code DataStreamSource<String>} 数据流。
 * 当前只有一个实现 {@link KafkaUpstreamSource}，从 Kafka Topic 读取数据。
 * <p>
 * 这是管道三段式架构（Receive → Process → Persist）的第一阶段。
 * 如需增加其他源（如 MQTT、Pulsar、文件），只需继承此类并注册为 Spring Bean。
 */
public abstract class AbstractUpstreamSource {

    /**
     * 创建并返回 Flink 数据源 DataStream。
     *
     * @param environment Flink StreamExecutionEnvironment，用于调用 {@code fromSource()} 或 {@code addSource()}
     * @return 包含原始字符串消息的 DataStreamSource
     */
    public abstract DataStreamSource<String> receive(StreamExecutionEnvironment environment);
}
