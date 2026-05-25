package top.hxdbk.operator.processing.chain.process;

import org.apache.flink.streaming.api.datastream.DataStream;
import top.hxdbk.operator.processing.chain.ProcessedRecord;

/**
 * 消息处理器抽象 — 对上游原始数据流执行业务转换。
 * <p>
 * 这是管道三段式架构的第二阶段（Process），
 * 将 {@code DataStream<String>}（原始消息）映射为 {@code DataStream<ProcessedRecord>}（处理结果）。
 * <p>
 * 支持注册多个 Processor 实例，每个实例独立对原始流做一次 transform，
 * 最终所有输出通过 {@code union()} 合并后统一写入下游 Sink。
 * 当前只有一个默认实现 {@link DefaultMessageProcessor}。
 *
 * @see DefaultMessageProcessor
 * @see top.hxdbk.operator.processing.chain.MainProcessingChain
 */
public abstract class AbstractMessageProcessor {

    /**
     * 对原始字符串消息流执行业务处理，返回处理后的记录流。
     *
     * @param inboundStream 来自上游 Source 的原始字符串 DataStream
     * @return 处理后的 ProcessedRecord DataStream
     */
    public abstract DataStream<ProcessedRecord> process(DataStream<String> inboundStream);
}
