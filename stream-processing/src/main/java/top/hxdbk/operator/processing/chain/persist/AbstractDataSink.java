package top.hxdbk.operator.processing.chain.persist;

import org.apache.flink.streaming.api.datastream.DataStream;
import top.hxdbk.operator.processing.chain.ProcessedRecord;

/**
 * 数据写入器抽象 — 定义 Flink 数据管道的持久化出口。
 * <p>
 * 这是管道三段式架构的第三阶段（Persist），
 * 将处理后的 {@code DataStream<ProcessedRecord>} 写入目标存储。
 * 当前只有一个实现 {@link OceanBaseDataSink}，将数据写入 OceanBase。
 * <p>
 * 子类需实现 {@link #persist(DataStream)} 方法，
 * 通常调用 {@code processedStream.sinkTo()} 或 {@code .addSink()} 将数据写出。
 *
 * @see OceanBaseDataSink
 * @see top.hxdbk.operator.processing.chain.MainProcessingChain
 */
public abstract class AbstractDataSink {

    /**
     * 将处理后的记录流写入目标存储。
     *
     * @param processedStream 处理后待持久化的记录 DataStream
     */
    public abstract void persist(DataStream<ProcessedRecord> processedStream);
}
