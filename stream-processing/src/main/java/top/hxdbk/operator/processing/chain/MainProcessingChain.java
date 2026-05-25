package top.hxdbk.operator.processing.chain;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.util.List;
import java.util.stream.Collectors;
import lombok.Builder;
import lombok.Singular;
import top.hxdbk.operator.processing.chain.persist.AbstractDataSink;
import top.hxdbk.operator.processing.chain.process.AbstractMessageProcessor;
import top.hxdbk.operator.processing.chain.receive.AbstractUpstreamSource;

/**
 * 核心处理链 — 组装 Flink DataStream 管道。
 * <p>
 * 流程：UpstreamSource(receive) → MessageProcessors(process) 链 → DataSink(persist)。
 * 支持多个 AbstractMessageProcessor，每个的输出通过 union 合并后统一写入 dataSink。
 */
@Builder
public class MainProcessingChain {

    private static final Logger log = LoggerFactory.getLogger(MainProcessingChain.class);

    /** 上游数据源（Kafka Source） */
    private final AbstractUpstreamSource upstreamSource;

    /** 消息处理器列表，每个元素对 inboundStream 执行一次 transform */
    @Singular
    private final List<AbstractMessageProcessor> messageProcessors;

    /** 下游持久化写入器（OceanBase） */
    private final AbstractDataSink dataSink;

    /**
     * 在给定的 Flink StreamExecutionEnvironment 上构建并运行处理管道。
     * <ol>
     *   <li>从 upstreamSource 读取原始数据流</li>
     *   <li>遍历 messageProcessors，每个 processor 对输入流做一次转换</li>
     *   <li>所有 processor 输出通过 union 合并</li>
     *   <li>合并后的流传给 dataSink.persist 写入 OceanBase</li>
     * </ol>
     */
    public void run(StreamExecutionEnvironment environment) {
        if (upstreamSource == null || messageProcessors == null || messageProcessors.isEmpty() || dataSink == null) {
            throw new IllegalStateException("upstreamSource, messageProcessors and dataSink must all be configured");
        }
        log.info("构建处理管道：source={}, processors=[{}], sink={}",
                upstreamSource.getClass().getSimpleName(),
                messageProcessors.stream().map(p -> p.getClass().getSimpleName()).collect(Collectors.joining(", ")),
                dataSink.getClass().getSimpleName());

        DataStream<String> inboundStream = upstreamSource.receive(environment);
        log.info("入站数据流已创建，来源：{}", upstreamSource.getClass().getSimpleName());

        DataStream<ProcessedRecord> processedStream = null;
        for (AbstractMessageProcessor messageProcessor : messageProcessors) {
            log.info("开始执行处理器：{}", messageProcessor.getClass().getSimpleName());
            DataStream<ProcessedRecord> current = messageProcessor.process(inboundStream);
            processedStream = processedStream == null ? current : processedStream.union(current);
            log.info("处理器 {} 完成，输出流 parallelism={}",
                    messageProcessor.getClass().getSimpleName(),
                    current.getParallelism());
        }

        log.info("将 {} 个处理器的输出写入 {}",
                messageProcessors.size(), dataSink.getClass().getSimpleName());
        dataSink.persist(processedStream);
    }
}
