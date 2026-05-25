package top.hxdbk.operator.processing.job;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.jspecify.annotations.NonNull;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.CommandLineRunner;
import org.springframework.stereotype.Component;
import top.hxdbk.operator.processing.chain.persist.AbstractDataSink;
import top.hxdbk.operator.processing.chain.process.AbstractMessageProcessor;
import top.hxdbk.operator.processing.chain.receive.AbstractUpstreamSource;
import top.hxdbk.operator.processing.chain.MainProcessingChain;
import top.hxdbk.operator.processing.config.StreamProcessingProperties;

/**
 * Flink 任务启动器 — 通过 CommandLineRunner 在 Spring 启动后触发。
 * <p>
 * 如果配置 {@code flink.enabled=true}，则组装 Flink 数据管道：
 * <pre>
 *   KafkaSource → MainProcessingChain(processors) → OceanBaseDataSink
 * </pre>
 * 否则跳过，走 Spring Kafka Listener 桥接模式。
 * <p>
 * 数据路径：Kafka source topic → AbstractMessageProcessor 链 → OceanBase 表
 */
@Component
public class FlinkKafkaOceanBaseJobLauncher implements CommandLineRunner {

    private static final Logger log = LoggerFactory.getLogger(FlinkKafkaOceanBaseJobLauncher.class);

    /** 模块配置（topic、consumerGroup、parallelism 等） */
    private final StreamProcessingProperties properties;

    /** Flink Kafka Source（从 Kafka 读取数据） */
    private final AbstractUpstreamSource upstreamSource;

    /** 消息处理链（多个 processor 串联处理） */
    private final List<AbstractMessageProcessor> messageProcessors;

    /** OceanBase 数据写入终点 */
    private final AbstractDataSink dataSink;

    public FlinkKafkaOceanBaseJobLauncher(
            StreamProcessingProperties properties,
            AbstractUpstreamSource upstreamSource,
            List<AbstractMessageProcessor> messageProcessors,
            AbstractDataSink dataSink
    ) {
        this.properties = properties;
        this.upstreamSource = upstreamSource;
        this.messageProcessors = messageProcessors;
        this.dataSink = dataSink;
    }

    @Override
    public void run(String @NonNull ... args) throws Exception {
        if (!properties.flinkEnabled()) {
            log.info("Flink pipeline disabled by config, using Kafka listener bridge mode");
            return;
        }
        StreamExecutionEnvironment environment = StreamExecutionEnvironment.getExecutionEnvironment();
        environment.setParallelism(properties.parallelism());
        MainProcessingChain.builder()
                .upstreamSource(upstreamSource)
                .messageProcessors(messageProcessors)
                .dataSink(dataSink)
                .build()
                .run(environment);

        log.info("Starting Flink Kafka->OceanBase pipeline, sourceTopic={}, consumerGroup={}, oceanbaseTable={}, parallelism={}",
                properties.sourceTopic(), properties.consumerGroup(), properties.oceanbaseTable(), properties.parallelism());
        environment.execute("stream-processing-kafka-oceanbase-pipeline");
    }
}
