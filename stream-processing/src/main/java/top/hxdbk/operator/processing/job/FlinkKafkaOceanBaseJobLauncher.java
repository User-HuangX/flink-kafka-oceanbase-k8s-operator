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
 * Author: User-HuangX
 * Date: 2026-05-23 00:00
 * Purpose: Starts Flink KafkaSource pipeline and writes inbound data to OceanBase.
 */
@Component
public class FlinkKafkaOceanBaseJobLauncher implements CommandLineRunner {

    private static final Logger log = LoggerFactory.getLogger(FlinkKafkaOceanBaseJobLauncher.class);
    private final StreamProcessingProperties properties;
    private final AbstractUpstreamSource upstreamSource;
    private final List<AbstractMessageProcessor> messageProcessors;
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
