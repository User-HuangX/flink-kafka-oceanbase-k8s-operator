package top.hxdbk.operator.processing.job;

import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.jspecify.annotations.NonNull;
import java.util.List;
import java.util.concurrent.TimeUnit;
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
        // 非 Flink 模式：跳过管道构建，由 Spring KafkaListener 直接 JDBC 写入
        // （旧 bridge 模式，保留配置项兼容性）
        if (!properties.flinkEnabled()) {
            log.info("Flink pipeline disabled by config, using Kafka listener bridge mode");
            return;
        }

        // 创建 Flink 批流一体执行环境：自动识别 local/cluster 模式
        // parent-first-patterns 确保 Flink 框架类从 Spring Boot 的 LaunchedURLClassLoader 加载
        Configuration flinkConfig = new Configuration();
        flinkConfig.setString("classloader.resolve-order", "child-first");
        StreamExecutionEnvironment environment = StreamExecutionEnvironment.getExecutionEnvironment(flinkConfig);
        environment.setRestartStrategy(RestartStrategies.fixedDelayRestart(
                Integer.MAX_VALUE, Time.of(5, TimeUnit.SECONDS)));
        // 设置全局并行度（每个算子的默认并发数）
        environment.setParallelism(properties.parallelism());

        // 使用 Builder 模式组装三段式管道：Source → Processors → Sink
        MainProcessingChain.builder()
                .upstreamSource(upstreamSource)           // Kafka 数据源
                .messageProcessors(messageProcessors)     // 消息处理器列表（Spring 注入）
                .dataSink(dataSink)                       // OceanBase 写入器
                .build()
                .run(environment);                        // 在 Flink 环境上构建 DataStream 图

        log.info("Starting Flink Kafka->OceanBase pipeline, sourceTopic={}, consumerGroup={}, oceanbaseTable={}, parallelism={}",
                properties.sourceTopic(), properties.consumerGroup(), properties.oceanbaseTable(), properties.parallelism());

        // 提交任务到集群（local 模式自动启动嵌入式集群）
        // Spring Boot fat jar 需要将上下文类加载器设为 LaunchedURLClassLoader，
        // 否则 Flink JobMaster 的反序列化无法加载 BOOT-INF/lib 下的框架类
        Thread currentThread = Thread.currentThread();
        ClassLoader originalClassLoader = currentThread.getContextClassLoader();
        try {
            currentThread.setContextClassLoader(getClass().getClassLoader());
            environment.execute("stream-processing-kafka-oceanbase-pipeline");
        } finally {
            currentThread.setContextClassLoader(originalClassLoader);
        }
    }
}
