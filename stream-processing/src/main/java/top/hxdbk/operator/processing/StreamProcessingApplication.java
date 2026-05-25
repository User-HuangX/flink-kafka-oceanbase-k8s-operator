package top.hxdbk.operator.processing;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.kafka.annotation.EnableKafka;
import top.hxdbk.operator.processing.config.StreamProcessingProperties;

/**
 * stream-processing 模块的 Spring Boot 入口。
 * <p>
 * 启动时完成以下初始化：
 * <ul>
 *   <li>扫描 {@code top.hxdbk.operator.processing} 及其子包下的所有 Spring Bean</li>
 *   <li>读取 {@code application.properties} 中以 {@code app.processing.} 为前缀的配置项，
 *       注入到 {@link StreamProcessingProperties} 中</li>
 *   <li>启用 Kafka 监听器支持（{@code @EnableKafka}），
 *       以便在 Flink 管道未启用时使用 Spring Kafka Listener 桥接</li>
 * </ul>
 * <p>
 * 如果 {@code app.processing.flink-enabled=true}（环境变量 {@code STREAM_FLINK_ENABLED=true}），
 * 则 {@link top.hxdbk.operator.processing.job.FlinkKafkaOceanBaseJobLauncher}
 * 会在 {@code CommandLineRunner} 阶段启动 Flink DataStream 管道。
 */
@EnableKafka
@SpringBootApplication
@EnableConfigurationProperties(StreamProcessingProperties.class)
public class StreamProcessingApplication {

    public static void main(String[] args) {
        SpringApplication.run(StreamProcessingApplication.class, args);
    }
}
