package top.hxdbk.operator.ingress.handler.protocol;

import org.springframework.kafka.core.KafkaTemplate;
import top.hxdbk.operator.ingress.config.TcpIngressProperties;

/**
 * 带 Kafka 能力的协议处理器抽象基类。
 */
public abstract class DefaultKafkaProtocolHandler extends AbstractProtocolHandler {

    /** Kafka 模板，用于将入站数据发送到 raw topic */
    protected final KafkaTemplate<String, String> kafkaTemplate;

    /** 目标 Kafka topic 名称（从配置 app.ingress.raw-topic 读取） */
    protected final String topic;

    protected DefaultKafkaProtocolHandler(KafkaTemplate<String, String> kafkaTemplate, TcpIngressProperties properties) {
        this.kafkaTemplate = kafkaTemplate;
        this.topic = properties.rawTopic();
    }
}
