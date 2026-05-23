package top.hxdbk.operator.ingress.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * TCP Ingress 模块配置绑定（前缀 app.ingress）。
 * <p>
 * 从 application.properties 中读取以下配置：
 * <ul>
 *   <li>{@code app.ingress.host} — 绑定主机地址（默认 0.0.0.0）</li>
 *   <li>{@code app.ingress.port} — 监听端口</li>
 *   <li>{@code app.ingress.raw-topic} — 数据发布的目标 Kafka topic</li>
 * </ul>
 *
 * @param host     绑定主机地址
 * @param port     监听端口
 * @param rawTopic 目标 Kafka topic 名称
 */
@ConfigurationProperties(prefix = "app.ingress")
public record TcpIngressProperties(String host, int port, String rawTopic) {
}
