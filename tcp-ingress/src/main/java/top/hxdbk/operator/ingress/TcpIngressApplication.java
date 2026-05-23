package top.hxdbk.operator.ingress;

import lombok.RequiredArgsConstructor;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import top.hxdbk.operator.ingress.config.TcpIngressProperties;

/**
 * TCP Ingress 模块的 Spring Boot 启动入口。
 * <p>
 * 功能：启动 Netty TCP 服务端，接收外部原始 TCP 连接，
 * 通过协议嗅探（HTTP / MQTT / RAW）将数据分发到 Kafka raw topic，
 * 作为整个数据管道的数据入口层。
 * <p>
 * 数据流向：TCP 客户端 → TcpIngressServer → Kafka raw topic → stream-processing
 */
@SpringBootApplication
@RequiredArgsConstructor
@EnableConfigurationProperties(TcpIngressProperties.class)
public class TcpIngressApplication {

    public static void main(String[] args) {
        SpringApplication.run(TcpIngressApplication.class, args);
    }
}
